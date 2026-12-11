"""r004 验收复演：可查询的分段写入凭证。

场景严格对应任务要求：

1. 一个 12 KiB 草稿（三段 4 KiB），两个工人以各自请求身份在同一偏移写不同块；
2. 两个竞争响应均被主动丢弃，胜负只凭凭证查询判定；
3. 胜出工人用原请求身份重放，凭凭证取回同一份已落盘段（含 200 ms 闸门）；
4. 落败工人改用胜者的请求标识提交不同内容，服务判为标识复用并留痕；
5. 续完剩余两段并封存；进度向前与封存之后，三类凭证仍可分别查询；
6. 对照：只送一半请求体即断开的请求不生成有效凭证，同一身份重发完整字节可继续；
7. 全程与无关槽的慢下载同跑，采样 /cw/process 的 p95 <= 60 ms，进程 PID 不变；
8. 最终下载字节与封存 SHA-256 一致。

``run_drill(client, contrast=...)`` 被 ``examples/walkthrough.py receipts`` 与
``examples/accept_r004.py`` 共用；任何断言失败都会抛出。
"""
import hashlib
import http.client
import json
import socket
import threading
import time
from math import ceil
from time import perf_counter

from client import wait_for

SEG = 4096
DRAFT_SIZE = 3 * SEG
REPLAY_GATE_MS = 200.0
PROCESS_P95_GATE_MS = 60.0

WIN_BLOCK = bytes((0x57 + (i * 17) % 251) & 0xFF for i in range(SEG))
LOSE_BLOCK = bytes((0x4C + (i * 29) % 251) & 0xFF for i in range(SEG))
SEG1_BLOCK = bytes((0x31 + (i * 31) % 251) & 0xFF for i in range(SEG))
SEG2_BLOCK = bytes((0x32 + (i * 37) % 251) & 0xFF for i in range(SEG))
CUT_BLOCK = bytes((0x44 + (i * 41) % 251) & 0xFF for i in range(SEG))
NEIGHBOR_BLOCK = bytes(range(256)) * 512  # 128 KiB，配合限速分块制造并发窗口


def digest_of(data):
    return hashlib.sha256(data).hexdigest()


def percentile(values, ratio):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(1, ceil(ratio * len(ordered))) - 1
    return ordered[index]


def get_json(client, path):
    """GET 并返回 (status, json_payload, headers)，不做状态断言。"""
    connection, reply = client.begin('GET', path)
    try:
        raw = reply.read()
        payload = json.loads(raw.decode()) if raw else {}
        return reply.status, payload, {k: v for k, v in reply.getheaders()}
    finally:
        connection.close()


def put_json(client, path, data, headers=None):
    connection, reply = client.begin('PUT', path, data=data, headers=headers)
    try:
        raw = reply.read()
        payload = json.loads(raw.decode()) if raw else {}
        return reply.status, payload, {k: v for k, v in reply.getheaders()}
    finally:
        connection.close()


def raw_truncated_put(port, slot_id, request_id, declared, partial):
    """Send headers + only ``partial`` bytes of a ``declared`` body, then FIN."""
    sock = socket.create_connection(('127.0.0.1', port), timeout=5)
    sock.settimeout(2)
    request_line = (
        f'PUT /cw/drafts/{slot_id}?offset=0 HTTP/1.1\r\n'
        f'Host: 127.0.0.1:{port}\r\n'
        'Content-Type: application/octet-stream\r\n'
        f'Content-Length: {declared}\r\n'
        f'X-Cinder-Request-Id: {request_id}\r\n'
        'Connection: close\r\n\r\n'
    ).encode('ascii')
    status_line = ''
    try:
        sock.sendall(request_line + partial)
        try:
            sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        try:
            first = sock.recv(256)
            if first:
                status_line = first.split(b'\r\n', 1)[0].decode('ascii', 'replace')
        except OSError:
            pass
    finally:
        sock.close()
    return status_line


def run_drill(c, contrast=False):
    started = perf_counter()
    pid_before = c.get('process')['pid']
    instance_before = c.get('status')['instance']
    suffix = '-edge' if contrast else ''
    summary = {'contrast': bool(contrast), 'segment_bytes': SEG,
               'draft_bytes': DRAFT_SIZE, 'gates_ms':
                   {'replay_verify': REPLAY_GATE_MS, 'process_p95': PROCESS_P95_GATE_MS}}

    # ------------------------------------------------- 无关槽慢下载 + 进程采样
    neighbor_slot = c.sealed('r004-neighbor', NEIGHBOR_BLOCK)
    neighbor_token = c.ticket('r004-neighbor')
    c.patch(chunk_bytes=4096, pause_ms=3, max_reads=12)

    proc_latencies = []
    proc_errors = []
    proc_sample_count = 41

    def sample_process():
        # 固定批次的进程采样，跨越竞争/重放/续段与无关槽下载，p95 据此计算。
        for _ in range(proc_sample_count):
            t0 = perf_counter()
            try:
                sample = c.get('process')
                proc_latencies.append((perf_counter() - t0) * 1000.0)
                if sample['pid'] != pid_before:
                    proc_errors.append('process pid changed during acceptance')
            except Exception as exc:  # noqa: BLE001 - 采样失败要在汇总中显式暴露
                proc_errors.append(repr(exc))
            time.sleep(0.005)

    sampler = threading.Thread(target=sample_process, name='proc-sampler', daemon=True)
    sampler.start()

    neighbor_box = {}

    def pull_neighbor():
        try:
            neighbor_box['data'] = c.pull(neighbor_token)
        except BaseException as exc:  # noqa: BLE001
            neighbor_box['error'] = repr(exc)

    neighbor_worker = threading.Thread(target=pull_neighbor, name='neighbor-download',
                                       daemon=True)
    neighbor_worker.start()
    time.sleep(0.03)  # 让限速读流确已入场，保证与凭证流程时间重叠

    try:
        # ------------------------------------------------------- 12 KiB 主草稿
        draft = c.draft('r004-ledger', DRAFT_SIZE)
        slot_id = draft['id']
        key_w = 'r004-win-0' + suffix
        key_l = 'r004-lose-0' + suffix

        # 两个工人在同一偏移、同一屏障后并发提交不同的 4 KiB；
        # 双方都不读取响应（模拟响应丢失/主动丢弃），胜负交给凭证账本判定。
        race_box = {}
        barrier = threading.Barrier(2)

        def race_worker(tag, key, block):
            conn = http.client.HTTPConnection('127.0.0.1', c.port, timeout=5)
            try:
                conn.connect()
                barrier.wait(timeout=5)
                conn.request('PUT', f'/cw/drafts/{slot_id}?offset=0', body=block,
                             headers={'X-Cinder-Request-Id': key,
                                      'Content-Type': 'application/octet-stream'})
                # 故意不调用 getresponse()：成功响应被主动丢弃。
                conn.close()
                race_box[tag] = 'sent'
            except BaseException as exc:  # noqa: BLE001
                race_box[tag] = 'error:' + repr(exc)
                try:
                    conn.close()
                except OSError:
                    pass

        tw = threading.Thread(target=race_worker, args=('w', key_w, WIN_BLOCK),
                              name='worker-w')
        tl = threading.Thread(target=race_worker, args=('l', key_l, LOSE_BLOCK),
                              name='worker-l')
        tw.start()
        tl.start()
        tw.join(10)
        tl.join(10)
        assert race_box == {'w': 'sent', 'l': 'sent'}, race_box

        def credential_settled(key):
            status, view, _ = get_json(c, f'receipts/{key}')
            if status == 200 and view.get('state') in ('accepted', 'contended'):
                return view
            return None

        win_cred = wait_for(lambda: credential_settled(key_w), timeout=3.0)
        lose_cred = wait_for(lambda: credential_settled(key_l), timeout=3.0)
        assert win_cred is not None and lose_cred is not None
        states = {win_cred['state'], lose_cred['state']}
        assert states == {'accepted', 'contended'}, states

        if win_cred['state'] == 'accepted':
            win_key, win_block = key_w, WIN_BLOCK
            lose_key, lose_block = key_l, LOSE_BLOCK
        else:
            win_key, win_block = key_l, LOSE_BLOCK
            lose_key, lose_block = key_w, WIN_BLOCK
        win_cred = get_json(c, f'receipts/{win_key}')[1]
        lose_cred = get_json(c, f'receipts/{lose_key}')[1]
        assert win_cred['sha256'] == digest_of(win_block)
        assert lose_cred['sha256'] == digest_of(lose_block)
        assert lose_cred['state'] == 'contended'
        assert lose_cred['reason'] in ('write_position', 'draft_busy'), lose_cred
        assert lose_cred.get('holder', {}).get('request_id') == win_key, lose_cred
        summary['race'] = {
            'winner_request_id': win_key,
            'loser_request_id': lose_key,
            'loser_reason': lose_cred['reason'],
            'winner_digest': win_cred['sha256'],
            'loser_digest': lose_cred['sha256'],
            'neighbor_stream_alive_during_replay': neighbor_worker.is_alive(),
        }

        # ----------------- 胜出工人重放原请求：200 ms 内重发→查询→核对摘要
        t0 = perf_counter()
        replay_status, replay, _ = put_json(
            c, f'drafts/{slot_id}?offset=0', win_block,
            headers={'X-Cinder-Request-Id': win_key})
        replay_view = get_json(c, f'receipts/{win_key}')[1]
        replay_verify_ms = (perf_counter() - t0) * 1000.0
        assert replay_status == 200, replay
        assert replay['idempotent_replay'] is True, replay
        assert replay['request_id'] == win_key
        assert replay['receipt']['state'] == 'accepted'
        assert replay['written'] == SEG, replay  # 重放没有重复推进进度
        assert replay_view['state'] == 'accepted'
        assert replay_view['sha256'] == digest_of(win_block)
        assert replay_view['replay_count'] >= 1
        assert replay_verify_ms <= REPLAY_GATE_MS, replay_verify_ms
        summary['replay_verify_ms'] = round(replay_verify_ms, 3)
        summary['neighbor_overlap'] = neighbor_worker.is_alive()

        # ----------------- 落败工人盗用胜者标识提交不同内容 → 标识复用
        reuse_status, reuse, _ = put_json(
            c, f'drafts/{slot_id}?offset=0', lose_block,
            headers={'X-Cinder-Request-Id': win_key})
        assert reuse_status == 409, reuse
        assert reuse['error'] == 'request_reused', reuse
        assert reuse['receipt']['state'] == 'accepted'  # 原凭证随错误体返回
        win_after_reuse = get_json(c, f'receipts/{win_key}')[1]
        assert win_after_reuse['state'] == 'accepted'
        assert win_after_reuse['sha256'] == digest_of(win_block)  # 原结果未被覆盖
        assert any(row['outcome'] == 'reused'
                   and row['sha256'] == digest_of(lose_block)
                   and row['bound_sha256'] == digest_of(win_block)
                   for row in win_after_reuse['attempts']), win_after_reuse['attempts']

        # 账本集合视图把三类结果分开；过滤与别名入口同样可用。
        feed = c.get(f'receipts?slot={slot_id}')
        row_index = {(row['request_id'], row['outcome']): row for row in feed['attempts']}
        assert (win_key, 'accepted') in row_index
        assert (lose_key, 'contended') in row_index
        assert any(row['request_id'] == win_key and row['outcome'] == 'reused'
                  for row in feed['attempts'])
        reused_feed = c.get(f'receipts?slot={slot_id}&outcome=reused')
        assert reused_feed['attempts'] and all(r['outcome'] == 'reused'
                                               for r in reused_feed['attempts'])
        assert get_json(c, f'credentials/{win_key}')[0] == 200
        scoped_status, scoped, _ = get_json(c, f'drafts/{slot_id}/receipts/{win_key}')
        assert scoped_status == 200 and scoped['state'] == 'accepted'
        summary['classes_before_seal'] = {
            'accepted': win_key,
            'contended': lose_key,
            'reused_rows': sum(1 for r in feed['attempts'] if r['outcome'] == 'reused'),
        }

        # --------------------------------------------- 续完剩下两段（新身份）
        key_1 = 'r004-seg-1' + suffix
        key_2 = 'r004-seg-2' + suffix
        for offset, block, key in ((SEG, SEG1_BLOCK, key_1),
                                   (2 * SEG, SEG2_BLOCK, key_2)):
            accepted = c.call('PUT', f'drafts/{slot_id}?offset={offset}', block,
                              headers={'X-Cinder-Request-Id': key})
            assert accepted['written'] == offset + SEG
            assert accepted['receipt']['state'] == 'accepted'
            assert accepted['receipt']['sha256'] == digest_of(block)
        replay_seg1 = c.call('PUT', f'drafts/{slot_id}?offset={SEG}', SEG1_BLOCK,
                             headers={'X-Cinder-Request-Id': key_1})
        assert replay_seg1['idempotent_replay'] is True
        assert replay_seg1['written'] == DRAFT_SIZE  # 进度已向前，重放仍只认原段

        expected_main = win_block + SEG1_BLOCK + SEG2_BLOCK
        sealed = c.post(f'drafts/{slot_id}/seal')
        assert sealed['state'] == 'sealed'
        assert sealed['sha256'] == digest_of(expected_main)

        # ----------------- 刚封存：三类凭证依然可查且与封存摘要对齐
        for key, block, kind in ((win_key, win_block, 'accepted'),
                                 (key_1, SEG1_BLOCK, 'accepted'),
                                 (key_2, SEG2_BLOCK, 'accepted'),
                                 (lose_key, lose_block, 'contended')):
            status, view, _ = get_json(c, f'receipts/{key}')
            assert status == 200, (key, status, view)
            assert view['state'] == kind, (key, view['state'])
            assert view['sha256'] == digest_of(block)
            assert view['slot']['state'] == 'sealed'
            assert view['slot']['sha256'] == sealed['sha256']
        final_feed = c.get(f'receipts?slot={slot_id}')
        assert any(r['outcome'] == 'accepted' and r['request_id'] == win_key
                   for r in final_feed['attempts'])
        assert any(r['outcome'] == 'contended' and r['request_id'] == lose_key
                   for r in final_feed['attempts'])
        assert any(r['outcome'] == 'reused' for r in final_feed['attempts'])

        main_token = c.ticket(draft['name'])
        conn, reply = c.begin('GET', f'read/{main_token["ticket"]}')
        try:
            assert reply.status == 200
            assert reply.getheader('X-Cinder-Digest') == sealed['sha256']
            main_bytes = reply.read()
        finally:
            conn.close()
        assert main_bytes == expected_main
        assert digest_of(main_bytes) == sealed['sha256']
        # 刚封存后，胜出工人仍可用原标识重放，拿到同一份已落盘段而不报错。
        sealed_replay_status, sealed_replay, sealed_replay_headers = put_json(
            c, f'drafts/{slot_id}?offset=0', win_block,
            headers={'X-Cinder-Request-Id': win_key})
        assert sealed_replay_status == 200, sealed_replay
        assert sealed_replay['idempotent_replay'] is True
        assert sealed_replay['receipt']['state'] == 'accepted'
        assert sealed_replay['state'] == 'sealed'  # 响应来自已封存槽
        assert sealed_replay['written'] == DRAFT_SIZE
        assert sealed_replay_headers.get('X-Cinder-Receipt') == 'replayed'
        sealed_replay_view = get_json(c, f'receipts/{win_key}')[1]
        assert sealed_replay_view['state'] == 'accepted'
        assert sealed_replay_view['sha256'] == digest_of(win_block)
        assert sealed_replay_view['slot']['state'] == 'sealed'
        summary['main'] = {'bytes': len(main_bytes), 'digest': sealed['sha256'],
                           'matches_expected': True, 'replay_after_seal': True}

        # ----------------- 对照：半体断开不生成有效凭证，完整重发可继续
        cut_draft = c.draft('r004-cut', SEG)
        cut_id = cut_draft['id']
        cut_key = 'r004-cut-0' + suffix
        status_line = raw_truncated_put(c.port, cut_id, cut_key, SEG, CUT_BLOCK[:SEG // 2])
        incomplete_row = wait_for(lambda: (
            lambda page: next((r for r in page['attempts']
                               if r['request_id'] == cut_key and r['outcome'] == 'incomplete'),
                              None))(c.get(f'receipts?slot={cut_id}&outcome=incomplete')),
            timeout=3.0)
        assert incomplete_row is not None, status_line
        assert incomplete_row['declared'] == SEG and incomplete_row['received'] == SEG // 2
        cut_lookup_status, cut_lookup, _ = get_json(c, f'receipts/{cut_key}')
        assert cut_lookup_status == 404 and cut_lookup['error'] == 'receipt_missing', cut_lookup
        cut_status = c.get('status')
        cut_slot = next(s for s in cut_status['slots'] if s['id'] == cut_id)
        assert cut_slot['written'] == 0  # 半体没有推进任何可见进度

        cut_accepted = c.call('PUT', f'drafts/{cut_id}?offset=0', CUT_BLOCK,
                              headers={'X-Cinder-Request-Id': cut_key})
        assert cut_accepted['receipt']['state'] == 'accepted'
        assert cut_accepted['receipt']['sha256'] == digest_of(CUT_BLOCK)
        cut_cred = get_json(c, f'receipts/{cut_key}')[1]
        assert cut_cred['state'] == 'accepted'
        assert any(row['outcome'] == 'incomplete' for row in cut_cred['attempts'])
        cut_sealed = c.post(f'drafts/{cut_id}/seal')
        assert cut_sealed['sha256'] == digest_of(CUT_BLOCK)
        cut_bytes = c.pull(c.ticket('r004-cut'))
        assert cut_bytes == CUT_BLOCK
        summary['disconnect_contrast'] = {
            'raw_status_line': status_line,
            'declared': SEG, 'received': SEG // 2,
            'credential_after_truncation': '404 receipt_missing',
            'resend_same_identity': 'accepted',
            'digest': cut_sealed['sha256'],
        }
    finally:
        sampler.join(timeout=10)
        neighbor_worker.join(timeout=15)

    # ------------------------------------------------- 并发下载核对 + 时延闸门
    assert 'error' not in neighbor_box, neighbor_box.get('error')
    neighbor_bytes = neighbor_box.get('data', b'')
    assert neighbor_bytes == NEIGHBOR_BLOCK, len(neighbor_bytes)
    assert not proc_errors, proc_errors
    assert len(proc_latencies) >= 31, len(proc_latencies)
    p95_ms = percentile(proc_latencies, 0.95)
    max_ms = max(proc_latencies, default=0.0)
    assert p95_ms <= PROCESS_P95_GATE_MS, {'p95_ms': p95_ms, 'samples': len(proc_latencies)}

    pid_after = c.get('process')['pid']
    instance_after = c.get('status')['instance']
    assert pid_after == pid_before, (pid_before, pid_after)
    assert instance_after == instance_before

    summary.update({
        'process_samples': len(proc_latencies),
        'process_p95_ms': round(p95_ms, 3),
        'process_max_ms': round(max_ms, 3),
        'neighbor_bytes': len(neighbor_bytes),
        'neighbor_digest': digest_of(neighbor_bytes),
        'same_pid': pid_after == pid_before,
        'pid': pid_after,
        'same_instance': instance_after == instance_before,
        'elapsed_ms': round((perf_counter() - started) * 1000.0, 3),
        'passed': True,
    })
    return summary
