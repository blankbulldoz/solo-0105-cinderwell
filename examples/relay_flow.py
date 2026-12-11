"""两个工人接力消费进度的复演流程（被 relay_handoff.py 与 walkthrough.py 共用）。

场景常量严格对应任务约定：
- 封存槽 257024 字节（恰为 ``bytes(range(251)) * 1024``）；
- 第一位工人处理并确认 ``[0, 16 KiB)`` 与 ``[32 KiB, 48 KiB)`` 两段；
- 接班者以 ``resume == 16 KiB`` 为可靠起点，补齐 ``[16 KiB, 32 KiB)`` 后
  连续前缀才到达 ``48 KiB``，随后读取 ``[48 KiB, 257024)``；
- 交班前至少一次 socket 中断；碰撞工况再注入迟到的旧工人确认与缺口读中断；
- 交班期间撤名并用同名不同内容重开，接班者始终凭原票读原身份；
- 传输固定 4 KiB 分块、块间 8 ms。

本模块只依赖 examples/client.py 的 HTTP 客户端，因此同一个流程既可以打在
``relay_handoff.py`` 的同进程线程服务上，也可以打在 walkthrough 的子进程服务上。
"""

import hashlib
import math
from threading import Thread
from time import monotonic_ns

from client import wait_for

SIZE = 257024
KI = 1024
FIRST_SEGMENT = (0, 16 * KI)          # 前 16 KiB
SECOND_SEGMENT = (32 * KI, 48 * KI)   # 32 到 48 KiB
GAP_SEGMENT = (16 * KI, 32 * KI)      # 接班者补齐的缺口
TAIL_SEGMENT = (48 * KI, SIZE)        # 缺口确认后才允许前进到的尾段
CHUNK_BYTES = 4096
PAUSE_MS = 8
RESUME_LIMIT_MS = 200.0
PROCESS_P95_LIMIT_MS = 60.0

# 与既有 workflows.LONG 同构的确定性合成载荷，长度恰好 257024。
PAYLOAD = bytes(range(251)) * 1024
assert len(PAYLOAD) == SIZE
# 交班后同名槽换上的不同内容（倒序字节周期，同样长度但摘要不同）。
REPLACEMENT = (bytes(range(255, -1, -1)) * (SIZE // 256 + 1))[:SIZE]
assert len(REPLACEMENT) == SIZE and REPLACEMENT != PAYLOAD


def elapsed_ms(start_ns):
    return (monotonic_ns() - start_ns) / 1_000_000


def interrupt_stream(client, path, read_chunks=2, chunk=CHUNK_BYTES):
    """打开一个慢速读窗，读若干 4 KiB 块后直接关套接字，模拟读到一半断开。

    返回客户端实际读到的字节数。服务端下一次写会收到连接重置/断开并把该流记为
    ``peer_closed``；服务端计量的 sent 与工人确认位置由此分离。
    """
    connection, reply = client.begin('GET', path)
    assert reply.status == 200, (path, reply.status)
    got = 0
    try:
        for _ in range(read_chunks):
            piece = reply.read(chunk)
            if not piece:
                break
            got += len(piece)
    finally:
        # 不排空响应体直接关闭；接收缓冲里仍有未读字节时 Linux 会回 RST。
        connection.close()
    return got


def events_after(client, cursor):
    return client.get(f'events?after={cursor}')


def latest_read_left(client, slot_id, cursor):
    page = events_after(client, cursor)
    leaves = [e for e in page['events']
              if e.get('kind') == 'read_left' and e.get('id') == slot_id]
    entered = [e for e in page['events']
               if e.get('kind') == 'read_entered' and e.get('id') == slot_id]
    return (leaves[-1] if leaves else None), (entered[-1] if entered else None), page['latest']


def measure_process_p95(client, samples=121):
    """顺序采样 GET /cw/process，返回客户端观测到的延迟分位与服务进程 PID。"""
    times_ms = []
    pid = None
    for _ in range(samples):
        start = monotonic_ns()
        sample = client.get('process')
        times_ms.append(elapsed_ms(start))
        pid = sample['pid']
    ordered = sorted(times_ms)
    rank = max(1, math.ceil(0.95 * samples))
    p95 = ordered[rank - 1]
    return {'samples': samples, 'p95_ms': round(p95, 3),
            'max_ms': round(ordered[-1], 3),
            'mean_ms': round(sum(ordered) / samples, 3), 'pid': pid}


def _ack(client, ticket, start, end, worker, key=None):
    payload = {'start': start, 'end': end, 'worker': worker}
    if key is not None:
        payload['key'] = key
    return client.post(f'read/{ticket}/progress/ack', payload)


def run_relay(client, mode):
    """执行一种交班工况。mode='normal' 为正常交班，mode='chaos' 含迟到确认与断连碰撞。"""
    assert mode in ('normal', 'chaos')
    chaos = mode == 'chaos'
    name = f'relay-{mode}'
    resume_sequence = []
    report = {'mode': mode, 'size': SIZE, 'chunk_bytes': CHUNK_BYTES,
              'pause_ms': PAUSE_MS, 'resume_sequence': resume_sequence}

    def note_resume(snapshot):
        resume_sequence.append(snapshot['resume'])
        return snapshot

    # ---- 现场节奏：4 KiB 分块、每块等待 8 ms（新读流在入场时代次固定）---------
    # 回收节拍取上限；原槽始终持有有效原票，即使自动回收轮询也会跳过它。
    client.patch(chunk_bytes=CHUNK_BYTES, pause_ms=PAUSE_MS, reap_every_ms=10000)

    # ---- 257024 字节封存槽与原票 -------------------------------------------
    slot = client.sealed(name, PAYLOAD)
    original_id = slot['id']
    original_digest = slot['sha256']
    assert slot['size'] == SIZE
    assert original_digest == hashlib.sha256(PAYLOAD).hexdigest()
    ticket = client.ticket(name, ttl=60000)
    tok = ticket['ticket']
    assert ticket['id'] == original_id and ticket['size'] == SIZE

    # ---- 交班前至少一次读到一半断开（全槽慢读，只吃两块就断）----------------
    cursor = client.get('events')['latest']
    client_got = interrupt_stream(client, f'read/{tok}?start=0&end={SIZE}', read_chunks=2)
    wait_for(lambda: client.get('status')['active_reads'] == 0)
    incident, entered, _ = latest_read_left(client, original_id, cursor)
    assert incident is not None, '未观察到交班前中断的 read_left 事件'
    assert incident['result'] == 'peer_closed', incident
    assert incident['sent'] < SIZE and incident['sent'] >= CHUNK_BYTES, incident
    assert entered is not None and entered['size'] == SIZE
    report['pre_handoff_interrupt'] = {
        'event_seq': incident['seq'], 'client_read_bytes': client_got,
        'server_sent_bytes': incident['sent'], 'result': incident['result'],
        'accepted_window': incident['accepted'], 'event_ns': incident['ns'],
    }

    # ---- 第一位工人：请求两段、逐段处理并验收，然后确认 ----------------------
    seg_a = client.pull(ticket, f'?start={FIRST_SEGMENT[0]}&end={FIRST_SEGMENT[1]}')
    assert seg_a == PAYLOAD[FIRST_SEGMENT[0]:FIRST_SEGMENT[1]], '前 16 KiB 字节不符'
    seg_b = client.pull(ticket, f'?start={SECOND_SEGMENT[0]}&end={SECOND_SEGMENT[1]}')
    assert seg_b == PAYLOAD[SECOND_SEGMENT[0]:SECOND_SEGMENT[1]], '32-48 KiB 字节不符'

    ack_a = _ack(client, tok, *FIRST_SEGMENT, worker='w1', key='w1-seg-0-16k')
    progress = note_resume(ack_a['progress'])
    assert ack_a['replayed'] is False
    ack_b = _ack(client, tok, *SECOND_SEGMENT, worker='w1', key='w1-seg-32-48k')
    progress = note_resume(ack_b['progress'])
    assert ack_b['replayed'] is False
    assert progress['resume'] == FIRST_SEGMENT[1], progress
    assert [(i['start'], i['end']) for i in progress['confirmed']] == [
        (0, 16 * KI), (32 * KI, 48 * KI)], progress['confirmed']
    assert [(g['start'], g['end']) for g in progress['gaps']] == [
        (16 * KI, 32 * KI), (48 * KI, SIZE)], progress['gaps']
    assert progress['acked_bytes'] == 32 * KI
    prefix_after_w1 = progress['resume']
    report['worker1'] = {
        'segments': [list(FIRST_SEGMENT), list(SECOND_SEGMENT)],
        'bytes_verified': [len(seg_a), len(seg_b)],
        'prefix_resume': prefix_after_w1,
        'ack_seqs': [ack_a['ack']['seq'], ack_b['ack']['seq']],
    }

    # ---- 接班请求：计时查到可靠续读起点（阈值 200 ms）-----------------------
    handoff_event_cursor = client.get('events')['latest']
    report['pre_handoff_interrupt']['before_handoff'] = (
        report['pre_handoff_interrupt']['event_seq'] <= handoff_event_cursor)
    assert report['pre_handoff_interrupt']['before_handoff'], '中断未发生在交班之前'
    lookup_start = monotonic_ns()
    handoff_progress = client.get(f'read/{tok}/progress')
    resume_lookup_ms = elapsed_ms(lookup_start)
    note_resume(handoff_progress)
    assert handoff_progress['resume'] == 16 * KI, handoff_progress
    assert resume_lookup_ms <= RESUME_LIMIT_MS, {
        'resume_lookup_ms': resume_lookup_ms, 'limit': RESUME_LIMIT_MS}
    report['handoff'] = {'requested_by': 'w2', 'resume': handoff_progress['resume'],
                         'resume_lookup_ms': round(resume_lookup_ms, 3),
                         'within_200ms': resume_lookup_ms <= RESUME_LIMIT_MS}

    # ---- 交班期间撤名，并用同名槽换上不同内容 -------------------------------
    retired = client.retire(slot)
    assert retired['state'] == 'retired' and retired['id'] == original_id
    replacement = client.sealed(name, REPLACEMENT)
    new_id = replacement['id']
    new_digest = replacement['sha256']
    assert new_id != original_id and new_digest != original_digest
    new_ticket = client.ticket(name, ttl=60000)
    assert new_ticket['id'] == new_id

    # 接班者凭【原票】+ 原身份头读到原内容（含 16 KiB 边界附近）。
    probe_conn, probe_reply = client.begin(
        'GET', f'read/{tok}?start={16 * KI - 16}&end={16 * KI + 16}')
    try:
        assert probe_reply.status == 200
        assert probe_reply.getheader('X-Cinder-Slot') == original_id
        assert probe_reply.getheader('X-Cinder-Digest') == original_digest
        probe_bytes = probe_reply.read()
    finally:
        probe_conn.close()
    assert probe_bytes == PAYLOAD[16 * KI - 16:16 * KI + 16]
    # 同名新票读到的是替换后的不同内容。
    replaced_probe = client.pull(new_ticket, '?start=0&end=64')
    assert replaced_probe == REPLACEMENT[:64]
    status_slots = {item['id']: item for item in client.get('status')['slots']}
    assert original_id in status_slots and new_id in status_slots
    assert status_slots[original_id]['name'] == name
    report['name_swap'] = {
        'name': name, 'original_id': original_id, 'replacement_id': new_id,
        'original_digest': original_digest, 'replacement_digest': new_digest,
        'old_ticket_still_reads_original_identity': True,
        'same_name_new_ticket_reads_replacement': True,
    }

    collision = {'late_replays': 0, 'late_new_merges': 0,
                 'gap_interrupt_client_bytes': 0, 'gap_interrupt_server_sent': None}
    if chaos:
        # ---- 碰撞：迟到的旧工人确认与接班缺口读的 socket 中断同时发生 --------
        replay_result = {}

        def late_old_ack():
            # 旧工人重试早先两段确认（响应曾丢失），带相同幂等键。
            r1 = _ack(client, tok, *FIRST_SEGMENT, worker='w1-late', key='w1-seg-0-16k')
            r2 = _ack(client, tok, *SECOND_SEGMENT, worker='w1-late', key='w1-seg-32-48k')
            replay_result['r1'] = r1
            replay_result['r2'] = r2

        late_thread = Thread(target=late_old_ack, name='cw-late-old-ack')
        late_thread.start()
        chaos_cursor = client.get('events')['latest']
        # 接班者刚开始补缺口，只处理了一个 4 KiB 块就被 socket 中断。
        gap_got = interrupt_stream(client, f'read/{tok}?start={GAP_SEGMENT[0]}&end={GAP_SEGMENT[1]}',
                                  read_chunks=1)
        late_thread.join(timeout=5)
        assert not late_thread.is_alive(), '迟到确认线程未结束'
        wait_for(lambda: client.get('status')['active_reads'] == 0)

        assert replay_result['r1']['replayed'] is True
        assert replay_result['r2']['replayed'] is True
        collision['late_replays'] = 2
        collision['gap_interrupt_client_bytes'] = gap_got

        gap_page = events_after(client, chaos_cursor)
        gap_leaves = [e for e in gap_page['events']
                      if e.get('kind') == 'read_left' and e.get('id') == original_id
                      and e.get('result') == 'peer_closed']
        assert gap_leaves, '未观察到缺口读的 socket 中断'
        gap_incident = gap_leaves[-1]
        collision['gap_interrupt_server_sent'] = gap_incident['sent']
        assert gap_incident['sent'] < (GAP_SEGMENT[1] - GAP_SEGMENT[0])

        # 一条迟到的、落在已确认前缀内部的新确认（旧工人中断流里自以为处理过的子段）。
        late_sub = _ack(client, tok, 0, 12 * KI, worker='w1-late', key='w1-late-0-12k')
        assert late_sub['replayed'] is False
        collision['late_new_merges'] = 1

        # 关键不变量：中断只计量发送，不构成确认；缺口未证实，续读起点不得越过 16 KiB。
        collided = client.get(f'read/{tok}/progress')
        note_resume(collided)
        assert collided['resume'] == 16 * KI, collided
        assert any(g['start'] == GAP_SEGMENT[0] and g['end'] == GAP_SEGMENT[1]
                   for g in collided['gaps']), collided['gaps']
        assert collided['acked_bytes'] == 32 * KI, collided
        report['collision'] = collision

    # ---- 接班者正式补齐 16-32 KiB（完整 4 块节奏），核对后确认 --------------
    gap_bytes = client.pull(ticket, f'?start={GAP_SEGMENT[0]}&end={GAP_SEGMENT[1]}')
    assert gap_bytes == PAYLOAD[GAP_SEGMENT[0]:GAP_SEGMENT[1]], '16-32 KiB 缺口字节不符'
    ack_gap = _ack(client, tok, *GAP_SEGMENT, worker='w2', key='w2-gap-16-32k')
    progress = note_resume(ack_gap['progress'])
    assert ack_gap['replayed'] is False
    # 旧工人已确认 [32,48)，缺口一旦确认，连续前缀立刻到达 48 KiB。
    assert progress['resume'] == SECOND_SEGMENT[1] == 48 * KI, progress
    assert [(i['start'], i['end']) for i in progress['confirmed']] == [(0, 48 * KI)], progress
    assert [(g['start'], g['end']) for g in progress['gaps']] == [(48 * KI, SIZE)], progress['gaps']

    # ---- 此时才允许前进到 48 KiB，读完尾段并确认 ----------------------------
    tail_bytes = client.pull(ticket, f'?start={TAIL_SEGMENT[0]}&end={TAIL_SEGMENT[1]}')
    assert tail_bytes == PAYLOAD[TAIL_SEGMENT[0]:TAIL_SEGMENT[1]], '48 KiB 之后字节不符'
    ack_tail = _ack(client, tok, *TAIL_SEGMENT, worker='w2', key='w2-tail-48-end')
    progress = note_resume(ack_tail['progress'])
    assert ack_tail['replayed'] is False
    assert progress['resume'] == SIZE and progress['complete'] is True, progress
    assert [(i['start'], i['end']) for i in progress['confirmed']] == [(0, SIZE)], progress
    assert progress['gaps'] == [] and progress['acked_bytes'] == SIZE

    # ---- 原票整槽复读：交班换名后接班链路读到的仍是原身份全部字节 -----------
    full_bytes = client.pull(ticket)
    assert len(full_bytes) == SIZE
    assert full_bytes == PAYLOAD, '原票整槽字节与封存载荷不一致'
    assert hashlib.sha256(full_bytes).hexdigest() == original_digest

    # ---- 字节与分段确认对账：四个接力段恰好铺满 257024 ----------------------
    rebuilt = bytearray(SIZE)
    for (start, end), data in ((FIRST_SEGMENT, seg_a), (SECOND_SEGMENT, seg_b),
                               (GAP_SEGMENT, gap_bytes), (TAIL_SEGMENT, tail_bytes)):
        assert len(data) == end - start
        rebuilt[start:end] = data
    assert bytes(rebuilt) == PAYLOAD
    final_board = client.get(f'read/{tok}/progress')
    all_boards = client.get('progress')['boards']
    listed = next((b for b in all_boards if b['ticket'] == tok), None)
    assert listed is not None and listed['resume'] == SIZE
    assert resume_sequence == sorted(resume_sequence), '连续前缀出现回退'
    report['successor'] = {
        'gap_segment': list(GAP_SEGMENT), 'gap_bytes': len(gap_bytes),
        'resume_after_gap': 48 * KI,
        'tail_segment': list(TAIL_SEGMENT), 'tail_bytes': len(tail_bytes),
        'final_resume': progress['resume'],
        'final_full_read_bytes': len(full_bytes),
    }
    report['reconciliation'] = {
        'all_bytes_match': True,
        'payload_sha256': original_digest,
        'confirmed_union': [{'start': 0, 'end': SIZE}],
        'relay_segments': [
            {'worker': 'w1', 'start': FIRST_SEGMENT[0], 'end': FIRST_SEGMENT[1]},
            {'worker': 'w1', 'start': SECOND_SEGMENT[0], 'end': SECOND_SEGMENT[1]},
            {'worker': 'w2', 'start': GAP_SEGMENT[0], 'end': GAP_SEGMENT[1]},
            {'worker': 'w2', 'start': TAIL_SEGMENT[0], 'end': TAIL_SEGMENT[1]},
        ],
        'resume_monotonic': resume_sequence,
        'board_listed': True,
    }
    return report
