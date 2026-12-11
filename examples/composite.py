"""组合交付凭证（composite ticket）端到端复演。

一条命令复演任务描述的完整交付与对照：

* 257024 字节源段 ``bytes(range(251))*1024`` 与 4096 字节槽
  ``bytes(range(256))*16`` 的逆序；分别取半开区间 [1229,66599)、
  [1,4096)，再把第一段（首个选中片段）的末 17 字节作为第三个有序片段
  重复装订；
* 凭证签成后：撤旧名、同名换成不同字节、关闭签发用的源票，再由另一
  连接凭组合凭证读全量（SHA-256 摘要）与两处跨接缝窗口；
* 现行字节限额恰好设为两源声明长度之和 257024 + 4096 = 261120，
  组合交付仍成立，且组合签发不额外占额；
* 对照：一张源票在签发前已失效（关闭 / 过期）时，请求被拒、状态中
  没有半份凭证、暂存目录不留失败请求产生的新文件；
* 正常凭证关闭时，已经开始的慢读收尾并交付准确字节，下一次读被拒；
  回收旧槽后可在同一限额下再开等量（257024 + 4096）槽；
* 4 KiB 分块、每块等待 8 ms，同进程陪跑线程持续采样 /cw/process：
  组合全读发起至收齐 <= 500 ms，进程采样请求 p95 <= 60 ms。

用法（在仓库根目录）：

    python3 examples/composite.py
"""
import hashlib
import http.client
import json
import math
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from client import Client, Running, wait_for

# ---- 题面固定夹具 ---------------------------------------------------------
BIG = bytes(range(251)) * 1024          # 251 * 1024 = 257024 字节
SMALL = bytes(range(256)) * 16           # 256 * 16   = 4096 字节
SLOT_4K = SMALL[::-1]                    # 与 workflows.window 同一 4096 槽夹具

BIG_START, BIG_END = 1229, 66599         # 第一段区间（零起点、右端不含）
SMALL_START, SMALL_END = 1, 4096         # 4096 槽上的区间
TAIL_LEN = 17

PIECE_A = BIG[BIG_START:BIG_END]                         # 65370
PIECE_B = SLOT_4K[SMALL_START:SMALL_END]                # 4095
PIECE_C = BIG[BIG_END - TAIL_LEN:BIG_END]              # 第一段末 17 字节
assert len(BIG) == 257024 and len(SLOT_4K) == 4096
assert len(PIECE_A) == 65370 and len(PIECE_B) == 4095 and len(PIECE_C) == 17
assert PIECE_C == PIECE_A[-TAIL_LEN:]

FULL = PIECE_A + PIECE_B + PIECE_C                      # 69482
FULL_DIGEST = hashlib.sha256(FULL).hexdigest()
SEAM_1 = len(PIECE_A)                  # 65370：A | B
SEAM_2 = SEAM_1 + len(PIECE_B)         # 69465：B | C(重复的 A 末 17 字节)

# 跨接缝窗口一：A 末 17 字节（恰为重复片段 C）+ B 头 32 字节，跨过 A|B。
CROSS_1 = (SEAM_1 - TAIL_LEN, SEAM_1 + 32)              # 65353:65402
CROSS_1_BYTES = PIECE_A[-TAIL_LEN:] + PIECE_B[:32]
# 跨接缝窗口二：B 末 16 字节 + 重复尾段 C 全 17 字节，跨过 B|C。
CROSS_2 = (SEAM_2 - 16, len(FULL))                      # 69449:69482
CROSS_2_BYTES = PIECE_B[-16:] + PIECE_C

DECLARED_SUM = len(BIG) + len(SLOT_4K)                 # 261120
FULL_BUDGET_MS = 500.0
SAMPLE_P95_BUDGET_MS = 60.0


def log(message):
    print(f'[composite] {message}', flush=True, file=sys.stderr)


def manifest(token_a, token_b, ttl_ms=60000):
    """题面三段提交顺序：A 区间、B 区间、A 末 17 字节重复。"""
    return {
        'ttl_ms': ttl_ms,
        'parts': [
            {'ticket': token_a, 'start': BIG_START, 'end': BIG_END},
            {'ticket': token_b, 'start': SMALL_START, 'end': SMALL_END},
            {'ticket': token_a, 'start': BIG_END - TAIL_LEN, 'end': BIG_END},
        ],
    }


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def snapshot_files(root):
    root = Path(root)
    return sorted(str(path.relative_to(root))
                  for path in root.rglob('*') if path.is_file())


def percentile(values, percent):
    if not values:
        return None
    ordered = sorted(values)
    index = math.ceil(percent / 100 * len(ordered)) - 1
    return ordered[max(0, min(index, len(ordered) - 1))]


class ProcessSampler(threading.Thread):
    """同进程陪跑：持续请求 /cw/process 并记录客户端观测延迟。"""

    def __init__(self, port):
        super().__init__(name='cw-companion-sampler', daemon=True)
        self.client = Client(port)
        self.stop_event = threading.Event()
        self.latencies_ms = []
        self.errors = 0

    def run(self):
        while not self.stop_event.is_set():
            started = time.perf_counter()
            try:
                self.client.get('process')
            except Exception:
                self.errors += 1
            self.latencies_ms.append((time.perf_counter() - started) * 1000.0)

    def stop(self):
        self.stop_event.set()
        self.join(timeout=5)


def timed_full_read(port, token):
    """带同进程陪跑采样的组合全读计时。"""
    sampler = ProcessSampler(port)
    sampler.start()
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
    try:
        started = time.perf_counter()
        connection.request('GET', f'/cw/composites/{token}/read')
        reply = connection.getresponse()
        assert reply.status == 200, f'组合全读状态异常: {reply.status}'
        headers = {name.lower(): value for name, value in reply.getheaders()}
        body = reply.read()
        finished = time.perf_counter()
    finally:
        connection.close()
        sampler.stop()
    elapsed_ms = (finished - started) * 1000.0
    latencies = sampler.latencies_ms
    p95 = percentile(latencies, 95)
    return {
        'bytes': len(body),
        'digest': sha256_hex(body),
        'header_digest': headers.get('x-cinder-digest'),
        'header_size': int(headers['x-cinder-size']),
        'header_seams': headers.get('x-cinder-seams'),
        'full_read_ms': round(elapsed_ms, 3),
        'samples': len(latencies),
        'sampler_errors': sampler.errors,
        'process_p50_ms': round(percentile(latencies, 50), 3),
        'process_p95_ms': round(p95, 3),
        'process_max_ms': round(max(latencies), 3),
        'body_ok': body == FULL,
    }


@contextmanager
def fresh_server():
    run = Running()
    client = run.__enter__()
    try:
        yield client, run.temp.name
    finally:
        run.__exit__(None, None, None)


# ---- 场景一：签票 → 撤名/换字节/关源票 → 另一连接验收 --------------------
def scene_main(c):
    log('场景 1/4：主交付链路（撤旧名、同名换字节、关源票后跨连接读取）')
    c.patch(chunk_bytes=4096, pause_ms=8, reap_every_ms=10000)

    big_slot = c.sealed('merge-big', BIG)
    small_slot = c.sealed('merge-slot', SLOT_4K)
    token_a = c.ticket('merge-big', 60000)
    token_b = c.ticket('merge-slot', 60000)

    comp = c.post('composites', manifest(token_a['ticket'], token_b['ticket']), status=201)
    token = comp['composite']
    assert comp['ticket'] == token
    assert comp['size'] == len(FULL), comp['size']
    assert comp['sha256'] == FULL_DIGEST
    assert comp['seams'] == [SEAM_1, SEAM_2], comp['seams']
    assert [part['size'] for part in comp['parts']] == [len(PIECE_A), len(PIECE_B), len(PIECE_C)]
    assert [part['offset'] for part in comp['parts']] == [0, SEAM_1, SEAM_2]
    assert comp['parts'][2]['slot'] == token_a['id']          # 重复段仍属第一源槽身份
    assert comp['parts'][1]['slot'] == token_b['id']

    # 签成后的三组扰动。
    c.retire(big_slot)
    c.retire(small_slot)
    big_replaced = c.sealed('merge-big', BIG[::-1])
    small_replaced = c.sealed('merge-slot', SMALL)
    assert big_replaced['id'] != big_slot['id']
    assert small_replaced['id'] != small_slot['id']
    assert c.close(token_a) == {'closed': True}
    assert c.close(token_b) == {'closed': True}

    # 组合凭证仍钉住旧身份：立即回收一轮不应删掉任何旧槽。
    sweep = c.post('reap')
    assert sweep['removed'] == [], sweep

    # 另一个客户端、另一条连接做验收读取。
    other = Client(c.port)

    connection, reply = other.begin('GET', f'composites/{token}/read')
    try:
        assert reply.status == 200, reply.status
        headers = {name.lower(): value for name, value in reply.getheaders()}
        assert headers['x-cinder-digest'] == FULL_DIGEST
        assert int(headers['x-cinder-size']) == len(FULL)
        assert headers['x-cinder-window'] == f'0:{len(FULL)}'
        assert headers['x-cinder-seams'] == f'{SEAM_1},{SEAM_2}'
        full_body = reply.read()
    finally:
        connection.close()
    assert full_body == FULL, '组合全读字节与提交顺序期望不一致'
    assert sha256_hex(full_body) == FULL_DIGEST

    cross_1 = other.get(f'composites/{token}/read?start={CROSS_1[0]}&end={CROSS_1[1]}')
    assert cross_1 == CROSS_1_BYTES, '跨接缝窗口一（A|B）字节不符'
    cross_2 = other.get(f'composites/{token}/read?start={CROSS_2[0]}&end={CROSS_2[1]}')
    assert cross_2 == CROSS_2_BYTES, '跨接缝窗口二（B|重复尾段）字节不符'

    # 兼容既有读票入口：同一组合 token 走 /cw/read/{ticket} 也能读跨接缝窗口。
    legacy_cross = other.get(f'read/{token}?start={CROSS_1[0]}&end={CROSS_1[1]}')
    assert legacy_cross == CROSS_1_BYTES

    # 同名新槽读到的是替换后的不同字节，与旧组合凭证互不串身份。
    assert c.pull(c.ticket('merge-big')) == BIG[::-1]
    assert c.pull(c.ticket('merge-slot')) == SMALL

    # 计时 + 同进程陪跑采样的组合全读（题面性能门槛）。
    perf = timed_full_read(c.port, token)
    assert perf['body_ok'], '计时全读内容不准确'
    assert perf['digest'] == FULL_DIGEST
    assert perf['full_read_ms'] <= FULL_BUDGET_MS, perf
    assert perf['process_p95_ms'] <= SAMPLE_P95_BUDGET_MS, perf
    assert perf['sampler_errors'] == 0

    history = [event for event in c.get('events')['events']
               if event['kind'] == 'composite_read_left' and event['id'] == token]
    assert history and history[-1]['result'] == 'complete'
    assert history[-1]['sent'] == len(FULL)

    return {
        'fixtures': {'big_bytes': len(BIG), 'slot_bytes': len(SLOT_4K),
                     'ranges': [[BIG_START, BIG_END], [SMALL_START, SMALL_END],
                                [BIG_END - TAIL_LEN, BIG_END]],
                     'composite_bytes': len(FULL), 'digest': FULL_DIGEST,
                     'seams': [SEAM_1, SEAM_2]},
        'mutations': {'retired_old_names': True, 'same_name_new_bytes': True,
                      'source_tickets_closed': True, 'reap_blocked_by_composite': True},
        'cross_seam_windows': {
            'A_B': {'range': list(CROSS_1), 'bytes': len(CROSS_1_BYTES), 'ok': True},
            'B_repeat_tail': {'range': list(CROSS_2), 'bytes': len(CROSS_2_BYTES), 'ok': True},
            'legacy_read_route_dispatch': True},
        'performance': perf,
        'thresholds_ms': {'full_read_max': FULL_BUDGET_MS, 'process_p95_max': SAMPLE_P95_BUDGET_MS},
    }


# ---- 场景二：限额 = 两源声明长度之和 --------------------------------------
def scene_quota(c):
    log('场景 2/4：限额设为两源声明长度之和 261120，组合交付成立')
    c.patch(limit_bytes=DECLARED_SUM, chunk_bytes=4096, pause_ms=8, reap_every_ms=10000)

    c.sealed('quota-big', BIG)
    c.sealed('quota-slot', SLOT_4K)
    charged = c.get('status')['charged_bytes']
    assert charged == DECLARED_SUM, charged

    token_a = c.ticket('quota-big', 60000)
    token_b = c.ticket('quota-slot', 60000)
    comp = c.post('composites', manifest(token_a['ticket'], token_b['ticket']), status=201)
    assert c.get('status')['charged_bytes'] == DECLARED_SUM, '组合签发不得额外占额'

    body = c.pull(comp)  # 经既有 /cw/read/{ticket} 入口派发组合凭证
    assert body == FULL
    assert sha256_hex(body) == FULL_DIGEST

    extra = c.draft('quota-extra', 1, status=429)
    assert extra['error'] == 'space_limit', extra
    return {'limit_bytes': DECLARED_SUM, 'charged_after_sources': charged,
            'charged_after_composite': c.get('status')['charged_bytes'],
            'composite_bytes': comp['size'], 'composite_digest': comp['sha256'],
            'oversize_admission_rejected': extra['error']}


# ---- 场景三：源票签发前已失效的对照（原子失败、无残留） --------------------
def scene_invalid(c, root):
    log('场景 3/4：源票在签发前失效的对照（关闭 + 过期）')
    c.patch(reap_every_ms=10000)
    c.sealed('bad-big', BIG)
    c.sealed('bad-slot', SLOT_4K)
    token_a = c.ticket('bad-big', 60000)
    token_b = c.ticket('bad-slot', 60000)
    token_b_fresh = c.ticket('bad-slot', 60000)

    files_before = snapshot_files(root)

    # 3a：第二张源票已被关闭。
    assert c.close(token_b) == {'closed': True}
    refused_closed = c.post('composites', manifest(token_a['ticket'], token_b['ticket']), status=404)
    assert refused_closed['error'] == 'ticket_missing', refused_closed

    files_after_closed = snapshot_files(root)
    assert files_after_closed == files_before, (files_before, files_after_closed)
    assert c.get('status')['composites'] == []

    # 3b：第一张源票短 TTL 已过期（惰性判定 + 单调时限）。
    token_expired = c.ticket('bad-big', 100)
    time.sleep(0.18)  # 超过 100 ms 票期；require 按单调时限惰性拒绝
    refused_expired = c.post(
        'composites', manifest(token_expired['ticket'], token_b_fresh['ticket']), status=404)
    assert refused_expired['error'] == 'ticket_missing', refused_expired

    files_after_expired = snapshot_files(root)
    assert files_after_expired == files_before, (files_before, files_after_expired)
    assert c.get('status')['composites'] == []

    # 不存在的组合 token 经两个读入口都被拒绝，没有半份可读凭证。
    missing = '0' * 32
    assert c.get(f'composites/{missing}', status=404)['error'] == 'composite_missing'
    assert c.get(f'composites/{missing}/read', status=404)['error'] == 'composite_missing'
    assert c.get(f'read/{missing}', status=404)['error'] == 'ticket_missing'

    return {'closed_source_refusal': refused_closed['error'],
            'expired_source_refusal': refused_expired['error'],
            'composites_remaining': 0,
            'spool_files_unchanged': True,
            'files': files_before}


# ---- 场景四：凭证关闭与在途收尾、回收后再开等量槽 -------------------------
def scene_drain(c, root):
    log('场景 4/4：关闭凭证让在途读收尾，下一读拒绝，回收后再开等量槽')
    c.patch(limit_bytes=DECLARED_SUM, chunk_bytes=4096, pause_ms=8, reap_every_ms=10000)

    big_slot = c.sealed('drain-big', BIG)
    small_slot = c.sealed('drain-slot', SLOT_4K)
    token_a = c.ticket('drain-big', 60000)
    token_b = c.ticket('drain-slot', 60000)
    comp = c.post('composites', manifest(token_a['ticket'], token_b['ticket']), status=201)
    token = comp['composite']

    c.retire(big_slot)
    c.retire(small_slot)
    c.close(token_a)
    c.close(token_b)

    connection, reply = c.begin('GET', f'composites/{token}/read')
    try:
        assert reply.status == 200, reply.status
        assert int(reply.getheader('Content-Length')) == len(FULL)
        first_chunk = reply.read(4096)
        assert len(first_chunk) == 4096
        # 慢读仍在分块等待时关闭组合凭证。
        assert c.post(f'composites/{token}/close') == {'closed': True}
        assert c.post(f'composites/{token}/close') == {'closed': False}
        remainder = reply.read()
    finally:
        connection.close()

    drained = first_chunk + remainder
    assert drained == FULL, '关闭后的在途读未交付完整准确字节'
    assert sha256_hex(drained) == FULL_DIGEST

    # 下一次读（两个入口）必须被拒绝。
    next_read = c.get(f'composites/{token}/read', status=404)
    assert next_read['error'] == 'composite_missing', next_read
    legacy_next = c.get(f'read/{token}', status=404)
    assert legacy_next['error'] == 'composite_missing', legacy_next

    wait_for(lambda: c.get('status')['active_reads'] == 0)
    left = [event for event in c.get('events')['events']
            if event['kind'] == 'composite_read_left' and event['id'] == token][-1]
    assert left['result'] == 'complete' and left['sent'] == len(FULL)

    # 凭证关闭、在途离场后，一轮回收删除两个旧槽并归还全部声明量。
    sweep = c.post('reap')
    assert sorted(sweep['removed']) == sorted([big_slot['id'], small_slot['id']]), sweep
    status = c.get('status')
    assert status['charged_bytes'] == 0, status['charged_bytes']
    assert status['composites'] == []
    assert snapshot_files(root) == [], snapshot_files(root)

    # 同一限额下再开等量（257024 + 4096）槽并可按区间读取。
    reopened_big = c.sealed('drain-big', BIG)
    reopened_small = c.sealed('drain-slot', SLOT_4K)
    status = c.get('status')
    assert reopened_big['size'] == 257024 and reopened_small['size'] == 4096
    assert status['charged_bytes'] == DECLARED_SUM, status['charged_bytes']
    assert c.pull(c.ticket('drain-big'), '?start=1229&end=66599') == PIECE_A
    assert c.pull(c.ticket('drain-slot'), '?start=1&end=4096') == PIECE_B

    return {'drained_bytes': len(drained), 'drained_digest': FULL_DIGEST,
            'close_during_stream': True, 'next_read_refused': 'composite_missing',
            'reaped': sorted(sweep['removed']), 'charged_after_reap': 0,
            'reopened': [reopened_big['size'], reopened_small['size']],
            'charged_after_reopen': status['charged_bytes']}


def main():
    report = {'task': 'r003-composite-delivery', 'ok': True, 'scenes': {}}
    with fresh_server() as (client, root):
        report['scenes']['main'] = scene_main(client)
    with fresh_server() as (client, _root):
        report['scenes']['quota'] = scene_quota(client)
    with fresh_server() as (client, root):
        report['scenes']['invalid_source'] = scene_invalid(client, root)
    with fresh_server() as (client, root):
        report['scenes']['close_drain_reopen'] = scene_drain(client, root)

    perf = report['scenes']['main']['performance']
    assert perf['full_read_ms'] <= FULL_BUDGET_MS
    assert perf['process_p95_ms'] <= SAMPLE_P95_BUDGET_MS
    print(json.dumps(report, ensure_ascii=False, indent=2))
    log(f'全部验收点通过：全读 {perf["full_read_ms"]} ms（<= {FULL_BUDGET_MS}），'
        f'进程采样 p95 {perf["process_p95_ms"]} ms（<= {SAMPLE_P95_BUDGET_MS}，'
        f'{perf["samples"]} 个样本）。')


if __name__ == '__main__':
    main()
