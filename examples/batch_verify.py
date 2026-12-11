"""整批撤名的原子性、并发重叠与耗时验证。

同一 Linux 实例下复演：
  1. 八个 4 KiB 槽的有效整批撤名；
  2. 七个在册身份加一个过期身份的对照批，过期项的同名新槽与旧票读到不同内容；
  3. 两批有交集的并发请求与同时状态快照，确认重叠一方失败时无误撤、无部分撤名；
  4. 撤名过程旧票仍可取原内容，释放后才允许实际回收；
  5. 短读与进程采样并发时记录耗时：八槽撤名 <= 150 ms，进程采样 p95 <= 60 ms。
"""
import argparse
import json
import platform
import sys
from threading import Barrier, BrokenBarrierError, Thread
from time import monotonic_ns

from client import Running

PAYLOAD = b'k' * 4096
OLD_BYTES = b'o' * 4096
NEW_BYTES = b'n' * 4096
RETIRE_LIMIT_MS = 150
SAMPLE_P95_MS = 60
TIMING_ROUNDS = 24


def ms(start_ns):
    return round((monotonic_ns() - start_ns) / 1_000_000, 3)


def percentile(values, pct):
    ordered = sorted(values)
    rank = (len(ordered) - 1) * pct
    lower = int(rank)
    if lower + 1 >= len(ordered):
        return ordered[-1]
    return ordered[lower] + (ordered[lower + 1] - ordered[lower]) * (rank - lower)


def sealed_set(c, prefix, count, payload=PAYLOAD):
    return [c.sealed(f'{prefix}-{i}', payload) for i in range(count)]


def batch_items(slots):
    return [{'name': slot['name'], 'id': slot['id']} for slot in slots]


def visible(c):
    return {slot['name']: slot for slot in c.get('status')['slots']
            if slot['state'] == 'sealed'}


def snapshot_never_partial(snapshots, batch_names):
    """状态快照里每个整批槽要么全部在册，要么全部不在，不允许部分撤名。"""
    names = set(batch_names)
    for snap in snapshots:
        shown = {slot['name'] for slot in snap['slots']}
        overlap = names & shown
        assert overlap in (set(), names), f'快照观察到部分撤名: {sorted(overlap)}'


def case_valid_batch(c):
    slots = sealed_set(c, 'valid', 8)
    names = [slot['name'] for slot in slots]
    tickets = [c.ticket(slot['name']) for slot in slots]
    timings, snapshots = [], []
    start = monotonic_ns()
    result = c.retire_many(batch_items(slots))
    timings.append(ms(start))
    assert result['count'] == 8
    assert not visible(c)
    for slot, token in zip(slots, tickets):
        assert c.ticket(slot['name'], status=404)['error'] == 'slot_missing'
        assert c.pull(token) == PAYLOAD
    snapshots.append(c.get('status'))
    blocked = c.post('reap')
    assert not blocked['removed'], '旧票仍有效时不应实际回收文件。'
    assert c.get('status')['retired_count'] == 8
    for token in tickets:
        c.close(token)
    removed = c.post('reap')['removed']
    assert sorted(removed) == sorted(slot['id'] for slot in slots)
    state = c.get('status')
    assert state['retired_count'] == 0 and state['charged_bytes'] == 0
    snapshot_never_partial(snapshots, names)
    return {'batch_ms': timings, 'reaped_after_close_only': True,
            'round_ms': ms(start)}


def case_stale_identity(c):
    members = sealed_set(c, 'member', 7, OLD_BYTES)
    shared_old = c.sealed('shared', OLD_BYTES)
    old_ticket = c.ticket('shared')
    c.retire(shared_old)
    replacement = c.sealed('shared', NEW_BYTES)
    new_ticket = c.ticket(replacement['name'])
    batch = [{'name': 'shared', 'id': shared_old['id']}] + batch_items(members)
    start = monotonic_ns()
    refusal = c.retire_many(batch, 409)
    timing = ms(start)
    assert refusal['error'] == 'slot_changed'
    expected = {slot['name'] for slot in members} | {'shared'}
    assert set(visible(c)) == expected, '失败批不得撤下其余七个在册名字。'
    assert c.pull(old_ticket) == OLD_BYTES
    assert c.pull(new_ticket) == NEW_BYTES
    assert c.pull(c.ticket('shared')) == NEW_BYTES
    snapshots = [c.get('status')]
    snapshot_never_partial(snapshots, expected)
    return {'refusal': refusal['error'], 'batch_ms': [timing],
            'old_new_content_differ': c.pull(old_ticket) != c.pull(new_ticket),
            'seven_members_intact': all(name in visible(c) for name in expected)}


def timed_request(c, method, path, payload, barrier, records, allowed):
    try:
        barrier.wait()
    except BrokenBarrierError:
        return
    start = monotonic_ns()
    try:
        connection, reply = c.begin(method, path, payload)
        try:
            body = reply.read()
            status = reply.status
        finally:
            connection.close()
    finally:
        records['ms'].append(ms(start))
    records['status'].append(status)
    assert status in allowed, (method, path, status, body)


def case_overlapping_batches(c):
    c.patch(reap_every_ms=10000)
    rounds, all_snapshots = 12, []
    summary, timings = [], []
    for round_index in range(rounds):
        left = sealed_set(c, f'left-{round_index}', 8)
        right = sealed_set(c, f'right-{round_index}', 7)
        shared = c.sealed(f'overlap-{round_index}', PAYLOAD)
        left_batch, right_batch = batch_items(left + [shared]), batch_items([shared] + right)
        left_names = {slot['name'] for slot in left + [shared]}
        right_names = {slot['name'] for slot in right + [shared]}
        old_ticket = c.ticket(shared['name'])
        barrier = Barrier(3)
        outcomes = {'left': {'ms': [], 'status': []}, 'right': {'ms': [], 'status': []}}
        snapshots, stop = [], False

        def observe():
            barrier.wait()
            while not stop:
                snapshots.append(c.get('status'))

        watcher = Thread(target=observe, name='cw-snapshot-watch')
        watcher.start()
        threads = [
            Thread(target=timed_request, name='cw-batch-left',
                   args=(c, 'POST', 'retirements', {'items': left_batch}, barrier,
                         outcomes['left'], (200, 404, 409))),
            Thread(target=timed_request, name='cw-batch-right',
                   args=(c, 'POST', 'retirements', {'items': right_batch}, barrier,
                         outcomes['right'], (200, 404, 409))),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        stop = True
        watcher.join()
        combined = outcomes['left']['status'] + outcomes['right']['status']
        assert combined.count(200) == 1
        assert all(status in (404, 409) for status in combined if status != 200)
        shown = set(visible(c))
        if outcomes['left']['status'] == [200]:
            assert not (left_names & shown), '成功批的名字应全部不可见。'
            assert right_names - {shared['name']} <= shown, '失败批其余名字必须保留。'
        else:
            assert not (right_names & shown)
            assert left_names - {shared['name']} <= shown
        snapshot_never_partial(snapshots, left_names)
        snapshot_never_partial(snapshots, right_names)
        assert c.pull(old_ticket) == PAYLOAD, '撤名后旧票仍按旧身份交付原内容。'
        all_snapshots.extend(snapshots)
        timings.extend(outcomes['left']['ms'] + outcomes['right']['ms'])
        summary.append({'left': outcomes['left']['status'][0],
                        'right': outcomes['right']['status'][0],
                        'snapshots': len(snapshots)})
        c.close(old_ticket)
    flat = [item for pair in ((row['left'], row['right']) for row in summary) for item in pair]
    assert 200 in flat and any(code in (404, 409) for code in flat)
    return {'rounds': rounds, 'outcomes': summary, 'snapshots': len(all_snapshots),
            'no_partial_retire': True, 'overlap_kept_other_names': True,
            'batch_ms_max': max(timings)}


def case_concurrency_timing(c):
    c.patch(reap_every_ms=10000, pause_ms=0)
    read_slot = c.sealed('short-read', PAYLOAD)
    token = c.ticket(read_slot['name'])
    rounds = TIMING_ROUNDS
    retire_ms, read_ms, sample_ms = [], [], []
    barrier = Barrier(3)

    def short_reads():
        for _ in range(rounds):
            barrier.wait()
            start = monotonic_ns()
            assert c.pull(token, '?start=0&end=32') == PAYLOAD[:32]
            read_ms.append(ms(start))

    def process_samples():
        for _ in range(rounds):
            barrier.wait()
            start = monotonic_ns()
            sample = c.get('process')
            sample_ms.append(ms(start))
            assert sample['pid']

    reader = Thread(target=short_reads, name='cw-short-read')
    sampler = Thread(target=process_samples, name='cw-proc-sample')
    reader.start()
    sampler.start()
    for round_index in range(rounds):
        slots = sealed_set(c, f'timing-{round_index}', 8)
        barrier.wait()
        start = monotonic_ns()
        result = c.retire_many(batch_items(slots))
        retire_ms.append(ms(start))
        assert result['count'] == 8
        assert all(slot['name'] not in visible(c) for slot in slots)
    reader.join()
    sampler.join()
    c.close(token)
    c.post('reap')
    summary = {
        'retire_batch': {'max_ms': max(retire_ms), 'p95_ms': round(percentile(retire_ms, 0.95), 3),
                         'all_ms': retire_ms, 'limit_ms': RETIRE_LIMIT_MS},
        'process_sample': {'p95_ms': round(percentile(sample_ms, 0.95), 3),
                           'max_ms': max(sample_ms), 'samples': len(sample_ms),
                           'limit_p95_ms': SAMPLE_P95_MS},
        'short_read': {'p95_ms': round(percentile(read_ms, 0.95), 3),
                       'max_ms': max(read_ms), 'samples': len(read_ms)},
        'thresholds_met': max(retire_ms) <= RETIRE_LIMIT_MS
        and percentile(sample_ms, 0.95) <= SAMPLE_P95_MS,
    }
    return summary


def main():
    parser = argparse.ArgumentParser(description='验证整批撤名的原子性与耗时')
    parser.add_argument('--report', help='把 JSON 报告额外写入该路径')
    options = parser.parse_args()
    with Running() as c:
        instance = c.get('status')['instance']
        c.patch(reap_every_ms=10000)
        report = {
            'host': {'system': platform.system(), 'release': platform.release(),
                     'machine': platform.machine(), 'python': platform.python_version()},
            'instance': instance, 'thresholds': {
                'retire_batch_max_ms': RETIRE_LIMIT_MS, 'process_sample_p95_ms': SAMPLE_P95_MS},
            'valid_batch': case_valid_batch(c),
            'stale_identity_batch': case_stale_identity(c),
            'overlapping_batches': case_overlapping_batches(c),
            'concurrency_timing': case_concurrency_timing(c),
        }
        assert c.get('status')['instance'] == instance
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    print(rendered)
    if options.report:
        with open(options.report, 'w', encoding='utf-8') as stream:
            stream.write(rendered + '\n')
    assert report['concurrency_timing']['thresholds_met'], '耗时门槛未达标。'


if __name__ == '__main__':
    sys.exit(main())
