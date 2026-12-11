import hashlib
from statistics import median
import threading
from threading import Event, Thread
from time import monotonic_ns, sleep

from client import wait_for


SMALL = bytes(range(256)) * 16
LONG = bytes(range(251)) * 1024
CHUNK = 4096
TAIL_SAMPLE = 128 * 1024
SAMPLE_MS = 12.0
UPLOAD_PACE_S = 0.006


def elapsed(start):
    return round((monotonic_ns() - start) / 1_000_000, 3)


def rchar(c):
    sample = c.get('process')
    return sample['proc']['io']['rchar'] if sample['proc'] else None


def p95(costs):
    ordered = sorted(costs)
    return ordered[min(len(ordered) - 1, max(0, int(round(len(ordered) * 0.95)) - 1))]


class Sampler:
    """Linux process samples paced to an absolute 12 ms schedule.

    The whole upload window is covered: the sampler name is dropped as a
    barrier so sampling starts before the first PUT is issued.
    """

    def __init__(self, c, interval_ms=SAMPLE_MS):
        self.c = c
        self.interval_ms = interval_ms
        self.started = Event()
        self.stop = False
        self.rows = []
        self.busy = []
        self.misses = 0
        self.thread = Thread(target=self.run, name='cw-sampler', daemon=True)

    def run(self):
        next_ns = monotonic_ns()
        self.started.set()
        while not self.stop:
            began = monotonic_ns()
            try:
                body, took = self.c.timed('process')
                self.rows.append((began, took, body))
                self.busy.append((began, monotonic_ns(), took))
                assert body['proc'] is not None and 'rchar' in body['proc']['io']
            except Exception:
                self.misses += 1
            next_ns += int(self.interval_ms * 1_000_000)
            delay = (next_ns - monotonic_ns()) / 1e9
            if delay < 0:
                next_ns = monotonic_ns()
            else:
                sleep(delay)

    def __enter__(self):
        self.thread.start()
        self.started.wait()
        return self

    def __exit__(self, kind, value, trace):
        self.stop = True
        self.thread.join()

    def latencies(self, from_ns):
        """Sample costs for requests issued inside [from_ns, now)."""
        return [took for began, _, took in self.busy if began >= from_ns]

    def result(self, from_ns=None):
        rows = [row for row in self.rows if from_ns is None or row[0] >= from_ns]
        costs = [row[1] for row in rows]
        pids = {row[2]['pid'] for row in rows}
        rchar = [row[2]['proc']['io']['rchar'] for row in rows if row[2]['proc']]
        return {'samples': len(costs), 'misses': self.misses,
                'p95_ms': p95(costs) if costs else None,
                'median_ms': median(costs) if costs else None,
                'max_ms': max(costs) if costs else None, 'interval_ms': self.interval_ms,
                'same_pid': len(pids) == 1,
                'linux_proc': bool(rows) and all(row[2]['proc'] for row in rows),
                'rchar_monotonic': rchar == sorted(rchar),
                'rchar_delta': rchar[-1] - rchar[0] if len(rchar) > 1 else 0}


def out_of_order(c, edge):
    """Tail-first upload of a 128 KiB draft, contrasted with a sequential one.

    Thirty-two 4 KiB tiles cover the draft. They are sent from the tail
    backwards; one middle tile is kept back until the end. Identical
    overlapping re-sends are interleaved, and the contrast run adds a
    contradictory overlap over durable content. Visible progress must stay on
    the contiguous prefix, so a sequential client sees the numbers it always
    did, and the draft cannot be sealed until the prefix is whole however
    many later bytes are durable. Process sampling runs concurrently from
    before the first PUT to the seal response, and short reads on another
    ticket of the same process must keep returning their original bytes.
    """
    payload = LONG[:TAIL_SAMPLE]
    tiles = list(range(0, TAIL_SAMPLE, CHUNK))
    held = len(tiles) // 2
    slot = c.draft('out-of-order', TAIL_SAMPLE)

    def send(offset, content=None, status=200):
        piece = payload[offset:offset + CHUNK] if content is None else content
        return c.put(slot, piece, offset, status)

    def facts():
        return next(item for item in c.get('status')['slots'] if item['id'] == slot['id'])

    progress, contradictions = [], []
    before = rchar(c)
    with Sampler(c, SAMPLE_MS) as sampler:
        began = monotonic_ns()
        if edge:
            tail = tiles[-1]
            bystander = c.sealed('bystander', LONG[:65536])
            token = c.ticket('bystander', 60000)
            send(tail)
            send(tail - CHUNK)                                 # durable neighbours
            same = send(tail - CHUNK // 2)                     # identical crossing overlap
            assert same['covered'] == 2 * CHUNK and same['written'] == 0
            wrong = bytearray(payload[tail - CHUNK // 2:tail + CHUNK])
            wrong[0] ^= 0xFF
            wrong[CHUNK // 2] ^= 0xFF
            refusal = send(tail - CHUNK // 2, bytes(wrong), 409)
            assert refusal['error'] == 'content_conflict'
            contradictions.append(refusal['conflicts'])
            assert refusal['conflicts'] == [{'offset': tail - CHUNK // 2, 'end': TAIL_SAMPLE}]
            assert facts()['covered'] == 2 * CHUNK             # refusal wrote nothing
            healed = send(tail - CHUNK // 2)                   # same bytes: accepted again
            assert healed['covered'] == 2 * CHUNK and healed['written'] == 0

        reads = {'count': 0, 'wrong': 0, 'errors': 0, 'holders': set()}
        gate = Event()
        bystander_token = token if edge else None

        def short_reads():
            reads['holders'].add(threading.get_ident())
            while not gate.is_set():
                try:
                    if bystander_token is None:
                        break
                    if c.pull(bystander_token, '?start=0&end=4096') == LONG[:4096]:
                        reads['count'] += 1
                    else:
                        reads['wrong'] += 1
                except Exception:
                    reads['errors'] += 1

        reader = Thread(target=short_reads, name='cw-short-reads', daemon=True)
        reader.start()
        try:
            for offset in reversed(tiles):
                if offset in (0, tiles[held]):
                    continue
                reply = send(offset)
                progress.append((offset, reply['written']))
                assert reply['written'] == 0, (offset, reply)
                if offset >= CHUNK and offset != tiles[-1]:
                    overlap = send(offset - CHUNK // 2)        # identical crossing overlap
                    assert overlap['covered'] >= reply['covered'] and overlap['written'] == 0
                sleep(UPLOAD_PACE_S)
            early = c.post(f'drafts/{slot["id"]}/seal', status=409)
            assert early['error'] == 'incomplete' and facts()['written'] == 0
            prefix = send(0)
            progress.append((0, prefix['written']))
            assert prefix['written'] == tiles[held], (prefix['written'], tiles[held])
            late = c.post(f'drafts/{slot["id"]}/seal', status=409)
            assert late['error'] == 'incomplete'
            last = send(tiles[held])
            progress.append((tiles[held], last['written']))
            assert last['written'] == TAIL_SAMPLE
            sealed = c.post(f'drafts/{slot["id"]}/seal')
            seal_ms = round((monotonic_ns() - began) / 1e6, 3)
        finally:
            gate.set()
            reader.join()
    after = rchar(c)
    busy_p95 = p95(sampler.latencies(began))
    digest = hashlib.sha256(payload).hexdigest()
    assert sealed['sha256'] == digest
    ordered = c.draft('in-order', TAIL_SAMPLE)
    seen = [c.put(ordered, payload[offset:offset + CHUNK], offset)['written'] for offset in tiles]
    assert seen == [offset + CHUNK for offset in tiles], seen
    assert c.post(f'drafts/{ordered["id"]}/seal')['sha256'] == digest
    first = c.pull(c.ticket('out-of-order'))
    second = c.pull(c.ticket('out-of-order'))
    assert first == payload == second
    assert reads['wrong'] == 0 and reads['errors'] == 0
    assert (reads['count'] > 0) == bool(edge)
    assert threading.get_ident() not in reads['holders']
    sampling = sampler.result()
    assert sampling['same_pid'] and sampling['linux_proc'] and sampling['rchar_monotonic']
    assert sampling['misses'] == 0 and sampling['samples'] >= 4, sampling
    assert busy_p95 is not None and busy_p95 <= 60.0, busy_p95
    assert 0 <= seal_ms <= 1000.0, seal_ms
    return {'tiles': len(tiles), 'first_offset': progress[0][0],
            'held_offset': tiles[held], 'contradictions': contradictions,
            'seal_refusals': [early['error'], late['error']],
            'out_of_order_progress': sorted({value for _, value in progress}),
            'ordered_progress_tail': seen[-3:], 'digest': digest,
            'two_pulls_match': first == second, 'seal_ms': seal_ms,
            'short_reads': {'count': reads['count'], 'wrong': reads['wrong'],
                            'errors': reads['errors'],
                            'own_thread': threading.get_ident() not in reads['holders']},
            'sampling': sampling, 'busy_p95_ms': busy_p95,
            'rchar_delta': None if before is None or after is None else after - before}


def paced(c, **changes):
    c.patch(**({'chunk_bytes': CHUNK, 'pause_ms': 8, 'reap_every_ms': 10000} | changes))


def reserve(c, edge):
    paced(c, limit_bytes=12288)
    pinned = c.sealed('hold', SMALL * 2)
    token = c.ticket('hold')
    c.retire(pinned)
    if not edge:
        c.close(token)
    start = monotonic_ns()
    sweep = c.post('reap')
    grant = c.draft('next', 8192, 429 if edge else 201)
    time_ms = elapsed(start)
    assert bool(sweep['removed']) != edge
    assert c.get('status')['charged_bytes'] == 8192
    if edge:
        assert c.pull(token) == SMALL * 2
        c.close(token)
        c.post('reap')
        assert c.draft('next', 8192)['size'] == 8192
    return {'admission': grant.get('error', 'accepted'), 'step_ms': time_ms,
            'blocked_before_close': edge, 'reaped': len(sweep['removed'])}


def append(c, edge):
    slot = c.draft('layers', 2 * len(SMALL))
    start = monotonic_ns()
    if edge:
        # Jumping ahead leaves the prefix open: accepted bytes, no visible progress.
        jumped = c.put(slot, SMALL[::-1], len(SMALL))
        assert jumped['written'] == 0 and jumped['covered'] == len(SMALL)
        assert c.post(f'drafts/{slot["id"]}/seal', status=409)['error'] == 'incomplete'
        c.put(slot, SMALL)
    else:
        jumped = c.put(slot, SMALL)
    c.put(slot, SMALL[::-1], len(SMALL))
    result = c.post(f'drafts/{slot["id"]}/seal')
    assert c.pull(c.ticket('layers')) == SMALL + SMALL[::-1]
    return {'first': jumped.get('error', jumped.get('written')), 'round_ms': elapsed(start),
            'digest': result['sha256']}


def seal(c, edge):
    payload = LONG[:131072] if edge else SMALL
    start = monotonic_ns()
    slot = c.sealed('segments', payload)
    assert hashlib.sha256(payload).hexdigest() == slot['sha256']
    payload2 = c.pull(c.ticket('segments'))
    assert payload2 == payload
    return {'size': len(payload2), 'round_ms': elapsed(start), 'digest': slot['sha256']}


def ticket(c, edge):
    paced(c)
    slot = c.sealed('binder', SMALL)
    token = c.ticket('binder', 100 if edge else 6000)
    assert token['id'] == slot['id']
    if edge:
        wait_for(lambda: c.get('status')['slots'][0]['tickets'] == 0)
    else:
        sleep(0.13)
    result = c.pull(token, status=404 if edge else 200)
    assert result == ({'error': 'ticket_missing', 'message': '读票已过期、已关闭或不存在。'} if edge else SMALL)
    return {'available_after_pause': not edge, 'remaining_tickets': c.get('status')['slots'][0]['tickets']}


def window(c, edge):
    paced(c)
    a = c.sealed('first-fold', LONG)
    b = c.sealed('next-fold', SMALL[::-1])
    t1, t2 = c.ticket(a['name']), c.ticket(b['name'])
    c.retire(a)
    if edge:
        c.close(t1)
        c.post('reap')
    start = monotonic_ns()
    first = c.pull(t1, '?start=1229&end=66599', status=404 if edge else 200)
    second = c.pull(t2, '?start=1&end=4096')
    assert second == SMALL[::-1][1:]
    if not edge:
        assert first == LONG[1229:66599]
    return {'first_valid': not edge, 'second_bytes': len(second), 'round_ms': elapsed(start),
            'first_bytes': len(first) if not edge else 0}


def close(c, edge):
    paced(c)
    slot = c.sealed('old-fold', LONG)
    token = c.ticket(slot['name'])
    connection, reply = c.begin('GET', 'read/' + token['ticket'])
    try:
        assert reply.status == 200
        start = monotonic_ns()
        c.retire(slot)
        if edge:
            assert c.close(token)['closed']
        first = c.post('reap')
        assert not first['removed']
        assert bool(c.get('status')['active_reads'])
        assert reply.read() == LONG
        if not edge:
            c.close(token)
    finally:
        connection.close()
    wait_for(lambda: c.get('status')['active_reads'] == 0)
    assert c.post('reap')['removed'] == [slot['id']]
    assert c.pull(token, status=404)['error'] == 'ticket_missing'
    return {'closed_while_streaming': edge, 'bytes_completed': len(LONG),
            'reap_blocked_during_read': True, 'transfer_ms': elapsed(start)}


def retire(c, edge):
    paced(c)
    a = c.sealed('comb', SMALL)
    other = c.sealed('tray', SMALL[::-1])
    old = c.ticket(a['name'])
    start = monotonic_ns()
    c.retire(a)
    if edge:
        b = c.sealed('comb', SMALL[::-1])
        refusal = c.retire(a, 409)
        assert c.pull(c.ticket(b['name'])) == SMALL[::-1]
    else:
        refusal = c.ticket(a['name'], status=404)
    assert c.pull(old) == SMALL
    assert c.pull(c.ticket(other['name'])) == SMALL[::-1]
    return {'replacement_visible': edge, 'old_bytes': len(SMALL), 'refusal': refusal['error'],
            'round_ms': elapsed(start)}


def reap(c, edge):
    paced(c, reap_items=1, limit_bytes=4 * len(SMALL))
    hold = c.sealed('hold', SMALL)
    token = c.ticket('hold')
    c.retire(hold)
    for name in ('drop-a', 'drop-b', 'drop-c'):
        c.retire(c.sealed(name, SMALL))
    if edge:
        c.patch(reap_items=3, reap_every_ms=40)
    start = monotonic_ns()
    if edge:
        state = wait_for(lambda: s if (s := c.get('status'))['charged_bytes'] == len(SMALL) else None)
        removed = 3
    else:
        removed = len(c.post('reap')['removed'])
        state = c.get('status')
    assert c.pull(token) == SMALL
    assert state['retired_count'] == (1 if edge else 3)
    trial = c.draft('trial', 3 * len(SMALL), 201 if edge else 429)
    return {'removed': removed, 'charged': state['charged_bytes'], 'ms': elapsed(start),
            'new_admission': trial.get('error', 'accepted')}


def publish(c, edge):
    paced(c)
    slot = c.sealed('slow', LONG)
    token = c.ticket(slot['name'])
    control = c.ticket(c.sealed('fast', SMALL)['name'])
    original = c.get('policy')
    proc = c.get('process')
    stream, reply = c.begin('GET', 'read/' + token['ticket'])
    try:
        assert int(reply.getheader('X-Cinder-Edition')) == original['edition']
        start = monotonic_ns()
        changed = c.patch(max_reads=1 if edge else 3, pause_ms=0)
        first_fast = c.pull(control, status=429 if edge else 200)
        assert (first_fast['error'] == 'read_limit') if edge else (first_fast == SMALL)
        publish_ms = elapsed(start)
        assert reply.read() == LONG
    finally:
        stream.close()
    wait_for(lambda: c.get('status')['active_reads'] == 0)
    newer, short = c.begin('GET', 'read/' + control['ticket'])
    try:
        assert int(short.getheader('X-Cinder-Edition')) == changed['edition']
        assert short.read() == SMALL
    finally:
        newer.close()
    assert c.get('process')['pid'] == proc['pid']
    return {'original_edition': original['edition'], 'new_edition': changed['edition'],
            'fast_during': 429 if edge else 200, 'publish_probe_ms': publish_ms,
            'bytes_completed': len(LONG), 'full_ms': elapsed(start)}


def restore(c, edge):
    paced(c)
    slot = c.sealed('steady', LONG)
    token = c.ticket(slot['name'])
    other = c.ticket(c.sealed('short', SMALL)['name'])
    proc = c.get('process')
    before = c.get('policy')
    stream, reply = c.begin('GET', 'read/' + token['ticket'])
    try:
        start = monotonic_ns()
        b = c.patch(limit_bytes=5 * len(SMALL))
        expected = before['edition'] if edge else b['edition']
        result = c.post('policy/restore', {'expected': expected}, 409 if edge else 200)
        assert c.pull(other, '?start=0&end=32') == SMALL[:32]
        control_ms = elapsed(start)
        assert reply.read() == LONG
    finally:
        stream.close()
    assert c.get('process')['pid'] == proc['pid']
    assert c.get('policy')['edition'] == (b['edition'] if edge else b['edition'] + 1)
    return {'restore': result.get('error', result.get('edition')), 'control_ms': control_ms,
            'same_pid': True, 'old_read_completed': True}


def abort(c, edge):
    paced(c, limit_bytes=8192)
    slot = c.draft('working', len(SMALL))
    c.put(slot, SMALL[:1024])
    start = monotonic_ns()
    c.post(f'drafts/{slot["id"]}/abort')
    assert c.put(slot, b'x', 1024, 404)['error'] == 'draft_missing'
    if not edge:
        c.post('reap')
    result = c.draft('working', 8192, 429 if edge else 201)
    return {'held': edge, 'open': result.get('error', 'accepted'), 'round_ms': elapsed(start)}


def status(c, edge):
    paced(c, limit_bytes=3 * len(SMALL))
    one = c.sealed('retained-slab', SMALL)
    c.draft('pending-slab', 2 * len(SMALL))
    token = c.ticket(one['name'])
    c.retire(one)
    if edge:
        c.close(token)
    start = monotonic_ns()
    before = c.get('status')
    c.post('reap')
    after = c.get('status')
    proc = c.get('process')
    assert before['charged_bytes'] - after['charged_bytes'] == (len(SMALL) if edge else 0)
    return {'before': before['charged_bytes'], 'after': after['charged_bytes'],
            'disk_free': proc['disk_free'], 'round_ms': elapsed(start)}


def process(c, edge):
    before = c.get('process')
    start = monotonic_ns()
    if edge:
        for i in range(8):
            slot = c.sealed(f'io-{i}', LONG)
            assert c.pull(c.ticket(slot['name'])) == LONG
    after = c.get('process')
    assert before['pid'] == after['pid']
    actual = None
    if before['proc'] and after['proc']:
        actual = after['proc']['io']['rchar'] - before['proc']['io']['rchar']
        if edge:
            assert actual >= len(LONG) * 8
    return {'rchar_delta': actual, 'cpu_user_delta_s': round(after['cpu_user_s'] - before['cpu_user_s'], 5),
            'round_ms': elapsed(start), 'same_pid': True}


def events(c, edge):
    slot = c.sealed('trace', SMALL)
    old = c.get('events')['latest']
    token = c.ticket(slot['name'])
    start = monotonic_ns()
    for _ in range(140 if edge else 8):
        assert c.pull(token, '?start=0&end=16') == SMALL[:16]
    page = c.get(f'events?after={old}')
    assert page['gap'] == edge
    return {'gap': edge, 'retained': len(page['events']), 'first': page['first'],
            'latest': page['latest'], 'round_ms': elapsed(start)}


def receipts(c, edge):
    slot = c.draft('ambiguous', 2 * len(SMALL))
    start = monotonic_ns()
    connection, reply = c.begin('PUT', f'drafts/{slot["id"]}?offset=0', SMALL)
    if not edge:
        assert reply.read()
    reply.close()
    connection.close()
    observed = c.get('status')['slots'][0]['written']
    # A byte-different overlap is refused whole, and the accepted prefix survives.
    changed = SMALL[:1024] + bytes([SMALL[1024] ^ 0xFF]) + SMALL[1025:]
    result = c.put(slot, changed, 0, 409)
    assert result['error'] == 'content_conflict'
    assert c.get('status')['slots'][0]['written'] == len(SMALL)
    c.put(slot, SMALL[::-1], offset=len(SMALL))
    c.post(f'drafts/{slot["id"]}/seal')
    assert c.pull(c.ticket(slot['name'])) == SMALL + SMALL[::-1]
    return {'observed': observed, 'retry': result['error'], 'original_reply_discarded': edge,
            'round_ms': elapsed(start)}


def reconnect(c, edge):
    paced(c)
    a = c.sealed('hold-run', LONG)
    token = c.ticket(a['name'])
    first = c.pull(token, '?start=0&end=8192')
    connection, reply = c.begin('GET', f'read/{token["ticket"]}?start=8192&end=196608')
    start = monotonic_ns()
    try:
        if edge:
            assert reply.read(4096) == LONG[8192:12288]
        else:
            assert reply.read() == LONG[8192:196608]
    finally:
        reply.close()
        connection.close()
    wait_for(lambda: c.get('status')['active_reads'] == 0)
    c.patch(pause_ms=0)
    second = c.pull(token, '?start=8192&end=196608')
    assert first + second == LONG[:196608]
    history = [e for e in c.get('events')['events'] if e['kind'] == 'read_left']
    assert history[-2]['result'] == ('peer_closed' if edge else 'complete')
    return {'previous': history[-2]['result'], 'bytes_redelivered': len(second), 'round_ms': elapsed(start)}
