import hashlib
from threading import Event, Thread
from time import monotonic_ns, sleep

from client import wait_for


SMALL = bytes(range(256)) * 16
LONG = bytes(range(251)) * 1024
CHUNK = 4096

BACKDROP = bytes(range(256)) * 16
RING = bytes(range(256))


def wide(shift):
    ring = RING[shift:] + RING[:shift]
    return ring * 32


def elapsed(start):
    return round((monotonic_ns() - start) / 1_000_000, 3)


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
    attempted = c.put(slot, SMALL[::-1], len(SMALL), 409) if edge else c.put(slot, SMALL)
    if edge:
        assert c.post(f'drafts/{slot["id"]}/seal', status=409)['error'] == 'incomplete'
        c.put(slot, SMALL)
    c.put(slot, SMALL[::-1], len(SMALL))
    result = c.post(f'drafts/{slot["id"]}/seal')
    assert c.pull(c.ticket('layers')) == SMALL + SMALL[::-1]
    return {'first': attempted.get('error', attempted.get('written')), 'round_ms': elapsed(start),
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
    result = c.put(slot, SMALL[::-1] if edge else SMALL, 0, 409)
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


def backdrop_reads(client, token, halt, tally, errors):
    while not halt.is_set():
        try:
            if client.pull(token, '?start=0&end=64') != BACKDROP[:64]:
                errors.append('backdrop_mismatch')
                return
            tally[0] += 1
        except Exception as exc:
            errors.append(repr(exc))
            return


def process_samples(client, halt, samples, errors):
    while not halt.is_set():
        try:
            start = monotonic_ns()
            client.get('process')
            samples.append((monotonic_ns() - start) / 1_000_000)
        except Exception as exc:
            errors.append(repr(exc))
            return
        sleep(0.002)


def percentile(samples, ratio=0.95):
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(ratio * len(ordered)))]


def assert_wholes(status, groups):
    states = {slot['id']: slot['state'] for slot in status['slots']}
    for label, ids in groups.items():
        live = sum(1 for identity in ids if states.get(identity) not in (None, 'retired'))
        assert live in (0, len(ids)), (label, live)


def batch_calm(c):
    groups = {}
    old_a = c.sealed('calm-old-a', wide(0))
    old_b = c.sealed('calm-old-b', wide(32))
    ticket_a, ticket_b = c.ticket(old_a['name']), c.ticket(old_b['name'])
    c.retire(old_a)
    c.retire(old_b)
    made = c.post('reservations', {'slots': [{'name': 'calm-x', 'size': 8192},
                                             {'name': 'calm-y', 'size': 8192}]}, 201)
    rid = made['reservation']
    assert made['state'] == 'waiting'
    assert c.get(f'reservations/{rid}')['state'] == 'waiting'
    assert c.pull(ticket_a) == wide(0)
    assert c.pull(ticket_b) == wide(32)
    c.close(ticket_a)
    c.close(ticket_b)
    first = c.post('reap')
    assert len(first['removed']) == 1 and not first['granted']
    assert c.get(f'reservations/{rid}')['state'] == 'waiting'
    second = c.post('reap')
    assert len(second['removed']) == 1 and second['granted'] == [rid]
    confirm = monotonic_ns()
    info = c.get(f'reservations/{rid}')
    assert info['state'] == 'granted' and len(info['drafts']) == 2
    for draft, shift in zip(info['drafts'], (64, 96)):
        c.put(draft, wide(shift))
        assert c.post(f'drafts/{draft["id"]}/seal')['state'] == 'sealed'
    groups[rid] = tuple(draft['id'] for draft in info['drafts'])
    status = c.get('status')
    assert_wholes(status, groups)
    names = {slot['name']: slot for slot in status['slots']}
    assert names['calm-x']['state'] == names['calm-y']['state'] == 'sealed'
    grant_ms = elapsed(confirm)
    assert grant_ms <= 250, grant_ms
    assert c.post(f'reservations/{rid}/cancel', status=409)['error'] == 'reservation_granted'
    for draft in info['drafts']:
        c.retire(draft)
    assert len(c.post('reap')['removed']) == 1
    assert len(c.post('reap')['removed']) == 1
    assert c.get('status')['charged_bytes'] == len(BACKDROP)
    return grant_ms


def batch_contended(c):
    groups = {}
    old_a = c.sealed('busy-old-a', wide(128))
    old_b = c.sealed('busy-old-b', wide(160))
    ticket_a, ticket_b = c.ticket(old_a['name']), c.ticket(old_b['name'])
    c.retire(old_a)
    c.retire(old_b)
    big = c.post('reservations', {'slots': [{'name': 'merge-a', 'size': 8192},
                                            {'name': 'merge-b', 'size': 8192}]}, 201)
    rid = big['reservation']
    assert big['state'] == 'waiting'
    head = c.post('reservations', {'slots': [{'name': 's1-a', 'size': 2048},
                                             {'name': 's1-b', 'size': 2048}]}, 201)
    assert head['state'] == 'granted' and len(head['drafts']) == 2
    groups[head['reservation']] = tuple(draft['id'] for draft in head['drafts'])
    small_ids = []
    for label in ('s2', 's3'):
        later = c.post('reservations', {'slots': [{'name': f'{label}-a', 'size': 2048},
                                                  {'name': f'{label}-b', 'size': 2048}]}, 201)
        assert later['state'] == 'waiting'
        small_ids.append(later['reservation'])
    assert c.pull(ticket_a) == wide(128)
    assert c.pull(ticket_b) == wide(160)
    c.close(ticket_a)
    c.close(ticket_b)
    first = c.post('reap')
    assert len(first['removed']) == 1 and not first['granted']
    assert c.get(f'reservations/{rid}')['state'] == 'waiting'
    assert c.draft('sneak', 2048, 429)['error'] == 'space_limit'
    tail = c.post('reservations', {'slots': [{'name': 's4-a', 'size': 2048},
                                             {'name': 's4-b', 'size': 2048}]}, 201)
    assert tail['state'] == 'waiting'
    small_ids.append(tail['reservation'])
    second = c.post('reap')
    assert len(second['removed']) == 1 and second['granted'] == [rid]
    confirm = monotonic_ns()
    info = c.get(f'reservations/{rid}')
    assert info['state'] == 'granted' and len(info['drafts']) == 2
    for draft, shift in zip(info['drafts'], (192, 224)):
        c.put(draft, wide(shift))
        assert c.post(f'drafts/{draft["id"]}/seal')['state'] == 'sealed'
    groups[rid] = tuple(draft['id'] for draft in info['drafts'])
    status = c.get('status')
    assert_wholes(status, groups)
    assert all(c.get(f'reservations/{small}')['state'] == 'waiting' for small in small_ids)
    grant_ms = elapsed(confirm)
    assert grant_ms <= 250, grant_ms
    for draft in info['drafts']:
        c.retire(draft)
    drained = [c.post('reap'), c.post('reap')]
    assert drained[0]['granted'] == small_ids[:2]
    assert drained[1]['granted'] == small_ids[2:]
    for small in small_ids:
        view = c.get(f'reservations/{small}')
        assert view['state'] == 'granted' and len(view['drafts']) == 2
        groups[small] = tuple(draft['id'] for draft in view['drafts'])
    assert_wholes(c.get('status'), groups)
    rival = c.post('reservations', {'slots': [{'name': 'merge-c', 'size': 8192},
                                              {'name': 'merge-d', 'size': 8192}]}, 201)
    assert rival['state'] == 'waiting'
    blocker = c.draft('merge-c', 4096)
    queued = c.post('reservations', {'slots': [{'name': 's5-a', 'size': 2048},
                                               {'name': 's5-b', 'size': 2048}]}, 201)
    assert queued['state'] == 'waiting'
    cancelled = c.post(f'reservations/{rival["reservation"]}/cancel')
    assert cancelled['state'] == 'cancelled'
    assert c.post(f'reservations/{rival["reservation"]}/cancel')['state'] == 'cancelled'
    assert c.get(f'reservations/{queued["reservation"]}')['state'] == 'waiting'
    c.post(f'drafts/{blocker["id"]}/abort')
    sweep = c.post('reap')
    assert sweep['granted'] == [queued['reservation']]
    view = c.get(f'reservations/{queued["reservation"]}')
    assert view['state'] == 'granted' and len(view['drafts']) == 2
    groups[queued['reservation']] = tuple(draft['id'] for draft in view['drafts'])
    assert_wholes(c.get('status'), groups)
    return grant_ms, rival['reservation']


def batch(c, edge):
    assert c.post('reservations', {'slots': []}, 400)['error'] == 'bad_group'
    assert c.post('reservations', {'slots': [{'name': 'twin', 'size': 8},
                                             {'name': 'twin', 'size': 8}]}, 400)['error'] == 'bad_name'
    assert c.get('reservations/absent', 404)['error'] == 'reservation_missing'
    paced(c, limit_bytes=24576, reap_items=1)
    c.sealed('backdrop', BACKDROP)
    token = c.ticket('backdrop', 60000)
    halt = Event()
    tally, samples, errors = [0], [], []
    workers = [Thread(target=backdrop_reads, args=(c, token, halt, tally, errors), daemon=True)
               for _ in range(3 if edge else 1)]
    workers.append(Thread(target=process_samples, args=(c, halt, samples, errors), daemon=True))
    for worker in workers:
        worker.start()
    try:
        calm_ms = batch_calm(c)
        contended_ms, cancelled = batch_contended(c)
    finally:
        halt.set()
        for worker in workers:
            worker.join()
    assert not errors, errors
    assert tally[0] > 0
    assert c.pull(token, '?start=0&end=64') == BACKDROP[:64]
    assert len(samples) >= 20
    p95 = percentile(samples)
    assert p95 <= 60, p95
    return {'calm_ms': calm_ms, 'contended_ms': contended_ms, 'cancelled': cancelled,
            'process_p95_ms': round(p95, 3), 'backdrop_reads': tally[0],
            'process_samples': len(samples)}
