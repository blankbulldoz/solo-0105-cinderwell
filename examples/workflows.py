import hashlib
from time import monotonic_ns, sleep

from client import wait_for


SMALL = bytes(range(256)) * 16
LONG = bytes(range(251)) * 1024
CHUNK = 4096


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


def batch_retire(c, edge):
    paced(c, limit_bytes=128 * 1024)
    payload = b'k' * 4096
    slots = [c.sealed(f'kiln-{i}', payload) for i in range(8)]
    tickets = [c.ticket(slot['name']) for slot in slots]
    start = monotonic_ns()
    if edge:
        result = c.retire_many(
            [{'name': slot['name'], 'id': '0' * 32} for slot in slots], 409)
        assert result['error'] == 'slot_changed'
        assert set(c.visible_names()) == {slot['name'] for slot in slots}
    else:
        result = c.retire_many([{'name': slot['name'], 'id': slot['id']} for slot in slots])
        assert result['count'] == 8 and len(result['retired']) == 8
        assert not c.visible_names()
        for slot, token in zip(slots, tickets):
            assert c.ticket(slot['name'], status=404)['error'] == 'slot_missing'
            assert c.pull(token) == payload
        status = c.get('status')
        assert status['retired_count'] == 8
        assert status['charged_bytes'] == 8 * 4096
        before = c.post('reap')
        assert not before['removed']
        for token in tickets:
            c.close(token)
        removed = c.post('reap')['removed']
        assert sorted(removed) == sorted(slot['id'] for slot in slots)
        after = c.get('status')
        assert after['retired_count'] == 0 and after['charged_bytes'] == 0
    return {'batch_size': 8, 'refused_before_detach': edge,
            'visible_after': len(c.visible_names()), 'round_ms': elapsed(start)}


def batch_conflict(c, edge):
    paced(c, limit_bytes=128 * 1024)
    old_payload, new_payload = b'o' * 4096, b'n' * 4096
    members = [c.sealed(f'valid-{i}', old_payload) for i in range(7)]
    shared = c.sealed('shared', old_payload)
    old_ticket = c.ticket(shared['name'])
    start = monotonic_ns()
    if edge:
        c.retire(shared)
        replacement = c.sealed('shared', new_payload)
        stale = {'name': 'shared', 'id': shared['id']}
        refusal = c.retire_many(
            [stale] + [{'name': slot['name'], 'id': slot['id']} for slot in members], 409)
        assert refusal['error'] == 'slot_changed'
        assert set(c.visible_names()) == {slot['name'] for slot in members} | {'shared'}
        new_ticket = c.ticket(replacement['name'])
        assert c.pull(old_ticket) == old_payload
        assert c.pull(new_ticket) == new_payload
        assert c.pull(c.ticket(shared['name'])) == new_payload
        outcome = {'refusal': 'slot_changed'}
    else:
        result = c.retire_many(
            [{'name': shared['name'], 'id': shared['id']}]
            + [{'name': slot['name'], 'id': slot['id']} for slot in members])
        assert result['count'] == 8 and not c.visible_names()
        assert c.pull(old_ticket) == old_payload
        outcome = {'retired': result['count']}
    return {**outcome, 'old_and_new_bytes_differ': old_payload != new_payload,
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
