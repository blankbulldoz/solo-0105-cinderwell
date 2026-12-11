import hashlib
from threading import Event, Thread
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


SLOW = bytes(range(241)) * 640
SLAB = bytes(range(256)) * 16
SLAB_BYTES = len(SLAB)
WIDE = {'limit_bytes': 32 * 1024 * 1024, 'max_reads': 4, 'chunk_bytes': CHUNK,
        'pause_ms': 8, 'reap_every_ms': 10000, 'reap_items': 8}
CANDIDATE = {'limit_bytes': None, 'max_reads': 1}


def _wide(c):
    c.patch(**WIDE)


def _stage(c, pin=False):
    """Three slow in-flight reads plus a retired 4 KiB slot waiting for reclamation.

    With pin, a ticket issued before retirement keeps the slot unreclaimable.
    """
    _wide(c)
    slow = [c.sealed(f'slow-{index}', SLOW) for index in range(3)]
    source = c.sealed('short-source', SMALL)
    slab = c.sealed('slab', SLAB)
    pinned = c.ticket('slab', 60000) if pin else None
    c.retire(slab)
    assert SLAB_BYTES in [slot['size'] for slot in c.get('status')['slots']]
    tokens = [c.ticket(slot['name'], 60000) for slot in slow]
    return slow, tokens, source, slab, pinned


def _streams(c, slow, tokens):
    opened = []
    for slot, token in zip(slow, tokens):
        connection, reply = c.begin('GET', 'read/' + token['ticket'])
        assert reply.status == 200
        opened.append((connection, reply, int(reply.getheader('X-Cinder-Edition')),
                       reply.getheader('X-Cinder-Digest')))
    return opened


def _drain(c, opened):
    bodies = []
    for connection, reply, _, _ in opened:
        try:
            bodies.append(reply.read())
        finally:
            connection.close()
    wait_for(lambda: c.get('status')['active_reads'] == 0)
    return bodies


def _settle(c):
    for slot in c.get('status')['slots']:
        if slot['state'] == 'sealed':
            c.retire(slot)
        elif slot['state'] == 'draft':
            c.post(f'drafts/{slot["id"]}/abort')
    for _ in range(12):
        c.post('reap')
        if c.get('status')['charged_bytes'] == 0:
            break
    _wide(c)


class _Watch:
    """Poll one candidate from a background client while the scene moves."""

    def __init__(self, client, identity, interval=0.004):
        self.client = client
        self.identity = identity
        self.interval = interval
        self.satisfied_ns = None
        self.ended_ns = None
        self.receipt = None
        self.halt = Event()
        self.thread = Thread(target=self.run, name='cw-scene-watch')

    def run(self):
        while not self.halt.is_set():
            try:
                state = self.client.trial_state(self.identity)
            except Exception:
                break
            if self.satisfied_ns is None and state['conditions']['both']:
                self.satisfied_ns = monotonic_ns()
            if state['state'] != 'pending':
                self.receipt = state
                self.ended_ns = monotonic_ns()
                break
            self.halt.wait(self.interval)

    def __enter__(self):
        self.thread.start()
        return self

    def await_receipt(self, timeout_ms):
        wait_for(lambda: self.receipt is not None, timeout_ms / 1000)
        return self.receipt

    def __exit__(self, kind, value, trace):
        self.halt.set()
        self.thread.join(5)


def _ms(first, second):
    return round(max(0, second - first) / 1_000_000, 3)




def _p95(c, rounds=20):
    samples = []
    for _ in range(rounds):
        began = monotonic_ns()
        c.get('process')
        samples.append((monotonic_ns() - began) / 1_000_000)
    samples.sort()
    return round(samples[max(0, int(round(0.95 * len(samples))) - 1)], 3)


def _digests(opened, bodies):
    return [{'header': digest, 'body': hashlib.sha256(body).hexdigest()}
            for (_, _, _, digest), body in zip(opened, bodies)]


def trial(c, edge):
    """One candidate under live load: hold or release the blocking ticket."""
    slow, tokens, source, slab, held = _stage(c, pin=edge)
    opened = _streams(c, slow, tokens)
    before = c.get('policy')
    charged = c.get('status')['charged_bytes']
    candidate = {'limit_bytes': charged - SLAB_BYTES, 'max_reads': 1}
    started = monotonic_ns()
    trial = c.trial(candidate, 2000)
    assert trial['state'] == 'pending'
    assert trial['candidate'] == before['values'] | candidate
    assert trial['observed']['charged_bytes'] == charged
    assert trial['observed']['active_reads'] == 3
    assert not trial['conditions']['both']

    # An unrelated short read that fits the old limits still completes.
    first = c.pull(c.ticket(source['name'], 60000))
    assert first == SMALL
    # Further short reads keep being accepted while the candidate is pending.
    admitted = [c.pull(c.ticket(source['name'], 60000)) for _ in range(2)]
    assert admitted == [SMALL, SMALL]
    assert c.get('policy')['edition'] == before['edition']
    assert c.trial_state(trial['id'])['state'] == 'pending'

    with _Watch(c, trial['id']) as watch:
        if edge:
            # The pinned slab can never be reclaimed; only the reads can settle.
            bodies = _drain(c, opened)
            receipt = watch.await_receipt(2500)
            settled = receipt['state'] == 'expired'
            assert settled
            deadline_ns = started + receipt['deadline_ms'] * 1_000_000
            expiry_ms = _ms(started, receipt['end']['at_ns'])
            assert receipt['end']['charged_within'] is False
            assert receipt['end']['values'] == before['values']
            assert receipt['end']['edition'] == before['edition']
            assert receipt['result'] is None
            assert _ms(deadline_ns, receipt['end']['at_ns']) <= 250
            digests = _digests(opened, bodies)
            for slot, (_, _, edition, digest) in zip(slow, opened):
                assert edition == before['edition']
                assert digest == slot['sha256']
            assert all(body == SLOW for body in bodies)
            c.close(held)
            current = c.get('policy')
            assert current['edition'] == before['edition']
            assert current['values'] == before['values']
            _settle(c)
            return {'round': 'held_ticket', 'state': receipt['state'],
                    'expired_after_ms': expiry_ms,
                    'notice_within_250ms': _ms(deadline_ns, receipt['end']['at_ns']) <= 250,
                    'candidate_retained': before['values'], 'edition_retained': before['edition'],
                    'old_digests': digests, 'old_bytes': sum(map(len, bodies))}
        # Reclaim the unpinned slab: charge falls to exactly the candidate cap.
        sweep = c.post('reap')
        assert slab['id'] in sweep['removed']
        halfway = c.trial_state(trial['id'])
        assert halfway['state'] == 'pending'
        assert halfway['conditions']['charged_within'] is True
        assert halfway['conditions']['reads_within'] is False
        bodies = _drain(c, opened)
        receipt = watch.await_receipt(3000)
    assert receipt['state'] == 'active', receipt
    assert receipt['end'] is None and receipt['result'] is not None
    activation_delay = _ms(watch.satisfied_ns, watch.ended_ns)
    assert activation_delay <= 250, activation_delay
    result = receipt['result']
    after = c.get('policy')
    assert after['edition'] == result['edition'] > before['edition']
    assert after['values'] == before['values'] | candidate

    # Old streams kept their own edition and served their own bytes.
    digests = _digests(opened, bodies)
    for slot, (connection, reply, edition, digest) in zip(slow, opened):
        assert edition == before['edition']
        assert digest == slot['sha256']
    assert all(body == SLOW for body in bodies)

    # New admissions use the tightened limits: one read at a time, and the
    # remaining charge already sits exactly on the new byte cap.
    long_a = c.ticket(slow[1]['name'], 60000)
    short_b = c.ticket(source['name'], 60000)
    connection, reply = c.begin('GET', f'read/{long_a["ticket"]}?start=0&end=131072')
    try:
        assert reply.status == 200
        assert int(reply.getheader('X-Cinder-Edition')) == after['edition']
        refusal = c.pull(short_b, status=429)
        assert refusal['error'] == 'read_limit'
        assert reply.read() == SLOW[:131072]
    finally:
        connection.close()
    c.close(long_a)
    c.close(short_b)
    wait_for(lambda: c.get('status')['active_reads'] == 0)
    accepted = c.pull(c.ticket(source['name'], 60000))
    assert accepted == SMALL
    charge_now = c.get('status')['charged_bytes']
    oversize = c.draft('over-cap', min(8 * 1024 * 1024, after['values']['limit_bytes'] + 1), 429)
    assert oversize['error'] == 'space_limit'
    assert c.get('status')['charged_bytes'] == charge_now
    sample_ms = _p95(c)
    assert sample_ms <= 60, sample_ms
    _settle(c)
    return {'round': 'on_time', 'state': receipt['state'],
            'candidate': {key: candidate[key] for key in candidate},
            'effective': after['values'],
            'editions': {'before': before['edition'], 'after': after['edition']},
            'activation_delay_ms': activation_delay,
            'receipt_within_250ms': activation_delay <= 250,
            'old_digests': digests, 'old_bytes': sum(map(len, bodies)),
            'read_refused_at_new_cap': refusal['error'], 'bytes_refused_over_cap': oversize['error'],
            'short_read_after': len(accepted),
            'process_p95_ms': sample_ms, 'p95_within_60ms': sample_ms <= 60}


def withdraw(c, edge):
    """Withdraw a candidate before it can take effect, then let it become eligible."""
    slow, tokens, source, slab, pinned = _stage(c, pin=True)
    opened = _streams(c, slow, tokens)
    before = c.get('policy')
    charged = c.get('status')['charged_bytes']
    trial = c.trial({'limit_bytes': charged - SLAB_BYTES, 'max_reads': 1}, 4000)
    assert trial['state'] == 'pending'
    # Withdraw while neither condition holds yet.
    pending = c.trial_state(trial['id'])
    assert not pending['conditions']['both']
    assert not pending['conditions']['charged_within']
    assert not pending['conditions']['reads_within']
    withdrawn = c.withdraw(trial['id'])
    assert withdrawn['state'] == 'withdrawn'
    assert withdrawn['result'] is None
    assert withdrawn['end']['reason'] == 'withdrawn'
    assert withdrawn['end']['values'] == before['values']
    assert c.withdraw(trial['id'], 409)['error'] == 'trial_finished'

    # Return the tickets, reclaim the slab and let the old streams finish.
    for token in tokens:
        c.close(token)
    sweep = c.post('reap')
    assert slab['id'] not in sweep['removed']
    c.close(pinned)
    sweep = c.post('reap')
    assert slab['id'] in sweep['removed']
    bodies = _drain(c, opened)
    wait_for(lambda: c.get('status')['charged_bytes'] == charged - SLAB_BYTES)
    assert all(body == SLOW for body in bodies)
    later = c.trial_state(trial['id'])
    # Conditions now hold, yet the withdrawn candidate stays withdrawn.
    assert later['state'] == 'withdrawn'
    assert later['conditions']['both'] is True
    assert later['conditions']['charged_within'] is True
    assert later['conditions']['reads_within'] is True
    assert later['result'] is None
    current = c.get('policy')
    assert current['edition'] == before['edition']
    assert current['values'] == before['values']
    assert c.trial_state(trial['id'])['end']['reason'] == 'withdrawn'
    events = c.get('events')['events']
    assert any(item['kind'] == 'trial_withdrawn' for item in events)
    assert not any(item['kind'] == 'trial_activated' and item.get('trial') == trial['id']
                   for item in events)
    _settle(c)
    return {'state': later['state'], 'both_after': later['conditions']['both'],
            'edition_retained': current['edition'],
            'limit_retained': current['values']['limit_bytes'],
            'reads_retained': current['values']['max_reads'],
            'old_bytes': sum(map(len, bodies))}


