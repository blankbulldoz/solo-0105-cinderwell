from time import monotonic_ns


def snapshot(state):
    with state.lock:
        now = monotonic_ns()
        slots = []
        for slot in state.names.by_id.values():
            facts = slot.public()
            facts['tickets'] = state.tickets.holdings(slot.id, now)
            slots.append(facts)
        return {'policy': state.editions.current.public(), 'slots': slots,
                'charged_bytes': state.credits.bytes, 'active_reads': state.credits.reads,
                'retired_count': len(state.retired), 'instance': state.instance,
                'reservations': {'waiting': len(state.reservations.waiting),
                                 'held': state.reservations.held()}}
