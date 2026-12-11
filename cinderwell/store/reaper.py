from threading import Event, Thread
from time import monotonic_ns


class Reaper:
    def __init__(self, state):
        self.state = state
        self.stop = Event()
        self.changed = Event()
        self.worker = Thread(target=self.run, name='cw-reclamation')

    def run(self):
        while True:
            with self.state.lock:
                if self.stop.is_set():
                    return
                self.changed.clear()
                delay = self.state.editions.current.values.reap_every_ms / 1000
            if not self.changed.wait(delay):
                self.sweep()

    def close(self):
        with self.state.lock:
            self.stop.set()
            self.changed.set()
        self.worker.join()

    def sweep(self):
        state = self.state
        with state.lock:
            edition = state.editions.current
            now = monotonic_ns()
            state.tickets.prune(now)
            removed, failed = [], []
            freed = 0
            for slot in tuple(state.retired.values()):
                if len(removed) + len(failed) >= edition.values.reap_items:
                    break
                if slot.readers or state.tickets.holdings(slot.id, now):
                    continue
                try:
                    state.disk.remove(slot.id)
                except OSError:
                    failed.append(slot.id)
                    continue
                del state.retired[slot.id]
                del state.names.by_id[slot.id]
                state.credits.release(slot.size)
                freed += slot.size
                removed.append(slot.id)
            if freed:
                state.reservations.earn(freed)
            granted = state.reservations.grant_pass()
            if removed or failed:
                state.events.add('sweep', edition=edition.number, removed=removed, failed=failed)
            return {'edition': edition.number, 'removed': removed, 'failed': failed,
                    'granted': granted, 'remaining': len(state.retired),
                    'charged_bytes': state.credits.bytes}
