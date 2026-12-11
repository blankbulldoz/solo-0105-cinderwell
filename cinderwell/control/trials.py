from dataclasses import asdict, dataclass
from threading import Event, Thread
from time import monotonic_ns
from uuid import uuid4

from cinderwell.control.policy import Policy
from cinderwell.faults import Refusal


HOLD_NS = 20_000_000
TICK_S = 0.02
HISTORY = 64


@dataclass(slots=True)
class Trial:
    """A candidate policy waiting for live occupancy to fit before it takes effect."""

    id: str
    base_edition: int
    candidate: Policy
    started_ns: int
    deadline_ns: int
    state: str = 'pending'
    satisfied_since_ns: int | None = None
    activated_ns: int | None = None
    result_edition: int | None = None
    activation_ms: float | None = None
    ended_ns: int | None = None
    end_reason: str | None = None
    end_snapshot: dict | None = None

    def both(self, charged, reads):
        return (charged <= self.candidate.limit_bytes
                and reads <= self.candidate.max_reads)

    def public(self, charged, reads, now):
        both = self.both(charged, reads)
        held_ns = None if self.satisfied_since_ns is None else max(0, now - self.satisfied_since_ns)
        result = None
        if self.result_edition is not None:
            result = {'edition': self.result_edition, 'activated_ns': self.activated_ns,
                      'activation_ms': self.activation_ms,
                      'wait_ms': round((self.activated_ns - self.started_ns) / 1_000_000, 3),
                      'charged_bytes': self.end_snapshot['charged_bytes'],
                      'active_reads': self.end_snapshot['active_reads']}
        end = None
        if self.end_reason is not None:
            end = {'reason': self.end_reason, 'at_ns': self.ended_ns, **self.end_snapshot}
        return {
            'id': self.id,
            'state': self.state,
            'base_edition': self.base_edition,
            'candidate': asdict(self.candidate),
            'started_ns': self.started_ns,
            'deadline_ns': self.deadline_ns,
            'deadline_ms': round((self.deadline_ns - self.started_ns) / 1_000_000, 3),
            'remaining_ms': (round(max(0, self.deadline_ns - now) / 1_000_000, 3)
                             if self.state == 'pending' else 0.0),
            'observed': {'charged_bytes': charged, 'active_reads': reads},
            'conditions': {
                'charged_within': charged <= self.candidate.limit_bytes,
                'reads_within': reads <= self.candidate.max_reads,
                'both': both,
                'satisfied_since_ns': self.satisfied_since_ns,
                'held_ms': None if held_ns is None else round(held_ns / 1_000_000, 3),
            },
            'result': result,
            'end': end,
        }


class Trials:
    """Bounded history of candidate policies and their transition receipts.

    Every method here is called with the service state lock held, except the
    watcher thread which takes it itself.
    """

    def __init__(self, state):
        self.state = state
        self.items = {}
        self.changed = Event()
        self.stop = Event()
        self.worker = Thread(target=self.run, name='cw-trial-watch')

    def run(self):
        while True:
            with self.state.lock:
                if self.stop.is_set():
                    return
                self.changed.clear()
                self.evaluate()
            if self.changed.wait(TICK_S):
                continue

    def close(self):
        with self.state.lock:
            self.stop.set()
            self.changed.set()
        self.worker.join()

    def start(self, expected, values, deadline_ms):
        state = self.state
        with state.lock:
            candidate = Policy.parse(values)
            if expected != state.editions.current.number:
                raise Refusal(409, 'edition_changed', '现行代次已变化，须刷新后重试。')
            if any(trial.state == 'pending' for trial in self.items.values()):
                raise Refusal(409, 'trial_pending', '已有候选在试运行，请先撤回或等待结束。')
            now = monotonic_ns()
            trial = Trial(uuid4().hex, expected, candidate, now, now + deadline_ms * 1_000_000)
            self.items[trial.id] = trial
            self._trim()
            state.events.add('trial_started', trial=trial.id, edition=expected,
                             deadline_ms=deadline_ms, candidate=asdict(candidate),
                             charged_bytes=state.credits.bytes, active_reads=state.credits.reads)
            self.changed.set()
            return trial.public(state.credits.bytes, state.credits.reads, now)

    def show(self, identity):
        state = self.state
        with state.lock:
            return self.require(identity).public(state.credits.bytes, state.credits.reads,
                                                 monotonic_ns())

    def listing(self):
        state = self.state
        with state.lock:
            now = monotonic_ns()
            return {'trials': [trial.public(state.credits.bytes, state.credits.reads, now)
                               for trial in self.items.values()]}

    def withdraw(self, identity):
        state = self.state
        with state.lock:
            trial = self.require(identity)
            if trial.state != 'pending':
                raise Refusal(409, 'trial_finished', '该候选已经结束，无法撤回。')
            now = monotonic_ns()
            self._end(trial, 'withdrawn', now)
            state.events.add('trial_withdrawn', trial=trial.id, edition=state.editions.current.number,
                             charged_bytes=state.credits.bytes, active_reads=state.credits.reads,
                             satisfied=trial.both(state.credits.bytes, state.credits.reads))
            self.changed.set()
            return trial.public(state.credits.bytes, state.credits.reads, now)

    def supersede(self, edition):
        """Retire a candidate that was pinned to an edition another publish replaced."""
        state = self.state
        changed = False
        for trial in self.items.values():
            if trial.state == 'pending' and trial.base_edition != edition:
                self._end(trial, 'superseded', monotonic_ns(), edition=edition)
                state.events.add('trial_superseded', trial=trial.id, base_edition=trial.base_edition,
                                 edition=edition)
                changed = True
        if changed:
            self.changed.set()

    def evaluate(self):
        state = self.state
        now = monotonic_ns()
        charged = state.credits.bytes
        reads = state.credits.reads
        activated = False
        for trial in tuple(self.items.values()):
            if trial.state != 'pending':
                continue
            if trial.base_edition != state.editions.current.number:
                self._end(trial, 'superseded', now, edition=state.editions.current.number)
                state.events.add('trial_superseded', trial=trial.id, base_edition=trial.base_edition,
                                 edition=state.editions.current.number)
                continue
            both = trial.both(charged, reads)
            if both:
                if trial.satisfied_since_ns is None:
                    trial.satisfied_since_ns = now
                    state.events.add('trial_satisfied', trial=trial.id, charged_bytes=charged,
                                     active_reads=reads)
                held = now - trial.satisfied_since_ns
                if held >= HOLD_NS or now >= trial.deadline_ns:
                    self._activate(trial, charged, reads, now, held)
                    activated = True
                continue
            trial.satisfied_since_ns = None
            if now >= trial.deadline_ns:
                self._end(trial, 'expired', now)
                state.events.add('trial_expired', trial=trial.id, edition=state.editions.current.number,
                                 charged_bytes=charged, active_reads=reads,
                                 candidate=asdict(trial.candidate),
                                 deadline_ms=round((trial.deadline_ns - trial.started_ns) / 1_000_000, 3))
        if activated:
            state.reaper.changed.set()
        return activated

    def _activate(self, trial, charged, reads, now, held):
        state = self.state
        edition = state.editions.update(trial.base_edition, trial.candidate)
        trial.state = 'active'
        trial.result_edition = edition.number
        trial.activated_ns = now
        trial.activation_ms = round(held / 1_000_000, 3)
        trial.end_snapshot = {'charged_bytes': charged, 'active_reads': reads,
                              'edition': edition.number, 'values': asdict(edition.values)}
        state.events.add('trial_activated', trial=trial.id, edition=edition.number,
                         charged_bytes=charged, active_reads=reads,
                         activation_ms=trial.activation_ms)

    def _end(self, trial, reason, now, edition=None):
        state = self.state
        trial.state = reason
        trial.ended_ns = now
        trial.end_reason = reason
        trial.end_snapshot = {
            'edition': state.editions.current.number if edition is None else edition,
            'charged_bytes': state.credits.bytes,
            'active_reads': state.credits.reads,
            'charged_within': state.credits.bytes <= trial.candidate.limit_bytes,
            'reads_within': state.credits.reads <= trial.candidate.max_reads,
            'values': asdict(state.editions.current.values),
        }

    def require(self, identity):
        trial = self.items.get(identity)
        if trial is None:
            raise Refusal(404, 'trial_missing', '没有这个试运行候选。')
        return trial

    def _trim(self):
        while len(self.items) > HISTORY:
            for identity, trial in self.items.items():
                if trial.state != 'pending':
                    del self.items[identity]
                    break
            else:
                return
