from dataclasses import dataclass
from time import monotonic_ns
from uuid import uuid4

from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class Ticket:
    id: str
    slot_id: str
    until_ns: int


class Tickets:
    def __init__(self, state):
        self.state = state
        self.active = {}
        self.by_slot = {}

    def issue(self, name, ttl):
        with self.state.lock:
            slot = self.state.names.named(name)
            if len(self.active) >= 512:
                self.prune(monotonic_ns())
                if len(self.active) >= 512:
                    raise Refusal(429, 'ticket_limit', '读票数量已达上限。')
            ticket = Ticket(uuid4().hex, slot.id, monotonic_ns() + ttl * 1_000_000)
            self.active[ticket.id] = ticket
            self.by_slot.setdefault(slot.id, set()).add(ticket.id)
            self.state.events.add('ticket_issued', id=slot.id, ttl_ms=ttl)
            return {'ticket': ticket.id, 'id': slot.id, 'size': slot.size,
                    'sha256': slot.digest, 'ttl_ms': ttl}

    def remove(self, token):
        ticket = self.active.pop(token, None)
        if ticket is None:
            return None
        self.state.progress.forget_ticket(token)
        slot_tickets = self.by_slot[ticket.slot_id]
        slot_tickets.remove(token)
        if not slot_tickets:
            del self.by_slot[ticket.slot_id]
        return ticket

    def close(self, token):
        with self.state.lock:
            ticket = self.remove(token)
            if ticket is not None:
                self.state.events.add('ticket_closed', id=ticket.slot_id)
            return {'closed': ticket is not None}

    def require(self, token):
        ticket = self.active.get(token)
        if ticket is None or ticket.until_ns <= monotonic_ns():
            raise Refusal(404, 'ticket_missing', '读票已过期、已关闭或不存在。')
        return ticket

    def prune(self, now):
        for token, ticket in tuple(self.active.items()):
            if ticket.until_ns <= now:
                self.remove(token)
                self.state.events.add('ticket_expired', id=ticket.slot_id)

    def holdings(self, slot_id, now):
        return sum(self.active[token].until_ns > now for token in self.by_slot.get(slot_id, ()))
