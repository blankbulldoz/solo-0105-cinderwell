from dataclasses import dataclass
from time import monotonic_ns
from typing import BinaryIO

from cinderwell.control.generations import Edition
from cinderwell.store.names import Slot
from cinderwell.store.windows import Window


@dataclass(slots=True)
class Transfer:
    slot: Slot
    window: Window
    edition: Edition
    stream: BinaryIO
    started_ns: int


class Readers:
    def __init__(self, state):
        self.state = state

    def start(self, token, start, end):
        state = self.state
        with state.lock:
            ticket = state.tickets.require(token)
            slot = state.names.by_id[ticket.slot_id]
            window = Window.within(start, end, slot.size)
            edition = state.editions.current
            state.credits.enter_read(edition.values, edition.number)
            try:
                stream = state.disk.open(slot.id, window.start)
            except OSError:
                state.credits.release_read()
                raise
            slot.readers += 1
            state.events.add('read_entered', id=slot.id, edition=edition.number, size=window.size)
            return Transfer(slot, window, edition, stream, monotonic_ns())

    def finish(self, transfer, sent, result):
        state = self.state
        try:
            transfer.stream.close()
        finally:
            with state.lock:
                transfer.slot.readers -= 1
                state.credits.release_read()
                state.events.add('read_left', id=transfer.slot.id, edition=transfer.edition.number,
                                 accepted=transfer.window.size, sent=sent, result=result,
                                 elapsed_ns=monotonic_ns() - transfer.started_ns)
