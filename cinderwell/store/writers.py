from cinderwell.faults import Refusal
from cinderwell.store.names import Slot


class Writers:
    def __init__(self, state):
        self.state = state

    def start(self, name, size):
        state = self.state
        slot = Slot.create(name, size)
        with state.lock:
            if name in state.names.visible:
                raise Refusal(409, 'name_taken', '这个名字目前已被一个槽占用。')
            state.credits.require_slot(size, state.editions.current.values,
                                       state.reservations.held())
            state.disk.create(slot.id)
            state.names.insert(slot)
            state.credits.reserve(size)
            state.events.add('draft_opened', id=slot.id, size=size)
            return slot.public()

    def claim_append(self, identity, offset, size):
        with self.state.lock:
            slot = self.state.names.draft(identity)
            if offset != slot.written or size + offset > slot.size:
                raise Refusal(409, 'write_position', f'当前已接纳 {slot.written} 字节，请核对偏移和长度。')
            slot.busy = True
            return slot

    def append(self, identity, offset, content):
        state = self.state
        slot = self.claim_append(identity, offset, len(content))
        try:
            state.disk.append(identity, offset, content)
        except OSError:
            repaired = False
            try:
                state.disk.truncate(identity, offset)
                repaired = True
            finally:
                with state.lock:
                    slot.busy = False
                    if not repaired:
                        state.detach(slot, 'draft_failed')
            raise
        with state.lock:
            slot.written += len(content)
            slot.busy = False
            state.events.add('append_committed', id=identity, offset=offset, size=len(content))
            return slot.public()

    def seal(self, identity):
        state = self.state
        with state.lock:
            slot = state.names.draft(identity)
            if slot.written != slot.size:
                raise Refusal(409, 'incomplete', '草稿尚未接纳完整声明长度。')
            slot.busy = True
        try:
            digest = state.disk.seal(identity)
        except OSError:
            with state.lock:
                slot.busy = False
            raise
        with state.lock:
            slot.busy = False
            slot.digest = digest
            slot.state = 'sealed'
            state.events.add('slot_sealed', id=identity, digest=digest)
            return slot.public()

    def abort(self, identity):
        with self.state.lock:
            return self.state.detach(self.state.names.draft(identity), 'draft_aborted')
