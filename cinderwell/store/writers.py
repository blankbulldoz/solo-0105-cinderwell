from cinderwell.faults import Refusal
from cinderwell.store.names import Slot


class Writers:
    """Draft acceptance over a spool file.

    A draft may receive segments in any order. Coverage tracks which byte
    ranges are already durable; the externally visible progress is only the
    contiguous prefix, so a sequential client sees exactly the old behavior.
    Segments overlapping durable bytes must agree with them byte for byte:
    identical overlap is idempotent, contradictory overlap refuses the whole
    append without writing anything.
    """

    def __init__(self, state):
        self.state = state

    def start(self, name, size):
        state = self.state
        slot = Slot.create(name, size)
        with state.lock:
            if name in state.names.visible:
                raise Refusal(409, 'name_taken', '这个名字目前已被一个槽占用。')
            state.credits.require_slot(size, state.editions.current.values)
            state.disk.create(slot.id)
            state.names.insert(slot)
            state.credits.reserve(size)
            state.events.add('draft_opened', id=slot.id, size=size)
            return slot.public()

    def _check(self, slot, offset, length):
        if type(offset) is not int or type(length) is not int:
            raise Refusal(400, 'write_position', '偏移须为非负整数。')
        if length <= 0:
            raise Refusal(400, 'write_position', '单段须至少 1 字节。')
        if offset < 0 or offset + length > slot.size:
            raise Refusal(409, 'write_position',
                          f'该段须完整落在声明长度 {slot.size} 字节内。')

    def claim_append(self, identity, offset, size):
        with self.state.lock:
            slot = self.state.names.draft(identity)
            self._check(slot, offset, size)
            slot.busy = True
            return slot

    def _inspect(self, slot, offset, content):
        """Compare an incoming segment with durable bytes it overlaps.

        Runs while the slot is busy, so its coverage cannot change under us.
        Returns the contradictions (if any) and the durable bytes that would
        be overwritten, which the failure path uses to restore the spool.
        """
        end = offset + len(content)
        found, held = [], []
        for start, stop in slot.coverage.ranges(offset, end):
            data = self.state.disk.existing(slot.id, start, stop)
            held.append((start, data))
            if data != content[start - offset:stop - offset]:
                found.append({'offset': start, 'end': stop})
        return found, held

    def append(self, identity, offset, content):
        state = self.state
        slot = self.claim_append(identity, offset, len(content))
        try:
            conflicts, held = self._inspect(slot, offset, content)
        except OSError:
            with state.lock:
                slot.busy = False
            raise
        if conflicts:
            with state.lock:
                slot.busy = False
                state.events.add('append_refused', id=identity, offset=offset,
                                 size=len(content), conflicts=conflicts)
            raise Refusal(409, 'content_conflict',
                          '该段与已接纳字节在重叠区间上内容不一致，整次追加未写入。',
                          conflicts=conflicts)
        before = state.disk.length(identity)
        try:
            state.disk.append(identity, offset, content)
        except OSError:
            repaired = state.disk.restore(identity, before, held)
            with state.lock:
                slot.busy = False
                if not repaired:
                    state.detach(slot, 'draft_failed')
            raise
        with state.lock:
            slot.coverage.add(offset, offset + len(content))
            slot.written = slot.coverage.prefix()
            slot.busy = False
            state.events.add('append_committed', id=identity, offset=offset, size=len(content),
                             covered=slot.coverage.count, written=slot.written)
            return slot.public()

    def seal(self, identity):
        state = self.state
        with state.lock:
            slot = state.names.draft(identity)
            prefix = slot.coverage.prefix()
            if prefix != slot.size:
                raise Refusal(409, 'incomplete',
                              f'草稿尚未接纳完整声明长度，连续前缀缺 {slot.size - prefix} 字节。')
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
