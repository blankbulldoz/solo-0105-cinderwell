import hashlib

from cinderwell.faults import Refusal
from cinderwell.store.names import Slot
from cinderwell.store.receipts import (
    ACCEPTED,
    CONTENDED,
    REJECTED,
    REUSED,
)


class Writers:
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

    def claim_append(self, identity, offset, size):
        with self.state.lock:
            slot = self.state.names.draft(identity)
            if offset != slot.written or size + offset > slot.size:
                raise Refusal(409, 'write_position', f'当前已接纳 {slot.written} 字节，请核对偏移和长度。')
            slot.busy = True
            return slot

    def append(self, identity, offset, content, request_id=None):
        if request_id is None:
            return self._append_plain(identity, offset, content)
        return self._append_with_receipt(identity, offset, content, request_id)

    # ------------------------------------------------------- legacy path (no id)
    def _append_plain(self, identity, offset, content):
        state = self.state
        slot = self.claim_append(identity, offset, len(content))
        self._write_segment(slot, identity, offset, content)
        with state.lock:
            slot.written += len(content)
            slot.busy = False
            state.events.add('append_committed', id=identity, offset=offset, size=len(content))
            return slot.public()

    # --------------------------------------------- credentialed path (r004)
    def _append_with_receipt(self, identity, offset, content, key):
        state = self.state
        ledger = state.receipts
        digest = hashlib.sha256(content).hexdigest()
        length = len(content)

        existing = ledger.lookup(key)
        if existing is not None:
            same_binding = (
                existing['slot_id'] == identity
                and existing['offset'] == offset
                and existing['length'] == length
                and existing['sha256'] == digest
            )
            if same_binding and existing['state'] == ACCEPTED:
                # 原请求的重放：凭身份取回同一份已落盘结果，绝不重复写。
                view = ledger.record_replay(key)
                state.events.add('receipt_replayed', request_id=key, id=identity,
                                 offset=offset, size=length)
                slot = state.names.by_id.get(identity)
                with state.lock:
                    payload = slot.public() if slot is not None else {'id': identity}
                payload['request_id'] = key
                payload['receipt_id'] = key
                payload['idempotent_replay'] = True
                payload['receipt'] = self._receipt_brief(view)
                return payload
            if not same_binding:
                # 同一请求标识绑定了另一段内容（无论原凭证是 accepted 还是
                # contended）：标识复用，拒绝且不改写原凭证。
                ledger.record_reuse(key, identity, offset=offset, length=length, digest=digest)
                state.events.add('receipt_reused', request_id=key, id=identity,
                                 offset=offset, bound_sha256=existing['sha256'],
                                 observed_sha256=digest)
                view = ledger.credential_view(key)
                raise Refusal(
                    409, 'request_reused',
                    '该请求标识已绑定另一段字节，标识复用已被拒绝；新请求请使用新的请求标识。',
                    headers={'X-Cinder-Receipt-Outcome': REUSED, 'X-Cinder-Request-Id': key},
                    details={'request_id': key, 'receipt': self._receipt_brief(view)})
            # 同一绑定但原凭证非 accepted（争用失败/被拒绝）：重新走偏移竞争，
            # 以当前进度给出准确的冲突结论并追加尝试记录。

        # 新身份（或仅有争用/失败记录的身份）：走与普通追加相同的偏移竞争。
        try:
            slot = self.claim_append(identity, offset, length)
        except Refusal as exc:
            observed = self._observed_written(identity)
            contended = exc.code in ('write_position', 'draft_busy')
            outcome = CONTENDED if contended else REJECTED
            view = ledger.record_failure(
                key, identity, offset=offset, length=length, digest=digest,
                outcome=outcome, reason=exc.code, status=exc.status,
                observed_written=observed)
            state.events.add(
                'receipt_contended' if contended else 'receipt_rejected',
                request_id=key, id=identity, offset=offset, reason=exc.code,
                observed_written=observed)
            raise Refusal(
                exc.status, exc.code, str(exc),
                headers={'X-Cinder-Receipt-Outcome': outcome,
                         'X-Cinder-Request-Id': key},
                details={'request_id': key, 'receipt': self._receipt_brief(view)}) from exc

        try:
            self._write_segment(slot, identity, offset, content)
        except OSError as exc:
            view = ledger.record_failure(
                key, identity, offset=offset, length=length, digest=digest,
                outcome=REJECTED, reason='volume_error', status=503,
                observed_written=slot.written)
            state.events.add('receipt_rejected', request_id=key, id=identity,
                             offset=offset, reason='volume_error')
            raise Refusal(503, 'volume_error', '暂存介质当前无法完成操作。',
                          details={'request_id': key,
                                   'receipt': self._receipt_brief(view)}) from exc

        with state.lock:
            slot.written += length
            slot.busy = False
            state.events.add('append_committed', id=identity, offset=offset, size=length)
            view = ledger.record_accepted(key, slot=slot, offset=offset,
                                         length=length, digest=digest)
            state.events.add('receipt_accepted', request_id=key, id=identity,
                              offset=offset, size=length, sha256=digest, seq=view['seq'])
            payload = slot.public()
        payload['request_id'] = key
        payload['receipt_id'] = key
        payload['idempotent_replay'] = False
        payload['receipt'] = self._receipt_brief(view)
        return payload

    # ----------------------------------------------------------------- helpers
    def _write_segment(self, slot, identity, offset, content):
        """Write one segment; on OSError repair the prefix and clear busy."""
        state = self.state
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

    def _observed_written(self, identity):
        slot = self.state.names.by_id.get(identity)
        if slot is None:
            return None
        with self.state.lock:
            return slot.written

    @staticmethod
    def _receipt_brief(view):
        if view is None:
            return None
        return {
            'request_id': view['request_id'],
            'state': view['state'],
            'receipt_state': view['state'],
            'outcome': view['outcome'],
            'valid': view['valid'],
            'slot_id': view['slot_id'],
            'offset': view['offset'],
            'length': view['length'],
            'sha256': view['sha256'],
            'written': view['written'],
            'reason': view['reason'],
            'replay_count': view['replay_count'],
        }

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
