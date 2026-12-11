"""可查询的分段写入凭证（r004）。

每个携带请求身份的追加请求都会留下不可变的尝试记录（attempt row）。
同一请求身份在账本中另有一份权威凭证（credential）：

- ``accepted``  原请求已被接纳并落盘，重放同一身份+同一绑定只返回原结果；
- ``contended`` 请求完整送达，但在偏移竞争中落败（偏移冲突或在写忙碌）；
- ``rejected``  请求完整送达，但因草稿缺失、介质错误等被拒绝；
- ``incomplete`` 请求体只送了一部分连接即断开，只留尝试痕迹，不生成凭证。

复用已接纳身份提交不同绑定（内容/偏移/槽）一律记为 ``reused`` 并拒绝，
原凭证保持不变。账本只在进程生命周期内有效，与槽身份一致。
"""
from collections import deque
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic_ns

ACCEPTED = 'accepted'
REPLAYED = 'replayed'
CONTENDED = 'contended'
REUSED = 'reused'
INCOMPLETE = 'incomplete'
REJECTED = 'rejected'

ATTEMPT_OUTCOMES = (ACCEPTED, REPLAYED, CONTENDED, REUSED, INCOMPLETE, REJECTED)
CREDENTIAL_STATES = (ACCEPTED, CONTENDED, REJECTED)

MAX_ATTEMPTS = 4096
MAX_CREDENTIALS = 2048
MAX_HISTORY_PER_KEY = 32


@dataclass(slots=True)
class Credential:
    request_id: str
    slot_id: str
    offset: int
    length: int
    sha256: str | None
    state: str
    reason: str | None = None
    status: int = 200
    observed_written: int | None = None
    written_after: int | None = None
    seq: int = 0
    created_ns: int = 0
    updated_ns: int = 0
    replay_count: int = 0
    last_outcome: str = ACCEPTED
    attempts: list = field(default_factory=list)
    reuse_attempts: list = field(default_factory=list)


class ReceiptLedger:
    def __init__(self, max_attempts=MAX_ATTEMPTS, max_credentials=MAX_CREDENTIALS):
        self._lock = Lock()
        self._seq = 0
        self._attempts = deque(maxlen=max_attempts)
        self._credentials = {}
        self._max_credentials = max_credentials

    # ------------------------------------------------------------------ rows
    def _row(self, *, request_id, slot_id, outcome, status, offset=None, length=None,
             sha256=None, reason=None, observed_written=None, replay=False,
             declared=None, received=None, bound_sha256=None):
        self._seq += 1
        return {
            'seq': self._seq,
            'ns': monotonic_ns(),
            'kind': 'write_receipt',
            'request_id': request_id,
            'slot_id': slot_id,
            'outcome': outcome,
            'status': status,
            'offset': offset,
            'length': length,
            'sha256': sha256,
            'reason': reason,
            'observed_written': observed_written,
            'replay': replay,
            'declared': declared,
            'received': received,
            'bound_sha256': bound_sha256,
        }

    def _append_row(self, row):
        self._attempts.append(row)
        cred = self._credentials.get(row['request_id'])
        if cred is not None:
            cred.attempts.append(row)
            del cred.attempts[:-MAX_HISTORY_PER_KEY]
            if row['outcome'] == REUSED:
                cred.reuse_attempts.append(row)
                del cred.reuse_attempts[:-MAX_HISTORY_PER_KEY]

    # ------------------------------------------------------------- writers API
    def lookup(self, request_id):
        """Return the credential's binding snapshot, or ``None``."""
        with self._lock:
            cred = self._credentials.get(request_id)
            if cred is None:
                return None
            return {
                'request_id': cred.request_id,
                'slot_id': cred.slot_id,
                'offset': cred.offset,
                'length': cred.length,
                'sha256': cred.sha256,
                'state': cred.state,
                'replay_count': cred.replay_count,
            }

    def record_incomplete(self, request_id, slot_id, *, offset, declared, received,
                          prefix_sha256=None):
        """A truncated transport attempt never becomes a credential."""
        with self._lock:
            row = self._row(request_id=request_id, slot_id=slot_id, outcome=INCOMPLETE,
                            status=400, offset=offset, length=declared,
                            sha256=prefix_sha256, reason='short_body',
                            declared=declared, received=received)
            self._append_row(row)
            return dict(row)

    def record_accepted(self, request_id, slot, *, offset, length, digest):
        with self._lock:
            row = self._row(request_id=request_id, slot_id=slot.id, outcome=ACCEPTED,
                            status=200, offset=offset, length=length, sha256=digest,
                            observed_written=slot.written)
            cred = self._credentials.get(request_id)
            if cred is None:
                cred = Credential(request_id=request_id, slot_id=slot.id, offset=offset,
                                   length=length, sha256=digest, state=ACCEPTED,
                                   status=200, seq=row['seq'], created_ns=row['ns'],
                                   updated_ns=row['ns'], written_after=slot.written,
                                   last_outcome=ACCEPTED)
                # Reattach earlier transport traces (e.g. a truncated first try).
                cred.attempts = [r for r in self._attempts
                                 if r['request_id'] == request_id][-MAX_HISTORY_PER_KEY:]
                self._credentials[request_id] = cred
                self._evict_if_needed()
            else:
                cred.slot_id = slot.id
                cred.offset = offset
                cred.length = length
                cred.sha256 = digest
                cred.state = ACCEPTED
                cred.reason = None
                cred.status = 200
                cred.written_after = slot.written
                cred.observed_written = slot.written
                cred.updated_ns = row['ns']
                cred.last_outcome = ACCEPTED
            self._append_row(row)
            return self._view_locked(cred)

    def record_failure(self, request_id, slot_id, *, offset, length, digest, outcome,
                        reason, status, observed_written):
        """Record a fully received but non-admitted request.

        An already accepted credential is never downgraded; the extra row is
        still kept as the attempt history of that identity.
        """
        with self._lock:
            row = self._row(request_id=request_id, slot_id=slot_id, outcome=outcome,
                            status=status, offset=offset, length=length, sha256=digest,
                            reason=reason, observed_written=observed_written)
            cred = self._credentials.get(request_id)
            if cred is None:
                cred = Credential(request_id=request_id, slot_id=slot_id, offset=offset,
                                  length=length, sha256=digest, state=outcome,
                                  reason=reason, status=status,
                                  observed_written=observed_written, seq=row['seq'],
                                  created_ns=row['ns'], updated_ns=row['ns'],
                                  last_outcome=outcome)
                cred.attempts = [r for r in self._attempts
                                 if r['request_id'] == request_id][-MAX_HISTORY_PER_KEY:]
                self._credentials[request_id] = cred
                self._evict_if_needed()
            elif cred.state != ACCEPTED:
                cred.slot_id = slot_id
                cred.offset = offset
                cred.length = length
                cred.sha256 = digest
                cred.state = outcome
                cred.reason = reason
                cred.status = status
                cred.observed_written = observed_written
                cred.updated_ns = row['ns']
                cred.last_outcome = outcome
            self._append_row(row)
            return self._view_locked(cred)

    def record_replay(self, request_id):
        with self._lock:
            cred = self._credentials[request_id]
            cred.replay_count += 1
            cred.updated_ns = monotonic_ns()
            cred.last_outcome = REPLAYED
            row = self._row(request_id=request_id, slot_id=cred.slot_id,
                            outcome=REPLAYED, status=200, offset=cred.offset,
                            length=cred.length, sha256=cred.sha256, replay=True,
                            observed_written=cred.written_after)
            self._append_row(row)
            return self._view_locked(cred)

    def record_reuse(self, request_id, slot_id, *, offset, length, digest):
        with self._lock:
            cred = self._credentials.get(request_id)
            bound = cred.sha256 if cred is not None else None
            row = self._row(request_id=request_id, slot_id=slot_id, outcome=REUSED,
                            status=409, offset=offset, length=length, sha256=digest,
                            reason='request_reused', bound_sha256=bound)
            self._append_row(row)
            return dict(row)

    def accepted_covering(self, slot_id, offset, length):
        """Find the admitted credential that owns the same byte range."""
        with self._lock:
            exact = None
            containing = None
            for cred in self._credentials.values():
                if cred.state != ACCEPTED or cred.slot_id != slot_id or cred.sha256 is None:
                    continue
                if cred.offset == offset and cred.length == length:
                    exact = cred
                    break
                if cred.offset <= offset and cred.offset + cred.length >= offset + length:
                    containing = cred
            cred = exact or containing
            if cred is None:
                return None
            return {'request_id': cred.request_id, 'slot_id': cred.slot_id,
                    'offset': cred.offset, 'length': cred.length,
                    'sha256': cred.sha256, 'state': ACCEPTED}

    # ------------------------------------------------------------- queries API
    def credential_view(self, request_id):
        with self._lock:
            cred = self._credentials.get(request_id)
            return self._view_locked(cred) if cred is not None else None

    def collection(self, *, after=0, slot_id=None, outcome=None, request_id=None):
        with self._lock:
            oldest = self._attempts[0]['seq'] if self._attempts else 1
            rows = []
            for row in self._attempts:
                if row['seq'] <= after:
                    continue
                if slot_id is not None and row['slot_id'] != slot_id:
                    continue
                if outcome is not None and row['outcome'] != outcome:
                    continue
                if request_id is not None and row['request_id'] != request_id:
                    continue
                rows.append(dict(row))
            credentials = []
            for cred in self._credentials.values():
                if slot_id is not None and cred.slot_id != slot_id:
                    continue
                if request_id is not None and cred.request_id != request_id:
                    continue
                # 凭证的权威状态只有 accepted/contended/rejected；
                # replayed/reused/incomplete 是尝试账本里的结果类别。
                if outcome is not None and cred.state != outcome:
                    continue
                credentials.append(self._view_locked(cred))
            return {'latest': self._seq, 'after': after,
                    'gap': after < oldest - 1, 'attempts': rows, 'credentials': credentials}

    # ----------------------------------------------------------------- helpers
    def _evict_if_needed(self):
        while len(self._credentials) > self._max_credentials:
            oldest_key = next(iter(self._credentials))
            del self._credentials[oldest_key]

    def _view_locked(self, cred):
        return {
            'request_id': cred.request_id,
            'receipt_id': cred.request_id,
            'state': cred.state,
            'receipt_state': cred.state,
            'outcome': cred.last_outcome,
            'valid': cred.state == ACCEPTED,
            'slot_id': cred.slot_id,
            'slot': {'id': cred.slot_id},
            'offset': cred.offset,
            'length': cred.length,
            'sha256': cred.sha256,
            'written': cred.written_after if cred.state == ACCEPTED else cred.observed_written,
            'written_after': cred.written_after,
            'observed_written': cred.observed_written,
            'reason': cred.reason,
            'status': cred.status,
            'seq': cred.seq,
            'created_ns': cred.created_ns,
            'updated_ns': cred.updated_ns,
            'replay_count': cred.replay_count,
            'attempts': [dict(row) for row in cred.attempts],
            'reuse_attempts': [dict(row) for row in cred.reuse_attempts],
        }
