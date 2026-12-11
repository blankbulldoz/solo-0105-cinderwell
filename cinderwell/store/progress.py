"""Two-worker relay consumption progress.

读流端点计量的是写入套接字的字节（可能因对端断开而停在半路），它不等于下游
工人真正处理并验收的位置。本模块把工人的**分段确认**作为唯一可信的消费事实：

- 进度按读票登记，并绑定读票指向的封存槽身份；撤名、同名换内容都不会改变
  这条身份链，接班者凭原票查到的仍是原身份的进度。
- 确认可以乱序到达（第一位工人先确认 ``[0,16KiB)`` 与 ``[32,48KiB)`` 两段），
  服务端只做区间并集合并，绝不把单个确认当作单调游标覆盖。
- 可靠续读起点 ``resume`` 是从 0 开始的**已确认连续前缀**末端。任何未被确认
  覆盖的缺口都不会被越过；迟到的重复确认幂等，已确认前缀只增不退。
"""

from dataclasses import dataclass
from time import monotonic_ns

from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class AckRecord:
    seq: int
    start: int
    end: int
    worker: str | None
    key: str | None
    ns: int

    def public(self):
        return {'seq': self.seq, 'start': self.start, 'end': self.end,
                'worker': self.worker, 'key': self.key, 'ns': self.ns}


class ProgressBoard:
    """Per-ticket confirmed segment union and the contiguous relay frontier."""

    def __init__(self, state):
        self.state = state
        # ticket token -> board dict (plain state, always touched under state.lock)
        self.boards = {}
        self._ack_seq = 0

    # ------------------------------------------------------------------ lookup
    def _board(self, token, *, create=False):
        ticket = self.state.tickets.require(token)
        board = self.boards.get(token)
        if board is None:
            if not create:
                raise Refusal(404, 'progress_missing', '该读票还没有消费进度，请先登记分段确认。')
            slot = self.state.names.by_id[ticket.slot_id]
            board = {
                'ticket': token,
                'slot_id': ticket.slot_id,
                'size': slot.size,
                'digest': slot.digest,
                'intervals': [],          # merged disjoint confirmed [start,end)
                'acks': [],               # AckRecord list
                'keys': {},               # idempotency key -> ack seq
                'created_ns': monotonic_ns(),
            }
            self.boards[token] = board
        elif board['slot_id'] != ticket.slot_id:
            # 票据与进度的身份绑定必须始终一致（防御性）。
            raise Refusal(409, 'progress_identity', '消费进度与读票绑定的槽身份不一致。')
        return board, ticket

    @staticmethod
    def _merge(intervals, start, end):
        """Insert [start,end) into sorted disjoint intervals, merging overlap/adjacent."""
        merged = []
        placed = False
        for left, right in intervals:
            if right < start:
                merged.append((left, right))
            elif left > end:
                if not placed:
                    merged.append((start, end))
                    placed = True
                merged.append((left, right))
            else:
                start = min(start, left)
                end = max(end, right)
        if not placed:
            merged.append((start, end))
        merged.sort()
        return merged

    @staticmethod
    def _frontier(intervals, size):
        """End of the longest confirmed prefix starting at 0, plus uncovered gaps."""
        resume = 0
        for start, end in intervals:
            if start <= resume:
                if end > resume:
                    resume = end
            else:
                break
        gaps = []
        cursor = 0
        for start, end in intervals:
            if start > cursor:
                gaps.append((cursor, start))
            cursor = max(cursor, end)
        if cursor < size:
            gaps.append((cursor, size))
        covered = sum(end - start for start, end in intervals)
        return resume, gaps, covered

    def public_snapshot(self, board):
        intervals = [(a, b) for a, b in board['intervals']]
        resume, gaps, covered = self._frontier(intervals, board['size'])
        return {
            'ticket': board['ticket'],
            'id': board['slot_id'],
            'size': board['size'],
            'sha256': board['digest'],
            'resume': resume,
            'contiguous_end': resume,
            'complete': resume == board['size'] and covered == board['size'],
            'confirmed': [{'start': a, 'end': b} for a, b in intervals],
            'gaps': [{'start': a, 'end': b} for a, b in gaps],
            'acked_bytes': covered,
            'ack_count': len(board['acks']),
            'acks': [ack.public() for ack in board['acks']],
        }

    def snapshot(self, token):
        with self.state.lock:
            board, _ticket = self._board(token, create=True)
            return self.public_snapshot(board)

    def list_snapshots(self):
        with self.state.lock:
            return [self.public_snapshot(board) for board in self.boards.values()]

    # ------------------------------------------------------------------ acks
    def _validate_range(self, value, size):
        if not isinstance(value, dict):
            raise Refusal(400, 'bad_ack', '确认须包含 start 与 end 整数。')
        start, end = value.get('start'), value.get('end')
        if type(start) is not int or type(end) is not int:
            raise Refusal(400, 'bad_ack_range', 'start 与 end 须为整数字节坐标。')
        if not 0 <= start < end <= size:
            raise Refusal(400, 'ack_range',
                          f'确认区间须满足 0 <= start < end <= {size}。')
        worker = value.get('worker')
        if worker is not None and (not isinstance(worker, str) or not 1 <= len(worker) <= 64):
            raise Refusal(400, 'bad_worker', 'worker 须为 1 至 64 字符的工人标识。')
        key = value.get('key')
        if key is not None and (not isinstance(key, str) or not 1 <= len(key) <= 128):
            raise Refusal(400, 'bad_ack_key', 'key 须为 1 至 128 字符的幂等键。')
        return start, end, worker, key

    def acknowledge(self, token, payload):
        """Record one segment confirmation. Returns (snapshot, record, replayed)."""
        with self.state.lock:
            board, _ticket = self._board(token, create=True)
            start, end, worker, key = self._validate_range(payload, board['size'])
            if key is not None and key in board['keys']:
                seq = board['keys'][key]
                record = next(ack for ack in board['acks'] if ack.seq == seq)
                return self.public_snapshot(board), record.public(), True
            self._ack_seq += 1
            record = AckRecord(self._ack_seq, start, end, worker, key, monotonic_ns())
            board['acks'].append(record)
            if key is not None:
                board['keys'][key] = record.seq
            before = self.public_snapshot(board)['resume']
            board['intervals'] = self._merge(board['intervals'], start, end)
            after_snapshot = self.public_snapshot(board)
            after = after_snapshot['resume']
            self.state.events.add(
                'progress_acked', id=board['slot_id'], ticket=token,
                ack_seq=record.seq, start=start, end=end, worker=worker,
                resume=after, prefix_advanced=after > before)
            return after_snapshot, record.public(), False

    def acknowledge_batch(self, token, segments):
        """Apply several segment confirmations atomically under one state lock."""
        if not isinstance(segments, list) or not 1 <= len(segments) <= 64:
            raise Refusal(400, 'bad_ack_batch', 'segments 须为 1 至 64 个区间确认。')
        results = []
        with self.state.lock:
            board, _ticket = self._board(token, create=True)
            for item in segments:
                start, end, worker, key = self._validate_range(item, board['size'])
                if key is not None and key in board['keys']:
                    seq = board['keys'][key]
                    record = next(ack for ack in board['acks'] if ack.seq == seq)
                    results.append({'ack': record.public(), 'replayed': True})
                    continue
                self._ack_seq += 1
                record = AckRecord(self._ack_seq, start, end, worker, key, monotonic_ns())
                board['acks'].append(record)
                if key is not None:
                    board['keys'][key] = record.seq
                board['intervals'] = self._merge(board['intervals'], start, end)
                results.append({'ack': record.public(), 'replayed': False})
            snapshot = self.public_snapshot(board)
            self.state.events.add('progress_ack_batch', id=board['slot_id'], ticket=token,
                                  count=len(segments), resume=snapshot['resume'])
            return snapshot, results

    def forget_ticket(self, token):
        """Drop progress when a ticket is removed (close/expire pruning)."""
        self.boards.pop(token, None)
