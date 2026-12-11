"""组合交付凭证：把多张源读票上的指定区间按提交顺序装订成一张票。

组合凭证不复制字节、不增加声明占额。它在签发时把每个片段固化为
``(槽身份, 源内起点, 源内终点)``，并像读票持有槽身份一样钉住这些槽，
因此签发之后的撤名、同名换字节、源票关闭都不会改变组合交付的内容；
槽文件在组合凭证有效或其读流在途期间不会被回收。
"""
from dataclasses import dataclass
from time import monotonic_ns
from uuid import uuid4

from cinderwell.faults import Refusal
from cinderwell.store.windows import Window

COMPOSITE_TTL_MIN = 100
COMPOSITE_TTL_MAX = 60000
MAX_PARTS = 32
MAX_ACTIVE = 256


@dataclass(frozen=True, slots=True)
class CompositePart:
    slot_id: str
    start: int
    end: int
    offset: int

    @property
    def size(self):
        return self.end - self.start


@dataclass(frozen=True, slots=True)
class Composite:
    id: str
    parts: tuple[CompositePart, ...]
    size: int
    digest: str
    ttl_ms: int
    until_ns: int
    created_ns: int


class Composites:
    def __init__(self, state):
        self.state = state
        self.active = {}
        self.by_slot = {}
        self.known = set()

    def issue(self, ttl_ms, parts):
        """原子签发：任一源票失效或区间越界则整体拒绝，不留凭证。"""
        state = self.state
        now = monotonic_ns()
        with state.lock:
            if len(self.active) >= MAX_ACTIVE:
                self.prune(now)
                if len(self.active) >= MAX_ACTIVE:
                    raise Refusal(429, 'composite_limit', '组合凭证数量已达上限。')
            if not isinstance(parts, list) or not 1 <= len(parts) <= MAX_PARTS:
                raise Refusal(400, 'composite_parts',
                              f'组合交付须包含 1 至 {MAX_PARTS} 个有序片段。')
            plan = []
            source_tokens = []
            total = 0
            for item in parts:
                token = item['ticket']
                # 源票必须在签发瞬间有效；失效（关闭/过期/不存在）直接拒绝。
                ticket = state.tickets.require(token)
                slot = state.names.by_id.get(ticket.slot_id)
                if slot is None:
                    raise Refusal(404, 'source_missing', '源票绑定的槽身份已不存在。')
                window = Window.within(item['start'], item['end'], slot.size)
                plan.append((slot.id, window.start, window.end, total))
                source_tokens.append(token)
                total += window.size
            frozen = tuple(CompositePart(slot_id, start, end, offset)
                           for slot_id, start, end, offset in plan)
            ranges = [(slot_id, start, end) for slot_id, start, end, _ in plan]

        # 摘要按提交顺序覆盖全部区间；磁盘 I/O 不持有状态锁（与封存一致）。
        try:
            digest = state.disk.hash_ranges(ranges)
        except OSError as exc:
            raise Refusal(503, 'volume_error', '组合摘要计算时暂存介质读取失败。') from exc

        # 提交前再确认所有源票仍然有效，然后一次性发布凭证。
        with state.lock:
            for token, (slot_id, start, end, _offset) in zip(source_tokens, plan):
                ticket = state.tickets.require(token)
                if ticket.slot_id != slot_id or slot_id not in state.names.by_id:
                    raise Refusal(409, 'composite_source_changed',
                                  '签发期间源片段身份发生变化，组合凭证未签发。')
            composite = Composite(uuid4().hex, frozen, total, digest, ttl_ms,
                                  monotonic_ns() + ttl_ms * 1_000_000, monotonic_ns())
            self.active[composite.id] = composite
            self.known.add(composite.id)
            for part in frozen:
                self.by_slot.setdefault(part.slot_id, set()).add(composite.id)
            state.events.add('composite_issued', id=composite.id, size=total,
                             parts=len(frozen), digest=digest, ttl_ms=ttl_ms)
            return self.public_locked(composite)

    def require(self, token):
        composite = self.active.get(token)
        if composite is None or composite.until_ns <= monotonic_ns():
            raise Refusal(404, 'composite_missing',
                          '组合凭证已过期、已关闭或不存在。')
        return composite

    def describe(self, token):
        with self.state.lock:
            composite = self.require(token)
            return self.public_locked(composite)

    def knows(self, token):
        with self.state.lock:
            # 关闭/过期后仍可识别为组合凭证，以便统一返回组合凭证的拒绝码。
            return token in self.known

    def close(self, token):
        with self.state.lock:
            composite = self.active.pop(token, None)
            if composite is None:
                return {'closed': False}
            for part in composite.parts:
                refs = self.by_slot.get(part.slot_id)
                if refs is None:
                    continue
                refs.discard(token)
                if not refs:
                    del self.by_slot[part.slot_id]
            self.state.events.add('composite_closed', id=token, parts=len(composite.parts))
            return {'closed': True}

    def prune(self, now):
        for token, composite in tuple(self.active.items()):
            if composite.until_ns <= now:
                self.active.pop(token, None)
                for part in composite.parts:
                    refs = self.by_slot.get(part.slot_id)
                    if refs is None:
                        continue
                    refs.discard(token)
                    if not refs:
                        del self.by_slot[part.slot_id]
                self.state.events.add('composite_expired', id=token,
                                      parts=len(composite.parts))

    def holdings(self, slot_id, now):
        return sum(1 for token in self.by_slot.get(slot_id, ())
                   if (composite := self.active.get(token)) is not None
                   and composite.until_ns > now)

    def public_locked(self, composite):
        state = self.state
        parts = []
        for index, part in enumerate(composite.parts):
            slot = state.names.by_id.get(part.slot_id)
            parts.append({
                'index': index,
                'slot': part.slot_id,
                'name': slot.name if slot is not None else None,
                'start': part.start,
                'end': part.end,
                'offset': part.offset,
                'size': part.size,
                'source_sha256': slot.digest if slot is not None else None,
            })
        return {
            'composite': composite.id,
            'ticket': composite.id,
            'size': composite.size,
            'sha256': composite.digest,
            'ttl_ms': composite.ttl_ms,
            'parts': parts,
            'seams': [part.offset for part in composite.parts[1:]],
        }

    def summaries(self):
        with self.state.lock:
            return self.summaries_locked(monotonic_ns())

    def summaries_locked(self, now):
        return [self.public_locked(composite) for composite in self.active.values()
                if composite.until_ns > now]
