from dataclasses import dataclass
from uuid import uuid4

from cinderwell.faults import Refusal
from cinderwell.store.names import Slot


@dataclass(slots=True)
class Reservation:
    id: str
    wants: list
    need: int
    earmarked: int = 0
    state: str = 'waiting'
    drafts: list | None = None


class Reservations:
    """整批预约：一组槽要么整批发出，要么继续等待，等待中可以取消。

    create/cancel/info/overview 自行取锁；held/earn/grant_pass 由已持锁的
    调用方（接纳、回收、撤名、发布）驱动。回收释放的字节按到达顺序记为等待
    预约的账面保留，后续接纳只能动用未被保留的余量。
    """

    MAX_GROUP = 64
    MAX_WAITING = 64
    MAX_KEPT = 256

    def __init__(self, state):
        self.state = state
        self.waiting = []
        self.by_id = {}
        self.finished = []

    @staticmethod
    def parse(group):
        if not isinstance(group, list) or not 1 <= len(group) <= Reservations.MAX_GROUP:
            raise Refusal(400, 'bad_group', '整批预约须为 1 至 64 个槽。')
        wants, seen = [], set()
        for item in group:
            if not isinstance(item, dict) or set(item) != {'name', 'size'}:
                raise Refusal(400, 'bad_fields', '每个槽须且只须带 name 与 size。')
            slot = Slot.create(item['name'], item['size'])
            if slot.name in seen:
                raise Refusal(400, 'bad_name', '同组槽名必须互不相同。')
            seen.add(slot.name)
            wants.append((slot.name, slot.size))
        return wants

    def create(self, group):
        wants = self.parse(group)
        with self.state.lock:
            if len(self.waiting) >= self.MAX_WAITING:
                raise Refusal(429, 'reservation_limit', '等待中的整批预约过多，请稍后再试。')
            reservation = Reservation(uuid4().hex, wants, sum(size for _, size in wants))
            self.waiting.append(reservation)
            self.by_id[reservation.id] = reservation
            self.state.events.add('reservation_queued', id=reservation.id,
                                  need=reservation.need, count=len(wants))
            self.prune()
            self.grant_pass()
            return self.view(reservation)

    def cancel(self, identity):
        with self.state.lock:
            reservation = self.known(identity)
            if reservation.state == 'granted':
                raise Refusal(409, 'reservation_granted', '草稿已整批发出，请逐个槽处理。')
            if reservation.state == 'waiting':
                reservation.state = 'cancelled'
                self.waiting.remove(reservation)
                self.finished.append(reservation.id)
                self.state.events.add('reservation_cancelled', id=reservation.id)
                self.grant_pass()
            return self.view(reservation)

    def info(self, identity):
        with self.state.lock:
            return self.view(self.known(identity))

    def overview(self):
        with self.state.lock:
            return {'held': self.held(), 'tracked': len(self.by_id),
                    'waiting': [self.view(item) for item in self.waiting]}

    def known(self, identity):
        reservation = self.by_id.get(identity)
        if reservation is None:
            raise Refusal(404, 'reservation_missing', '没有这笔整批预约。')
        return reservation

    def view(self, item):
        result = {'reservation': item.id, 'state': item.state, 'need': item.need,
                  'request': [{'name': name, 'size': size} for name, size in item.wants]}
        if item.state == 'waiting':
            result['earmarked'] = item.earmarked
        if item.state == 'granted':
            result['drafts'] = [dict(draft) for draft in item.drafts]
        return result

    def held(self):
        return sum(item.earmarked for item in self.waiting)

    def earn(self, freed):
        for item in self.waiting:
            if freed <= 0:
                return
            take = min(freed, item.need - item.earmarked)
            item.earmarked += take
            freed -= take

    def grant_pass(self):
        state = self.state
        limit = state.editions.current.values.limit_bytes
        granted, earlier = [], 0
        for item in tuple(self.waiting):
            fits = state.credits.bytes + earlier + item.need <= limit
            free_names = all(name not in state.names.visible for name, _ in item.wants)
            if fits and free_names:
                if not self.materialize(item):
                    break
                granted.append(item.id)
            else:
                earlier += item.earmarked
        return granted

    def materialize(self, item):
        state = self.state
        slots = [Slot.create(name, size) for name, size in item.wants]
        made = []
        try:
            for slot in slots:
                state.disk.create(slot.id)
                made.append(slot.id)
        except OSError:
            for identity in made:
                try:
                    state.disk.remove(identity)
                except OSError:
                    pass
            state.events.add('reservation_grant_failed', id=item.id)
            return False
        for slot in slots:
            state.names.insert(slot)
            state.credits.reserve(slot.size)
        item.state = 'granted'
        item.earmarked = 0
        item.drafts = [{'id': slot.id, 'name': slot.name, 'size': slot.size} for slot in slots]
        self.waiting.remove(item)
        self.finished.append(item.id)
        state.events.add('reservation_granted', id=item.id, count=len(slots))
        return True

    def prune(self):
        while len(self.by_id) > self.MAX_KEPT and self.finished:
            del self.by_id[self.finished.pop(0)]
