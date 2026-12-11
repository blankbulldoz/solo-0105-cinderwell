import re
from dataclasses import dataclass, field
from uuid import uuid4

from cinderwell.faults import Refusal
from cinderwell.store.coverage import Coverage


@dataclass(slots=True)
class Slot:
    id: str
    name: str
    size: int
    written: int = 0
    state: str = 'draft'
    digest: str | None = None
    busy: bool = False
    readers: int = 0
    coverage: Coverage = field(default_factory=Coverage)

    @classmethod
    def create(cls, name, size):
        if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,36}', name):
            raise Refusal(400, 'bad_name', '槽名须为 1 至 36 个字母、数字、连字符或下划线。')
        if type(size) is not int or not 1 <= size <= 8 * 1024 * 1024:
            raise Refusal(400, 'bad_size', '声明长度须为 1 字节至 8 MiB。')
        return cls(uuid4().hex, name, size)

    def public(self):
        return {'id': self.id, 'name': self.name, 'size': self.size,
                'written': self.written, 'covered': self.coverage.count,
                'state': self.state, 'sha256': self.digest,
                'busy': self.busy, 'readers': self.readers}


class Names:
    def __init__(self):
        self.by_id = {}
        self.visible = {}

    def insert(self, slot):
        self.by_id[slot.id] = slot
        self.visible[slot.name] = slot

    def named(self, name):
        slot = self.visible.get(name)
        if slot is None or slot.state != 'sealed':
            raise Refusal(404, 'slot_missing', '没有这个已封存的槽名。')
        return slot

    def draft(self, identity):
        slot = self.by_id.get(identity)
        if slot is None or slot.state != 'draft':
            raise Refusal(404, 'draft_missing', '没有这个可写草稿。')
        if slot.busy:
            raise Refusal(409, 'draft_busy', '该草稿正在写入或封存。')
        return slot

    def detach(self, slot):
        del self.visible[slot.name]
        slot.state = 'retired'
