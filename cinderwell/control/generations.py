from dataclasses import asdict, dataclass

from cinderwell.control.policy import Policy
from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class Edition:
    number: int
    values: Policy

    def public(self):
        return {'edition': self.number, 'values': asdict(self.values)}


class Editions:
    """All transitions are serialized by the service state lock."""

    def __init__(self):
        self.current = Edition(1, Policy())
        self.previous = None

    def update(self, expected, values=None):
        if expected != self.current.number:
            raise Refusal(409, 'edition_changed', '现行代次已变化，须刷新后重试。')
        if values is None:
            if self.previous is None:
                raise Refusal(409, 'no_previous', '当前没有可恢复的前一套策略。')
            values = self.previous.values
        self.previous = self.current
        self.current = Edition(self.current.number + 1, values)
        return self.current
