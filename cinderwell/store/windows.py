from dataclasses import dataclass

from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class Window:
    start: int
    end: int

    @classmethod
    def within(cls, start, end, size):
        window = cls(0 if start is None else start, size if end is None else end)
        if not 0 <= window.start < window.end <= size:
            raise Refusal(416, 'range', '字节区间必须非空，且落在封存长度内。')
        return window

    @property
    def size(self):
        return self.end - self.start
