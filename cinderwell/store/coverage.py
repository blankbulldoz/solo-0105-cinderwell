from bisect import bisect_left, bisect_right


class Coverage:
    """Accepted byte ranges of a draft, kept as disjoint sorted intervals.

    Adjacent ranges are merged, so the first interval always starts at the
    contiguous prefix when one exists.
    """

    __slots__ = ('_starts', '_ends', '_count')

    def __init__(self):
        self._starts = []
        self._ends = []
        self._count = 0

    @property
    def count(self):
        return self._count

    def prefix(self):
        if self._starts and self._starts[0] == 0:
            return self._ends[0]
        return 0

    def ranges(self, start, end):
        """Intersections of [start, end) with already accepted ranges."""
        lo = bisect_left(self._ends, start)
        found = []
        for index in range(lo, len(self._starts)):
            if self._starts[index] >= end:
                break
            overlap = (max(start, self._starts[index]), min(end, self._ends[index]))
            if overlap[0] < overlap[1]:
                found.append(overlap)
        return found

    def add(self, start, end):
        lo = bisect_left(self._ends, start)
        hi = bisect_right(self._starts, end)
        merged_start = min(start, self._starts[lo]) if lo < hi else start
        merged_end = max(end, self._ends[hi - 1]) if lo < hi else end
        removed = sum(self._ends[index] - self._starts[index] for index in range(lo, hi))
        self._starts[lo:hi] = [merged_start]
        self._ends[lo:hi] = [merged_end]
        self._count += (merged_end - merged_start) - removed
