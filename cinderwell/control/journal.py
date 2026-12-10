from collections import deque
from threading import Lock
from time import monotonic_ns


class Journal:
    def __init__(self):
        self._lock = Lock()
        self._items = deque(maxlen=256)
        self._last = 0

    def add(self, kind, **facts):
        with self._lock:
            self._last += 1
            self._items.append({'seq': self._last, 'ns': monotonic_ns(), 'kind': kind, **facts})

    def since(self, cursor):
        with self._lock:
            oldest = self._items[0]['seq'] if self._items else 1
            return {'gap': cursor < oldest - 1, 'first': oldest, 'latest': self._last,
                    'events': [item for item in self._items if item['seq'] > cursor]}
