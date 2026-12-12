"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  Capacity ``0`` switches the
    store off (nothing is kept); capacity ``1`` keeps only the latest entry.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat`` under the full ``(kind, value)`` key, evicting the oldest
    entry past the capacity.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes``
    Encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b'RPC1'


class Cache:
    """Front store of per-key counters with LRU eviction."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        if self._capacity == 0:
            bump(meter, 'cache_misses')
            return None
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, 'cache_misses')
            return None
        self._items.move_to_end((kind, value))
        bump(meter, 'cache_hits')
        return slot

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = {'kind': kind, 'n': int(stat['n']),
                            'top': list(stat['top'])}
        while len(self._items) > self._capacity:
            oldest = next(iter(self._items))
            del self._items[oldest]

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return {'kind': slot['kind'], 'n': slot['n'], 'top': list(slot['top'])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot['kind'], key[1], slot['n'], list(slot['top']))
                for key, slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
