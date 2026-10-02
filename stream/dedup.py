"""Bounded de-duplication of event ids (producers retry, so duplicates are normal)."""
from __future__ import annotations

from collections import OrderedDict


class Deduplicator:
    def __init__(self, ttl_seconds: float, max_items: int = 500_000):
        self.ttl = ttl_seconds
        self.max_items = max_items
        self._seen: OrderedDict[str, float] = OrderedDict()

    def seen(self, event_id: str, now: float) -> bool:
        """True if this id was already seen within the TTL. Records it otherwise."""
        self._evict(now)
        if event_id in self._seen:
            return True
        self._seen[event_id] = now
        if len(self._seen) > self.max_items:
            self._seen.popitem(last=False)
        return False

    def _evict(self, now: float) -> None:
        while self._seen:
            k, t = next(iter(self._seen.items()))
            if now - t <= self.ttl:
                break
            self._seen.popitem(last=False)

    def __len__(self):
        return len(self._seen)
