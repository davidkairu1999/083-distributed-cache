"""Bounded local TTL/LRU storage; process restart deliberately loses all values."""

import os
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass

from pydantic import TypeAdapter

from .models import (
    CachedValue,
    CacheMiss,
    DeleteResult,
    NodeId,
    NodeRejected,
    NodeStats,
    PutRequest,
    StoredValue,
)
from .routing import KEY


@dataclass(frozen=True)
class Entry:
    value: str
    cost: int
    expires_at_ns: int


class CacheStore:
    def __init__(self, node_id, *, max_entries=64, max_bytes=262144, clock_ns=time.monotonic_ns):
        self.node_id = TypeAdapter(NodeId).validate_python(node_id)
        if (
            type(max_entries) is not int
            or not 1 <= max_entries <= 256
            or type(max_bytes) is not int
            or not 128 <= max_bytes <= 1048576
            or not callable(clock_ns)
        ):
            raise ValueError("cache capacity or clock is invalid")
        self.generation_id = uuid.uuid4().hex
        self.max_entries, self.max_bytes = max_entries, max_bytes
        self._clock = clock_ns
        self._lock = threading.RLock()
        self._entries = OrderedDict()
        self._bytes = 0
        self._counts = dict.fromkeys(
            (
                "gets",
                "hits",
                "misses",
                "puts",
                "overwrites",
                "deletes",
                "expirations",
                "evictions",
                "rejected_puts",
            ),
            0,
        )

    def _identity(self):
        return {"node_id": self.node_id, "generation_id": self.generation_id}

    def _purge(self, now):
        expired = [key for key, entry in self._entries.items() if now >= entry.expires_at_ns]
        for key in expired:
            self._bytes -= self._entries.pop(key).cost
            self._counts["expirations"] += 1

    def put(self, key, value, *, ttl_ms=30000):
        key = KEY.validate_python(key)
        request = PutRequest(value=value, ttl_ms=ttl_ms)
        cost = len(key.encode("ascii")) + len(value.encode("utf-8"))
        with self._lock:
            if cost > self.max_bytes:
                self._counts["rejected_puts"] += 1
                raise NodeRejected(
                    "value_too_large",
                    "The pair exceeds this node's byte budget.",
                    status=413,
                    key=key,
                    **self._identity(),
                )
            now = self._clock()
            self._purge(now)
            previous = self._entries.pop(key, None)
            replaced = previous is not None
            if previous:
                self._bytes -= previous.cost
                self._counts["overwrites"] += 1
            evicted = 0
            while len(self._entries) >= self.max_entries or self._bytes + cost > self.max_bytes:
                _, entry = self._entries.popitem(last=False)
                self._bytes -= entry.cost
                evicted += 1
            self._entries[key] = Entry(request.value, cost, now + request.ttl_ms * 1_000_000)
            self._bytes += cost
            self._counts["puts"] += 1
            self._counts["evictions"] += evicted
            return StoredValue(
                **self._identity(),
                key=key,
                replaced=replaced,
                evicted_count=evicted,
                ttl_remaining_ms=request.ttl_ms,
            )

    def get(self, key):
        key = KEY.validate_python(key)
        with self._lock:
            now = self._clock()
            self._purge(now)
            self._counts["gets"] += 1
            entry = self._entries.get(key)
            if entry is None:
                self._counts["misses"] += 1
                raise CacheMiss(key=key, **self._identity())
            self._counts["hits"] += 1
            self._entries.move_to_end(key)
            remaining_ms = (entry.expires_at_ns - now + 999_999) // 1_000_000
            return CachedValue(
                **self._identity(), key=key, value=entry.value, ttl_remaining_ms=remaining_ms
            )

    def delete(self, key):
        key = KEY.validate_python(key)
        with self._lock:
            self._purge(self._clock())
            previous = self._entries.pop(key, None)
            if previous:
                self._bytes -= previous.cost
                self._counts["deletes"] += 1
            return DeleteResult(**self._identity(), key=key, deleted=previous is not None)

    def stats(self):
        with self._lock:
            self._purge(self._clock())
            return NodeStats(
                **self._identity(),
                pid=os.getpid(),
                max_entries=self.max_entries,
                max_bytes=self.max_bytes,
                current_entries=len(self._entries),
                current_bytes=self._bytes,
                **self._counts,
            )
