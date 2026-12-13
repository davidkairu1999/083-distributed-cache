import concurrent.futures

import pytest

from cachegrid.models import CacheMiss, NodeRejected
from cachegrid.store import CacheStore


class Clock:
    now = 0

    def __call__(self):
        return self.now


def test_ttl_exact_boundary_and_empty_value_are_not_missing():
    clock = Clock()
    store = CacheStore("node-a", clock_ns=clock)
    store.put("empty", "", ttl_ms=50)
    assert store.get("empty").value == ""
    clock.now = 49_999_999
    assert store.get("empty").ttl_remaining_ms == 1
    clock.now = 50_000_000
    with pytest.raises(CacheMiss) as caught:
        store.get("empty")
    assert caught.value.node_id == "node-a"
    stats = store.stats()
    assert (stats.gets, stats.hits, stats.misses, stats.expirations) == (3, 2, 1, 1)
    assert (stats.current_entries, stats.current_bytes) == (0, 0)


def test_lru_reads_refresh_but_stats_do_not():
    store = CacheStore("node-a", max_entries=2)
    store.put("a", "A")
    store.put("b", "B")
    store.get("a")
    store.stats()
    result = store.put("c", "C")
    assert result.evicted_count == 1
    with pytest.raises(CacheMiss):
        store.get("b")
    assert store.get("a").value == "A"
    assert store.stats().evictions == 1


def test_utf8_memory_accounting_and_multi_eviction():
    store = CacheStore("node-b", max_entries=4, max_bytes=128)
    store.put("a", "é" * 20)  # 41 bytes, not 21 characters.
    store.put("b", "b" * 40)
    store.put("c", "c" * 40)
    assert store.stats().current_bytes == 123
    result = store.put("big", "x" * 90)
    assert result.evicted_count == 3
    assert store.stats().current_bytes == 93
    assert store.stats().current_entries == 1


def test_rejected_replacement_is_atomic_even_with_expired_other_entries():
    clock = Clock()
    store = CacheStore("node-c", max_bytes=128, clock_ns=clock)
    store.put("a", "keep", ttl_ms=100)
    store.put("old", "expire", ttl_ms=50)
    clock.now = 60_000_000
    with pytest.raises(NodeRejected) as caught:
        store.put("a", "x" * 128)
    assert caught.value.code == "value_too_large"
    # Rejection did not purge, replace, evict or alter counters other than rejection.
    assert list(store._entries) == ["a", "old"]
    assert store._counts["puts"] == 2
    assert store._counts["expirations"] == 0
    assert store.get("a").value == "keep"
    assert store.stats().rejected_puts == 1


def test_overwrite_restarts_ttl_becomes_mru_and_updates_cost():
    clock = Clock()
    store = CacheStore("node-a", max_entries=2, clock_ns=clock)
    store.put("a", "original", ttl_ms=50)
    store.put("b", "B", ttl_ms=100)
    clock.now = 40_000_000
    assert store.put("a", "é", ttl_ms=50).replaced
    assert store.stats().current_bytes == 5
    store.put("c", "C")
    clock.now = 60_000_000
    assert store.get("a").ttl_remaining_ms == 30
    with pytest.raises(CacheMiss):
        store.get("b")
    assert store.stats().overwrites == 1


def test_expiration_frees_capacity_before_eviction_and_delete_is_idempotent():
    clock = Clock()
    store = CacheStore("node-a", max_entries=1, clock_ns=clock)
    store.put("old", "x", ttl_ms=50)
    clock.now = 50_000_000
    assert store.put("new", "x").evicted_count == 0
    assert store.delete("new").deleted
    assert not store.delete("new").deleted
    stats = store.stats()
    assert (stats.deletes, stats.expirations, stats.evictions) == (1, 1, 0)


@pytest.mark.parametrize("key", ["", "a/b", "a b", "é", "x" * 65, True, 1, None, "a\n"])
def test_invalid_keys_never_mutate(key):
    store = CacheStore("node-a")
    with pytest.raises(ValueError):
        store.put(key, "value")
    assert store.stats().puts == 0


@pytest.mark.parametrize("value", [True, None, 1, "x" * 4097, "é" * 2049, "\ud800"])
def test_invalid_values_never_mutate(value):
    store = CacheStore("node-a")
    with pytest.raises(ValueError):
        store.put("a", value)
    assert store.stats().current_entries == 0


@pytest.mark.parametrize("ttl", [True, 49, 60001, 50.0, float("nan"), "50", None])
def test_strict_ttl(ttl):
    with pytest.raises(ValueError):
        CacheStore("node-a").put("a", "x", ttl_ms=ttl)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_entries": 0},
        {"max_entries": 257},
        {"max_entries": True},
        {"max_bytes": 127},
        {"max_bytes": 1048577},
        {"clock_ns": 1},
    ],
)
def test_invalid_capacity(kwargs):
    with pytest.raises(ValueError):
        CacheStore("node-a", **kwargs)


def test_process_generations_are_unique_and_new_store_is_empty():
    first, second = CacheStore("node-a"), CacheStore("node-a")
    first.put("a", "saved only in first process")
    assert first.generation_id != second.generation_id
    with pytest.raises(CacheMiss):
        second.get("a")


def test_concurrent_operations_preserve_bounds_and_snapshot_counters():
    store = CacheStore("node-a", max_entries=8, max_bytes=128)

    def work(index):
        key = f"k{index % 13}"
        store.put(key, "v" * 8)
        try:
            store.get(key)
        except CacheMiss:
            pass
        stats = store.stats()
        assert stats.current_entries <= 8 and stats.current_bytes <= 128
        assert stats.gets == stats.hits + stats.misses
        if index % 3 == 0:
            store.delete(key)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(work, range(250)))
    stats = store.stats()
    assert stats.puts == 250 and stats.gets == 250
    assert stats.current_bytes == sum(entry.cost for entry in store._entries.values())
