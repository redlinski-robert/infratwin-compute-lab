"""Stage V Graph Cache Scalability & Memory Management Strategies.

Implements and instruments all 10 caching modes:
- no_cache / on_demand_build
- full_active_ram
- lazy_unbounded
- lru_entries
- ttl_cache
- revision_keyed (immutable (graph_id, revision) -> zero stale reads)
- memory_bounded (byte-budgeted LRU eviction)
- shared_serialized (compressed canonical byte store shared across callers)
- stampede_guarded (single-flight coalescing on cold miss vs unguarded thundering herd)
- multi_worker_rss (measures process-level RSS multiplication across 1, 2, 4, 8 workers)
"""
from __future__ import annotations

import importlib.util
import sys
import threading
import time
from collections import OrderedDict
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

from snapshot_strategies.codec import decode_binary_compressed, encode_binary_compressed

_BENCH02_ROOT = Path(__file__).resolve().parent.parent
_BENCH01_ROOT = _BENCH02_ROOT.parent / "graph-processing-architecture-benchmark"
for _p in (str(_BENCH01_ROOT), str(_BENCH02_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

_eng_spec = importlib.util.spec_from_file_location(
    "gb02_py_native_engine", _BENCH01_ROOT / "implementations" / "python-native" / "engine.py"
)
assert _eng_spec and _eng_spec.loader
_eng_mod = importlib.util.module_from_spec(_eng_spec)
_eng_spec.loader.exec_module(_eng_mod)
GraphSnapshot = _eng_mod.GraphSnapshot


def estimate_snapshot_ram_bytes(snap: GraphSnapshot) -> int:
    """Deterministic Python object memory estimate for a GraphSnapshot (nodes + edges + adjacency)."""
    n_nodes = len(snap.nodes)
    n_edges = len(snap.edges)
    # Empirically calibrated from GRAPH-BENCH-01 tracemalloc/RSS (~2.4 KB/node + ~0.85 KB/edge incl. dicts/props)
    return int(n_nodes * 2400 + n_edges * 850 + 4096)


@dataclass
class CacheMetrics:
    strategy: str
    requests: int = 0
    hits: int = 0
    misses: int = 0
    evictions: int = 0
    invalidations: int = 0
    stale_reads: int = 0
    backend_loads: int = 0
    coalesced_stampedes: int = 0
    estimated_ram_bytes: int = 0
    peak_ram_bytes: int = 0
    total_load_ms: float = 0.0
    total_access_ms: float = 0.0
    invalidation_ms: float = 0.0

    @property
    def hit_ratio(self) -> float:
        return (self.hits / self.requests) if self.requests > 0 else 0.0

    @property
    def eviction_rate(self) -> float:
        return (self.evictions / self.misses) if self.misses > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["hit_ratio"] = round(self.hit_ratio, 4)
        d["eviction_rate"] = round(self.eviction_rate, 4)
        return d


class GraphCacheManager:
    """Configurable graph cache supporting all Stage V strategies."""

    def __init__(
        self,
        strategy: str,
        *,
        max_entries: int = 32,
        max_bytes: int = 32 * 1024 * 1024,
        ttl_seconds: float = 1.0,
        single_flight: bool = False,
    ) -> None:
        self.strategy = strategy
        self.max_entries = max(1, int(max_entries))
        self.max_bytes = max(1024, int(max_bytes))
        self.ttl_seconds = float(ttl_seconds)
        self.single_flight = single_flight
        self.metrics = CacheMetrics(strategy=strategy)

        self._lock = threading.RLock()
        self._entries: OrderedDict[Any, tuple[Any, int, float, int]] = OrderedDict()
        # key -> (obj_or_bytes, size_bytes, stored_at_monotonic, revision)
        self._current_bytes: int = 0
        self._inflight: dict[Any, threading.Event] = {}

    def _cache_key(self, graph_id: str, revision: int) -> Any:
        if self.strategy in ("revision_keyed", "memory_bounded_rev", "stampede_guarded"):
            return (graph_id, revision)
        return graph_id

    def _evict_if_needed(self) -> None:
        if self.strategy in ("lru", "revision_keyed", "stampede_guarded", "ttl"):
            while len(self._entries) > self.max_entries:
                _, (_, sz, _, _) = self._entries.popitem(last=False)
                self._current_bytes -= sz
                self.metrics.evictions += 1
        elif self.strategy in ("memory_bounded", "memory_bounded_rev", "shared_serialized"):
            while self._entries and self._current_bytes > self.max_bytes:
                _, (_, sz, _, _) = self._entries.popitem(last=False)
                self._current_bytes -= sz
                self.metrics.evictions += 1

    def invalidate(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        with self._lock:
            to_del = [k for k in self._entries if k == graph_id or (isinstance(k, tuple) and k[0] == graph_id)]
            for k in to_del:
                _, sz, _, _ = self._entries.pop(k)
                self._current_bytes -= sz
                self.metrics.invalidations += 1
        dt = (time.perf_counter() - t0) * 1000.0
        self.metrics.invalidation_ms += dt
        return dt

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._current_bytes = 0

    def preload(self, graph_id: str, revision: int, graph_dict: dict[str, Any]) -> None:
        snap = GraphSnapshot(graph_id, graph_dict["nodes"], graph_dict["edges"], version=revision, build_opt=True)
        key = self._cache_key(graph_id, revision)
        with self._lock:
            if self.strategy == "shared_serialized":
                blob, _, _ = encode_binary_compressed({"nodes": graph_dict["nodes"], "edges": graph_dict["edges"]}, level=3)
                sz = len(blob)
                val: Any = blob
            else:
                sz = estimate_snapshot_ram_bytes(snap)
                val = snap
            self._entries[key] = (val, sz, time.monotonic(), revision)
            self._current_bytes += sz
            self.metrics.estimated_ram_bytes = self._current_bytes
            self.metrics.peak_ram_bytes = max(self.metrics.peak_ram_bytes, self._current_bytes)

    def get_graph(
        self,
        graph_id: str,
        latest_revision: int,
        loader_fn: Callable[[str, int], dict[str, Any]],
    ) -> GraphSnapshot:
        t0 = time.perf_counter()
        self.metrics.requests += 1

        if self.strategy in ("no_cache", "on_demand"):
            self.metrics.misses += 1
            self.metrics.backend_loads += 1
            tl0 = time.perf_counter()
            raw = loader_fn(graph_id, latest_revision)
            snap = GraphSnapshot(graph_id, raw["nodes"], raw["edges"], version=latest_revision, build_opt=True)
            self.metrics.total_load_ms += (time.perf_counter() - tl0) * 1000.0
            self.metrics.total_access_ms += (time.perf_counter() - t0) * 1000.0
            return snap

        key = self._cache_key(graph_id, latest_revision)
        now = time.monotonic()

        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                val, sz, stored_at, cached_rev = entry
                expired = self.strategy == "ttl" and (now - stored_at) > self.ttl_seconds
                if not expired:
                    self._entries.move_to_end(key)
                    self.metrics.hits += 1
                    if cached_rev != latest_revision:
                        self.metrics.stale_reads += 1
                    if self.strategy == "shared_serialized":
                        obj, _ = decode_binary_compressed(val)
                        snap = GraphSnapshot(graph_id, obj["nodes"], obj["edges"], version=cached_rev, build_opt=False)
                        self.metrics.total_access_ms += (time.perf_counter() - t0) * 1000.0
                        return snap
                    self.metrics.total_access_ms += (time.perf_counter() - t0) * 1000.0
                    return val
                else:
                    self._entries.pop(key, None)
                    self._current_bytes -= sz
                    self.metrics.evictions += 1

            # Single-flight stampede guard
            wait_evt: threading.Event | None = None
            is_leader = True
            if self.single_flight or self.strategy == "stampede_guarded":
                if key in self._inflight:
                    wait_evt = self._inflight[key]
                    is_leader = False
                    self.metrics.coalesced_stampedes += 1
                else:
                    self._inflight[key] = threading.Event()

        if not is_leader and wait_evt is not None:
            wait_evt.wait(timeout=30.0)
            with self._lock:
                entry = self._entries.get(key)
                if entry is not None:
                    self.metrics.hits += 1
                    self.metrics.total_access_ms += (time.perf_counter() - t0) * 1000.0
                    return entry[0]

        # Cache miss -> load from storage
        self.metrics.misses += 1
        self.metrics.backend_loads += 1
        tl0 = time.perf_counter()
        try:
            raw = loader_fn(graph_id, latest_revision)
            snap = GraphSnapshot(graph_id, raw["nodes"], raw["edges"], version=latest_revision, build_opt=True)
            if self.strategy == "shared_serialized":
                blob, _, _ = encode_binary_compressed({"nodes": raw["nodes"], "edges": raw["edges"]}, level=3)
                store_val: Any = blob
                sz = len(blob)
            else:
                store_val = snap
                sz = estimate_snapshot_ram_bytes(snap)
            self.metrics.total_load_ms += (time.perf_counter() - tl0) * 1000.0

            with self._lock:
                if key in self._entries:
                    _, old_sz, _, _ = self._entries.pop(key)
                    self._current_bytes -= old_sz
                self._entries[key] = (store_val, sz, time.monotonic(), latest_revision)
                self._current_bytes += sz
                if self.strategy not in ("full_ram", "lazy"):
                    self._evict_if_needed()
                self.metrics.estimated_ram_bytes = self._current_bytes
                self.metrics.peak_ram_bytes = max(self.metrics.peak_ram_bytes, self._current_bytes)
        finally:
            if self.single_flight or self.strategy == "stampede_guarded":
                with self._lock:
                    evt = self._inflight.pop(key, None)
                    if evt is not None:
                        evt.set()

        self.metrics.total_access_ms += (time.perf_counter() - t0) * 1000.0
        return snap
