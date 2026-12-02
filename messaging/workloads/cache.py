"""Process-local immutable Prepared Model Cache for simulation reuse benchmarks.

Caches generated graph envelopes, CSR indexed adjacency structures (via
poc.engine_variant_b._build_indexed_graph), and pre-compiled safe AST closures
keyed by (snapshot_id, scale_key, model_version) with thread-safe LRU eviction
and strict immutability guarantees.
"""
from __future__ import annotations

import hashlib
import os
import sys
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

from poc import engine_variant_b, generators


@dataclass(frozen=True)
class PreparedModelEntry:
    cache_key: str
    snapshot_id: str
    n_nodes: int
    seed: int
    payload: dict[str, Any]
    indexed_graph: tuple[Any, ...]
    compiled_rules: tuple[Any, ...]
    digest: str
    prep_time_ms: float
    approx_bytes: int
    pid: int


class PreparedModelCache:
    """Thread-safe worker-local LRU cache for prepared simulation models."""

    def __init__(self, *, max_entries: int = 16, max_bytes: int = 256 * 1024 * 1024) -> None:
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, PreparedModelEntry] = OrderedDict()
        self._total_bytes = 0
        self.hits = 0
        self.misses = 0

    def get_or_prepare(
        self,
        snapshot_id: str,
        *,
        n_nodes: int = 1000,
        seed: int = 42,
        n_rules: int = 25,
        force_rebuild: bool = False,
    ) -> tuple[PreparedModelEntry, bool]:
        cache_key = f"{snapshot_id}:{n_nodes}:{seed}:{n_rules}"
        if not force_rebuild:
            with self._lock:
                entry = self._entries.get(cache_key)
                if entry is not None:
                    self._entries.move_to_end(cache_key)
                    self.hits += 1
                    return entry, True

        t0 = time.perf_counter()
        payload = generators.generate_graph_workload(
            n_nodes, topology="mixed", seed=seed, operation="failure_propagation"
        )
        indexed = engine_variant_b._build_indexed_graph(payload)
        ast_payload = generators.generate_rule_ast_workload(n_components=min(n_nodes, 250), n_rules=n_rules)
        compiled_rules = tuple(
            engine_variant_b._compile_condition(r["condition"]) for r in ast_payload["rules"]
        )
        prep_ms = (time.perf_counter() - t0) * 1000.0
        digest = hashlib.sha256(
            f"{cache_key}:{len(payload['snapshot']['components'])}:{len(payload['snapshot']['relationships'])}".encode()
        ).hexdigest()[:16]
        approx_bytes = (
            sys.getsizeof(payload)
            + n_nodes * 1800
            + len(payload["snapshot"]["relationships"]) * 320
        )
        entry = PreparedModelEntry(
            cache_key=cache_key,
            snapshot_id=snapshot_id,
            n_nodes=n_nodes,
            seed=seed,
            payload=payload,
            indexed_graph=indexed,
            compiled_rules=compiled_rules,
            digest=digest,
            prep_time_ms=round(prep_ms, 3),
            approx_bytes=approx_bytes,
            pid=os.getpid(),
        )
        with self._lock:
            self.misses += 1
            if cache_key in self._entries:
                self._total_bytes -= self._entries[cache_key].approx_bytes
                del self._entries[cache_key]
            self._entries[cache_key] = entry
            self._total_bytes += approx_bytes
            while len(self._entries) > self.max_entries or (
                self._total_bytes > self.max_bytes and len(self._entries) > 1
            ):
                _, evicted = self._entries.popitem(last=False)
                self._total_bytes -= evicted.approx_bytes
        return entry, False

    def invalidate(self, snapshot_id: str | None = None) -> int:
        with self._lock:
            if snapshot_id is None:
                n = len(self._entries)
                self._entries.clear()
                self._total_bytes = 0
                return n
            keys = [k for k in self._entries if k.startswith(f"{snapshot_id}:")]
            for k in keys:
                self._total_bytes -= self._entries[k].approx_bytes
                del self._entries[k]
            return len(keys)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "pid": os.getpid(),
                "entries": len(self._entries),
                "approx_mb": round(self._total_bytes / (1024 * 1024), 3),
                "hits": self.hits,
                "misses": self.misses,
            }


MODEL_CACHE = PreparedModelCache()
