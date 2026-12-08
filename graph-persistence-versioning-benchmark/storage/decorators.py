"""GoF Decorator stack over `GraphPersistenceStore` for composable persistence layers.

Allows orthogonal concerns—normalization & timing/WAL metrics, caching, cold-tier archival,
and Neo4j read-model projection—to be composed freely around any `GraphPersistenceStore`
without creating combinatorial subclasses.
"""
from __future__ import annotations

import copy
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any

from cache.cache_strategies import GraphCacheManager
from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node

from storage.base import CommitMetrics, GraphPersistenceStore, ReadMetrics
from storage.strategies import MsgpackZlibSnapshotCodec, SnapshotCodec


def _unwrap_attr(store: Any, attr_name: str) -> Any:
    """Walk a GoF decorator chain via `.inner` to locate an attribute on the innermost store."""
    cur = store
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        val = getattr(cur, attr_name, None)
        if val is not None:
            return val
        cur = getattr(cur, "inner", None)
    return None


class StoreDecorator(GraphPersistenceStore):
    """Base GoF Decorator forwarding all `GraphPersistenceStore` operations to `self._inner`."""

    def __init__(self, inner: GraphPersistenceStore) -> None:
        self._inner = inner
        self.variant_id = inner.variant_id
        self.variant_label = inner.variant_label

    @property
    def inner(self) -> GraphPersistenceStore:
        return self._inner

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        return self._inner.create_graph(
            graph,
            org_id=org_id,
            project_id=project_id,
            created_at=created_at,
        )

    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
    ) -> CommitMetrics:
        return self._inner.commit_revision(
            graph_id,
            expected_revision,
            new_nodes,
            new_edges,
            delta=delta,
            events=events,
            created_at=created_at,
            suppress_noop=suppress_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        return self._inner.get_revision(graph_id, revision)

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        return self._inner.get_latest(graph_id)

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        return self._inner.get_revision_at_time(graph_id, timestamp_iso)

    def get_component(
        self, graph_id: str, node_id: str, *, revision: int | None = None
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        return self._inner.get_component(graph_id, node_id, revision=revision)

    def get_subgraph(
        self,
        graph_id: str,
        root_ids: list[str],
        *,
        max_depth: int = 2,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], ReadMetrics]:
        return self._inner.get_subgraph(graph_id, root_ids, max_depth=max_depth, revision=revision)

    def delete_graph(self, graph_id: str) -> float:
        return self._inner.delete_graph(graph_id)

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        return self._inner.clone_graph(source_graph_id, target_graph_id, at_revision=at_revision)

    def storage_footprint(self) -> dict[str, Any]:
        return self._inner.storage_footprint()

    def clear_variant_data(self) -> None:
        self._inner.clear_variant_data()


class NormalizingAndMetricsDecorator(StoreDecorator):
    """Canonicalizes nodes/edges, computes deterministic state hashes, and records end-to-end latency & WAL deltas."""

    def __init__(
        self,
        inner: GraphPersistenceStore,
        *,
        wal_reader: Callable[[], int] | None = None,
    ) -> None:
        super().__init__(inner)
        self._wal_reader = wal_reader

    def _read_wal(self) -> int:
        if self._wal_reader is not None:
            return int(self._wal_reader())
        wal_fn = _unwrap_attr(self._inner, "_wal_now")
        if callable(wal_fn):
            try:
                return int(wal_fn())
            except (OSError, RuntimeError, ValueError, TypeError):
                return 0
        return 0

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._read_wal()
        nodes = [normalize_node(n) for n in graph["nodes"]]
        edges = [normalize_edge(e) for e in graph["edges"]]
        normalized = dict(graph)
        normalized["nodes"] = nodes
        normalized["edges"] = edges
        normalized["state_hash"] = graph.get("state_hash") or compute_graph_state_hash(nodes, edges)

        metrics = self._inner.create_graph(
            normalized,
            org_id=org_id,
            project_id=project_id,
            created_at=created_at,
        )
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        if metrics.wal_bytes_delta == 0:
            metrics.wal_bytes_delta = max(0, self._read_wal() - wal0)
        return metrics

    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._read_wal()
        nodes = [normalize_node(n) for n in new_nodes]
        edges = [normalize_edge(e) for e in new_edges]

        metrics = self._inner.commit_revision(
            graph_id,
            expected_revision,
            nodes,
            edges,
            delta=delta,
            events=events,
            created_at=created_at,
            suppress_noop=suppress_noop,
        )
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        if metrics.wal_bytes_delta == 0:
            metrics.wal_bytes_delta = max(0, self._read_wal() - wal0)
        return metrics

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        state, metrics = self._inner.get_revision(graph_id, revision)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return state, metrics

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        state, metrics = self._inner.get_latest(graph_id)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return state, metrics

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        state, metrics = self._inner.get_revision_at_time(graph_id, timestamp_iso)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return state, metrics

    def get_component(
        self,
        graph_id: str,
        node_id: str,
        *,
        revision: int | None = None,
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        t0 = time.perf_counter()
        node, metrics = self._inner.get_component(graph_id, node_id, revision=revision)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return node, metrics

    def get_subgraph(
        self,
        graph_id: str,
        root_ids: list[str],
        *,
        max_depth: int = 2,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        sub, metrics = self._inner.get_subgraph(graph_id, root_ids, max_depth=max_depth, revision=revision)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return sub, metrics

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._read_wal()
        metrics = self._inner.clone_graph(source_graph_id, target_graph_id, at_revision=at_revision)
        metrics.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        if metrics.wal_bytes_delta == 0:
            metrics.wal_bytes_delta = max(0, self._read_wal() - wal0)
        return metrics


class CachingStoreDecorator(StoreDecorator):
    """Transparent read-through cache decorator backed by `GraphCacheManager` with write invalidation."""

    def __init__(
        self,
        inner: GraphPersistenceStore,
        cache: GraphCacheManager | None = None,
    ) -> None:
        super().__init__(inner)
        self.cache = cache or GraphCacheManager(strategy="revision_keyed")
        self._latest_revisions: dict[str, int] = {}
        self._lock = threading.Lock()

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        gid = graph["graph_id"]
        self.cache.invalidate(gid)
        with self._lock:
            self._latest_revisions.pop(gid, None)
        metrics = self._inner.create_graph(
            graph,
            org_id=org_id,
            project_id=project_id,
            created_at=created_at,
        )
        with self._lock:
            self._latest_revisions[gid] = metrics.revision
        return metrics

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        loaded_from_store: dict[str, Any] = {}

        def _loader(gid: str, rev: int) -> dict[str, Any]:
            state, rm = self._inner.get_revision(gid, rev)
            loaded_from_store["metrics"] = rm
            return state

        snap = self.cache.get_graph(graph_id, revision, _loader)
        state = {
            "graph_id": graph_id,
            "revision": revision,
            "state_hash": snap.state_hash(),
            "nodes": copy.deepcopy(list(snap.nodes.values())),
            "edges": copy.deepcopy(list(snap.edges.values())),
        }
        if "metrics" in loaded_from_store:
            metrics: ReadMetrics = loaded_from_store["metrics"]
            metrics.extra["cache_hit"] = False
            return state, metrics

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return state, ReadMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=revision,
            state_hash=state["state_hash"],
            node_count=len(state["nodes"]),
            edge_count=len(state["edges"]),
            total_ms=elapsed_ms,
            db_ms=0.0,
            storage_tier="ram_cache",
            extra={"cache_hit": True, "cache_strategy": self.cache.strategy},
        )

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self._lock:
            known_rev = self._latest_revisions.get(graph_id)
        if known_rev is not None:
            return self.get_revision(graph_id, known_rev)
        state, rm = self._inner.get_latest(graph_id)
        rev = int(state.get("revision") or rm.revision)
        with self._lock:
            self._latest_revisions[graph_id] = rev
        self.cache.get_graph(graph_id, rev, lambda _gid, _rev: state)
        rm.extra.setdefault("cache_hit", False)
        return state, rm

    def get_component(
        self,
        graph_id: str,
        node_id: str,
        *,
        revision: int | None = None,
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        state, rm = self.get_latest(graph_id) if revision is None else self.get_revision(graph_id, revision)
        node = next((n for n in state.get("nodes", ()) if n.get("id") == node_id), None)
        return node, rm

    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
    ) -> CommitMetrics:
        metrics = self._inner.commit_revision(
            graph_id,
            expected_revision,
            new_nodes,
            new_edges,
            delta=delta,
            events=events,
            created_at=created_at,
            suppress_noop=suppress_noop,
        )
        if not metrics.is_noop:
            self.cache.invalidate(graph_id)
            with self._lock:
                self._latest_revisions[graph_id] = metrics.revision
        return metrics

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        self.cache.invalidate(target_graph_id)
        with self._lock:
            self._latest_revisions.pop(target_graph_id, None)
        metrics = self._inner.clone_graph(source_graph_id, target_graph_id, at_revision=at_revision)
        with self._lock:
            self._latest_revisions[target_graph_id] = metrics.revision
        return metrics

    def delete_graph(self, graph_id: str) -> float:
        self.cache.invalidate(graph_id)
        with self._lock:
            self._latest_revisions.pop(graph_id, None)
        return self._inner.delete_graph(graph_id)

    def clear_variant_data(self) -> None:
        self.cache.clear()
        with self._lock:
            self._latest_revisions.clear()
        self._inner.clear_variant_data()


class ColdTierArchivalDecorator(StoreDecorator):
    """Composable cold-storage tier decorator offloading historical revisions to local/S3 object storage."""

    def __init__(
        self,
        inner: GraphPersistenceStore,
        cold_store: Any,
        *,
        codec: SnapshotCodec | None = None,
        tier_label: str = "cold_object_store",
        evict_hot_fn: Callable[[str, int], None] | None = None,
    ) -> None:
        super().__init__(inner)
        self.cold_store = cold_store
        self.codec: SnapshotCodec = codec or MsgpackZlibSnapshotCodec(level=6)
        self.tier_label = tier_label
        self._evict_hot_fn = evict_hot_fn
        self._archive_index: dict[tuple[str, int], tuple[str, str]] = {}
        self._lock = threading.Lock()

    def _object_key(self, graph_id: str, revision: int) -> str:
        return f"{self.variant_id or 'store'}/{graph_id}/rev_{revision:08d}.bin"

    def _purge_graph_archive(self, graph_id: str) -> None:
        with self._lock:
            for k in [key for key in self._archive_index if key[0] == graph_id]:
                del self._archive_index[k]
        if hasattr(self.cold_store, "delete_prefix"):
            self.cold_store.delete_prefix(f"{self.variant_id or 'store'}/{graph_id}")

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        self._purge_graph_archive(graph["graph_id"])
        return self._inner.create_graph(
            graph,
            org_id=org_id,
            project_id=project_id,
            created_at=created_at,
        )

    def archive_revision(self, graph_id: str, revision: int) -> dict[str, Any]:
        """Serialize a revision from the inner hot store into cold object storage with SHA-256 verification."""
        state, _ = self._inner.get_revision(graph_id, revision)
        encoded = self.codec.encode(state)
        key = self._object_key(graph_id, revision)
        put_meta = self.cold_store.put_object(key, encoded.data)
        with self._lock:
            self._archive_index[(graph_id, revision)] = (key, put_meta["sha256"])
        if self._evict_hot_fn is not None:
            self._evict_hot_fn(graph_id, revision)
        return {
            "graph_id": graph_id,
            "revision": revision,
            "key": key,
            "sha256": put_meta["sha256"],
            "raw_bytes": encoded.raw_bytes,
            "stored_bytes": encoded.stored_bytes,
        }

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        with self._lock:
            archived = self._archive_index.get((graph_id, revision))
        if archived is None:
            return self._inner.get_revision(graph_id, revision)

        t0 = time.perf_counter()
        key, expected_sha = archived
        raw_blob, fetch_ms = self.cold_store.get_object(key, expected_sha256=expected_sha)
        state, dec_ms = self.codec.decode(raw_blob)
        metrics = ReadMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=revision,
            state_hash=state.get("state_hash", ""),
            node_count=len(state.get("nodes", ())),
            edge_count=len(state.get("edges", ())),
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(fetch_ms, 4),
            deserialize_ms=round(dec_ms, 4),
            bytes_read=len(raw_blob),
            storage_tier=self.tier_label,
            extra={"cold_key": key, "codec": self.codec.name},
        )
        return state, metrics

    def get_component(
        self,
        graph_id: str,
        node_id: str,
        *,
        revision: int | None = None,
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        if revision is not None:
            with self._lock:
                is_archived = (graph_id, revision) in self._archive_index
            if is_archived:
                state, rm = self.get_revision(graph_id, revision)
                node = next((n for n in state.get("nodes", ()) if n.get("id") == node_id), None)
                return node, rm
        return self._inner.get_component(graph_id, node_id, revision=revision)

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        self._purge_graph_archive(target_graph_id)
        if at_revision is not None:
            with self._lock:
                is_archived = (source_graph_id, at_revision) in self._archive_index
            if is_archived:
                state, _ = self.get_revision(source_graph_id, at_revision)
                return self._inner.create_graph(
                    {
                        "graph_id": target_graph_id,
                        "nodes": state["nodes"],
                        "edges": state["edges"],
                        "state_hash": state.get("state_hash"),
                    }
                )
        return self._inner.clone_graph(source_graph_id, target_graph_id, at_revision=at_revision)

    def delete_graph(self, graph_id: str) -> float:
        self._purge_graph_archive(graph_id)
        return self._inner.delete_graph(graph_id)

    def storage_footprint(self) -> dict[str, Any]:
        fp = dict(self._inner.storage_footprint())
        cold_bytes = int(self.cold_store.total_bytes()) if hasattr(self.cold_store, "total_bytes") else 0
        fp["cold_bytes"] = cold_bytes
        with self._lock:
            fp["archived_revisions"] = len(self._archive_index)
        return fp

    def clear_variant_data(self) -> None:
        with self._lock:
            self._archive_index.clear()
        if hasattr(self.cold_store, "clear_all"):
            self.cold_store.clear_all()
        self._inner.clear_variant_data()


class Neo4jProjectionDecorator(StoreDecorator):
    """Projects committed revisions to Neo4j (or an injected projection sink) independently of the PG storage variant."""

    def __init__(
        self,
        inner: GraphPersistenceStore,
        *,
        project_fn: Callable[[str, int, list[dict[str, Any]], list[dict[str, Any]]], float],
        delete_fn: Callable[[str], None] | None = None,
        sync_immediately: bool = True,
    ) -> None:
        super().__init__(inner)
        self._project_fn = project_fn
        self._delete_fn = delete_fn
        self.sync_immediately = sync_immediately
        self.pending_outbox: deque[tuple[str, int, list[dict[str, Any]], list[dict[str, Any]]]] = deque()
        self.projected_revisions: dict[str, int] = {}
        self._lock = threading.Lock()

    def _emit_or_queue(
        self,
        graph_id: str,
        revision: int,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]],
        metrics: CommitMetrics,
    ) -> None:
        if self.sync_immediately:
            try:
                proj_ms = float(self._project_fn(graph_id, revision, nodes, edges) or 0.0)
            except Exception:
                # Inner store already committed; enqueue into outbox so replay heals PG <-> Neo4j drift
                with self._lock:
                    self.pending_outbox.append((graph_id, revision, nodes, edges))
                raise
            with self._lock:
                self.projected_revisions[graph_id] = revision
            metrics.sync_projection_ms = round(proj_ms, 4)
            metrics.extra["neo4j_projection_ms"] = metrics.sync_projection_ms
        else:
            with self._lock:
                self.pending_outbox.append((graph_id, revision, nodes, edges))
            metrics.extra["neo4j_projection_queued"] = True

    def flush_pending_projections(self) -> int:
        """Synchronize queued projections when running with `sync_immediately=False` or after sync failure."""
        flushed = 0
        while True:
            with self._lock:
                if not self.pending_outbox:
                    break
                gid, rev, nodes, edges = self.pending_outbox.popleft()
            try:
                self._project_fn(gid, rev, nodes, edges)
            except Exception:
                with self._lock:
                    self.pending_outbox.appendleft((gid, rev, nodes, edges))
                raise
            with self._lock:
                self.projected_revisions[gid] = rev
            flushed += 1
        return flushed

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        metrics = self._inner.create_graph(
            graph,
            org_id=org_id,
            project_id=project_id,
            created_at=created_at,
        )
        self._emit_or_queue(graph["graph_id"], metrics.revision, list(graph["nodes"]), list(graph["edges"]), metrics)
        return metrics

    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
    ) -> CommitMetrics:
        metrics = self._inner.commit_revision(
            graph_id,
            expected_revision,
            new_nodes,
            new_edges,
            delta=delta,
            events=events,
            created_at=created_at,
            suppress_noop=suppress_noop,
        )
        if metrics.is_noop:
            return metrics
        self._emit_or_queue(graph_id, metrics.revision, list(new_nodes), list(new_edges), metrics)
        return metrics

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        metrics = self._inner.clone_graph(source_graph_id, target_graph_id, at_revision=at_revision)
        state, _ = self._inner.get_revision(target_graph_id, metrics.revision)
        self._emit_or_queue(target_graph_id, metrics.revision, list(state["nodes"]), list(state["edges"]), metrics)
        return metrics

    def delete_graph(self, graph_id: str) -> float:
        with self._lock:
            self.projected_revisions.pop(graph_id, None)
            self.pending_outbox = deque(item for item in self.pending_outbox if item[0] != graph_id)
        if self._delete_fn is not None:
            self._delete_fn(graph_id)
        return self._inner.delete_graph(graph_id)

    def clear_variant_data(self) -> None:
        with self._lock:
            self.projected_revisions.clear()
            self.pending_outbox.clear()
        self._inner.clear_variant_data()
