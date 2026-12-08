"""Unit tests for GoF Decorators and Strategy abstractions over GraphPersistenceStore & TopologyBrokerAdapter."""
from __future__ import annotations

import copy
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

BENCH_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = BENCH_ROOT.parent
for p in (str(BENCH_ROOT), str(REPO_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

from cache.cache_strategies import GraphCacheManager
from contracts.canonical import compute_graph_state_hash
from storage.base import (
    CommitMetrics,
    GraphNotFoundError,
    GraphPersistenceStore,
    ReadMetrics,
    RevisionConflictError,
)
from storage.decorators import (
    CachingStoreDecorator,
    ColdTierArchivalDecorator,
    Neo4jProjectionDecorator,
    NormalizingAndMetricsDecorator,
)
from storage.object_storage.s3_client import LocalCompressedColdStore
from storage.strategies import (
    AdaptiveCheckpointPolicyStrategy,
    FixedIntervalCheckpointPolicy,
    JsonbSnapshotCodec,
    MsgpackZlibSnapshotCodec,
)
from topology.adapters.decorators import OutboxBrokerDecorator


class InMemoryGraphStore(GraphPersistenceStore):
    """Minimal in-memory `GraphPersistenceStore` used to verify decorator composition without PostgreSQL."""

    variant_id = "MEM"
    variant_label = "In-Memory Test Store"

    def __init__(self) -> None:
        self._revs: dict[str, dict[int, dict[str, Any]]] = {}
        self.read_calls = 0

    def create_graph(self, graph, *, org_id=None, project_id=None, created_at=None) -> CommitMetrics:
        gid = graph["graph_id"]
        nodes = copy.deepcopy(graph["nodes"])
        edges = copy.deepcopy(graph["edges"])
        sh = graph.get("state_hash") or compute_graph_state_hash(nodes, edges)
        self._revs[gid] = {
            1: {"graph_id": gid, "revision": 1, "state_hash": sh, "nodes": nodes, "edges": edges}
        }
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=gid,
            revision=1,
            state_hash=sh,
            kind="checkpoint",
            total_ms=0.0,
            db_ms=0.0,
        )

    def commit_revision(
        self,
        graph_id,
        expected_revision,
        new_nodes,
        new_edges,
        *,
        delta=None,
        events=None,
        created_at=None,
        suppress_noop=True,
    ) -> CommitMetrics:
        if graph_id not in self._revs:
            raise GraphNotFoundError(graph_id)
        latest = max(self._revs[graph_id])
        if latest != expected_revision:
            raise RevisionConflictError(f"Expected {expected_revision}, got {latest}")
        nodes = copy.deepcopy(new_nodes)
        edges = copy.deepcopy(new_edges)
        sh = compute_graph_state_hash(nodes, edges)
        if suppress_noop and self._revs[graph_id][latest]["state_hash"] == sh:
            return CommitMetrics(
                variant_id=self.variant_id,
                graph_id=graph_id,
                revision=latest,
                state_hash=sh,
                kind="noop",
                total_ms=0.0,
                db_ms=0.0,
                is_noop=True,
            )
        nxt = latest + 1
        self._revs[graph_id][nxt] = {
            "graph_id": graph_id,
            "revision": nxt,
            "state_hash": sh,
            "nodes": nodes,
            "edges": edges,
        }
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=nxt,
            state_hash=sh,
            kind="delta",
            total_ms=0.0,
            db_ms=0.0,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        self.read_calls += 1
        if graph_id not in self._revs or revision not in self._revs[graph_id]:
            raise GraphNotFoundError(f"{graph_id}@{revision}")
        state = copy.deepcopy(self._revs[graph_id][revision])
        return state, ReadMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=revision,
            state_hash=state["state_hash"],
            node_count=len(state["nodes"]),
            edge_count=len(state["edges"]),
            total_ms=0.0,
            db_ms=0.0,
            storage_tier="hot_mem",
        )

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        if graph_id not in self._revs:
            raise GraphNotFoundError(graph_id)
        return self.get_revision(graph_id, max(self._revs[graph_id]))

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str):
        return self.get_latest(graph_id)

    def get_component(self, graph_id: str, node_id: str, *, revision: int | None = None):
        state, rm = self.get_latest(graph_id) if revision is None else self.get_revision(graph_id, revision)
        found = next((n for n in state["nodes"] if n["id"] == node_id), None)
        return found, rm

    def get_subgraph(self, graph_id: str, root_ids: list[str], *, max_depth: int = 2, revision: int | None = None):
        return self.get_latest(graph_id) if revision is None else self.get_revision(graph_id, revision)

    def delete_graph(self, graph_id: str) -> float:
        self._revs.pop(graph_id, None)
        return 0.1

    def clone_graph(self, source_graph_id: str, target_graph_id: str, *, at_revision: int | None = None) -> CommitMetrics:
        state, _ = self.get_latest(source_graph_id) if at_revision is None else self.get_revision(source_graph_id, at_revision)
        return self.create_graph({"graph_id": target_graph_id, "nodes": state["nodes"], "edges": state["edges"]})

    def storage_footprint(self) -> dict[str, Any]:
        return {"hot_graphs": len(self._revs)}

    def clear_variant_data(self) -> None:
        self._revs.clear()


def _sample_graph(gid: str = "g-1") -> dict[str, Any]:
    return {
        "graph_id": gid,
        "nodes": [
            {"id": "n1", "name": "api", "type_key": "fastapi", "layer": "app", "properties": {"cpu": 2}},
            {"id": "n2", "name": "db", "type_key": "postgresql", "layer": "data", "properties": {"cpu": 4}},
        ],
        "edges": [
            {"id": "e1", "source": "n1", "target": "n2", "rel_type": "REQUIRES", "properties": {}},
        ],
    }


def test_snapshot_codecs_and_checkpoint_policies():
    payload = {"nodes": _sample_graph()["nodes"], "edges": _sample_graph()["edges"]}
    for codec in (JsonbSnapshotCodec(), MsgpackZlibSnapshotCodec(level=6)):
        encoded = codec.encode(payload)
        assert encoded.stored_bytes > 0
        decoded, dec_ms = codec.decode(encoded.data)
        assert decoded == payload
        assert dec_ms >= 0.0

    fixed = FixedIntervalCheckpointPolicy(interval=5)
    assert fixed.should_checkpoint(revision=1, chain_len=0).should_checkpoint is True
    assert fixed.should_checkpoint(revision=4, chain_len=3).should_checkpoint is False
    assert fixed.should_checkpoint(revision=6, chain_len=5).should_checkpoint is True

    adaptive = AdaptiveCheckpointPolicyStrategy()
    assert adaptive.should_checkpoint(revision=1, chain_len=0).should_checkpoint is True
    assert adaptive.should_checkpoint(
        revision=10,
        chain_len=9,
        cum_delta_bytes=900,
        last_checkpoint_bytes=1000,
    ).should_checkpoint is True


def test_full_gof_decorator_stack_composition():
    core = InMemoryGraphStore()
    wal_counter = {"bytes": 1000}
    projections: list[tuple[str, int, int]] = []
    deleted_projections: list[str] = []

    def _project(gid: str, rev: int, nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> float:
        projections.append((gid, rev, len(nodes)))
        return 1.25

    with tempfile.TemporaryDirectory() as tmpdir:
        cold = LocalCompressedColdStore(tmpdir)
        cold_layer = ColdTierArchivalDecorator(core, cold, codec=MsgpackZlibSnapshotCodec(level=6))
        neo4j_layer = Neo4jProjectionDecorator(
            cold_layer,
            project_fn=_project,
            delete_fn=deleted_projections.append,
            sync_immediately=True,
        )
        cache_layer = CachingStoreDecorator(neo4j_layer, GraphCacheManager(strategy="revision_keyed"))
        store = NormalizingAndMetricsDecorator(
            cache_layer,
            wal_reader=lambda: (wal_counter.__setitem__("bytes", wal_counter["bytes"] + 256) or wal_counter["bytes"]),
        )

        # 1. Create graph flows through Normalization -> Cache -> Neo4j -> Cold -> Core
        m1 = store.create_graph(_sample_graph("g-stack"))
        assert m1.revision == 1
        assert m1.wal_bytes_delta == 256
        assert m1.extra["neo4j_projection_ms"] == 1.25
        assert projections == [("g-stack", 1, 2)]

        # 2. First read misses cache and hits core; second read is served from RAM cache
        s1, rm1 = store.get_revision("g-stack", 1)
        assert rm1.extra["cache_hit"] is False
        assert core.read_calls == 1

        s1_cached, rm1_cached = store.get_revision("g-stack", 1)
        assert rm1_cached.extra["cache_hit"] is True
        assert rm1_cached.storage_tier == "ram_cache"
        assert s1_cached["state_hash"] == s1["state_hash"]
        assert core.read_calls == 1

        # 3. Archive revision 1 into cold store, invalidate cache, verify cold read with SHA-256 check
        arch = cold_layer.archive_revision("g-stack", 1)
        assert arch["stored_bytes"] > 0
        cache_layer.cache.clear()
        s1_cold, rm1_cold = store.get_revision("g-stack", 1)
        assert rm1_cold.storage_tier == "cold_object_store"
        assert s1_cold["state_hash"] == s1["state_hash"]
        assert store.storage_footprint()["archived_revisions"] == 1

        # 4. Commit revision 2 invalidates cache and projects to Neo4j
        g2 = _sample_graph("g-stack")
        g2["nodes"].append({"id": "n3", "name": "cache", "type_key": "redis", "layer": "data", "properties": {}})
        m2 = store.commit_revision("g-stack", 1, g2["nodes"], g2["edges"])
        assert m2.revision == 2
        assert projections[-1] == ("g-stack", 2, 3)

        # 5. Delete cleans cache, cold tier, Neo4j projection, and core store
        store.delete_graph("g-stack")
        assert deleted_projections == ["g-stack"]
        assert store.storage_footprint()["archived_revisions"] == 0
        with pytest.raises(GraphNotFoundError):
            store.get_revision("g-stack", 2)


def test_outbox_broker_decorator_orchestrates_outbox_and_telemetry():
    @dataclass
    class _FakeEnvelope:
        job_id: str
        execution_framework: str = ""

        def model_copy(self, *, update: dict[str, Any]) -> _FakeEnvelope:
            return _FakeEnvelope(
                job_id=self.job_id,
                execution_framework=update.get("execution_framework", self.execution_framework),
            )

    class _FakeTransport:
        variant_id = "V-TEST"

        def __init__(self) -> None:
            self.sent: list[_FakeEnvelope] = []

        def publish(self, envelope, *, create_lease=False, fail_after_db_before_publish=False) -> str:
            self.sent.append(envelope)
            return envelope.job_id

        def publish_raw(self, raw_payload: str, queue: str) -> None:
            pass

        def cancel(self, job_id: str) -> bool:
            return False

        def healthcheck(self) -> dict[str, Any]:
            return {"ok": True}

        def close(self) -> None:
            pass

    class _FakeJobManager:
        def __init__(self) -> None:
            self.created: list[tuple[str, str]] = []
            self.published: list[tuple[str, str]] = []
            self.cancelled: list[str] = []

        def create_job_with_outbox(self, env, *, target_broker, create_lease, fail_after_db_before_publish):
            self.created.append((env.job_id, target_broker))
            return True, "outbox-1"

        def mark_outbox_published(self, job_id: str, *, framework: str) -> None:
            self.published.append((job_id, framework))

        def request_cancel(self, job_id: str) -> bool:
            self.cancelled.append(job_id)
            return True

    transport = _FakeTransport()
    jm = _FakeJobManager()
    decorated = OutboxBrokerDecorator(transport, jm, framework_label="dramatiq-redis")

    # Normal publish: persists outbox -> sends via transport -> marks published
    jid1 = decorated.publish(_FakeEnvelope("job-1"))
    assert jid1 == "job-1"
    assert len(transport.sent) == 1
    assert transport.sent[0].execution_framework == "dramatiq-redis"
    assert jm.created == [("job-1", "dramatiq-redis")]
    assert jm.published == [("job-1", "dramatiq-redis")]

    # Simulated crash after DB write before broker send: skips transport & mark_published
    jid2 = decorated.publish(_FakeEnvelope("job-2"), fail_after_db_before_publish=True)
    assert jid2 == "job-2"
    assert len(transport.sent) == 1
    assert jm.published == [("job-1", "dramatiq-redis")]

    # Cancel routes through JobManager
    assert decorated.cancel("job-1") is True
    assert jm.cancelled == ["job-1"]
    assert len(decorated.publish_latencies_ms) == 2

    # Bounded latency buffer + guard against double-outbox wrapping
    bounded = OutboxBrokerDecorator(transport, jm, framework_label="dramatiq-redis", max_latency_samples=2)
    for i in range(5):
        bounded.publish(_FakeEnvelope(f"job-b-{i}"))
    assert len(bounded.publish_latencies_ms) == 2

    transport.jm = jm  # type: ignore[attr-defined]
    with pytest.raises(ValueError, match="duplicate outbox"):
        OutboxBrokerDecorator(transport, jm, framework_label="dramatiq-redis")


def test_decorator_edge_cases_wal_chain_overwrite_clone_and_sync_fallback():
    """Verifies stacked WAL discovery, create_graph cache invalidation, clone projection, cold component read & outbox fallback."""
    core = InMemoryGraphStore()
    wal_state = {"bytes": 0}
    core._wal_now = lambda: (wal_state.__setitem__("bytes", wal_state["bytes"] + 128) or wal_state["bytes"])  # type: ignore[attr-defined]

    projections: list[tuple[str, int]] = []
    fail_once = {"boom": True}

    def _flaky_project(gid: str, rev: int, _nodes, _edges) -> float:
        if fail_once["boom"] and gid == "g-fail":
            fail_once["boom"] = False
            raise RuntimeError("transient neo4j timeout")
        projections.append((gid, rev))
        return 0.5

    with tempfile.TemporaryDirectory() as tmpdir:
        cold = LocalCompressedColdStore(tmpdir)
        cold_layer = ColdTierArchivalDecorator(core, cold)
        neo4j_layer = Neo4jProjectionDecorator(cold_layer, project_fn=_flaky_project, sync_immediately=True)
        cache_layer = CachingStoreDecorator(neo4j_layer, GraphCacheManager(strategy="revision_keyed"))
        # Note: NO explicit wal_reader — must auto-discover `_wal_now` through the decorator chain!
        store = NormalizingAndMetricsDecorator(cache_layer)

        # 1. Stacked WAL discovery works without explicit wal_reader
        m1 = store.create_graph(_sample_graph("g-edge"))
        assert m1.wal_bytes_delta == 128

        # 2. get_latest populates & serves cache; overwrite via create_graph invalidates stale cache
        s_a, _ = store.get_latest("g-edge")
        assert len(s_a["nodes"]) == 2
        g_new = _sample_graph("g-edge")
        g_new["nodes"].append({"id": "n3", "name": "extra", "type_key": "redis", "layer": "data", "properties": {}})
        store.create_graph(g_new)
        s_b, _ = store.get_latest("g-edge")
        assert len(s_b["nodes"]) == 3

        # 3. Cold tier serves archived revision for get_component and clears on overwrite
        cold_layer.archive_revision("g-edge", 1)
        cache_layer.cache.clear()
        comp, rm_comp = cold_layer.get_component("g-edge", "n3", revision=1)
        assert comp is not None and comp["id"] == "n3"
        assert rm_comp.storage_tier == "cold_object_store"

        # 4. clone_graph propagates to Neo4j projection
        store.clone_graph("g-edge", "g-clone")
        assert ("g-clone", 1) in projections

        # 5. Sync Neo4j projection failure queues into pending_outbox for recovery
        with pytest.raises(RuntimeError, match="transient neo4j timeout"):
            store.create_graph(_sample_graph("g-fail"))
        assert len(neo4j_layer.pending_outbox) == 1
        assert neo4j_layer.flush_pending_projections() == 1
        assert ("g-fail", 1) in projections
