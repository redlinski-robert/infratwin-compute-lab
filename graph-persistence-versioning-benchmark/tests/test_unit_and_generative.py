"""Deterministic unit & Hypothesis generative tests for GRAPH-BENCH-02 (no external DB required)."""
from __future__ import annotations

import copy
import sys
import tempfile
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(BENCH01_ROOT), str(BENCH02_ROOT), str(REPO_ROOT)):
    if _p in sys.path:
        sys.path.remove(_p)
    sys.path.insert(0, _p)

from analysis.config import load_config
from cache.cache_strategies import GraphCacheManager
from contracts.canonical import compute_graph_state_hash
from generators.infra_generator import ALL_TOPOLOGIES, generate_infra_graph, generate_multi_graph_corpus
from generators.revision_generator import (
    CHANGE_SCENARIOS,
    apply_delta_to_state,
    apply_events_to_state,
    generate_revision_history,
)
from snapshot_strategies.adaptive_policy import AdaptiveCheckpointConfig, AdaptiveCheckpointPolicy
from snapshot_strategies.cas_dedup import decode_cas_manifest, encode_cas_manifest, prepare_cas_entities
from snapshot_strategies.codec import (
    decode_binary_compressed,
    decode_json_bytes,
    encode_binary_compressed,
    encode_json_bytes,
)
from storage.object_storage.s3_client import LocalCompressedColdStore
from validation.history_oracle import HistoryReferenceOracle


def test_analysis_config_validates_with_shared_package() -> None:
    cfg = load_config(BENCH02_ROOT / "configs" / "scenarios" / "analysis_config.json")
    assert cfg.experiment_id == "EXP-05"
    assert cfg.config_version == "GRAPH-BENCH-02-v1.0"
    assert len(cfg.sha256) == 64


@pytest.mark.parametrize("topology", ALL_TOPOLOGIES)
def test_all_9_topologies_deterministic_and_valid(topology: str) -> None:
    g1 = generate_infra_graph(n_nodes=60, avg_edges_per_node=3.0, topology=topology, seed=20261207)
    g2 = generate_infra_graph(n_nodes=60, avg_edges_per_node=3.0, topology=topology, seed=20261207)
    assert g1["state_hash"] == g2["state_hash"]
    assert len(g1["nodes"]) == 60
    nids = {n["id"] for n in g1["nodes"]}
    for e in g1["edges"]:
        assert e["source"] in nids and e["target"] in nids


def test_multi_graph_corpus_isolation_and_determinism() -> None:
    c1 = generate_multi_graph_corpus(n_graphs=10, nodes_per_graph=25, seed=99)
    c2 = generate_multi_graph_corpus(n_graphs=10, nodes_per_graph=25, seed=99)
    assert [g["state_hash"] for g in c1] == [g["state_hash"] for g in c2]
    assert len({g["graph_id"] for g in c1}) == 10


@pytest.mark.parametrize("scenario", CHANGE_SCENARIOS)
def test_all_12_revision_scenarios_delta_and_event_replay_parity(scenario: str) -> None:
    base = generate_infra_graph(n_nodes=50, avg_edges_per_node=3.0, topology="multi_layer", property_profile="medium", seed=42)
    steps, states = generate_revision_history(base, num_revisions=8, change_pct=10.0, scenario=scenario, seed=42, include_states=True)
    assert states is not None and len(steps) == 7

    oracle = HistoryReferenceOracle(base)
    ev_nodes = {n["id"]: copy.deepcopy(n) for n in base["nodes"]}
    ev_edges = {e["id"]: copy.deepcopy(e) for e in base["edges"]}

    for step in steps:
        oracle.record_step(step)
        apply_events_to_state(ev_nodes, ev_edges, step.events)
        ev_state = {
            "nodes": list(ev_nodes.values()),
            "edges": list(ev_edges.values()),
            "state_hash": compute_graph_state_hash(list(ev_nodes.values()), list(ev_edges.values())),
        }
        ok, errs = oracle.verify_reconstructed(step.revision, ev_state, check_queries=True)
        assert ok, f"Scenario {scenario} rev {step.revision} event replay failed: {errs}"
        if scenario == "noop_revision":
            assert step.is_noop is True
            assert len(step.events) == 0


@settings(max_examples=12, deadline=None)
@given(
    seed=st.integers(min_value=1, max_value=100_000),
    change_pct=st.sampled_from([0.0, 1.0, 5.0, 15.0, 35.0]),
    n_revs=st.integers(min_value=3, max_value=10),
)
def test_generative_random_histories_oracle_verified(seed: int, change_pct: float, n_revs: int) -> None:
    base = generate_infra_graph(n_nodes=35, avg_edges_per_node=2.5, topology="multi_layer", property_profile="small", seed=seed)
    steps, _ = generate_revision_history(base, num_revisions=n_revs, change_pct=change_pct, scenario="mixed_realistic", seed=seed)
    oracle = HistoryReferenceOracle(base)

    d_nodes = {n["id"]: copy.deepcopy(n) for n in base["nodes"]}
    d_edges = {e["id"]: copy.deepcopy(e) for e in base["edges"]}
    e_nodes = {n["id"]: copy.deepcopy(n) for n in base["nodes"]}
    e_edges = {e["id"]: copy.deepcopy(e) for e in base["edges"]}

    for s in steps:
        oracle.record_step(s)
        apply_delta_to_state(d_nodes, d_edges, s.delta)
        apply_events_to_state(e_nodes, e_edges, s.events)
        for label, nm, em in (("delta", d_nodes, d_edges), ("event", e_nodes, e_edges)):
            cand = {"nodes": list(nm.values()), "edges": list(em.values())}
            ok, errs = oracle.verify_reconstructed(s.revision, cand, check_queries=True)
            assert ok, f"Generative {label} mismatch (seed={seed}, rev={s.revision}): {errs}"


def test_codecs_cas_and_adaptive_policy() -> None:
    g = generate_infra_graph(n_nodes=40, avg_edges_per_node=3.0, topology="multi_layer", property_profile="large", seed=7)
    jb, _ = encode_json_bytes(g)
    dec_j, _ = decode_json_bytes(jb)
    assert dec_j["state_hash"] == g["state_hash"]

    comp, raw_len, _ = encode_binary_compressed({"nodes": g["nodes"], "edges": g["edges"]})
    assert len(comp) < raw_len
    dec_b, _ = decode_binary_compressed(comp)
    assert compute_graph_state_hash(dec_b["nodes"], dec_b["edges"]) == g["state_hash"]

    entries, nh, eh, _ = prepare_cas_entities(g["nodes"], g["edges"])
    mblob, _, _ = encode_cas_manifest(nh, eh)
    nh2, eh2, _ = decode_cas_manifest(mblob)
    assert nh2 == nh and eh2 == eh
    assert len(entries) > 0

    policy = AdaptiveCheckpointPolicy(AdaptiveCheckpointConfig(min_chain_len=3, max_chain_len=20, cum_delta_ratio_threshold=0.5))
    assert policy.decide(chain_len=0, cum_delta_bytes=0, last_checkpoint_bytes=1000, est_replay_ms=0.0, historical_read_ratio=0.1, node_count=500).should_checkpoint
    assert not policy.decide(chain_len=2, cum_delta_bytes=100, last_checkpoint_bytes=1000, est_replay_ms=1.0, historical_read_ratio=0.1, node_count=500).should_checkpoint
    assert policy.decide(chain_len=5, cum_delta_bytes=600, last_checkpoint_bytes=1000, est_replay_ms=2.0, historical_read_ratio=0.1, node_count=500).reason == "cum_delta_ratio"
    assert policy.decide(chain_len=10, cum_delta_bytes=100, last_checkpoint_bytes=1000, est_replay_ms=2.0, historical_read_ratio=0.6, node_count=500).should_checkpoint


def test_local_cold_store_sha256_integrity() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        cs = LocalCompressedColdStore(tmp)
        meta = cs.put_object("p09/g1/r0001.bin", b"hello-infratwin-graph")
        data, _ = cs.get_object(meta["key"], expected_sha256=meta["sha256"])
        assert data == b"hello-infratwin-graph"
        with pytest.raises(ValueError):
            cs.get_object(meta["key"], expected_sha256="0" * 64)


def test_cache_strategies_and_zero_stale_revision_keyed() -> None:
    g1 = generate_infra_graph(n_nodes=30, avg_edges_per_node=2.0, seed=11, graph_id="cg-1")
    g2 = copy.deepcopy(g1)
    g2["nodes"][0]["properties"]["criticality"] = 99
    g2["state_hash"] = compute_graph_state_hash(g2["nodes"], g2["edges"])
    revs = {1: g1, 2: g2}

    cm = GraphCacheManager("revision_keyed", max_entries=8)
    s1 = cm.get_graph("cg-1", 1, lambda gid, r: revs[r])
    s1b = cm.get_graph("cg-1", 1, lambda gid, r: revs[r])
    s2 = cm.get_graph("cg-1", 2, lambda gid, r: revs[r])
    assert cm.metrics.hits == 1 and cm.metrics.misses == 2
    assert cm.metrics.stale_reads == 0
    assert s1.state_hash() == s1b.state_hash() != s2.state_hash()

    # Non-revision-keyed LRU without invalidation detects stale read transparently
    lru = GraphCacheManager("lru", max_entries=8)
    lru.get_graph("cg-1", 1, lambda gid, r: revs[r])
    lru.get_graph("cg-1", 2, lambda gid, r: revs[r])
    assert lru.metrics.stale_reads == 1


def test_differential_edge_rewire_then_old_endpoint_delete_regression() -> None:
    """Regression test for multi-step differential diff when an edge is rewired off a later-deleted node."""
    from generators.revision_generator import compute_state_delta

    n_prev = {
        "a": {"id": "a", "name": "A", "type_key": "app_service", "layer": "application", "parent_id": None, "properties": {}},
        "b": {"id": "b", "name": "B", "type_key": "database_pg", "layer": "data", "parent_id": None, "properties": {}},
        "c": {"id": "c", "name": "C", "type_key": "database_pg", "layer": "data", "parent_id": None, "properties": {}},
    }
    e_prev = {
        "e1": {"id": "e1", "source": "a", "target": "b", "rel_type": "READS_WRITES", "propagates_availability": True, "properties": {}},
    }
    n_next = {"a": copy.deepcopy(n_prev["a"]), "c": copy.deepcopy(n_prev["c"])}
    e_next = {
        "e1": {"id": "e1", "source": "a", "target": "c", "rel_type": "READS_WRITES", "propagates_availability": True, "properties": {}},
    }
    diff = compute_state_delta(n_prev, e_prev, n_next, e_next, base_revision=1, target_revision=62)
    work_n, work_e = copy.deepcopy(n_prev), copy.deepcopy(e_prev)
    apply_delta_to_state(work_n, work_e, diff)
    assert "e1" in work_e and work_e["e1"]["target"] == "c"
    assert compute_graph_state_hash(list(work_n.values()), list(work_e.values())) == compute_graph_state_hash(
        list(n_next.values()), list(e_next.values())
    )
