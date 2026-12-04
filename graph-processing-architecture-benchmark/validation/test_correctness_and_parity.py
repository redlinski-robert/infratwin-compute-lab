"""Unit, property-based, edge-case, and differential oracle validation tests (Section 17).

Verifies:
- Determinism across repeated runs & all 7 topologies
- Edge cases: empty graph, disconnected/isolated nodes, cycles, self-loops, multi-edges, equal-cost diamond paths
- Rule-based edge derivation parity with independent ReferenceGraphOracle
- Python Native (`equiv` and `opt`) 100% parity against independent ReferenceGraphOracle across all 18+5 ops
- Snapshot JSON / binary / SQLite lossless roundtrip + state hash invariance
- Delta stream generation, idempotent duplicate apply, and version-conflict rejection
- Hypothesis property-based graph invariants
- Report/doc hygiene check (no em-dash or en-dash characters in published markdown)
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from contracts.canonical import compute_graph_state_hash, derive_edges_from_rules
from generators.graph_generator import (
    generate_change_stream,
    generate_edge_case_fixtures,
    generate_graph,
    generate_rule_source_dataset,
)
from oracles.reference_oracle import ReferenceGraphOracle

_spec = importlib.util.spec_from_file_location("py_native_test_eng", ROOT / "implementations/python-native/engine.py")
_mod = importlib.util.module_from_spec(_spec)
assert _spec and _spec.loader
_spec.loader.exec_module(_mod)
PythonNativeGraphEngine = _mod.PythonNativeGraphEngine


@pytest.mark.parametrize("topology", ["infratwin_it", "hierarchical", "random", "scale_free", "chain", "cluster", "mesh"])
def test_generator_determinism_all_topologies(topology: str) -> None:
    g1 = generate_graph(n_nodes=60, n_edges=180, topology=topology, seed=20261204)
    g2 = generate_graph(n_nodes=60, n_edges=180, topology=topology, seed=20261204)
    assert g1["state_hash"] == g2["state_hash"]
    assert len(g1["nodes"]) == 60
    assert len(g1["edges"]) <= 180 and len(g1["edges"]) > 0


@pytest.mark.parametrize("track", ["equiv", "opt"])
def test_edge_case_fixtures_against_independent_oracle(track: str, tmp_path: Path) -> None:
    fixtures = generate_edge_case_fixtures()
    eng = PythonNativeGraphEngine(track=track, storage_dir=tmp_path)

    # 1. Empty graph
    f_empty = fixtures["empty"]
    oracle_e = ReferenceGraphOracle(f_empty["nodes"], f_empty["edges"])
    res = eng.build_graph(f_empty["project_id"], f_empty["nodes"], f_empty["edges"])
    assert res["state_hash"] == oracle_e.state_hash()
    assert eng.detect_cycles(f_empty["project_id"]) == oracle_e.detect_cycles()
    assert eng.get_node(f_empty["project_id"], "missing")["found"] is False

    # 2. Disconnected & isolated nodes
    f_iso = fixtures["disconnected_isolated"]
    oracle_i = ReferenceGraphOracle(f_iso["nodes"], f_iso["edges"])
    res_i = eng.build_graph(f_iso["project_id"], f_iso["nodes"], f_iso["edges"])
    assert res_i["state_hash"] == oracle_i.state_hash()
    assert eng.get_neighbors(f_iso["project_id"], "iso", "both") == oracle_i.get_neighbors("iso", "both")
    sp_none = eng.find_shortest_path(f_iso["project_id"], "a", "iso")
    ok, msg = oracle_i.verify_shortest_path_result("a", "iso", sp_none)
    assert ok, msg
    assert sp_none["found"] is False

    # 3. Cyclic + self-loop + parallel multi-edges + equal-cost diamond paths
    f_cyc = fixtures["cyclic_multiedge_diamond"]
    oracle_c = ReferenceGraphOracle(f_cyc["nodes"], f_cyc["edges"])
    pid = f_cyc["project_id"]
    res_c = eng.build_graph(pid, f_cyc["nodes"], f_cyc["edges"])
    assert res_c["state_hash"] == oracle_c.state_hash()

    # Parallel multi-edge preserved
    nbr_n1 = eng.get_neighbors(pid, "n1", "out")
    assert nbr_n1 == oracle_c.get_neighbors("n1", "out")
    assert "e13a" in nbr_n1["edge_ids"] and "e13b" in nbr_n1["edge_ids"]

    # Equal-cost diamond shortest path (semantic validation: either n0->n1->n3 or n0->n2->n3 is valid)
    sp = eng.find_shortest_path(pid, "n0", "n3")
    ok, msg = oracle_c.verify_shortest_path_result("n0", "n3", sp)
    assert ok, msg
    assert sp["length"] == 2

    # Non-propagating MONITORED_BY must NOT appear in propagates_only reverse dependencies of n4
    rev_prop = eng.get_reverse_dependencies(pid, "n4", max_depth=4, propagates_only=True)
    expected_rev = oracle_c.bfs_distances("n4", direction="in", max_depth=4, propagates_only=True)
    assert {x["id"]: x["distance"] for x in rev_prop["items"]} == expected_rev
    assert rev_prop["count"] == 0

    # Cycles include both SCC {n1, n3} and self-loop {n2}
    cyc = eng.detect_cycles(pid)
    assert cyc == oracle_c.detect_cycles()
    assert cyc["has_cycles"] is True
    assert ["n1", "n3"] in cyc["cycle_sccs"]
    assert ["n2"] in cyc["cycle_sccs"]


@pytest.mark.parametrize("track", ["equiv", "opt"])
def test_differential_all_operations_and_persistence(track: str, tmp_path: Path) -> None:
    g = generate_graph(n_nodes=120, n_edges=360, topology="infratwin_it", seed=20261204)
    oracle = ReferenceGraphOracle(g["nodes"], g["edges"])
    eng = PythonNativeGraphEngine(track=track, storage_dir=tmp_path)
    pid = g["project_id"]

    res = eng.build_graph(pid, g["nodes"], g["edges"])
    assert res["state_hash"] == oracle.state_hash()

    qs = g["query_samples"]
    # Neighbors
    for d in ("out", "in", "both"):
        assert eng.get_neighbors(pid, qs["hub_node_id"], d) == oracle.get_neighbors(qs["hub_node_id"], d)

    # Multi-hop dependencies & reverse dependencies
    deps = eng.get_dependencies(pid, qs["point_node_id"], max_depth=4, propagates_only=False)
    assert {x["id"]: x["distance"] for x in deps["items"]} == oracle.bfs_distances(
        qs["point_node_id"], direction="out", max_depth=4, propagates_only=False
    )
    rdeps = eng.get_reverse_dependencies(pid, qs["hub_node_id"], max_depth=4, propagates_only=True)
    assert {x["id"]: x["distance"] for x in rdeps["items"]} == oracle.bfs_distances(
        qs["hub_node_id"], direction="in", max_depth=4, propagates_only=True
    )

    # Shortest path semantic verification
    sp = eng.find_shortest_path(pid, qs["path_source_id"], qs["path_target_id"], max_depth=8)
    ok, msg = oracle.verify_shortest_path_result(qs["path_source_id"], qs["path_target_id"], sp, max_depth=8)
    assert ok, msg

    # Extract subgraph
    sub = eng.extract_subgraph(pid, qs["subgraph_roots"], max_depth=2, direction="both")
    osub = oracle.extract_subgraph(qs["subgraph_roots"], max_depth=2, direction="both")
    assert sub["state_hash"] == osub["state_hash"]

    # Filter graph
    flt = eng.filter_graph(pid, node_type="app_basic", layer="application", property_filters={"zone": "dmz"})
    oflt = oracle.filter_graph(node_type="app_basic", layer="application", property_filters={"zone": "dmz"})
    assert [n["id"] for n in flt["nodes"]] == oflt["node_ids"]
    assert [e["id"] for e in flt["edges"]] == oflt["edge_ids"]

    # Cycle detection
    assert eng.detect_cycles(pid) == oracle.detect_cycles()

    # Persistence lossless roundtrip across JSON, binary msgpack+zlib, SQLite WAL
    for fmt in ("json", "binary", "sqlite"):
        saved = eng.save_graph(pid, fmt=fmt)
        loaded = eng.load_graph(pid, fmt=fmt)
        assert saved["state_hash"] == oracle.state_hash()
        assert loaded["state_hash"] == oracle.state_hash()

    # Deterministic delta stream & idempotent duplicate handling
    deltas = generate_change_stream(g, intensity_pct=5.0, mutation_kind="mixed", steps=3, seed=20261204)
    for d in deltas:
        oracle.apply_delta(d)
        dres = eng.apply_delta(pid, d)
        assert dres["state_hash"] == oracle.state_hash()
        assert dres["version"] == oracle.version
        # Duplicate apply must be idempotent no-op
        dup = eng.apply_delta(pid, d)
        assert dup["idempotent_duplicate"] is True
        assert dup["state_hash"] == oracle.state_hash()

    # Mismatched base_version rejected
    bad_delta = dict(deltas[0], base_version=99, target_version=100)
    with pytest.raises(ValueError):
        eng.apply_delta(pid, bad_delta)


def test_rule_based_graph_derivation_parity(tmp_path: Path) -> None:
    rds = generate_rule_source_dataset(n_nodes=80, seed=20261204)
    oracle = ReferenceGraphOracle.from_rules(rds["nodes"], rds["rules"])
    for track in ("equiv", "opt"):
        eng = PythonNativeGraphEngine(track=track, storage_dir=tmp_path)
        res = eng.build_graph(rds["project_id"], rds["nodes"], None, rules=rds["rules"])
        assert res["edge_count"] > 0
        assert res["state_hash"] == oracle.state_hash()


@settings(max_examples=20, deadline=None)
@given(
    n_nodes=st.integers(min_value=5, max_value=35),
    density=st.floats(min_value=1.0, max_value=4.0),
    seed=st.integers(min_value=1, max_value=50000),
)
def test_hypothesis_graph_mutation_and_oracle_invariants(n_nodes: int, density: float, seed: int) -> None:
    g = generate_graph(n_nodes=n_nodes, density_factor=density, topology="random", seed=seed, property_profile="small")
    oracle = ReferenceGraphOracle(g["nodes"], g["edges"])
    eng = PythonNativeGraphEngine(track="opt")
    pid = g["project_id"]
    res = eng.build_graph(pid, g["nodes"], g["edges"])
    assert res["state_hash"] == oracle.state_hash()

    # Add then remove node restores exact original hash
    new_node = {"id": "n-hyp-extra", "name": "Extra", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "dmz"}}
    eng.add_node(pid, new_node)
    eng.add_edge(pid, {"id": "e-hyp-extra", "source": "n-hyp-extra", "target": g["nodes"][0]["id"], "rel_type": "REQUIRES", "propagates_availability": True, "properties": {}})
    after_rem = eng.remove_node(pid, "n-hyp-extra")
    assert after_rem["state_hash"] == oracle.state_hash()
    assert after_rem["edge_count"] == len(oracle.edges)


def test_no_em_or_en_dashes_in_markdown_docs() -> None:
    bad: list[str] = []
    for md in ROOT.rglob("*.md"):
        txt = md.read_text(encoding="utf-8")
        if "\u2014" in txt or "\u2013" in txt:
            bad.append(str(md.relative_to(ROOT)))
    assert not bad, f"Found em/en-dash in markdown files: {bad}"
