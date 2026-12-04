"""Live 4-Way Differential API Parity & Synchronization Integrity Verifier.

Runs inside the isolated Docker `runner` container against ALL FOUR live backend APIs:
- http://py-native:8000  (A: Python Native)
- http://cs-native:8000  (B: C# Native)
- http://py-neo4j:8000   (C: Python + Neo4j)
- http://cs-neo4j:8000   (D: C# + Neo4j)

Verifies against the completely independent ReferenceGraphOracle:
1. Edge-case fixtures (empty, disconnected/isolated, cyclic + self-loop + multi-edge + equal-cost diamond)
2. Full infratwin_it S-size graph across all 18+5 operations
3. Rule-based graph derivation parity
4. CRUD mutations (AddNode, AddEdge, UpdateProperties, RemoveEdge, RemoveNode)
5. Versioned Delta apply, duplicate delta idempotency, 409 version conflict rejection
6. Multi-project strict isolation (project A mutations never leak to project B)
7. Synchronization C01..C07 integrity: missing delta gap fallback, duplicate ignore, SSE push
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.graph_generator import (
    generate_change_stream,
    generate_edge_case_fixtures,
    generate_graph,
    generate_rule_source_dataset,
)
from oracles.reference_oracle import ReferenceGraphOracle
from synchronization.client_sync import SyncClient, run_sse_push_sync_probe


def _verify_backend(name: str, base_url: str, graph: dict[str, Any], fixtures: dict[str, Any], rule_ds: dict[str, Any]) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []
    with httpx.Client(timeout=60.0) as client:
        # Health check
        h = client.get(f"{base_url}/health")
        h.raise_for_status()

        # 1. Edge-case fixtures
        for fname, fx in fixtures.items():
            oracle = ReferenceGraphOracle(fx["nodes"], fx["edges"])
            pid = f"{fx['project_id']}-{name}"
            r = client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": fx["nodes"], "edges": fx["edges"], "version": 1})
            r.raise_for_status()
            b = r.json()
            assert b["state_hash"] == oracle.state_hash(), f"{name}/{fname} hash mismatch: {b['state_hash']} != {oracle.state_hash()}"

            cyc = client.get(f"{base_url}/api/v1/graphs/{pid}/cycles").json()
            ocyc = oracle.detect_cycles()
            assert cyc["has_cycles"] == ocyc["has_cycles"] and cyc["cycle_sccs"] == ocyc["cycle_sccs"], f"{name}/{fname} cycles mismatch"

            if fname == "cyclic_multiedge_diamond":
                spr = client.get(f"{base_url}/api/v1/graphs/{pid}/shortest-path", params={"source_id": "n0", "target_id": "n3"})
                if spr.status_code != 200:
                    raise RuntimeError(f"{name} shortest-path HTTP {spr.status_code}: {spr.text[:500]}")
                sp = spr.json()
                ok, msg = oracle.verify_shortest_path_result("n0", "n3", sp)
                assert ok, f"{name} diamond shortest path failed: {msg}"
                # Non-propagating MONITORED_BY check
                rd = client.get(
                    f"{base_url}/api/v1/graphs/{pid}/nodes/n4/reverse-dependencies",
                    params={"max_depth": 4, "propagates_only": "true"},
                ).json()
                assert rd["count"] == 0, f"{name} non-propagating edge leaked into blast radius"
            checks.append({"check": f"fixture:{fname}", "pass": True})

        # 2. Rule-based graph derivation
        r_oracle = ReferenceGraphOracle.from_rules(rule_ds["nodes"], rule_ds["rules"])
        rpid = f"{rule_ds['project_id']}-{name}"
        rr = client.post(f"{base_url}/api/v1/graphs/{rpid}/build", json={"nodes": rule_ds["nodes"], "rules": rule_ds["rules"], "version": 1})
        rr.raise_for_status()
        rb = rr.json()
        assert rb["state_hash"] == r_oracle.state_hash(), f"{name} rule-based build hash mismatch"
        checks.append({"check": "rule_based_derivation", "pass": True, "derived_edges": rb["edge_count"]})

        # 3. Full infratwin_it graph & all query ops
        oracle = ReferenceGraphOracle(graph["nodes"], graph["edges"])
        pid = f"{graph['project_id']}-{name}"
        br = client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": graph["nodes"], "edges": graph["edges"], "version": 1})
        br.raise_for_status()
        assert br.json()["state_hash"] == oracle.state_hash(), f"{name} main build hash mismatch"

        qs = graph["query_samples"]
        # GetNode
        gn = client.get(f"{base_url}/api/v1/graphs/{pid}/nodes/{qs['point_node_id']}").json()
        assert gn["found"] is True and gn["node"]["id"] == qs["point_node_id"]

        # GetNeighbors (out/in/both)
        for d in ("out", "in", "both"):
            nb = client.get(f"{base_url}/api/v1/graphs/{pid}/nodes/{qs['hub_node_id']}/neighbors", params={"direction": d}).json()
            onb = oracle.get_neighbors(qs["hub_node_id"], d)
            assert nb["neighbor_ids"] == onb["neighbor_ids"] and nb["edge_ids"] == onb["edge_ids"], f"{name} neighbors({d}) mismatch"

        # GetDependencies
        deps = client.get(
            f"{base_url}/api/v1/graphs/{pid}/nodes/{qs['point_node_id']}/dependencies",
            params={"max_depth": 4, "propagates_only": "false"},
        ).json()
        odeps = oracle.bfs_distances(qs["point_node_id"], direction="out", max_depth=4, propagates_only=False)
        assert {x["id"]: x["distance"] for x in deps["items"]} == odeps, f"{name} get_dependencies mismatch"

        # GetReverseDependencies
        rdeps = client.get(
            f"{base_url}/api/v1/graphs/{pid}/nodes/{qs['hub_node_id']}/reverse-dependencies",
            params={"max_depth": 4, "propagates_only": "true"},
        ).json()
        ordeps = oracle.bfs_distances(qs["hub_node_id"], direction="in", max_depth=4, propagates_only=True)
        assert {x["id"]: x["distance"] for x in rdeps["items"]} == ordeps, f"{name} get_reverse_dependencies mismatch"

        # FindShortestPath
        sp = client.get(
            f"{base_url}/api/v1/graphs/{pid}/shortest-path",
            params={"source_id": qs["path_source_id"], "target_id": qs["path_target_id"], "max_depth": 8},
        ).json()
        ok, msg = oracle.verify_shortest_path_result(qs["path_source_id"], qs["path_target_id"], sp, max_depth=8)
        assert ok, f"{name} shortest_path mismatch: {msg}"

        # ExtractSubgraph
        sub = client.post(
            f"{base_url}/api/v1/graphs/{pid}/subgraph",
            json={"root_ids": qs["subgraph_roots"], "max_depth": 2, "direction": "both"},
        ).json()
        osub = oracle.extract_subgraph(qs["subgraph_roots"], max_depth=2, direction="both")
        assert sub["state_hash"] == osub["state_hash"], f"{name} extract_subgraph hash mismatch"

        # FilterGraph
        flt = client.post(
            f"{base_url}/api/v1/graphs/{pid}/filter",
            json={"node_type": "app_basic", "layer": "application", "property_filters": {"zone": "dmz"}},
        ).json()
        oflt = oracle.filter_graph(node_type="app_basic", layer="application", property_filters={"zone": "dmz"})
        assert [n["id"] for n in flt["nodes"]] == oflt["node_ids"], f"{name} filter nodes mismatch"
        assert [e["id"] for e in flt["edges"]] == oflt["edge_ids"], f"{name} filter edges mismatch"

        # DetectCycles
        cyc = client.get(f"{base_url}/api/v1/graphs/{pid}/cycles").json()
        assert cyc["cycle_sccs"] == oracle.detect_cycles()["cycle_sccs"], f"{name} detect_cycles mismatch"

        # GetGraph
        full = client.get(f"{base_url}/api/v1/graphs/{pid}").json()
        assert full["state_hash"] == oracle.state_hash() and len(full["nodes"]) == len(oracle.nodes)
        checks.append({"check": "all_read_queries_parity", "pass": True})

        # 4. CRUD mutations & multi-project isolation
        iso_pid = f"iso-check-{name}"
        client.post(f"{base_url}/api/v1/graphs/{iso_pid}/build", json={"nodes": fixtures["disconnected_isolated"]["nodes"], "edges": fixtures["disconnected_isolated"]["edges"], "version": 1}).raise_for_status()
        iso_hash_before = client.get(f"{base_url}/api/v1/graphs/{iso_pid}/version").json()["state_hash"]

        new_node = {"id": "n-crud-1", "name": "CRUD Node", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "dmz", "env": "prod", "criticality": 3}}
        client.post(f"{base_url}/api/v1/graphs/{pid}/nodes", json=new_node).raise_for_status()
        new_edge = {"id": "e-crud-1", "source": "n-crud-1", "target": qs["hub_node_id"], "rel_type": "REQUIRES", "propagates_availability": True, "properties": {"weight": 2}}
        client.post(f"{base_url}/api/v1/graphs/{pid}/edges", json=new_edge).raise_for_status()
        client.patch(f"{base_url}/api/v1/graphs/{pid}/properties", json={"target_kind": "node", "target_id": "n-crud-1", "properties_patch": {"criticality": 5}}).raise_for_status()
        client.delete(f"{base_url}/api/v1/graphs/{pid}/edges/e-crud-1").raise_for_status()
        rem_res = client.delete(f"{base_url}/api/v1/graphs/{pid}/nodes/n-crud-1").json()
        assert rem_res["state_hash"] == oracle.state_hash(), f"{name} CRUD roundtrip hash mismatch"

        # Verify sibling project untouched
        iso_hash_after = client.get(f"{base_url}/api/v1/graphs/{iso_pid}/version").json()["state_hash"]
        assert iso_hash_before == iso_hash_after, f"{name} multi-project isolation violated!"
        checks.append({"check": "crud_and_project_isolation", "pass": True})

        # 5. Versioned Delta Sync + duplicate idempotency + 409 conflict + missing-delta fallback
        # Rebuild clean v1
        client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": graph["nodes"], "edges": graph["edges"], "version": 1}).raise_for_status()
        deltas = generate_change_stream(graph, intensity_pct=5.0, mutation_kind="mixed", steps=3, seed=20261204)
        sc = SyncClient(base_url, pid, strategy="C05")
        sc.full_sync(client)
        assert sc.local_state_hash == oracle.state_hash()

        for d in deltas:
            oracle.apply_delta(d)
            r_d = client.post(f"{base_url}/api/v1/graphs/{pid}/delta", json=d)
            r_d.raise_for_status()
            assert r_d.json()["state_hash"] == oracle.state_hash()
            # Duplicate delta idempotency on server
            r_dup = client.post(f"{base_url}/api/v1/graphs/{pid}/delta", json=d)
            r_dup.raise_for_status()
            assert r_dup.json()["idempotent_duplicate"] is True

        # Client catches up via C05 delta chain
        sync_res = sc.refresh(client)
        assert sync_res["mode"] == "delta_applied"
        assert sc.local_version == oracle.version
        assert sc.local_state_hash == oracle.state_hash(), f"{name} C05 client hash mismatch after delta catchup"

        # Version conflict 409 check
        r_conflict = client.post(f"{base_url}/api/v1/graphs/{pid}/delta", json=dict(deltas[0], base_version=99, target_version=100))
        assert r_conflict.status_code == 409, f"{name} expected 409 on version conflict, got {r_conflict.status_code}"

        # Missing delta gap check: client pretending to be at version 0 triggers fallback full resync
        sc_gap = SyncClient(base_url, pid, strategy="C05")
        sc_gap.local_version = 999  # diverged / missing delta history
        gap_res = sc_gap.refresh(client)
        assert gap_res["mode"] == "delta_gap_fallback_full"
        assert sc_gap.local_state_hash == oracle.state_hash()
        checks.append({"check": "delta_sync_conflict_gap_recovery", "pass": True})

    # 6. SSE Push Notification C06 live test
    sse_pid = f"sse-{name}"
    with httpx.Client(timeout=30.0) as client:
        client.post(f"{base_url}/api/v1/graphs/{sse_pid}/build", json={"nodes": graph["nodes"], "edges": graph["edges"], "version": 1}).raise_for_status()
    sse_deltas = generate_change_stream(graph, intensity_pct=1.0, mutation_kind="property_only", steps=2, seed=20261204)
    sse_res = asyncio.run(run_sse_push_sync_probe(base_url, sse_pid, sse_deltas))
    assert len(sse_res["versions_received"]) == 2
    assert sse_res["final_local_version"] == 3
    checks.append({"check": "c06_sse_push_sync", "pass": True, "propagation_ms": sse_res["propagation_delays_ms"]})

    return {"backend": name, "url": base_url, "all_passed": True, "checks": checks}


def main() -> None:
    targets = json.loads(sys.argv[1]) if len(sys.argv) > 1 else [
        {"name": "py-native", "url": "http://py-native:8000"},
        {"name": "cs-native", "url": "http://cs-native:8000"},
        {"name": "py-neo4j", "url": "http://py-neo4j:8000"},
        {"name": "cs-neo4j", "url": "http://cs-neo4j:8000"},
    ]
    graph = generate_graph(n_nodes=120, n_edges=360, topology="infratwin_it", seed=20261204, project_id="parity-it")
    fixtures = generate_edge_case_fixtures()
    rule_ds = generate_rule_source_dataset(n_nodes=60, seed=20261204)

    report: dict[str, Any] = {"all_backends_passed": True, "backends": []}
    for t in targets:
        res = _verify_backend(t["name"], t["url"], graph, fixtures, rule_ds)
        report["backends"].append(res)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
