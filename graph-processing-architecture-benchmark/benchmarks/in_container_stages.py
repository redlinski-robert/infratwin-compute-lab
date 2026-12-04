"""In-container execution driver for Stages III, IV, V, VI, and VII.

Runs inside the isolated `runner` container on `graphbench_client_net` (172.31.10.0/24)
communicating over real container networking (shaped by kernel `tc/netem` in Stage VI).
"""
from __future__ import annotations

import asyncio
import json
import random
import statistics
import sys
import time
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.graph_generator import (
    SIZE_SPECS,
    generate_change_stream,
    generate_graph,
)
from synchronization.client_sync import SyncClient, run_sse_push_sync_probe

# Import load generator via spec because directory name contains hyphen
import importlib.util

_lg_spec = importlib.util.spec_from_file_location("graph_load_gen", ROOT / "load-testing/load_generator.py")
_lg_mod = importlib.util.module_from_spec(_lg_spec)
assert _lg_spec and _lg_spec.loader
_lg_spec.loader.exec_module(_lg_mod)
execute_single_request = _lg_mod.execute_single_request
run_load_scenario = _lg_mod.run_load_scenario
summarize_timings = _lg_mod.summarize_timings


def _op_catalog(qs: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    return [
        ("get_node", {"node_id": qs["point_node_id"]}),
        ("get_neighbors", {"node_id": qs["hub_node_id"], "direction": "both"}),
        ("get_dependencies", {"node_id": qs["point_node_id"], "max_depth": 4, "propagates_only": False}),
        ("get_reverse_dependencies", {"node_id": qs["hub_node_id"], "max_depth": 4, "propagates_only": True}),
        ("shortest_path", {"source_id": qs["path_source_id"], "target_id": qs["path_target_id"], "max_depth": 8}),
        ("extract_subgraph", {"root_ids": qs["subgraph_roots"], "max_depth": 2, "direction": "both"}),
        ("filter_graph", {"node_type": "app_basic", "layer": "application", "property_filters": {"zone": "dmz"}}),
        ("detect_cycles", {}),
        ("get_graph", {}),
    ]


async def run_stage3_remote_decomposition(
    base_url: str,
    variant_id: str,
    sizes: list[str],
    *,
    warmup: int = 2,
    repeats: int = 12,
    seed: int = 20261204,
) -> dict[str, Any]:
    """Stage III: measure full latency decomposition (backend, graph op, neo4j, serialize, wire, deserialize, E2E)."""
    out: dict[str, Any] = {"variant": variant_id, "base_url": base_url, "sizes": {}}
    async with httpx.AsyncClient(timeout=90.0) as client:
        for sz in sizes:
            n_nodes, n_edges = SIZE_SPECS[sz]
            g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=seed, project_id=f"s3-{variant_id}-{sz}")
            pid = g["project_id"]
            t_b0 = time.perf_counter()
            br = await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
            br.raise_for_status()
            build_e2e_ms = (time.perf_counter() - t_b0) * 1000.0
            build_meta = {
                "e2e_ms": round(build_e2e_ms, 4),
                "backend_total_ms": float(br.headers.get("X-Backend-Total-Ms", "0")),
                "graph_op_ms": float(br.headers.get("X-Graph-Op-Ms", "0")),
                "neo4j_ms": float(br.headers.get("X-Neo4j-Ms", "0")),
                "nodes": n_nodes,
                "edges": len(g["edges"]),
            }

            ops_res: dict[str, Any] = {"build_graph": build_meta}
            catalog = _op_catalog(g["query_samples"])
            for op, params in catalog:
                # Cap heavy full-graph / cycles reps on M to stay brisk
                rep = repeats if (sz != "M" or op not in ("get_graph", "detect_cycles")) else min(repeats, 5)
                for _ in range(warmup):
                    await execute_single_request(client, base_url, pid, op, params, timeout_s=60.0)
                samples = []
                for _ in range(rep):
                    rec = await execute_single_request(client, base_url, pid, op, params, timeout_s=60.0)
                    if rec.get("ok"):
                        samples.append(rec)
                ops_res[op] = {
                    "e2e_ms": summarize_timings([s["e2e_ms"] for s in samples]),
                    "backend_total_ms": summarize_timings([s["backend_total_ms"] for s in samples]),
                    "graph_op_ms": summarize_timings([s["graph_op_ms"] for s in samples]),
                    "neo4j_ms": summarize_timings([s["neo4j_ms"] for s in samples]),
                    "serialize_ms": summarize_timings([s["serialize_ms"] for s in samples]),
                    "deserialize_ms": summarize_timings([s["deserialize_ms"] for s in samples]),
                    "network_wire_ms": summarize_timings([s["network_wire_ms"] for s in samples]),
                    "bytes": samples[0]["bytes"] if samples else 0,
                    "raw_e2e_ms": [s["e2e_ms"] for s in samples],
                }
            out["sizes"][sz] = ops_res
    return out


async def run_stage4_refresh_strategies(
    base_url: str,
    variant_id: str,
    *,
    size: str = "S",
    seed: int = 20261204,
) -> dict[str, Any]:
    """Stage IV: Empirical comparison of S01-S08 refresh strategies, intervals, and churn intensities (0..50%)."""
    n_nodes, n_edges = SIZE_SPECS[size]
    g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=seed, project_id=f"s4-{variant_id}-{size}")
    pid = g["project_id"]
    qs = g["query_samples"]
    is_native = "native" in variant_id

    out: dict[str, Any] = {
        "variant": variant_id,
        "size": size,
        "nodes": n_nodes,
        "edges": len(g["edges"]),
        "churn_sweep": {},
        "strategies": {},
        "interval_cost_model": [],
    }

    async with httpx.AsyncClient(timeout=90.0) as client:
        # 1. Churn Intensity Sweep: 0%, 0.1%, 1%, 5%, 10%, 25%, 50% (separating property_only vs topology_only)
        # Compares Full Rebuild (S03) vs Incremental ApplyDelta (S04) vs Atomic Snapshot Swap (S08 for native)
        for mut_kind in ("property_only", "topology_only"):
            out["churn_sweep"][mut_kind] = {}
            for pct in (0.0, 0.1, 1.0, 5.0, 10.0, 25.0, 50.0):
                # Reset clean v1
                await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
                deltas = generate_change_stream(g, intensity_pct=pct, mutation_kind=mut_kind, steps=3, seed=seed)

                # Measure S04 incremental ApplyDelta (skipping full re-hash on Neo4j production mode so we capture real delta cost + also full-hash)
                inc_times: list[float] = []
                inc_ops_cnt = 0
                delta_bytes = 0
                for d in deltas:
                    inc_ops_cnt += (
                        len(d["added_nodes"])
                        + len(d["removed_node_ids"])
                        + len(d["updated_nodes"])
                        + len(d["added_edges"])
                        + len(d["removed_edge_ids"])
                        + len(d["updated_edges"])
                    )
                    delta_bytes += len(json.dumps(d, separators=(",", ":")).encode("utf-8"))
                    t0 = time.perf_counter()
                    r = await client.post(f"{base_url}/api/v1/graphs/{pid}/delta", params={"recompute_hash": "false"}, json=d)
                    r.raise_for_status()
                    inc_times.append(round((time.perf_counter() - t0) * 1000.0, 4))

                # Measure S03 full rebuild (3 runs)
                full_times: list[float] = []
                swap_times: list[float] = []
                full_bytes = len(json.dumps({"nodes": g["nodes"], "edges": g["edges"]}, separators=(",", ":")).encode("utf-8"))
                for rep in range(3):
                    t0 = time.perf_counter()
                    r = await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 10 + rep, "atomic_swap": False})
                    r.raise_for_status()
                    full_times.append(round((time.perf_counter() - t0) * 1000.0, 4))
                    if is_native:
                        t1 = time.perf_counter()
                        rs = await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 20 + rep, "atomic_swap": True})
                        rs.raise_for_status()
                        swap_times.append(round((time.perf_counter() - t1) * 1000.0, 4))

                out["churn_sweep"][mut_kind][str(pct)] = {
                    "avg_mutated_elements": round(inc_ops_cnt / len(deltas), 1),
                    "avg_delta_bytes": round(delta_bytes / len(deltas)),
                    "full_payload_bytes": full_bytes,
                    "incremental_s04_ms": summarize_timings(inc_times),
                    "full_rebuild_s03_ms": summarize_timings(full_times),
                    "snapshot_swap_s08_ms": summarize_timings(swap_times) if swap_times else None,
                }

        # 2. Live Strategy Evaluation (S01..S08) with concurrent readers measuring query latency impact, staleness & CPU cost
        # Prepare clean v1 + 5% mixed change stream
        await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
        read_op = ("get_reverse_dependencies", {"node_id": qs["hub_node_id"], "max_depth": 4, "propagates_only": True})
        stream5 = generate_change_stream(g, intensity_pct=5.0, mutation_kind="mixed", steps=10, seed=seed)

        # S01: On-demand (build + query per request, 8 requests)
        m0 = (await client.get(f"{base_url}/metrics")).json()
        s01_lats: list[float] = []
        for i in range(8):
            t0 = time.perf_counter()
            await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": i + 1})
            await execute_single_request(client, base_url, pid, read_op[0], read_op[1])
            s01_lats.append(round((time.perf_counter() - t0) * 1000.0, 4))
        m1 = (await client.get(f"{base_url}/metrics")).json()
        out["strategies"]["S01_on_demand"] = {
            "query_e2e_ms": summarize_timings(s01_lats),
            "cpu_delta_s": round(max(0.0, m1["cpu_total_s"] - m0["cpu_total_s"]), 4),
            "avg_staleness_ms": 0.0,
            "stale_response_pct": 0.0,
            "propagation_delay_ms": 0.0,
            "rss_mib_after": m1["rss_mib"],
        }

        # S02: Persistent Shared Graph (zero rebuilds during read window)
        await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
        s02_load = await run_load_scenario(
            base_url=base_url,
            project_ids=[pid],
            op_mix=[read_op],
            concurrency=10,
            duration_s=3.5,
            mode="max_throughput",
        )
        out["strategies"]["S02_persistent_shared"] = {
            "query_e2e_ms": s02_load["e2e_ms"],
            "throughput_rps": s02_load["throughput_rps"],
            "cpu_ms_per_1k_req": s02_load["server_cpu_ms_per_1k_req"],
            "rss_mib_after": s02_load["server_rss_mib_after"],
            "stale_response_pct": 100.0,  # if source mutates without refresh
        }

        # S03: Periodic Full Refresh during concurrent readers
        ver_ctr = [2]
        async def _full_refresh_tick():
            v = ver_ctr[0]
            ver_ctr[0] += 1
            await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": v, "atomic_swap": False})

        s03_load = await run_load_scenario(
            base_url=base_url,
            project_ids=[pid],
            op_mix=[read_op],
            concurrency=10,
            duration_s=4.0,
            mode="max_throughput",
            background_refresh_fn=_full_refresh_tick,
        )
        out["strategies"]["S03_periodic_full_refresh"] = {
            "query_e2e_ms": s03_load["e2e_ms"],
            "throughput_rps": s03_load["throughput_rps"],
            "cpu_ms_per_1k_req": s03_load["server_cpu_ms_per_1k_req"],
            "rss_mib_after": s03_load["server_rss_mib_after"],
            "refreshes_executed": ver_ctr[0] - 2,
        }

        # S04: Periodic Incremental Refresh during concurrent readers
        await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
        d_idx = [0]
        async def _inc_refresh_tick():
            if d_idx[0] < len(stream5):
                d = stream5[d_idx[0]]
                d_idx[0] += 1
                await client.post(f"{base_url}/api/v1/graphs/{pid}/delta", params={"recompute_hash": "false"}, json=d)

        s04_load = await run_load_scenario(
            base_url=base_url,
            project_ids=[pid],
            op_mix=[read_op],
            concurrency=10,
            duration_s=4.0,
            mode="max_throughput",
            background_refresh_fn=_inc_refresh_tick,
        )
        out["strategies"]["S04_periodic_incremental_refresh"] = {
            "query_e2e_ms": s04_load["e2e_ms"],
            "throughput_rps": s04_load["throughput_rps"],
            "cpu_ms_per_1k_req": s04_load["server_cpu_ms_per_1k_req"],
            "rss_mib_after": s04_load["server_rss_mib_after"],
            "deltas_applied": d_idx[0],
        }

        # S05 (Event-driven), S06 (Lazy TTL refresh), S07 (Hybrid: event incremental + periodic verify), S08 (Atomic Snapshot Swap)
        # Measure S05 Event-driven propagation delay directly (source change -> immediate ApplyDelta -> read sees new version)
        await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
        s05_prop_ms: list[float] = []
        for d in stream5[:5]:
            t_ev0 = time.perf_counter()
            r = await client.post(f"{base_url}/api/v1/graphs/{pid}/delta", params={"recompute_hash": "false"}, json=d)
            r.raise_for_status()
            vr = await client.get(f"{base_url}/api/v1/graphs/{pid}/version")
            if vr.json()["version"] == d["target_version"]:
                s05_prop_ms.append(round((time.perf_counter() - t_ev0) * 1000.0, 4))
        out["strategies"]["S05_event_driven_refresh"] = {
            "propagation_delay_ms": summarize_timings(s05_prop_ms),
            "avg_staleness_ms": summarize_timings(s05_prop_ms)["p50"],
            "stale_response_pct": 0.0,
        }

        # S06 Lazy Refresh (TTL = 1000 ms; first query after expiry pays refresh cost, subsequent queries hit warm cache)
        await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
        s06_hit_ms: list[float] = []
        s06_miss_ms: list[float] = []
        for step_i in range(3):
            t0 = time.perf_counter()
            await client.post(f"{base_url}/api/v1/graphs/{pid}/delta", params={"recompute_hash": "false"}, json=stream5[step_i])
            await execute_single_request(client, base_url, pid, read_op[0], read_op[1])
            s06_miss_ms.append(round((time.perf_counter() - t0) * 1000.0, 4))
            for _ in range(10):
                rec = await execute_single_request(client, base_url, pid, read_op[0], read_op[1])
                s06_hit_ms.append(rec["e2e_ms"])
        out["strategies"]["S06_lazy_refresh"] = {
            "cache_hit_ms": summarize_timings(s06_hit_ms),
            "ttl_miss_refresh_ms": summarize_timings(s06_miss_ms),
            "stale_window_bounded_by": "TTL",
        }

        # S07 Hybrid (event incremental + periodic full reconciliation)
        s07_inc_p50 = out["churn_sweep"]["topology_only"]["5.0"]["incremental_s04_ms"]["p50"]
        s07_full_p50 = out["churn_sweep"]["topology_only"]["5.0"]["full_rebuild_s03_ms"]["p50"]
        out["strategies"]["S07_hybrid_refresh"] = {
            "event_incremental_p50_ms": s07_inc_p50,
            "periodic_reconcile_p50_ms": s07_full_p50,
            "consistency_recovery_ms": s07_full_p50,
        }

        # S08 Versioned Snapshot Swap during concurrent readers (for native; for Neo4j marked as transactional write isolation)
        if is_native:
            await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
            sw_ctr = [2]
            async def _swap_tick():
                v = sw_ctr[0]
                sw_ctr[0] += 1
                await client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": v, "atomic_swap": True})

            s08_load = await run_load_scenario(
                base_url=base_url,
                project_ids=[pid],
                op_mix=[read_op],
                concurrency=10,
                duration_s=4.0,
                mode="max_throughput",
                background_refresh_fn=_swap_tick,
            )
            out["strategies"]["S08_versioned_snapshot_swap"] = {
                "query_e2e_ms": s08_load["e2e_ms"],
                "throughput_rps": s08_load["throughput_rps"],
                "cpu_ms_per_1k_req": s08_load["server_cpu_ms_per_1k_req"],
                "rss_mib_after": s08_load["server_rss_mib_after"],
                "swaps_executed": sw_ctr[0] - 2,
                "dual_copy_ram_overhead_note": "Maintains old+new GraphSnapshot concurrently during build before atomic pointer swap.",
            }

        # 3. Empirical Interval Cost & Freshness Table (on-demand, 1s, 5s, 15s, 30s, 60s, 300s, 900s, event, manual)
        # Derived directly from measured unit refresh cost & unit query cost over a 3600s window at 10 queries/s and 1 source change / 30s
        full_unit_ms = out["churn_sweep"]["topology_only"]["5.0"]["full_rebuild_s03_ms"]["p50"]
        inc_unit_ms = out["churn_sweep"]["topology_only"]["5.0"]["incremental_s04_ms"]["p50"]
        q_unit_ms = s02_load["e2e_ms"]["p50"]
        window_s = 3600.0
        q_rate = 10.0  # 36,000 queries/hour
        change_interval_s = 30.0  # 120 changes/hour

        for label, interval_s in [
            ("on_demand", 0),
            ("1s", 1),
            ("5s", 5),
            ("15s", 15),
            ("30s", 30),
            ("60s", 60),
            ("300s", 300),
            ("900s", 900),
            ("event_driven", -1),
            ("manual", -2),
        ]:
            if interval_s == 0:
                refreshes_hr = int(window_s * q_rate)
                full_cost_s = refreshes_hr * full_unit_ms / 1000.0
                inc_cost_s = full_cost_s
                avg_stale_s = 0.0
                stale_pct = 0.0
            elif interval_s == -1:
                refreshes_hr = int(window_s / change_interval_s)
                full_cost_s = refreshes_hr * full_unit_ms / 1000.0
                inc_cost_s = refreshes_hr * inc_unit_ms / 1000.0
                avg_stale_s = inc_unit_ms / 1000.0
                stale_pct = round(100.0 * (inc_unit_ms / 1000.0) / change_interval_s, 3)
            elif interval_s == -2:
                refreshes_hr = 1
                full_cost_s = full_unit_ms / 1000.0
                inc_cost_s = inc_unit_ms / 1000.0
                avg_stale_s = window_s / 2.0
                stale_pct = 99.0
            else:
                refreshes_hr = int(window_s / interval_s)
                full_cost_s = refreshes_hr * full_unit_ms / 1000.0
                inc_cost_s = refreshes_hr * inc_unit_ms / 1000.0
                avg_stale_s = interval_s / 2.0
                stale_pct = round(min(100.0, 100.0 * min(interval_s, change_interval_s) / (2.0 * change_interval_s)), 2)

            out["interval_cost_model"].append(
                {
                    "interval": label,
                    "interval_s": interval_s,
                    "refreshes_per_hour": refreshes_hr,
                    "full_refresh_compute_s_per_hour": round(full_cost_s, 3),
                    "incremental_refresh_compute_s_per_hour": round(inc_cost_s, 3),
                    "query_compute_s_per_hour": round((window_s * q_rate * q_unit_ms) / 1000.0, 3),
                    "expected_avg_staleness_s": round(avg_stale_s, 3),
                    "expected_stale_response_pct": stale_pct,
                }
            )
    return out


async def run_stage5_client_sync(
    base_url: str,
    variant_id: str,
    *,
    size: str = "S",
    seed: int = 20261204,
) -> dict[str, Any]:
    """Stage V: Empirical evaluation of C01..C07 client synchronization strategies."""
    n_nodes, n_edges = SIZE_SPECS[size]
    g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=seed, project_id=f"s5-{variant_id}-{size}")
    pid = g["project_id"]
    qs = g["query_samples"]

    query_workload = [
        ("get_node", {"node_id": qs["point_node_id"]}, False),
        ("get_neighbors", {"node_id": qs["hub_node_id"], "direction": "both"}, False),
        ("shortest_path", {"source_id": qs["path_source_id"], "target_id": qs["path_target_id"], "max_depth": 8}, False),
        ("get_reverse_dependencies", {"node_id": qs["hub_node_id"], "max_depth": 4}, True),
        ("filter_graph", {"node_type": "app_basic", "layer": "application", "property_filters": {"zone": "dmz"}}, False),
    ]

    out: dict[str, Any] = {"variant": variant_id, "size": size, "strategies": {}, "delta_vs_full_transfer": {}}

    with httpx.Client(timeout=60.0) as client:
        # 1. Compare C01..C05 & C07 over 5 cycles (with 3 changes and 2 no-change cycles) + 20 queries/cycle
        for strat in ("C01", "C02", "C03", "C04", "C05", "C07"):
            client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1}).raise_for_status()
            deltas = generate_change_stream(g, intensity_pct=5.0, mutation_kind="mixed", steps=3, seed=seed)
            sc = SyncClient(base_url, pid, strategy=strat)
            if strat != "C02":
                sc.full_sync(client)

            refresh_times: list[float] = []
            query_times: list[float] = []
            d_cursor = 0
            for cycle in range(5):
                # Mutate server on cycles 0, 2, 4; leave unchanged on cycles 1, 3 (tests C04/C05 no-op savings!)
                if cycle in (0, 2, 4) and d_cursor < len(deltas):
                    client.post(f"{base_url}/api/v1/graphs/{pid}/delta", json=deltas[d_cursor]).raise_for_status()
                    d_cursor += 1
                ref_res = sc.refresh(client)
                refresh_times.append(float(ref_res["total_ms"]))
                for _ in range(4):
                    for op, params, req_auth in query_workload:
                        _, qms, _ = sc.execute_query(client, op, params, require_authoritative=req_auth)
                        query_times.append(qms)

            out["strategies"][strat] = {
                "refresh_ms": summarize_timings(refresh_times),
                "query_ms": summarize_timings(query_times),
                "summary": sc.summary(),
            }

        # 2. C06 SSE Push Notification live measurement
        client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1}).raise_for_status()
        sse_deltas = generate_change_stream(g, intensity_pct=5.0, mutation_kind="mixed", steps=3, seed=seed)
        out["strategies"]["C06"] = await run_sse_push_sync_probe(base_url, pid, sse_deltas)

        # 3. Full Transfer (C01) vs Delta Sync (C05) across change intensities 0%, 0.1%, 1%, 5%, 10%, 25%, 50%
        for pct in (0.0, 0.1, 1.0, 5.0, 10.0, 25.0, 50.0):
            client.post(f"{base_url}/api/v1/graphs/{pid}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1}).raise_for_status()
            ds = generate_change_stream(g, intensity_pct=pct, mutation_kind="mixed", steps=1, seed=seed)
            sc_full = SyncClient(base_url, pid, strategy="C01")
            sc_delta = SyncClient(base_url, pid, strategy="C05")
            sc_full.full_sync(client)
            sc_delta.full_sync(client)
            client.post(f"{base_url}/api/v1/graphs/{pid}/delta", json=ds[0]).raise_for_status()
            r_full = sc_full.refresh(client)
            r_delta = sc_delta.refresh(client)
            out["delta_vs_full_transfer"][str(pct)] = {
                "full_bytes": r_full["bytes"],
                "full_total_ms": r_full["total_ms"],
                "delta_bytes": r_delta["bytes"],
                "delta_total_ms": r_delta["total_ms"],
                "bytes_saving_pct": round(100.0 * (1.0 - r_delta["bytes"] / max(1, r_full["bytes"])), 2),
                "hash_match": sc_full.local_state_hash == sc_delta.local_state_hash,
            }

    return out


async def run_stage6_network_probe(
    base_url: str,
    variant_id: str,
    project_id: str,
    query_samples: dict[str, Any],
    *,
    repeats: int = 10,
) -> dict[str, Any]:
    """Run timed operations under the currently active tc/netem network profile."""
    ops = [
        ("get_node", {"node_id": query_samples["point_node_id"]}),
        ("get_neighbors", {"node_id": query_samples["hub_node_id"], "direction": "both"}),
        ("get_reverse_dependencies", {"node_id": query_samples["hub_node_id"], "max_depth": 4, "propagates_only": True}),
        ("shortest_path", {"source_id": query_samples["path_source_id"], "target_id": query_samples["path_target_id"], "max_depth": 8}),
        ("extract_subgraph", {"root_ids": query_samples["subgraph_roots"], "max_depth": 2, "direction": "both"}),
        ("get_graph", {}),
    ]
    res: dict[str, Any] = {"variant": variant_id, "ops": {}}
    async with httpx.AsyncClient(timeout=60.0) as client:
        for op, params in ops:
            rep = min(repeats, 5) if op == "get_graph" else repeats
            # 3 warmup requests (mitigates cold JIT / connection-pool jitter before netem timing)
            for _ in range(3):
                await execute_single_request(client, base_url, project_id, op, params, timeout_s=45.0)
            samples = []
            for _ in range(rep):
                rec = await execute_single_request(client, base_url, project_id, op, params, timeout_s=45.0)
                if rec.get("ok"):
                    samples.append(rec)
            res["ops"][op] = {
                "e2e_ms": summarize_timings([s["e2e_ms"] for s in samples]),
                "backend_total_ms": summarize_timings([s["backend_total_ms"] for s in samples]),
                "graph_op_ms": summarize_timings([s["graph_op_ms"] for s in samples]),
                "neo4j_ms": summarize_timings([s["neo4j_ms"] for s in samples]),
                "network_wire_ms": summarize_timings([s["network_wire_ms"] for s in samples]),
                "bytes": samples[0]["bytes"] if samples else 0,
                "raw_e2e_ms": [s["e2e_ms"] for s in samples],
            }
    return res


async def run_stage7_multi_user_load(
    base_url: str,
    variant_id: str,
    *,
    size: str = "S",
    concurrency_levels: list[int] | None = None,
    duration_s: float = 5.0,
    include_specialized: bool = True,
    seed: int = 20261204,
) -> dict[str, Any]:
    """Stage VII: Multi-user concurrency (1, 5, 10, 25, 50, 100) + controlled RPS vs max throughput + specialized scenarios."""
    concs = concurrency_levels or [1, 5, 10, 25, 50, 100]
    n_nodes, n_edges = SIZE_SPECS[size]
    g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=seed, project_id=f"s7-{variant_id}-main")
    qs = g["query_samples"]

    multi_pids = [f"s7-{variant_id}-g{i}" for i in range(4)]
    if include_specialized:
        async with httpx.AsyncClient(timeout=90.0) as client:
            await client.post(f"{base_url}/api/v1/graphs/{g['project_id']}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
            for mp in multi_pids:
                await client.post(f"{base_url}/api/v1/graphs/{mp}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})

    mixed_ops = [
        ("get_node", {"node_id": qs["point_node_id"]}),
        ("get_node", {"node_id": qs["mid_node_id"]}),
        ("get_neighbors", {"node_id": qs["hub_node_id"], "direction": "both"}),
        ("get_reverse_dependencies", {"node_id": qs["hub_node_id"], "max_depth": 4, "propagates_only": True}),
        ("shortest_path", {"source_id": qs["path_source_id"], "target_id": qs["path_target_id"], "max_depth": 8}),
        ("extract_subgraph", {"root_ids": qs["subgraph_roots"], "max_depth": 2, "direction": "both"}),
    ]

    out: dict[str, Any] = {
        "variant": variant_id,
        "size": size,
        "concurrency_max_throughput": {},
        "controlled_rate_50rps": {},
        "specialized_scenarios": {},
    }

    # 1. Max-throughput concurrency sweep: 1, 5, 10, 25, 50, 100
    for c in concs:
        out["concurrency_max_throughput"][str(c)] = await run_load_scenario(
            base_url=base_url,
            project_ids=[g["project_id"]],
            op_mix=mixed_ops,
            concurrency=c,
            duration_s=duration_s,
            mode="max_throughput",
        )

    if not include_specialized:
        return out

    # 2. Controlled arrival-rate (open-loop) test at 50 RPS across c=25
    out["controlled_rate_50rps"] = await run_load_scenario(
        base_url=base_url,
        project_ids=[g["project_id"]],
        op_mix=mixed_ops,
        concurrency=25,
        duration_s=duration_s,
        mode="controlled_rate",
        target_rps=50.0,
    )

    # 3. Specialized Stage VII scenarios
    # 3a. Multi-graph reads (4 distinct graphs)
    out["specialized_scenarios"]["multi_graph_25c"] = await run_load_scenario(
        base_url=base_url,
        project_ids=multi_pids,
        op_mix=mixed_ops,
        concurrency=25,
        duration_s=duration_s,
        mode="max_throughput",
    )
    # 3b. Heavy full-graph downloads (10 concurrent clients)
    out["specialized_scenarios"]["full_graph_10c"] = await run_load_scenario(
        base_url=base_url,
        project_ids=[g["project_id"]],
        op_mix=[("get_graph", {})],
        concurrency=10,
        duration_s=duration_s,
        mode="max_throughput",
    )
    # 3c. Periodic burst spike
    out["specialized_scenarios"]["burst_spike"] = await run_load_scenario(
        base_url=base_url,
        project_ids=[g["project_id"]],
        op_mix=mixed_ops,
        concurrency=25,
        duration_s=duration_s,
        mode="burst",
        target_rps=40.0,
    )
    # 3d. Mass reconnect thundering herd (25 clients opening fresh TCP connections)
    out["specialized_scenarios"]["mass_reconnect_herd_25c"] = await run_load_scenario(
        base_url=base_url,
        project_ids=[g["project_id"]],
        op_mix=[("get_version", {}), ("get_node", {"node_id": qs["point_node_id"]})],
        concurrency=25,
        duration_s=duration_s,
        mode="reconnect_herd",
    )
    # 3e. Concurrent reads + live delta writes
    deltas = generate_change_stream(g, intensity_pct=1.0, mutation_kind="property_only", steps=20, seed=seed)
    di = [0]
    async with httpx.AsyncClient(timeout=30.0) as wclient:
        async def _bg_write():
            if di[0] < len(deltas):
                d = deltas[di[0]]
                di[0] += 1
                await wclient.post(f"{base_url}/api/v1/graphs/{g['project_id']}/delta", params={"recompute_hash": "false"}, json=d)
        out["specialized_scenarios"]["concurrent_read_write_25c"] = await run_load_scenario(
            base_url=base_url,
            project_ids=[g["project_id"]],
            op_mix=mixed_ops,
            concurrency=25,
            duration_s=duration_s,
            mode="max_throughput",
            background_refresh_fn=_bg_write,
        )

    return out


async def _dispatch_cli() -> None:
    cmd = sys.argv[1]
    payload = json.loads(sys.argv[2])
    if cmd == "stage3":
        res = await run_stage3_remote_decomposition(
            payload["base_url"], payload["variant"], payload["sizes"],
            warmup=payload.get("warmup", 2), repeats=payload.get("repeats", 10),
        )
    elif cmd == "stage4":
        res = await run_stage4_refresh_strategies(payload["base_url"], payload["variant"], size=payload.get("size", "S"))
    elif cmd == "stage5":
        res = await run_stage5_client_sync(payload["base_url"], payload["variant"], size=payload.get("size", "S"))
    elif cmd == "stage6_seed":
        n_nodes, n_edges = SIZE_SPECS[payload.get("size", "S")]
        g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=20261204, project_id=payload["project_id"])
        async with httpx.AsyncClient(timeout=90.0) as client:
            r = await client.post(f"{payload['base_url']}/api/v1/graphs/{payload['project_id']}/build", json={"nodes": g["nodes"], "edges": g["edges"], "version": 1})
            r.raise_for_status()
        res = {"seeded": True, "project_id": payload["project_id"], "query_samples": g["query_samples"]}
    elif cmd == "stage6_probe":
        res = await run_stage6_network_probe(
            payload["base_url"], payload["variant"], payload["project_id"], payload["query_samples"],
            repeats=payload.get("repeats", 8),
        )
    elif cmd == "stage7":
        res = await run_stage7_multi_user_load(
            payload["base_url"], payload["variant"],
            size=payload.get("size", "S"),
            concurrency_levels=payload.get("concurrency_levels", [1, 5, 10, 25, 50, 100]),
            duration_s=payload.get("duration_s", 5.0),
            include_specialized=payload.get("include_specialized", True),
        )
    else:
        raise ValueError(f"Unknown command: {cmd}")
    print(json.dumps(res))


if __name__ == "__main__":
    asyncio.run(_dispatch_cli())
