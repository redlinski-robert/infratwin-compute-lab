"""In-Container Benchmark Drivers for Stages V, VI, VII, VIII, IX, X, and XI."""
from __future__ import annotations

import concurrent.futures
import copy
import datetime as dt
import json
import multiprocessing
import os
import random
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import psutil

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(BENCH01_ROOT), str(BENCH02_ROOT), str(REPO_ROOT)):
    if _p in sys.path:
        sys.path.remove(_p)
    sys.path.insert(0, _p)

from benchmarks.manifest import load_profile, save_stage_json, summarize_samples
from cache.cache_strategies import GraphCacheManager, GraphSnapshot
from contracts.canonical import compute_graph_state_hash
from generators.infra_generator import generate_infra_graph, generate_multi_graph_corpus
from generators.revision_generator import generate_revision_history
from reconstruction.local_vs_remote import LocalReconstructionClient
from storage.base import RevisionConflictError
from storage.postgres.connection import (
    collect_pg_maintenance_stats,
    connect_pg,
    explain_analyze_query,
    init_all_schemas,
)
from storage.registry import create_store
from validation.history_oracle import HistoryReferenceOracle


def _worker_hold_graphs(n_graphs: int, n_nodes: int, seed: int, q: multiprocessing.Queue) -> None:
    """Spawned subprocess holding `n_graphs` in-memory GraphSnapshots to measure real OS RSS duplication."""
    snaps = []
    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)
    for g in corpus:
        snaps.append(GraphSnapshot(g["graph_id"], g["nodes"], g["edges"], version=1, build_opt=True))
    rss_mib = psutil.Process().memory_info().rss / (1024 * 1024)
    q.put(round(rss_mib, 2))
    time.sleep(0.25)


def run_stage5_cache_scalability(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage V: Compare 10 cache strategies across Uniform/Zipf/Hotspot + stampede + multi-worker RSS."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage5_cache_scalability"]
    seed = int(profile_cfg["seed"])
    n_graphs = int(cfg["n_graphs"])
    n_nodes = int(cfg["n_nodes"])
    n_ops = int(cfg["ops_per_strategy"])
    distributions = list(cfg["distributions"])
    worker_counts = [int(w) for w in cfg["worker_counts"]]

    store = create_store("P07", measure_wal=False)
    store.clear_variant_data()
    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)
    revs_map: dict[str, int] = {}
    for g in corpus:
        store.create_graph(g)
        revs_map[g["graph_id"]] = 1

    gids = [g["graph_id"] for g in corpus]
    strategies = [
        ("no_cache", {}),
        ("on_demand", {}),
        ("full_ram", {}),
        ("lazy", {}),
        ("lru", {"max_entries": max(4, n_graphs // 4)}),
        ("ttl", {"max_entries": max(4, n_graphs // 2), "ttl_seconds": 0.15}),
        ("revision_keyed", {"max_entries": max(4, n_graphs // 4)}),
        ("memory_bounded_rev", {"max_bytes": max(2 * 1024 * 1024, (n_graphs // 4) * n_nodes * 2600)}),
        ("shared_serialized", {"max_bytes": max(2 * 1024 * 1024, (n_graphs // 2) * n_nodes * 400)}),
        ("stampede_guarded", {"max_entries": max(4, n_graphs // 4), "single_flight": True}),
    ]

    by_distribution: dict[str, Any] = {}
    for dist in distributions:
        rng = np.random.default_rng(seed + hash(dist) % 1000)
        if dist == "uniform":
            idxs = rng.integers(0, n_graphs, size=n_ops)
        elif dist == "zipf":
            raw = rng.zipf(1.35, size=n_ops) - 1
            idxs = np.clip(raw, 0, n_graphs - 1)
        else:  # hotspot: 80% traffic on top 10% of graphs
            hot_n = max(1, n_graphs // 10)
            idxs = np.array(
                [int(rng.integers(0, hot_n)) if rng.random() < 0.80 else int(rng.integers(0, n_graphs)) for _ in range(n_ops)]
            )

        by_distribution[dist] = {}
        for s_name, s_kw in strategies:
            cm = GraphCacheManager(s_name, **s_kw)
            if s_name == "full_ram":
                t_pre0 = time.perf_counter()
                for g in corpus:
                    cm.preload(g["graph_id"], 1, g)
                cold_rebuild_ms = round((time.perf_counter() - t_pre0) * 1000.0, 4)
            else:
                cold_rebuild_ms = 0.0

            cur_revs = dict(revs_map)
            latencies: list[float] = []
            # Periodic writes (5% of ops) mutate a graph revision to measure invalidation & stale-read behavior!
            for op_i, g_idx in enumerate(idxs):
                gid = gids[int(g_idx)]
                if op_i > 0 and op_i % 20 == 0:
                    # Simulate a revision bump on gid (revision_keyed naturally never returns stale; lru/ttl without explicit invalidation exposes stale risk unless invalidated)
                    cur_revs[gid] += 1
                    g_obj, _ = store.get_latest(gid)
                    g_obj["nodes"][0]["properties"]["cache_tick"] = op_i
                    store.commit_revision(gid, store.get_current_revision_number(gid), g_obj["nodes"], g_obj["edges"])
                    if s_name in ("full_ram", "lazy", "memory_bounded_rev", "shared_serialized", "stampede_guarded"):
                        cm.invalidate(gid)

                rev_live = store.get_current_revision_number(gid)
                t0 = time.perf_counter()
                cm.get_graph(gid, rev_live, lambda g_id, r: store.get_revision(g_id, r)[0])
                latencies.append((time.perf_counter() - t0) * 1000.0)

            md = cm.metrics.to_dict()
            md["latency_ms"] = summarize_samples(latencies)
            md["cold_rebuild_ms"] = cold_rebuild_ms
            md["peak_ram_mib"] = round(md["peak_ram_bytes"] / (1024 * 1024), 3)
            by_distribution[dist][s_name] = md

    # Cache stampede test: 20 concurrent threads hitting a cold graph simultaneously
    stampede_res: dict[str, Any] = {}
    target_gid = gids[0]
    target_rev = store.get_current_revision_number(target_gid)
    for mode_label, sf in (("unguarded_stampede", False), ("single_flight_guarded", True)):
        cm_s = GraphCacheManager("stampede_guarded" if sf else "revision_keyed", max_entries=16, single_flight=sf)
        # Use separate connections per thread to simulate real concurrent DB hits on miss
        barrier = threading.Barrier(16)
        t_lat: list[float] = []

        def _hit():
            local_store = create_store("P07", measure_wal=False)
            try:
                barrier.wait(timeout=10.0)
                t0 = time.perf_counter()
                cm_s.get_graph(target_gid, target_rev, lambda gid, r: local_store.get_revision(gid, r)[0])
                t_lat.append((time.perf_counter() - t0) * 1000.0)
            finally:
                local_store.close()

        threads = [threading.Thread(target=_hit) for _ in range(16)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30.0)
        stampede_res[mode_label] = {
            "concurrent_clients": 16,
            "backend_db_loads": cm_s.metrics.backend_loads,
            "coalesced_requests": cm_s.metrics.coalesced_stampedes,
            "latency_ms": summarize_samples(t_lat),
        }

    # Multi-worker RAM duplication measurement (1, 2, 4, 8 independent Python processes each caching active graphs!)
    worker_rss: dict[str, Any] = {}
    active_hold = min(10, n_graphs)
    ctx = multiprocessing.get_context("spawn")
    for wc in worker_counts:
        q: multiprocessing.Queue = ctx.Queue()
        procs = [ctx.Process(target=_worker_hold_graphs, args=(active_hold, n_nodes, seed, q)) for _ in range(wc)]
        for p in procs:
            p.start()
        rss_list = [float(q.get(timeout=45.0)) for _ in range(wc)]
        for p in procs:
            p.join(timeout=15.0)
        worker_rss[str(wc)] = {
            "workers": wc,
            "active_graphs_per_worker": active_hold,
            "per_worker_rss_mib": rss_list,
            "total_rss_mib": round(sum(rss_list), 2),
            "duplication_factor": round(sum(rss_list) / max(1.0, rss_list[0]), 2) if rss_list else 1.0,
        }

    store.clear_variant_data()
    store.close()
    return {
        "n_graphs": n_graphs,
        "n_nodes": n_nodes,
        "by_distribution": by_distribution,
        "stampede_test": stampede_res,
        "multi_worker_rss": worker_rss,
    }


def run_stage6_concurrent_workload(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage VI: Concurrent clients (1..100+), R/W mixes, optimistic CAS vs FOR UPDATE, snapshot isolation."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage6_concurrent_workload"]
    seed = int(profile_cfg["seed"])
    n_graphs = int(cfg["n_graphs"])
    n_nodes = int(cfg["n_nodes"])
    client_counts = [int(c) for c in cfg["client_counts"]]
    rw_ratios = list(cfg["rw_ratios"])
    ops_per_client = int(cfg["ops_per_client"])

    # Prepare corpus on P07 (primary concurrent benchmark store)
    setup_store = create_store("P07", measure_wal=False)
    setup_store.clear_variant_data()
    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)
    for g in corpus:
        setup_store.create_graph(g)
        # Seed 5 initial revisions per graph for historical read concurrency
        steps, states = generate_revision_history(g, num_revisions=5, change_pct=2.0, scenario="update_properties", seed=seed, include_states=True)
        assert states is not None
        for idx, s in enumerate(steps):
            setup_store.commit_revision(g["graph_id"], s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"], delta=s.delta)
    gids = [g["graph_id"] for g in corpus]
    setup_store.close()

    # 1. Client scaling across R/W ratios
    scaling_matrix: dict[str, Any] = {}
    for ratio_str in rw_ratios:
        read_pct = int(ratio_str.split("/")[0])
        scaling_matrix[ratio_str] = {}
        for n_clients in client_counts:
            latencies: list[float] = []
            errors = 0
            conflicts = 0
            torn_reads = 0
            lock = threading.Lock()
            t_wall0 = time.perf_counter()

            def _client_worker(cid: int):
                nonlocal errors, conflicts, torn_reads
                rng = random.Random(seed + cid * 97)
                st = create_store("P07", measure_wal=False)
                local_lat: list[float] = []
                local_err = 0
                local_conf = 0
                local_torn = 0
                try:
                    for op in range(ops_per_client):
                        gid = gids[rng.randrange(len(gids))]
                        t0 = time.perf_counter()
                        try:
                            if rng.randrange(100) < read_pct:
                                # Mix latest + historical + Blast Radius simulation verification
                                rev_cur = st.get_current_revision_number(gid)
                                target_r = rev_cur if (op % 3 != 0) else rng.randint(1, rev_cur)
                                state, _ = st.get_revision(gid, target_r)
                                # Verify snapshot isolation: recomputed canonical hash MUST match stored revision hash (zero cross-rev tearing!)
                                recomputed = compute_graph_state_hash(state["nodes"], state["edges"])
                                if recomputed != state["state_hash"]:
                                    local_torn += 1
                            else:
                                # Write with optimistic CAS (retry once on conflict)
                                rev_cur = st.get_current_revision_number(gid)
                                state, _ = st.get_revision(gid, rev_cur)
                                state["nodes"][0]["properties"]["concurrent_writer"] = f"c{cid}-o{op}"
                                try:
                                    st.commit_revision(gid, rev_cur, state["nodes"], state["edges"])
                                except RevisionConflictError:
                                    local_conf += 1
                        except Exception:
                            local_err += 1
                        local_lat.append((time.perf_counter() - t0) * 1000.0)
                finally:
                    st.close()
                with lock:
                    latencies.extend(local_lat)
                    errors += local_err
                    conflicts += local_conf
                    torn_reads += local_torn

            max_workers = min(n_clients, 64)
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
                futs = [pool.submit(_client_worker, c) for c in range(n_clients)]
                for f in futs:
                    f.result()

            wall_s = max(1e-6, time.perf_counter() - t_wall0)
            total_ops = len(latencies)
            scaling_matrix[ratio_str][str(n_clients)] = {
                "status": "MEASURED",
                "clients": n_clients,
                "total_ops": total_ops,
                "wall_s": round(wall_s, 3),
                "rps": round(total_ops / wall_s, 2),
                "latency_ms": summarize_samples(latencies),
                "conflicts": conflicts,
                "errors": errors,
                "error_rate": round(errors / max(1, total_ops), 4),
                "torn_reads": torn_reads,
            }

    # 2. Same-graph high-contention comparison: Optimistic CAS vs Pessimistic SELECT FOR UPDATE
    contention_res: dict[str, Any] = {}
    hot_gid = "s6-hot-contention"
    for mode_name, use_pess in (("optimistic_cas", False), ("pessimistic_for_update", True)):
        st0 = create_store("P07", measure_wal=False)
        base_hot = generate_infra_graph(n_nodes=120, avg_edges_per_node=3.0, seed=seed, graph_id=hot_gid)
        st0.create_graph(base_hot)
        st0.close()

        committed = 0
        conflicts_c = 0
        deadlocks = 0
        lat_c: list[float] = []
        lk = threading.Lock()
        n_writers = 12
        writes_each = 4

        def _contend(wid: int):
            nonlocal committed, conflicts_c, deadlocks
            st = create_store("P07", measure_wal=False)
            try:
                for step_i in range(writes_each):
                    t0 = time.perf_counter()
                    for attempt in range(8):
                        try:
                            cur_r = st.get_current_revision_number(hot_gid)
                            g_now, _ = st.get_revision(hot_gid, cur_r)
                            g_now["nodes"][wid % len(g_now["nodes"])]["properties"]["w_stamp"] = f"{wid}:{step_i}:{attempt}"
                            st.commit_revision(hot_gid, cur_r, g_now["nodes"], g_now["edges"], pessimistic_lock=use_pess)
                            with lk:
                                committed += 1
                                lat_c.append((time.perf_counter() - t0) * 1000.0)
                            break
                        except RevisionConflictError:
                            with lk:
                                conflicts_c += 1
                        except Exception as exc:
                            if "deadlock" in str(exc).lower():
                                with lk:
                                    deadlocks += 1
                            else:
                                break
            finally:
                st.close()

        threads = [threading.Thread(target=_contend, args=(i,)) for i in range(n_writers)]
        t_c0 = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=60.0)
        c_wall = time.perf_counter() - t_c0

        st_chk = create_store("P07", measure_wal=False)
        final_rev = st_chk.get_current_revision_number(hot_gid)
        # Lost update check: final_rev MUST equal 1 + committed!
        lost_updates = (1 + committed) - final_rev
        st_chk.delete_graph(hot_gid)
        st_chk.close()

        contention_res[mode_name] = {
            "writers": n_writers,
            "attempted_commits": n_writers * writes_each,
            "committed": committed,
            "final_revision": final_rev,
            "lost_updates": lost_updates,
            "conflicts_retried": conflicts_c,
            "deadlocks": deadlocks,
            "wall_s": round(c_wall, 3),
            "tps": round(committed / max(1e-6, c_wall), 2),
            "commit_latency_ms": summarize_samples(lat_c),
        }

    # Cleanup
    clean_st = create_store("P07", measure_wal=False)
    clean_st.clear_variant_data()
    clean_st.close()

    return {
        "n_graphs": n_graphs,
        "n_nodes": n_nodes,
        "scaling_matrix": scaling_matrix,
        "same_graph_contention": contention_res,
    }


def run_stage7_database_maintenance(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage VII: Bloat, WAL, TOAST, MVCC, autovacuum, partition pruning (HASH/TIME/ORG), and revision pruning."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage7_database_maintenance"]
    seed = int(profile_cfg["seed"])
    n_graphs = int(cfg["n_graphs"])
    n_revs = int(cfg["revisions"])
    n_nodes = int(cfg["n_nodes"])

    partition_variants = [
        ("P07_unpartitioned", "P07", {}),
        ("P08_hash_graph", "P08", {"partition_mode": "hash"}),
        ("P08_time_range", "P08_TIME", {}),
        ("P08_org_hash", "P08_ORG", {}),
    ]

    comparison: dict[str, Any] = {}
    base_dt = dt.datetime(2026, 2, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)

    for label, vid, kw in partition_variants:
        st = create_store(vid, **kw)
        st.clear_variant_data()
        try:
            t_load0 = time.perf_counter()
            for gi, g in enumerate(corpus):
                # Spread timestamps across 2026-H1 and 2026-H2 for RANGE partition pruning proof
                ts0 = (base_dt + dt.timedelta(days=(gi * 3) % 300)).isoformat()
                st.create_graph(g, created_at=ts0)
                if gi < min(15, n_graphs):
                    steps, states = generate_revision_history(
                        g, num_revisions=n_revs, change_pct=5.0, scenario="mixed_realistic", seed=seed + gi, include_states=True
                    )
                    assert states is not None
                    for idx, s in enumerate(steps):
                        ts_r = (base_dt + dt.timedelta(days=(gi * 3) % 300, hours=s.revision)).isoformat()
                        st.commit_revision(
                            g["graph_id"], s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"],
                            delta=s.delta, created_at=ts_r, org_id=g["org_id"],
                        )
            load_s = round(time.perf_counter() - t_load0, 3)

            with st.conn().cursor() as cur:
                cur.execute("ANALYZE")
            st.conn().commit()

            # Point lookup latency & EXPLAIN (ANALYZE, BUFFERS, WAL) verifying partition pruning
            probe_gid = corpus[0]["graph_id"]
            probe_org = corpus[0]["org_id"]
            read_ms = []
            for _ in range(10):
                _, rm = st.get_revision(probe_gid, min(n_revs, st.get_current_revision_number(probe_gid)))
                read_ms.append(rm.total_ms)

            tbl = st.table_name
            if vid == "P08_TIME":
                exp = explain_analyze_query(
                    st.conn(),
                    f"SELECT revision, kind FROM {tbl} WHERE graph_id = %s AND created_at >= '2026-01-01'::timestamptz AND created_at < '2026-07-01'::timestamptz",
                    (probe_gid,),
                )
            elif vid == "P08_ORG":
                exp = explain_analyze_query(
                    st.conn(),
                    f"SELECT revision, kind FROM {tbl} WHERE org_id = %s AND graph_id = %s",
                    (probe_org, probe_gid),
                )
            else:
                exp = explain_analyze_query(
                    st.conn(),
                    f"SELECT revision, kind FROM {tbl} WHERE graph_id = %s AND revision <= %s",
                    (probe_gid, n_revs),
                )

            # Inspect partition pruning count from JSON plan
            plan_txt = json.dumps(exp["raw_plan"])
            scanned_partitions = sum(1 for i in range(16) if f"_p{i:02d}" in plan_txt)
            if vid == "P08_TIME":
                scanned_partitions = sum(1 for pfx in ("_2025", "_2026_h1", "_2026_h2", "_2027", "_default") if pfx in plan_txt)

            fp_before = st.storage_footprint()

            # Simulate maintenance: prune oldest 50% of revisions on multi-rev graphs + measure bloat & VACUUM impact!
            t_pr0 = time.perf_counter()
            pruned_rows = 0
            for g in corpus[: min(15, n_graphs)]:
                pruned_rows += st.prune_revisions_before(g["graph_id"], max(2, n_revs // 2))
            prune_ms = round((time.perf_counter() - t_pr0) * 1000.0, 3)

            # Measure read latency DURING/AFTER VACUUM ANALYZE
            with connect_pg(autocommit=True) as vconn:
                t_vac0 = time.perf_counter()
                with vconn.cursor() as vcur:
                    vcur.execute(f"VACUUM ANALYZE {tbl}")
                vac_ms = round((time.perf_counter() - t_vac0) * 1000.0, 3)

            fp_after = st.storage_footprint()
            maint_snap = collect_pg_maintenance_stats(st.conn(), table_prefixes=(tbl[:6],))

            comparison[label] = {
                "status": "MEASURED",
                "table": tbl,
                "load_s": load_s,
                "read_ms": summarize_samples(read_ms),
                "explain_exec_ms": exp["execution_time_ms"],
                "explain_planning_ms": exp["planning_time_ms"],
                "explain_shared_hit_blocks": exp["shared_hit_blocks"],
                "explain_shared_read_blocks": exp["shared_read_blocks"],
                "scanned_partitions_in_plan": scanned_partitions,
                "partition_pruning_verified": (scanned_partitions <= 1) if vid != "P07" else None,
                "pruned_rows": pruned_rows,
                "prune_ms": prune_ms,
                "vacuum_analyze_ms": vac_ms,
                "footprint_before_prune": fp_before,
                "footprint_after_vacuum": fp_after,
                "pg_maintenance": maint_snap,
            }
        finally:
            st.clear_variant_data()
            st.close()

    # MVCC table/index bloat test on P03 relational updates under churn
    st3 = create_store("P03")
    st3.clear_variant_data()
    g_churn = generate_infra_graph(n_nodes=n_nodes, avg_edges_per_node=3.0, seed=seed, graph_id="s7-churn")
    st3.create_graph(g_churn)
    churn_steps, churn_states = generate_revision_history(
        g_churn, num_revisions=min(40, max(15, int(cfg["churn_updates"]) // 10)), change_pct=10.0, scenario="hot_element_churn", seed=seed, include_states=True
    )
    assert churn_states is not None
    for idx, s in enumerate(churn_steps):
        st3.commit_revision(g_churn["graph_id"], s.base_revision, churn_states[idx + 1]["nodes"], churn_states[idx + 1]["edges"])
    bloat_before = collect_pg_maintenance_stats(st3.conn(), table_prefixes=("p03_",))
    with connect_pg(autocommit=True) as vconn:
        with vconn.cursor() as vcur:
            vcur.execute("VACUUM ANALYZE p03_nodes_hist")
            vcur.execute("VACUUM ANALYZE p03_edges_hist")
    bloat_after = collect_pg_maintenance_stats(st3.conn(), table_prefixes=("p03_",))
    st3.clear_variant_data()
    st3.close()

    return {
        "n_graphs": n_graphs,
        "revisions": n_revs,
        "partitioning_comparison": comparison,
        "p03_mvcc_churn_bloat": {"before_vacuum": bloat_before, "after_vacuum": bloat_after},
    }


def run_stage8_in_container_checks(profile_cfg: dict[str, Any], *, action: str) -> dict[str, Any]:
    """Stage VIII helper executed inside runner before/after host container restarts & pg_dump/restore."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage8_durability_recovery"]
    seed = int(profile_cfg["seed"])
    n_nodes = int(cfg["n_nodes"])
    n_revs = int(cfg["revisions"])

    base = generate_infra_graph(n_nodes=n_nodes, avg_edges_per_node=3.0, seed=seed, graph_id="s8-durable")
    steps, states = generate_revision_history(base, num_revisions=n_revs, change_pct=5.0, scenario="mixed_realistic", seed=seed, include_states=True)
    assert states is not None
    oracle = HistoryReferenceOracle(base)
    for s in steps:
        oracle.record_step(s)

    if action == "seed":
        out: dict[str, Any] = {}
        for vid in ("P07", "P06", "P03"):
            st = create_store(vid, measure_wal=False)
            st.clear_variant_data()
            st.create_graph(base)
            for idx, s in enumerate(steps):
                st.commit_revision(base["graph_id"], s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"], delta=s.delta, events=s.events)
            # Test mid-transaction crash / aborted checkpoint & incomplete delta atomicity
            conn = st.conn()
            aborted_cleanly = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE gb02_graphs SET current_revision = current_revision + 1 WHERE variant_id = %s AND graph_id = %s",
                        (vid, base["graph_id"]),
                    )
                    raise RuntimeError("Simulated mid-write process crash before commit!")
            except RuntimeError:
                conn.rollback()
                aborted_cleanly = st.get_current_revision_number(base["graph_id"]) == n_revs

            # Duplicate event & out-of-order revision conflict tests
            ooo_rejected = False
            try:
                st.commit_revision(base["graph_id"], 2, states[-1]["nodes"], states[-1]["edges"])
            except RevisionConflictError:
                ooo_rejected = True

            dup_ignored = None
            if vid == "P06" and steps[0].events:
                dup_ignored = st.replay_duplicate_event(base["graph_id"], steps[0].events[0], steps[0].revision)

            out[vid] = {
                "seeded_revisions": n_revs,
                "expected_final_hash": oracle.get_state(n_revs)["state_hash"],
                "aborted_mid_write_clean": aborted_cleanly,
                "out_of_order_rejected": ooo_rejected,
                "duplicate_event_ignored": dup_ignored,
            }
            st.close()
        return out

    if action == "verify":
        out = {}
        for vid in ("P07", "P06", "P03"):
            st = create_store(vid, measure_wal=False)
            cur_r = st.get_current_revision_number(base["graph_id"])
            ok_all = True
            errs_all: list[str] = []
            for rv in (1, max(1, n_revs // 2), n_revs):
                rec, _ = st.get_revision(base["graph_id"], rv)
                ok, errs = oracle.verify_reconstructed(rv, rec, check_queries=True)
                if not ok:
                    ok_all = False
                    errs_all.extend(errs)
            out[vid] = {
                "recovered_revision": cur_r,
                "rpo_lost_revisions": n_revs - cur_r,
                "oracle_verified": ok_all,
                "errors": errs_all[:5],
            }
            st.close()
        return out

    if action == "neo4j_seed_and_rebuild":
        st10 = create_store("P10", measure_wal=False)
        st10.clear_variant_data()
        st10.create_graph(base)
        for idx, s in enumerate(steps[: min(len(steps), 10)]):
            st10.commit_revision(base["graph_id"], s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"])
        target_rev = 1 + min(len(steps), 10)
        rebuild_res = st10.rebuild_all_neo4j_projections()
        rec_neo, _ = st10.get_latest_from_neo4j(base["graph_id"])
        ok, errs = oracle.verify_reconstructed(target_rev, rec_neo, check_queries=True)
        st10.clear_variant_data()
        st10.close()
        return {**rebuild_res, "target_revision": target_rev, "oracle_verified": ok, "errors": errs[:5]}

    raise ValueError(f"Unknown stage8 action: {action}")


def run_stage9_cold_storage(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage IX: PG-only vs Local Compressed vs Live S3-compatible Silo across all 4 tiering policies."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage9_cold_storage"]
    seed = int(profile_cfg["seed"])
    n_graphs = int(cfg["n_graphs"])
    n_revs = int(cfg["revisions"])
    n_nodes = int(cfg["n_nodes"])
    hot_keep = int(cfg["hot_keep_revisions"])

    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)
    # Check if live S3 Silo is reachable
    from storage.object_storage.s3_client import S3ColdStoreClient

    s3_ok = bool(cfg.get("use_live_s3", True)) and S3ColdStoreClient().is_available()
    backends = ["local"] + (["s3"] if s3_ok else [])
    policies = ["pg_only", "checkpoints_only", "deltas_only", "all_old", "metadata_only"]

    results: dict[str, Any] = {"s3_silo_available": s3_ok, "backends": {}}

    for backend in backends:
        results["backends"][backend] = {}
        for pol in policies:
            st = create_store("P09", checkpoint_interval=10, cold_backend=backend, measure_wal=False)
            st.clear_variant_data()
            try:
                oracle_hashes: dict[tuple[str, int], str] = {}
                for gi, g in enumerate(corpus):
                    st.create_graph(g)
                    oracle_hashes[(g["graph_id"], 1)] = g["state_hash"]
                    steps, states = generate_revision_history(
                        g, num_revisions=n_revs, change_pct=5.0, scenario="mixed_realistic", seed=seed + gi, include_states=True
                    )
                    assert states is not None
                    for idx, s in enumerate(steps):
                        st.commit_revision(g["graph_id"], s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"], delta=s.delta)
                        oracle_hashes[(g["graph_id"], s.revision)] = s.expected_state_hash

                fp_before = st.storage_footprint()
                arch_ms_total = 0.0
                archived_count = 0
                archived_bytes = 0
                if pol != "pg_only":
                    cutoff = max(1, n_revs - hot_keep)
                    for g in corpus:
                        ar = st.archive_revisions(g["graph_id"], older_than_revision=cutoff, mode=pol)
                        arch_ms_total += ar["total_ms"]
                        archived_count += ar["archived_count"]
                        archived_bytes += ar["archived_bytes"]
                    with connect_pg(autocommit=True) as vconn:
                        with vconn.cursor() as vcur:
                            vcur.execute("VACUUM FULL p09_revisions")

                fp_after = st.storage_footprint()

                # Measure cold restore latency + hot read latency + SHA-256 integrity verification
                cold_read_ms, hot_read_ms = [], []
                integrity_ok = True
                old_rev = max(2, min(n_revs - hot_keep, 5))
                for g in corpus[: min(10, n_graphs)]:
                    rec_old, rm_old = st.get_revision(g["graph_id"], old_rev)
                    cold_read_ms.append(rm_old.total_ms)
                    if compute_graph_state_hash(rec_old["nodes"], rec_old["edges"]) != oracle_hashes[(g["graph_id"], old_rev)]:
                        integrity_ok = False
                    rec_hot, rm_hot = st.get_revision(g["graph_id"], n_revs)
                    hot_read_ms.append(rm_hot.total_ms)
                    if compute_graph_state_hash(rec_hot["nodes"], rec_hot["edges"]) != oracle_hashes[(g["graph_id"], n_revs)]:
                        integrity_ok = False

                pg_saved_pct = (
                    100.0 * (fp_before["pg_total_bytes"] - fp_after["pg_total_bytes"]) / max(1, fp_before["pg_total_bytes"])
                )
                results["backends"][backend][pol] = {
                    "status": "MEASURED",
                    "archived_count": archived_count,
                    "archived_bytes": archived_bytes,
                    "archive_total_ms": round(arch_ms_total, 3),
                    "pg_bytes_before": fp_before["pg_total_bytes"],
                    "pg_bytes_after": fp_after["pg_total_bytes"],
                    "cold_object_bytes": fp_after["external_bytes"],
                    "pg_space_saved_pct": round(pg_saved_pct, 2),
                    "cold_restore_ms": summarize_samples(cold_read_ms),
                    "hot_read_ms": summarize_samples(hot_read_ms),
                    "integrity_verified": integrity_ok,
                }
            finally:
                st.clear_variant_data()
                st.close()

    return results


def run_stage10_local_vs_remote_probe(profile_cfg: dict[str, Any], *, rtt_ms: float, bw_mbps: float) -> dict[str, Any]:
    """Stage X single network-point probe against live `gb02-backend` under active `tc/netem`."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage10_local_vs_remote"]
    seed = int(profile_cfg["seed"])
    n_nodes = int(cfg["n_nodes"])
    n_revs = int(cfg["revisions"])
    base_url = os.environ.get("GB02_BACKEND_URL", "http://backend:8000")
    gid = f"s10-net-{int(rtt_ms)}ms-{int(bw_mbps)}m"

    # Seed history directly in PG P07 so setup isn't slowed by WAN netem
    st = create_store("P07", checkpoint_interval=15, measure_wal=False)
    base = generate_infra_graph(n_nodes=n_nodes, avg_edges_per_node=3.0, seed=seed, graph_id=gid)
    steps, states = generate_revision_history(base, num_revisions=n_revs, change_pct=2.0, scenario="mixed_realistic", seed=seed, include_states=True)
    assert states is not None
    st.create_graph(base)
    for idx, s in enumerate(steps):
        st.commit_revision(gid, s.base_revision, states[idx + 1]["nodes"], states[idx + 1]["edges"], delta=s.delta)

    mid_rev = max(2, n_revs - 4)
    probe_nid = states[-1]["nodes"][0]["id"]

    with httpx.Client(timeout=60.0) as hc:
        # 1. Server reconstruct + full JSON transfer (3 repeats)
        srv_full_ms, srv_full_bytes = [], []
        c1 = LocalReconstructionClient(base_url, gid)
        for _ in range(3):
            r1 = c1.fetch_server_reconstructed_full(hc, n_revs)
            srv_full_ms.append(r1["total_ms"])
            srv_full_bytes.append(r1["wire_bytes"])

        # 2. Bundle (checkpoint + delta) transfer + local client reconstruction (3 repeats)
        loc_bun_ms, loc_bun_bytes, loc_cpu_ms = [], [], []
        c2 = LocalReconstructionClient(base_url, gid)
        for _ in range(3):
            r2 = c2.fetch_bundle_and_reconstruct_locally(hc, n_revs)
            assert r2["expected_hash_match"], "Local bundle reconstruction hash mismatch!"
            loc_bun_ms.append(r2["total_ms"])
            loc_bun_bytes.append(r2["wire_bytes"])
            loc_cpu_ms.append(r2["client_cpu_ms"])

        # 3. Incremental delta sync from mid_rev -> n_revs (5 revisions behind)
        c3 = LocalReconstructionClient(base_url, gid)
        c3.fetch_bundle_and_reconstruct_locally(hc, mid_rev)
        inc_res = c3.sync_incremental(hc)
        inc_hash_ok = c3.local_state_hash == states[-1]["state_hash"]

        # 4. Local vs Remote Blast Radius query latency (5 queries each)
        loc_q_ms, rem_q_ms, rem_q_bytes = [], [], []
        for _ in range(5):
            _, lms = c2.query_blast_radius_local(probe_nid, max_depth=4)
            loc_q_ms.append(lms)
            _, rms, rb = c2.query_blast_radius_remote(hc, probe_nid, max_depth=4)
            rem_q_ms.append(rms)
            rem_q_bytes.append(rb)

        # 5. Long-offline client scenario: prune deltas older than (n_revs - 2), sync client stuck at rev 1 -> forced fallback!
        c_off = LocalReconstructionClient(base_url, gid)
        c_off.fetch_bundle_and_reconstruct_locally(hc, 1)
        st.prune_revisions_before(gid, max(2, n_revs - 2))
        off_res = c_off.sync_incremental(hc)
        off_hash_ok = c_off.local_state_hash == states[-1]["state_hash"]

    st.delete_graph(gid)
    st.close()
    return {
        "status": "MEASURED",
        "rtt_ms": rtt_ms,
        "bw_mbps": bw_mbps,
        "n_nodes": n_nodes,
        "revisions": n_revs,
        "server_reconstruct_full": {
            "total_ms": summarize_samples(srv_full_ms),
            "wire_bytes": int(sum(srv_full_bytes) / len(srv_full_bytes)),
        },
        "bundle_local_reconstruct": {
            "total_ms": summarize_samples(loc_bun_ms),
            "wire_bytes": int(sum(loc_bun_bytes) / len(loc_bun_bytes)),
            "client_cpu_ms": summarize_samples(loc_cpu_ms),
            "wire_reduction_pct": round(
                100.0 * (1.0 - (sum(loc_bun_bytes) / max(1, sum(srv_full_bytes)))), 2
            ),
        },
        "incremental_sync": {**inc_res, "hash_verified": inc_hash_ok},
        "local_query_ms": summarize_samples(loc_q_ms),
        "remote_query_ms": summarize_samples(rem_q_ms),
        "remote_query_bytes": int(sum(rem_q_bytes) / len(rem_q_bytes)),
        "long_offline_fallback": {
            "mode": off_res.get("mode"),
            "fallback_triggered": bool(off_res.get("fallback_resync")),
            "total_ms": off_res.get("total_ms"),
            "wire_bytes": off_res.get("wire_bytes"),
            "hash_verified": off_hash_ok,
        },
    }


def run_stage11_integration_mode(profile_cfg: dict[str, Any], *, api_mode: str, storage_variant: str = "P07") -> dict[str, Any]:
    """Stage XI: Live production-like FastAPI validation for one mode (A/B/C/D)."""
    cfg = profile_cfg["stages"]["stage11_integration_validation"]
    seed = int(profile_cfg["seed"])
    n_graphs = int(cfg["n_graphs"])
    n_nodes = int(cfg["n_nodes"])
    n_ops = int(cfg["ops_per_mode"])
    base_url = os.environ.get("GB02_BACKEND_URL", "http://backend:8000")
    headers = {"Authorization": "Bearer gb02-bench-token"}

    corpus = generate_multi_graph_corpus(n_graphs=n_graphs, nodes_per_graph=n_nodes, avg_edges_per_node=3.0, seed=seed)
    rng = random.Random(seed)

    op_e2e: dict[str, list[float]] = {
        "get_model": [],
        "get_graph": [],
        "save_model": [],
        "get_historical": [],
        "blast_radius": [],
        "sync_deltas": [],
    }
    op_srv: dict[str, list[float]] = {k: [] for k in op_e2e}
    op_db: dict[str, list[float]] = {k: [] for k in op_e2e}
    op_mem: list[float] = []
    revs: dict[str, int] = {}
    errors = 0

    with httpx.Client(timeout=60.0) as hc:
        # 1. Seed twins via live API
        for g in corpus:
            r = hc.post(f"{base_url}/api/v1/twins", json=g, headers=headers)
            r.raise_for_status()
            revs[g["graph_id"]] = 1

        # 2. Run realistic mixed InfraTwin Studio operations
        for i in range(n_ops):
            g = corpus[i % len(corpus)]
            gid = g["graph_id"]
            probe_nid = g["nodes"][i % len(g["nodes"])]["id"]
            kind = i % 6

            t0 = time.perf_counter()
            try:
                if kind == 0:
                    resp = hc.get(f"{base_url}/api/v1/twins/{gid}/model", headers=headers)
                    resp.raise_for_status()
                    d = resp.json()
                    op_e2e["get_model"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["get_model"].append(float(d.get("server_ms", 0.0)))
                    op_db["get_model"].append(float(d.get("db_ms", 0.0)))
                elif kind == 1:
                    resp = hc.get(f"{base_url}/api/v1/twins/{gid}/graph", headers=headers)
                    resp.raise_for_status()
                    d = resp.json()
                    op_e2e["get_graph"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["get_graph"].append(float(d.get("server_ms", 0.0)))
                    op_db["get_graph"].append(float(d.get("db_ms", 0.0)))
                elif kind == 2:
                    # Edit one property & save revision with optimistic CAS
                    g_mut = copy.deepcopy(g)
                    g_mut["nodes"][0]["properties"]["edit_seq"] = i
                    resp = hc.put(
                        f"{base_url}/api/v1/twins/{gid}/model",
                        json={"expected_revision": revs[gid], "nodes": g_mut["nodes"], "edges": g_mut["edges"]},
                        headers=headers,
                    )
                    resp.raise_for_status()
                    d = resp.json()
                    revs[gid] = int(d["revision"])
                    op_e2e["save_model"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["save_model"].append(float(d.get("server_ms", 0.0)))
                    op_db["save_model"].append(float(d.get("db_ms", 0.0)) + float(d.get("sync_projection_ms", 0.0)))
                elif kind == 3:
                    target_r = rng.randint(1, revs[gid])
                    resp = hc.get(f"{base_url}/api/v1/twins/{gid}/revisions/{target_r}", headers=headers)
                    resp.raise_for_status()
                    d = resp.json()
                    op_e2e["get_historical"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["get_historical"].append(float(d.get("server_ms", 0.0)))
                    op_db["get_historical"].append(float(d.get("db_ms", 0.0)))
                elif kind == 4:
                    resp = hc.get(
                        f"{base_url}/api/v1/twins/{gid}/components/{probe_nid}/impact",
                        params={"max_depth": 4},
                        headers=headers,
                    )
                    resp.raise_for_status()
                    d = resp.json()
                    op_e2e["blast_radius"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["blast_radius"].append(float(d.get("server_ms", 0.0)))
                    if "memory_ms" in d:
                        op_mem.append(float(d["memory_ms"]))
                    if "neo4j_ms" in d:
                        op_db["blast_radius"].append(float(d["neo4j_ms"]))
                else:
                    since_r = max(0, revs[gid] - 1)
                    resp = hc.get(
                        f"{base_url}/api/v1/twins/{gid}/deltas",
                        params={"since_revision": since_r},
                        headers=headers,
                    )
                    resp.raise_for_status()
                    d = resp.json()
                    op_e2e["sync_deltas"].append((time.perf_counter() - t0) * 1000.0)
                    op_srv["sync_deltas"].append(float(d.get("server_ms", 0.0)))
            except Exception:
                errors += 1

        cstats = hc.get(f"{base_url}/api/v1/cache/stats", headers=headers).json()

    return {
        "status": "MEASURED",
        "api_mode": api_mode,
        "storage_variant": storage_variant,
        "n_graphs": n_graphs,
        "n_nodes": n_nodes,
        "errors": errors,
        "cache_stats": cstats,
        "e2e_ms": {k: summarize_samples(v) for k, v in op_e2e.items()},
        "backend_server_ms": {k: summarize_samples(v) for k, v in op_srv.items()},
        "db_ms": {k: summarize_samples(v) for k, v in op_db.items()},
        "in_memory_blast_radius_ms": summarize_samples(op_mem),
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--stage",
        required=True,
        choices=["stage5", "stage6", "stage7", "stage8_seed", "stage8_verify", "stage8_neo4j", "stage9", "stage10_probe", "stage11_mode"],
    )
    parser.add_argument("--profile", default="smoke")
    parser.add_argument("--rtt-ms", type=float, default=0.0)
    parser.add_argument("--bw-mbps", type=float, default=1000.0)
    parser.add_argument("--api-mode", default="D_best_snapshot_cache")
    parser.add_argument("--storage-variant", default="P07")
    args = parser.parse_args()

    pcfg = load_profile(args.profile)
    if args.stage == "stage5":
        p = save_stage_json("stage5_cache_scalability", run_stage5_cache_scalability(pcfg), args.profile)
        print(f"WROTE {p}")
    elif args.stage == "stage6":
        p = save_stage_json("stage6_concurrent_workload", run_stage6_concurrent_workload(pcfg), args.profile)
        print(f"WROTE {p}")
    elif args.stage == "stage7":
        p = save_stage_json("stage7_database_maintenance", run_stage7_database_maintenance(pcfg), args.profile)
        print(f"WROTE {p}")
    elif args.stage == "stage8_seed":
        print(json.dumps(run_stage8_in_container_checks(pcfg, action="seed")))
    elif args.stage == "stage8_verify":
        print(json.dumps(run_stage8_in_container_checks(pcfg, action="verify")))
    elif args.stage == "stage8_neo4j":
        print(json.dumps(run_stage8_in_container_checks(pcfg, action="neo4j_seed_and_rebuild")))
    elif args.stage == "stage9":
        p = save_stage_json("stage9_cold_storage", run_stage9_cold_storage(pcfg), args.profile)
        print(f"WROTE {p}")
    elif args.stage == "stage10_probe":
        print(json.dumps(run_stage10_local_vs_remote_probe(pcfg, rtt_ms=args.rtt_ms, bw_mbps=args.bw_mbps)))
    elif args.stage == "stage11_mode":
        print(json.dumps(run_stage11_integration_mode(pcfg, api_mode=args.api_mode, storage_variant=args.storage_variant)))
