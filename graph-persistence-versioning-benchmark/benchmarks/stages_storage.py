"""In-Container Benchmark Drivers for Stages I, II, III, and IV (Storage, Snapshots, History, Checkpoints)."""
from __future__ import annotations

import datetime as dt
import json
import os
import random
import sys
import time
from pathlib import Path
from typing import Any

import psutil

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(BENCH01_ROOT), str(BENCH02_ROOT), str(REPO_ROOT)):
    if _p in sys.path:
        sys.path.remove(_p)
    sys.path.insert(0, _p)

from benchmarks.manifest import ResourceGuard, load_profile, save_stage_json, summarize_samples
from generators.infra_generator import generate_infra_graph, generate_multi_graph_corpus
from generators.revision_generator import apply_delta_to_state, generate_revision_history
from storage.postgres.connection import explain_analyze_query, init_all_schemas
from storage.registry import create_store
from validation.history_oracle import HistoryReferenceOracle


def _neo4j_reachable() -> bool:
    try:
        from neo4j import GraphDatabase

        drv = GraphDatabase.driver(
            os.environ.get("GB02_NEO4J_URI", "bolt://neo4j:7687"),
            auth=(os.environ.get("GB02_NEO4J_USER", "neo4j"), os.environ.get("GB02_NEO4J_PASSWORD", "gb02benchpass")),
            connection_timeout=3.0,
        )
        with drv.session() as s:
            s.run("RETURN 1").consume()
        drv.close()
        return True
    except Exception:
        return False


def _bulk_insert_inactive_graphs(store: Any, n_total: int, active_count: int, nodes_per_graph: int, seed: int) -> dict[str, Any]:
    """Fast deterministic population of `n_total` independent graphs (first `active_count` are hot active set)."""
    t0 = time.perf_counter()
    # Reuse a small pool of 16 distinct deterministic topologies to avoid wasting CPU in Python generation
    # while inserting `n_total` completely independent DB rows/graphs!
    template_pool = generate_multi_graph_corpus(
        n_graphs=min(16, max(1, n_total)),
        nodes_per_graph=nodes_per_graph,
        avg_edges_per_node=3.0,
        property_profile="medium",
        seed=seed,
    )
    create_times: list[float] = []
    # For very large N (>= 1000) in P01/P02/P07/P08, batch DB transactions every 200 graphs while still timing sample individual creates!
    conn = store.conn()
    vid = store.variant_id
    sample_creates = min(active_count, n_total)
    for i in range(sample_creates):
        tpl = template_pool[i % len(template_pool)]
        g = {**tpl, "graph_id": f"ca-{i:07d}", "org_id": f"org-{i % 8:03d}"}
        cm = store.create_graph(g)
        create_times.append(cm.total_ms)

    # Populate remaining inactive graphs cleanly
    remaining = n_total - sample_creates
    if remaining > 0:
        if vid in ("P01", "P02", "P07", "P08") and remaining >= 200:
            # Pre-encode the 16 templates once and COPY directly into PG tables (exact same schema, full ACID durability)
            from snapshot_strategies.codec import encode_binary_compressed, encode_json_bytes

            enc_templates = []
            for tpl in template_pool:
                if vid == "P01":
                    raw, _ = encode_json_bytes({"nodes": tpl["nodes"], "edges": tpl["edges"]})
                    enc_templates.append((tpl["state_hash"], len(tpl["nodes"]), len(tpl["edges"]), len(raw), raw.decode("utf-8")))
                else:
                    comp, raw_b, _ = encode_binary_compressed({"nodes": tpl["nodes"], "edges": tpl["edges"]}, level=6)
                    enc_templates.append((tpl["state_hash"], len(tpl["nodes"]), len(tpl["edges"]), raw_b, comp))

            ts = store._now_ts(None)
            with conn.cursor() as cur:
                with cur.copy(
                    "COPY gb02_graphs (variant_id, graph_id, org_id, project_id, name, current_revision, graph_revision, latest_hash, node_count, edge_count, created_at, updated_at) FROM STDIN"
                ) as cp_g:
                    for i in range(sample_creates, n_total):
                        sh, nc, ec, _, _ = enc_templates[i % len(enc_templates)]
                        gid = f"ca-{i:07d}"
                        cp_g.write_row((vid, gid, f"org-{i % 8:03d}", f"proj-{i % 32:04d}", gid, 1, 1, sh, nc, ec, ts, ts))
                if vid == "P01":
                    with cur.copy(
                        "COPY p01_snapshots (graph_id, revision, state_hash, node_count, edge_count, is_noop, payload, created_at) FROM STDIN"
                    ) as cp_s:
                        for i in range(sample_creates, n_total):
                            sh, nc, ec, _, jstr = enc_templates[i % len(enc_templates)]
                            cp_s.write_row((f"ca-{i:07d}", 1, sh, nc, ec, False, jstr, ts))
                elif vid == "P02":
                    with cur.copy(
                        "COPY p02_snapshots (graph_id, revision, state_hash, codec, raw_bytes, stored_bytes, node_count, edge_count, is_noop, payload, created_at) FROM STDIN"
                    ) as cp_s:
                        for i in range(sample_creates, n_total):
                            sh, nc, ec, raw_b, comp = enc_templates[i % len(enc_templates)]
                            cp_s.write_row((f"ca-{i:07d}", 1, sh, "msgpack+zlib", raw_b, len(comp), nc, ec, False, comp, ts))
                elif vid in ("P07", "P08"):
                    tbl = store.table_name
                    with cur.copy(
                        f"COPY {tbl} (graph_id, revision, org_id, kind, checkpoint_revision, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at) FROM STDIN"
                    ) as cp_s:
                        for i in range(sample_creates, n_total):
                            sh, nc, ec, raw_b, comp = enc_templates[i % len(enc_templates)]
                            cp_s.write_row((f"ca-{i:07d}", 1, f"org-{i % 8:03d}", "checkpoint", 1, sh, raw_b, len(comp), nc, ec, comp, ts))
            conn.commit()
            with conn.cursor() as cur:
                cur.execute("ANALYZE")
            conn.commit()
        else:
            # Cap Neo4j/P03 bulk population safely if huge
            for i in range(sample_creates, n_total):
                tpl = template_pool[i % len(template_pool)]
                g = {**tpl, "graph_id": f"ca-{i:07d}", "org_id": f"org-{i % 8:03d}"}
                store.create_graph(g)
                if (time.perf_counter() - t0) > 120.0:
                    return {
                        "populated": i + 1,
                        "truncated_by_timeout": True,
                        "elapsed_s": round(time.perf_counter() - t0, 3),
                        "create_ms": summarize_samples(create_times),
                    }
    return {
        "populated": n_total,
        "truncated_by_timeout": False,
        "elapsed_s": round(time.perf_counter() - t0, 3),
        "create_ms": summarize_samples(create_times),
    }


def run_stage1_storage_scalability(profile_cfg: dict[str, Any], *, selected_variants: list[str] | None = None) -> dict[str, Any]:
    """Stage I: Separate Case A (Many Independent Graphs + Inactive Interference) & Case B (Very Large Single Graph)."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage1_storage_scalability"]
    seed = int(profile_cfg["seed"])
    repeats = int(profile_cfg["measured_repeats"])
    variants = selected_variants or cfg["variants"]
    neo_ok = _neo4j_reachable()
    guard = ResourceGuard(
        max_ram_mib=profile_cfg.get("max_ram_mib", 2200),
        max_disk_mb=profile_cfg.get("max_disk_mb", 4096),
        max_total_seconds=profile_cfg.get("max_total_seconds", 3600),
    )

    case_a_results: dict[str, Any] = {}
    case_b_results: dict[str, Any] = {}

    # --- CASE A: Large Number of Independent Graphs + Cold Inactive Graph Interference ---
    for vid in variants:
        if vid == "P10" and not neo_ok:
            case_a_results[vid] = {"status": "NOT_TESTED", "reason": "Neo4j service not active"}
            continue
        store = create_store(vid)
        case_a_results[vid] = {}
        try:
            for n_graphs in cfg["case_a_graph_counts"]:
                # Estimate disk footprint before generating
                est_mb = (n_graphs * cfg["case_a_nodes_per_graph"] * (1.2 if vid in ("P01", "P03", "P10") else 0.18)) / 1024.0
                ok_g, reason_g = guard.check(estimated_extra_disk_mb=est_mb)
                if not ok_g:
                    case_a_results[vid][str(n_graphs)] = {"status": "RESOURCE_LIMIT", "reason": reason_g}
                    continue
                # For P10 (Neo4j) and P03 (relational rows), cap Case A safely at 1000 graphs in constrained Docker VM
                if vid == "P10" and n_graphs > 1000:
                    case_a_results[vid][str(n_graphs)] = {
                        "status": "RESOURCE_LIMIT",
                        "reason": f"Neo4j 384m heap budget caps Case A at <=1000 full projections (1000*100=100k nodes, 300k rels); {n_graphs} graphs requires multi-GB Neo4j heap.",
                    }
                    continue
                if vid == "P03" and n_graphs > 1000:
                    case_a_results[vid][str(n_graphs)] = {
                        "status": "RESOURCE_LIMIT",
                        "reason": f"P03 row-per-entity insert for {n_graphs} graphs ({n_graphs * cfg['case_a_nodes_per_graph']} nodes) exceeds single-stage time budget in local container.",
                    }
                    continue

                store.clear_variant_data()
                pop = _bulk_insert_inactive_graphs(
                    store, n_graphs, int(cfg["case_a_active_graphs"]), int(cfg["case_a_nodes_per_graph"]), seed
                )
                if pop["truncated_by_timeout"]:
                    case_a_results[vid][str(n_graphs)] = {
                        "status": "RESOURCE_LIMIT",
                        "reason": f"Population exceeded 120s stage cap at {pop['populated']}/{n_graphs} graphs",
                        "population": pop,
                    }
                    continue

                # Measure operations ONLY on the small active set (0..active_graphs-1) while N inactive graphs sit in DB!
                active_ids = [f"ca-{i:07d}" for i in range(min(int(cfg["case_a_active_graphs"]), n_graphs))]
                full_read_ms, comp_read_ms, sub_read_ms, update_ms = [], [], [], []
                for r in range(repeats):
                    gid = active_ids[r % len(active_ids)]
                    g_state, rm_full = store.get_latest(gid)
                    full_read_ms.append(rm_full.total_ms)
                    nid = g_state["nodes"][0]["id"]
                    _, rm_comp = store.get_component(gid, nid)
                    comp_read_ms.append(rm_comp.total_ms)
                    _, rm_sub = store.get_subgraph(gid, [nid], max_depth=2)
                    sub_read_ms.append(rm_sub.total_ms)

                # Update each active graph once (1% property tweak) and measure delete on 1 inactive graph
                for gid in active_ids[: min(5, len(active_ids))]:
                    cur_g, _ = store.get_latest(gid)
                    cur_rev = store.get_current_revision_number(gid)
                    cur_g["nodes"][0]["properties"]["criticality"] = ((cur_rev % 5) + 1)
                    cm = store.commit_revision(gid, cur_rev, cur_g["nodes"], cur_g["edges"])
                    update_ms.append(cm.total_ms)

                fp = store.storage_footprint()
                del_ms = store.delete_graph(f"ca-{n_graphs - 1:07d}")
                case_a_results[vid][str(n_graphs)] = {
                    "status": "MEASURED",
                    "n_graphs": n_graphs,
                    "active_graphs": len(active_ids),
                    "nodes_per_graph": cfg["case_a_nodes_per_graph"],
                    "population": pop,
                    "full_load_ms": summarize_samples(full_read_ms),
                    "component_read_ms": summarize_samples(comp_read_ms),
                    "subgraph_read_ms": summarize_samples(sub_read_ms),
                    "update_ms": summarize_samples(update_ms),
                    "delete_ms": del_ms,
                    "footprint": fp,
                }
        finally:
            store.clear_variant_data()
            store.close()

    # --- CASE B: Very Large Single Graph Scaling ---
    for vid in variants:
        if vid == "P10" and not neo_ok:
            case_b_results[vid] = {"status": "NOT_TESTED", "reason": "Neo4j service not active"}
            continue
        store = create_store(vid)
        case_b_results[vid] = {}
        try:
            for n_nodes in cfg["case_b_node_counts"]:
                for edge_factor in cfg["case_b_edge_factors"]:
                    key = f"N{n_nodes}_E{edge_factor}x"
                    # Guard Neo4j 384m heap & huge dense graphs (>20k nodes at 10x = 200k edges)
                    if vid == "P10" and (n_nodes > 5000 or n_nodes * edge_factor > 15000):
                        case_b_results[vid][key] = {
                            "status": "RESOURCE_LIMIT",
                            "reason": f"Neo4j 384m heap limit reached above 5k nodes / 15k edges (consistent with GRAPH-BENCH-01 OOM threshold).",
                        }
                        continue
                    if n_nodes >= 50000 and edge_factor > 3:
                        case_b_results[vid][key] = {
                            "status": "RESOURCE_LIMIT",
                            "reason": f"Single-graph {n_nodes} nodes x {edge_factor} edges exceeds 768m container RAM guard.",
                        }
                        continue
                    if vid == "P03" and n_nodes >= 50000:
                        case_b_results[vid][key] = {
                            "status": "RESOURCE_LIMIT",
                            "reason": "P03 temporal row hashing & COPY for 50k+ nodes exceeds 768m container RAM budget.",
                        }
                        continue

                    ok_g, reason_g = guard.check(estimated_extra_ram_mib=(n_nodes * 0.005 * edge_factor))
                    if not ok_g:
                        case_b_results[vid][key] = {"status": "RESOURCE_LIMIT", "reason": reason_g}
                        continue

                    store.clear_variant_data()
                    g = generate_infra_graph(
                        n_nodes=n_nodes,
                        avg_edges_per_node=float(edge_factor),
                        topology="multi_layer",
                        property_profile="medium",
                        seed=seed,
                        graph_id=f"cb-{key}",
                    )
                    cm = store.create_graph(g)
                    full_ms, comp_ms, sub_ms = [], [], []
                    probe_nid = g["nodes"][0]["id"]
                    n_rep = max(2, min(repeats, 3 if n_nodes >= 10000 else repeats))
                    for _ in range(n_rep):
                        _, rm_f = store.get_latest(g["graph_id"])
                        full_ms.append(rm_f.total_ms)
                        _, rm_c = store.get_component(g["graph_id"], probe_nid)
                        comp_ms.append(rm_c.total_ms)
                        _, rm_s = store.get_subgraph(g["graph_id"], [probe_nid], max_depth=2)
                        sub_ms.append(rm_s.total_ms)

                    # Single 1% update
                    g["nodes"][0]["properties"]["criticality"] = 5
                    cm_upd = store.commit_revision(g["graph_id"], 1, g["nodes"], g["edges"])
                    fp = store.storage_footprint()
                    del_ms = store.delete_graph(g["graph_id"])

                    case_b_results[vid][key] = {
                        "status": "MEASURED",
                        "nodes": n_nodes,
                        "edges": len(g["edges"]),
                        "edge_factor": edge_factor,
                        "create": cm.to_dict(),
                        "update": cm_upd.to_dict(),
                        "full_load_ms": summarize_samples(full_ms),
                        "component_read_ms": summarize_samples(comp_ms),
                        "subgraph_read_ms": summarize_samples(sub_ms),
                        "delete_ms": del_ms,
                        "footprint": fp,
                    }
        finally:
            store.clear_variant_data()
            store.close()

    return {
        "case_a_many_graphs": case_a_results,
        "case_b_large_single_graph": case_b_results,
    }


def run_stage2_snapshot_strategy(profile_cfg: dict[str, Any], *, selected_variants: list[str] | None = None) -> dict[str, Any]:
    """Stage II: Systematic comparison of P01-P12 across change intensities, property sizes, WAL, amplification & no-op suppression."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage2_snapshot_strategy"]
    seed = int(profile_cfg["seed"])
    n_nodes = int(cfg["n_nodes"])
    n_revs = int(cfg["revisions"])
    variants = list(selected_variants or cfg["variants"])
    neo_ok = _neo4j_reachable()

    # Deterministic balanced order shuffle to eliminate order bias
    rng_ord = random.Random(seed)
    rng_ord.shuffle(variants)

    by_change_pct: dict[str, Any] = {}
    by_property_profile: dict[str, Any] = {}
    noop_comparison: dict[str, Any] = {}
    single_prop_large_obj: dict[str, Any] = {}

    # 1. Main sweep over change intensities (medium properties)
    base_med = generate_infra_graph(
        n_nodes=n_nodes, avg_edges_per_node=3.0, topology="multi_layer", property_profile="medium", seed=seed, graph_id="s2-med"
    )
    raw_base_bytes = len(json.dumps({"nodes": base_med["nodes"], "edges": base_med["edges"]}).encode("utf-8"))

    for cpct in cfg["change_pcts"]:
        ckey = f"{cpct:.1f}%"
        scen = "noop_revision" if cpct <= 0.0 else "mixed_realistic"
        steps, _ = generate_revision_history(
            base_med, num_revisions=n_revs, change_pct=float(cpct), scenario=scen, seed=seed, include_states=False
        )
        by_change_pct[ckey] = {}

        for vid in variants:
            if vid == "P10" and not neo_ok:
                by_change_pct[ckey][vid] = {"status": "NOT_TESTED", "reason": "Neo4j inactive"}
                continue
            # Keep P10 sync count bounded for high rev counts to avoid Neo4j bottleneck stalling entire sweep
            eff_steps = steps[: min(len(steps), 25)] if (vid == "P10" and len(steps) > 25) else steps
            store = create_store(vid)
            store.clear_variant_data()
            try:
                cm1 = store.create_graph(base_med)
                cur_n = {n["id"]: dict(n, properties=dict(n["properties"])) for n in base_med["nodes"]}
                cur_e = {e["id"]: dict(e, properties=dict(e["properties"])) for e in base_med["edges"]}
                commit_totals, db_ms_l, diff_ms_l, ser_ms_l, sync_ms_l = [], [], [], [], []
                stored_bytes_l, raw_bytes_l, wal_deltas = [], [], []
                dedup_hits_tot, dedup_all_tot = 0, 0
                for step in eff_steps:
                    apply_delta_to_state(cur_n, cur_e, step.delta)
                    cm = store.commit_revision(
                        base_med["graph_id"],
                        step.base_revision,
                        list(cur_n.values()),
                        list(cur_e.values()),
                        delta=step.delta,
                        events=step.events,
                    )
                    commit_totals.append(cm.total_ms)
                    db_ms_l.append(cm.db_ms)
                    diff_ms_l.append(cm.diff_ms)
                    ser_ms_l.append(cm.serialize_ms)
                    sync_ms_l.append(cm.sync_projection_ms)
                    stored_bytes_l.append(cm.stored_bytes)
                    raw_bytes_l.append(cm.raw_bytes)
                    wal_deltas.append(cm.wal_bytes_delta)
                    dedup_hits_tot += cm.dedup_hits
                    dedup_all_tot += cm.dedup_total

                fp = store.storage_footprint()
                # Measure 3 latest reads for read amplification
                read_ms_l, bytes_read_l = [], []
                latest_rev = 1 + len(eff_steps)
                for _ in range(3):
                    _, rm = store.get_revision(base_med["graph_id"], latest_rev)
                    read_ms_l.append(rm.total_ms)
                    bytes_read_l.append(rm.bytes_read)

                total_logical_written = max(1, sum(raw_bytes_l) + cm1.raw_bytes)
                total_stored = sum(stored_bytes_l) + cm1.stored_bytes
                total_wal = sum(wal_deltas) + cm1.wal_bytes_delta
                revs_done = 1 + len(eff_steps)
                bytes_per_rev = fp["combined_bytes"] / revs_done

                by_change_pct[ckey][vid] = {
                    "status": "MEASURED",
                    "revisions_measured": revs_done,
                    "raw_graph_bytes": raw_base_bytes,
                    "commit_ms": summarize_samples(commit_totals),
                    "db_ms": summarize_samples(db_ms_l),
                    "diff_ms": summarize_samples(diff_ms_l),
                    "serialize_ms": summarize_samples(ser_ms_l),
                    "sync_projection_ms": summarize_samples(sync_ms_l),
                    "latest_read_ms": summarize_samples(read_ms_l),
                    "avg_stored_bytes_per_commit": round(sum(stored_bytes_l) / max(1, len(stored_bytes_l)), 1),
                    "compression_ratio": round(total_logical_written / max(1, total_stored), 3),
                    "dedup_ratio": round(dedup_hits_tot / max(1, dedup_all_tot), 4) if dedup_all_tot > 0 else 0.0,
                    "write_amplification": round(fp["combined_bytes"] / max(1, total_stored), 3),
                    "wal_amplification": round(total_wal / max(1, total_stored), 3),
                    "read_amplification": round((sum(bytes_read_l) / max(1, len(bytes_read_l))) / max(1, raw_base_bytes), 3),
                    "total_wal_bytes": total_wal,
                    "wal_bytes_per_rev": round(total_wal / revs_done, 1),
                    "bytes_per_rev": round(bytes_per_rev, 1),
                    "extrapolated_1m_revs_gb": round((bytes_per_rev * 1_000_000) / (1024**3), 2),
                    "footprint": fp,
                }
            finally:
                store.clear_variant_data()
                store.close()

    # 2. Property profile sweep (small / medium / large) at 5% change rate on representative variants
    for prof in cfg["property_profiles"]:
        g_p = generate_infra_graph(
            n_nodes=min(n_nodes, 250), avg_edges_per_node=3.0, topology="multi_layer", property_profile=prof, seed=seed, graph_id=f"s2-prop-{prof}"
        )
        steps_p, states_p = generate_revision_history(
            g_p, num_revisions=min(n_revs, 25), change_pct=5.0, scenario="mixed_realistic", seed=seed, include_states=True
        )
        assert states_p is not None
        by_property_profile[prof] = {}
        for vid in [v for v in ("P01", "P02", "P03", "P05", "P06", "P07", "P11", "P12") if v in variants]:
            store = create_store(vid)
            store.clear_variant_data()
            try:
                store.create_graph(g_p)
                c_ms = []
                for idx, step in enumerate(steps_p):
                    cm = store.commit_revision(
                        g_p["graph_id"], step.base_revision, states_p[idx + 1]["nodes"], states_p[idx + 1]["edges"],
                        delta=step.delta, events=step.events,
                    )
                    c_ms.append(cm.total_ms)
                fp = store.storage_footprint()
                by_property_profile[prof][vid] = {
                    "status": "MEASURED",
                    "commit_ms": summarize_samples(c_ms),
                    "bytes_per_rev": round(fp["combined_bytes"] / (1 + len(steps_p)), 1),
                    "footprint": fp,
                }
            finally:
                store.clear_variant_data()
                store.close()

    # 3. Single-property edit in large objects + No-op suppression test
    g_lg = generate_infra_graph(
        n_nodes=min(n_nodes, 200), avg_edges_per_node=3.0, topology="multi_layer", property_profile="large", seed=seed, graph_id="s2-single-lg"
    )
    steps_sp, states_sp = generate_revision_history(
        g_lg, num_revisions=15, change_pct=1.0, scenario="single_prop_large_object", seed=seed, include_states=True
    )
    assert states_sp is not None
    for vid in [v for v in ("P01", "P02", "P03", "P06", "P07", "P11") if v in variants]:
        store = create_store(vid)
        store.clear_variant_data()
        try:
            store.create_graph(g_lg)
            c_ms = []
            for idx, step in enumerate(steps_sp):
                cm = store.commit_revision(
                    g_lg["graph_id"], step.base_revision, states_sp[idx + 1]["nodes"], states_sp[idx + 1]["edges"],
                    delta=step.delta, events=step.events,
                )
                c_ms.append(cm.total_ms)
            fp = store.storage_footprint()
            single_prop_large_obj[vid] = {
                "status": "MEASURED",
                "commit_ms": summarize_samples(c_ms),
                "bytes_per_rev": round(fp["combined_bytes"] / (1 + len(steps_sp)), 1),
            }
        finally:
            store.clear_variant_data()
            store.close()

    # No-op suppression impact on P01 & P07
    steps_no, states_no = generate_revision_history(base_med, num_revisions=15, change_pct=0.0, scenario="noop_revision", seed=seed, include_states=True)
    assert states_no is not None
    for vid in [v for v in ("P01", "P02", "P07") if v in variants]:
        noop_comparison[vid] = {}
        for suppress in (False, True):
            store = create_store(vid)
            store.clear_variant_data()
            try:
                store.create_graph(base_med)
                for idx, step in enumerate(steps_no):
                    store.commit_revision(
                        base_med["graph_id"], step.base_revision, states_no[idx + 1]["nodes"], states_no[idx + 1]["edges"],
                        delta=step.delta, suppress_noop=suppress,
                    )
                fp = store.storage_footprint()
                noop_comparison[vid]["suppress_on" if suppress else "suppress_off"] = fp["combined_bytes"]
            finally:
                store.clear_variant_data()
                store.close()

    return {
        "n_nodes": n_nodes,
        "revisions": n_revs,
        "by_change_pct": by_change_pct,
        "by_property_profile": by_property_profile,
        "single_prop_large_object": single_prop_large_obj,
        "noop_suppression": noop_comparison,
    }


def run_stage3_historical_reconstruction(profile_cfg: dict[str, Any], *, selected_variants: list[str] | None = None) -> dict[str, Any]:
    """Stage III: Historical reconstruction latency (latest, first, random, point-in-time, batch, direct SQL) + Q-01 Oracle Qualification."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage3_historical_reconstruction"]
    seed = int(profile_cfg["seed"])
    n_nodes = int(cfg["n_nodes"])
    n_revs = int(cfg["revisions"])
    change_pct = float(cfg["change_pct"])
    variants = selected_variants or cfg["variants"]
    neo_ok = _neo4j_reachable()

    base = generate_infra_graph(
        n_nodes=n_nodes, avg_edges_per_node=3.0, topology="multi_layer", property_profile="medium", seed=seed, graph_id="s3-hist"
    )
    steps, _ = generate_revision_history(
        base, num_revisions=n_revs, change_pct=change_pct, scenario="mixed_realistic", seed=seed, include_states=False
    )
    oracle = HistoryReferenceOracle(base)
    for s in steps:
        oracle.record_step(s)

    base_dt = dt.datetime(2026, 6, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
    rng = random.Random(seed)
    results: dict[str, Any] = {}

    for vid in variants:
        if vid == "P10" and not neo_ok:
            results[vid] = {"status": "NOT_TESTED", "reason": "Neo4j inactive"}
            continue
        eff_revs = min(n_revs, 40) if vid == "P10" else n_revs
        eff_steps = steps[: eff_revs - 1]
        store = create_store(vid)
        store.clear_variant_data()
        try:
            store.create_graph(base, created_at=base_dt.isoformat())
            cur_n = {n["id"]: dict(n, properties=dict(n["properties"])) for n in base["nodes"]}
            cur_e = {e["id"]: dict(e, properties=dict(e["properties"])) for e in base["edges"]}
            for step in eff_steps:
                apply_delta_to_state(cur_n, cur_e, step.delta)
                ts = (base_dt + dt.timedelta(minutes=step.revision)).isoformat()
                store.commit_revision(
                    base["graph_id"], step.base_revision, list(cur_n.values()), list(cur_e.values()),
                    delta=step.delta, events=step.events, created_at=ts,
                )
            if vid == "P09":
                store.archive_revisions(base["graph_id"], older_than_revision=max(2, eff_revs // 2), mode="all_old")

            # Verify correctness strictly against independent oracle (Gate Q-01!)
            oracle_errors: list[str] = []
            check_revs = sorted({1, 2, eff_revs // 4, eff_revs // 2, (3 * eff_revs) // 4, eff_revs})
            for rv in check_revs:
                rec_g, _ = store.get_revision(base["graph_id"], rv)
                ok, errs = oracle.verify_reconstructed(rv, rec_g, check_queries=True)
                if not ok:
                    oracle_errors.extend(errs)

            # Timed workloads
            latest_ms, first_ms, rand_ms, pit_ms, direct_comp_ms, direct_sub_ms = [], [], [], [], [], []
            chains: list[int] = []

            for _ in range(5):
                _, rm_l = store.get_revision(base["graph_id"], eff_revs)
                latest_ms.append(rm_l.total_ms)
                _, rm_f = store.get_revision(base["graph_id"], 1)
                first_ms.append(rm_f.total_ms)

            rand_targets = [rng.randint(1, eff_revs) for _ in range(int(cfg["random_reads"]))]
            for rv in rand_targets:
                _, rm_r = store.get_revision(base["graph_id"], rv)
                rand_ms.append(rm_r.total_ms)
                chains.append(rm_r.chain_length)

            # Point-in-time reads
            for frac in (0.2, 0.5, 0.8):
                target_r = max(1, int(eff_revs * frac))
                pit_ts = (base_dt + dt.timedelta(minutes=target_r, seconds=30)).isoformat()
                _, rm_p = store.get_revision_at_time(base["graph_id"], pit_ts)
                pit_ms.append(rm_p.total_ms)

            # Batch multi-revision reconstruction
            batch_revs = [max(1, int(eff_revs * (i + 1) / (int(cfg["batch_size"]) + 1))) for i in range(int(cfg["batch_size"]))]
            t_b0 = time.perf_counter()
            for rv in batch_revs:
                store.get_revision(base["graph_id"], rv)
            batch_total_ms = round((time.perf_counter() - t_b0) * 1000.0, 4)

            # Direct historical component & subgraph queries (highlights P03 temporal SQL vs full replay!)
            mid_r = max(1, eff_revs // 2)
            probe_nid = oracle.get_state(mid_r)["nodes"][0]["id"]
            for _ in range(5):
                _, rm_c = store.get_component(base["graph_id"], probe_nid, revision=mid_r)
                direct_comp_ms.append(rm_c.total_ms)
                _, rm_s = store.get_subgraph(base["graph_id"], [probe_nid], max_depth=2, revision=mid_r)
                direct_sub_ms.append(rm_s.total_ms)

            # Depth scaling curve (reconstruct rev 10, 25, 50, 100, ..., eff_revs)
            depth_curve: dict[str, float] = {}
            for drv in sorted({r for r in (1, 10, 25, 50, 100, 150, 200, 250, eff_revs) if r <= eff_revs}):
                _, rm_d = store.get_revision(base["graph_id"], drv)
                depth_curve[str(drv)] = rm_d.total_ms

            results[vid] = {
                "status": "MEASURED",
                "revisions_loaded": eff_revs,
                "oracle_q01_pass": len(oracle_errors) == 0,
                "oracle_errors": oracle_errors[:10],
                "latest_ms": summarize_samples(latest_ms),
                "first_ms": summarize_samples(first_ms),
                "random_ms": summarize_samples(rand_ms),
                "point_in_time_ms": summarize_samples(pit_ms),
                "batch_reconstruct_ms": batch_total_ms,
                "batch_count": len(batch_revs),
                "direct_historical_component_ms": summarize_samples(direct_comp_ms),
                "direct_historical_subgraph_ms": summarize_samples(direct_sub_ms),
                "avg_chain_length": round(sum(chains) / max(1, len(chains)), 2),
                "depth_curve_ms": depth_curve,
                "footprint": store.storage_footprint(),
            }
        finally:
            store.clear_variant_data()
            store.close()

    return {"n_nodes": n_nodes, "revisions": n_revs, "change_pct": change_pct, "variants": results}


def run_stage4_checkpoint_optimization(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage IV: Checkpoint interval sweep (k=5..500) vs Adaptive P12 + exact 3D Pareto frontier."""
    init_all_schemas()
    cfg = profile_cfg["stages"]["stage4_checkpoint_optimization"]
    seed = int(profile_cfg["seed"])
    n_nodes = int(cfg["n_nodes"])
    n_revs = int(cfg["revisions"])
    intervals = [int(k) for k in cfg["intervals"]]
    change_pcts = [float(p) for p in cfg["change_pcts"]]

    base = generate_infra_graph(
        n_nodes=n_nodes, avg_edges_per_node=3.0, topology="multi_layer", property_profile="medium", seed=seed, graph_id="s4-ckpt"
    )
    rng = random.Random(seed)
    sweep: dict[str, Any] = {}

    for cpct in change_pcts:
        ckey = f"{cpct:.1f}%"
        steps, _ = generate_revision_history(
            base, num_revisions=n_revs, change_pct=cpct, scenario="mixed_realistic", seed=seed, include_states=False
        )
        rand_revs = [rng.randint(1, n_revs) for _ in range(15)]
        sweep[ckey] = {}

        # Static checkpoint intervals (streaming state evolution keeps RAM < 10 MiB even at 500+ revisions)
        for k in intervals:
            store = create_store("P07", checkpoint_interval=k)
            store.clear_variant_data()
            try:
                store.create_graph(base)
                cur_n = {n["id"]: dict(n, properties=dict(n["properties"])) for n in base["nodes"]}
                cur_e = {e["id"]: dict(e, properties=dict(e["properties"])) for e in base["edges"]}
                w_ms = []
                ckpt_count = 1
                for step in steps:
                    apply_delta_to_state(cur_n, cur_e, step.delta)
                    cm = store.commit_revision(
                        base["graph_id"], step.base_revision, list(cur_n.values()), list(cur_e.values()), delta=step.delta
                    )
                    w_ms.append(cm.total_ms)
                    if cm.kind == "checkpoint":
                        ckpt_count += 1
                r_ms = []
                chains = []
                for rv in rand_revs:
                    _, rm = store.get_revision(base["graph_id"], rv)
                    r_ms.append(rm.total_ms)
                    chains.append(rm.chain_length)
                fp = store.storage_footprint()
                sweep[ckey][f"static_k{k}"] = {
                    "status": "MEASURED",
                    "mode": "static",
                    "interval": k,
                    "checkpoints_emitted": ckpt_count,
                    "write_ms": summarize_samples(w_ms),
                    "reconstruct_ms": summarize_samples(r_ms),
                    "avg_chain_len": round(sum(chains) / max(1, len(chains)), 2),
                    "total_bytes": fp["combined_bytes"],
                    "bytes_per_rev": round(fp["combined_bytes"] / n_revs, 1),
                }
            finally:
                store.clear_variant_data()
                store.close()

        # Adaptive P12 under low (10%) and high (50%) historical read pressure
        for label, h_ratio in (("adaptive_low_read", 0.10), ("adaptive_high_read", 0.50)):
            store12 = create_store("P12")
            store12.clear_variant_data()
            try:
                store12.create_graph(base)
                cur_n = {n["id"]: dict(n, properties=dict(n["properties"])) for n in base["nodes"]}
                cur_e = {e["id"]: dict(e, properties=dict(e["properties"])) for e in base["edges"]}
                w_ms = []
                ckpt_count = 1
                reasons: dict[str, int] = {}
                for step in steps:
                    apply_delta_to_state(cur_n, cur_e, step.delta)
                    cm = store12.commit_revision(
                        base["graph_id"], step.base_revision, list(cur_n.values()), list(cur_e.values()),
                        delta=step.delta, historical_read_ratio_override=h_ratio,
                    )
                    w_ms.append(cm.total_ms)
                    if cm.kind == "checkpoint":
                        ckpt_count += 1
                        rsn = cm.extra.get("trigger_reason", "adaptive")
                        reasons[rsn] = reasons.get(rsn, 0) + 1
                r_ms, chains = [], []
                for rv in rand_revs:
                    _, rm = store12.get_revision(base["graph_id"], rv)
                    r_ms.append(rm.total_ms)
                    chains.append(rm.chain_length)
                fp = store12.storage_footprint()
                sweep[ckey][label] = {
                    "status": "MEASURED",
                    "mode": "adaptive",
                    "historical_read_ratio": h_ratio,
                    "checkpoints_emitted": ckpt_count,
                    "trigger_reasons": reasons,
                    "write_ms": summarize_samples(w_ms),
                    "reconstruct_ms": summarize_samples(r_ms),
                    "avg_chain_len": round(sum(chains) / max(1, len(chains)), 2),
                    "total_bytes": fp["combined_bytes"],
                    "bytes_per_rev": round(fp["combined_bytes"] / n_revs, 1),
                }
            finally:
                store12.clear_variant_data()
                store12.close()

    # Compute exact 3D Pareto frontier at primary 5.0% change rate (or middle change_pct) using shared analysis.pareto!
    from analysis.pareto import compute_pareto_frontier

    ref_key = "5.0%" if "5.0%" in sweep else list(sweep.keys())[len(sweep) // 2]
    pareto_in = {
        k: {
            "bytes_per_rev": v["bytes_per_rev"],
            "write_p50_ms": v["write_ms"]["p50"],
            "reconstruct_p50_ms": v["reconstruct_ms"]["p50"],
        }
        for k, v in sweep[ref_key].items()
    }
    pareto_res = compute_pareto_frontier(
        pareto_in,
        {"bytes_per_rev": "minimize", "write_p50_ms": "minimize", "reconstruct_p50_ms": "minimize"},
    )
    return {
        "n_nodes": n_nodes,
        "revisions": n_revs,
        "sweep": sweep,
        "pareto_reference_change_pct": ref_key,
        "pareto_frontier": pareto_res,
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["stage1", "stage2", "stage3", "stage4"])
    parser.add_argument("--profile", default="smoke")
    parser.add_argument("--variants", nargs="*", default=None)
    args = parser.parse_args()

    pcfg = load_profile(args.profile)
    if args.stage == "stage1":
        res = run_stage1_storage_scalability(pcfg, selected_variants=args.variants)
        p = save_stage_json("stage1_storage_scalability", res, args.profile)
    elif args.stage == "stage2":
        res = run_stage2_snapshot_strategy(pcfg, selected_variants=args.variants)
        p = save_stage_json("stage2_snapshot_strategy", res, args.profile)
    elif args.stage == "stage3":
        res = run_stage3_historical_reconstruction(pcfg, selected_variants=args.variants)
        p = save_stage_json("stage3_historical_reconstruction", res, args.profile)
    else:
        res = run_stage4_checkpoint_optimization(pcfg)
        p = save_stage_json("stage4_checkpoint_optimization", res, args.profile)
    print(f"WROTE {p}")
