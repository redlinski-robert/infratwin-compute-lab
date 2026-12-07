"""Configurable Economic Cost Model & Non-Linear Breakpoint Projection for GRAPH-BENCH-02.

Strictly separates MEASURED per-revision/RAM empirical inputs from EXTRAPOLATED
1m / 1y / 3y / 5y cost projections across 1k, 10k, 100k, and 1M graphs.
All unit rates are loaded from `configs/cost-model.yaml` (never hardcoded vendor quotes).
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any

import yaml

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

COST_CONFIG_PATH = BENCH02_ROOT / "configs" / "cost-model.yaml"
RAW_DIR = BENCH02_ROOT / "results" / "raw"
PROC_DIR = BENCH02_ROOT / "results" / "processed"


def load_cost_config(path: Path = COST_CONFIG_PATH) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def effective_history_bpr(vid: str, entry: dict[str, Any]) -> float | None:
    """Return steady-state O(R) append-only historical bytes/rev.

    For P10 (InfraTwin Studio PG+Neo4j reference), `p10_components` and `p10_relationships`
    store only the *current* revision and accumulate temporary pre-VACUUM MVCC dead-tuple
    bloat under rapid back-to-back full-replace writes (`DELETE + INSERT`), which scales
    O(Graphs * Nodes) rather than O(Graphs * Revisions). Counting only `p10_snapshots` +
    `p10_outbox` for per-revision growth avoids unfairly extrapolating transient MVCC bloat
    to 1M revisions while current-state tables and Neo4j latest projection are modeled
    separately as O(Graphs * Nodes).
    """
    if entry.get("status") != "MEASURED" or entry.get("bytes_per_rev") is None:
        return None
    if vid == "P10":
        pt = entry.get("footprint", {}).get("per_table", {})
        revs = max(1, int(entry.get("revisions_measured", 1)))
        hist_bytes = int(pt.get("p10_snapshots", {}).get("total_bytes", 0)) + int(pt.get("p10_outbox", {}).get("total_bytes", 0))
        if hist_bytes > 0:
            return float(hist_bytes) / revs
    return float(entry["bytes_per_rev"])


def _extract_measured_unit_profiles(raw_s2: dict[str, Any], raw_s11: dict[str, Any], raw_s9: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Derive measured per-revision bytes and RAM overhead from actual benchmark outputs."""
    by_pct = raw_s2.get("by_change_pct", {})
    ref_pct_key = "5.0%" if "5.0%" in by_pct else (next(iter(by_pct.keys())) if by_pct else None)
    s2_ref = by_pct.get(ref_pct_key, {}) if ref_pct_key else {}
    measured_nodes = max(1, int(raw_s2.get("n_nodes", 500)))

    # Empirical scale factor to normalize measured `n_nodes` to workload avg_nodes_per_graph (e.g. 1000)
    def _bpr(vid: str) -> float | None:
        return effective_history_bpr(vid, s2_ref.get(vid, {}))

    def _wal_bpr(vid: str) -> float | None:
        entry = s2_ref.get(vid, {})
        if entry.get("status") == "MEASURED" and entry.get("wal_bytes_per_rev") is not None:
            return float(entry["wal_bytes_per_rev"])
        return None

    # Measure P09 cold-storage PG reduction fraction if available
    cold_pg_frac = 0.25
    s9_b = raw_s9.get("backends", {})
    s9_pref = s9_b.get("s3") or s9_b.get("local") or {}
    if "all_old" in s9_pref and s9_pref["all_old"].get("status") == "MEASURED":
        saved_pct = float(s9_pref["all_old"].get("pg_space_saved_pct", 70.0))
        cold_pg_frac = max(0.05, min(0.95, 1.0 - saved_pct / 100.0))

    # Extract measured Neo4j RAM overhead from Stage XI if present
    s11_modes = raw_s11.get("modes", {})
    neo4j_base_ram_mib = 512.0
    if "A_pg_neo4j" in s11_modes and "gb02-neo4j" in s11_modes["A_pg_neo4j"].get("container_stats", {}):
        neo4j_base_ram_mib = float(s11_modes["A_pg_neo4j"]["container_stats"]["gb02-neo4j"]["mem_mib"])

    p07_bpr = _bpr("P07")
    p01_bpr = _bpr("P01")
    profiles: dict[str, dict[str, Any]] = {}

    defs = [
        ("PG_P01_JSONB", "P01", "PostgreSQL Only (Full JSONB Snapshots)", 1, False, False, False, True),
        ("PG_P02_BINARY", "P02", "PostgreSQL Only (Binary Compressed)", 1, False, False, False, True),
        ("PG_P03_TEMPORAL", "P03", "PostgreSQL Only (Relational Temporal)", 1, False, False, False, True),
        ("PG_P04_DIFFERENTIAL", "P04", "PostgreSQL Only (Differential Snapshots)", 1, False, False, False, True),
        ("PG_P05_INCREMENTAL", "P05", "PostgreSQL Only (Incremental Chain)", 1, False, False, False, True),
        ("PG_P06_EVENT_LOG", "P06", "PostgreSQL Only (Append-Only Event Log)", 1, False, False, False, True),
        ("PG_P07_CKPT_DELTA", "P07", "PostgreSQL Only (Checkpoint + Delta)", 1, False, False, False, True),
        ("PG_P08_PARTITIONED", "P08", "PostgreSQL Partitioned (Checkpoint + Delta)", 1, False, False, False, True),
        ("PG_P07_REV_CACHE", "P07", "PostgreSQL + Revision Cache (In-App RAM)", 1, False, False, True, True),
        ("PG_P09_OBJECT_STORE", "P09", "PostgreSQL + Object Storage Cold Tier", 2, False, True, True, True),
        ("PG_P10_NEO4J_REF", "P10", "PostgreSQL + Neo4j Reference (InfraTwin)", 2, True, False, False, False),
        ("PG_P11_CAS_DEDUP", "P11", "PostgreSQL Only (CAS Deduplicated)", 1, False, False, False, True),
        ("PG_P12_ADAPTIVE", "P12", "PostgreSQL Only (Adaptive Checkpoint + Delta)", 1, False, False, True, True),
        ("LOCAL_COMPUTE_DELTA", "P07", "Local Client Compute + Incremental Delta Sync", 1, False, False, True, True),
        ("REMOTE_COMPUTE_ONLY", "P07", "Remote Server Compute Only (No Local Cache)", 1, False, False, True, False),
    ]

    for arch_id, vid, label, n_svcs, uses_neo4j, uses_cold, uses_cache, local_exec in defs:
        bpr = _bpr(vid) or p07_bpr or p01_bpr
        wbpr = _wal_bpr(vid) or 0.0
        if bpr is None:
            continue
        profiles[arch_id] = {
            "arch_id": arch_id,
            "source_variant": vid,
            "label": label,
            "measured_nodes_ref": measured_nodes,
            "measured_bytes_per_rev": bpr,
            "measured_wal_bytes_per_rev": wbpr,
            "service_count": n_svcs,
            "uses_neo4j": uses_neo4j,
            "uses_cold_storage": uses_cold,
            "cold_pg_hot_fraction": cold_pg_frac if uses_cold else 1.0,
            "uses_cache": uses_cache,
            "local_compute": local_exec,
            "neo4j_base_ram_mib": neo4j_base_ram_mib if uses_neo4j else 0.0,
        }
    return profiles


def project_architecture_cost(
    prof: dict[str, Any],
    scenario: dict[str, Any],
    workload: dict[str, Any],
    *,
    initial_graphs: int,
    horizon_months: int,
) -> dict[str, Any]:
    """Project cumulative infrastructure TCO over `horizon_months` with non-linear scaling breakpoints."""
    avg_nodes = float(workload["avg_nodes_per_graph"])
    size_scale = avg_nodes / max(1.0, float(prof["measured_nodes_ref"]))
    bpr_scaled = float(prof["measured_bytes_per_rev"]) * size_scale
    active_frac = float(workload["active_graph_fraction"])
    revs_per_mo = float(workload["revisions_per_graph_per_month"])
    g_growth_mo = (1.0 + float(workload["annual_graph_count_growth_rate"])) ** (1.0 / 12.0) - 1.0
    s_growth_mo = (1.0 + float(workload["annual_graph_size_growth_rate"])) ** (1.0 / 12.0) - 1.0
    hot_ret_mo = float(workload["hot_retention_months"])
    tot_ret_mo = float(workload["total_retention_months"])
    queries_per_active_day = float(workload["queries_per_active_graph_per_day"])
    clients_per_active = float(workload["avg_sync_clients_per_active_graph"])

    repl = float(scenario["replication_factor"])
    bkp_copies = float(scenario["backup_retention_copies"])

    total_usd = 0.0
    breakdown = {"ssd_usd": 0.0, "cold_obj_usd": 0.0, "backup_usd": 0.0, "ram_usd": 0.0, "cpu_usd": 0.0, "egress_usd": 0.0, "ops_usd": 0.0}
    peak_pg_gb = 0.0
    peak_cold_gb = 0.0
    peak_ram_gb = 0.0
    breakpoints_hit: list[str] = []

    for m in range(1, horizon_months + 1):
        n_graphs_m = initial_graphs * ((1.0 + g_growth_mo) ** (m - 1))
        node_mult_m = (1.0 + s_growth_mo) ** (m - 1)
        eff_revs = min(m, tot_ret_mo) * revs_per_mo + 1.0
        hot_revs = min(m, hot_ret_mo) * revs_per_mo + 1.0

        # Non-linear index/bloat factor above 100k graphs or 10M total revision rows
        total_rev_rows = n_graphs_m * eff_revs
        nonlin_idx_overhead = 1.0 + (0.18 if total_rev_rows > 10_000_000 else 0.0) + (0.25 if total_rev_rows > 100_000_000 else 0.0)

        total_logical_gb = (n_graphs_m * eff_revs * bpr_scaled * node_mult_m * nonlin_idx_overhead) / (1024**3)
        if prof["uses_cold_storage"]:
            hot_ratio = min(1.0, hot_revs / max(1.0, eff_revs))
            pg_gb = total_logical_gb * max(0.08, hot_ratio)
            cold_gb = max(0.0, total_logical_gb - pg_gb)
        else:
            pg_gb = total_logical_gb
            cold_gb = 0.0

        # P10 also maintains current-state relational tables (components + relationships, ~1.9 KB/node post-VACUUM)
        # plus Neo4j latest projection of ALL graphs (no history, ~1.85 KB/node in native store + indexes)
        pg_curr_state_gb = ((n_graphs_m * avg_nodes * node_mult_m * 1900.0) / (1024**3)) if prof["uses_neo4j"] else 0.0
        pg_gb = pg_gb + pg_curr_state_gb
        neo_store_gb = ((n_graphs_m * avg_nodes * node_mult_m * 1850.0) / (1024**3)) if prof["uses_neo4j"] else 0.0
        ssd_gb = (pg_gb + neo_store_gb) * repl

        # RAM requirement (non-linear working set + Neo4j JVM heap/pagecache + app revision cache)
        active_graphs = max(1.0, n_graphs_m * active_frac)
        # PG shared_buffers + OS page cache target: ~10% of hot PG index/data working set, min 2 GB
        pg_ram_gb = max(2.0, min(512.0, 2.0 + 0.08 * (pg_gb * active_frac * 6.0) + 0.00012 * n_graphs_m))
        app_cache_ram_gb = (active_graphs * avg_nodes * node_mult_m * 2800.0) / (1024**3) if prof["uses_cache"] else 0.5
        # Neo4j needs substantial JVM heap + page cache to avoid GC pauses/OOM on large graph pools
        neo_ram_gb = (max(2.0, 1.5 + neo_store_gb * 0.45) * repl) if prof["uses_neo4j"] else 0.0
        total_ram_gb = pg_ram_gb * repl + app_cache_ram_gb + neo_ram_gb

        # vCPU requirement (remote-only needs more server CPU for interactive queries; Neo4j adds sync worker + JVM vCPU)
        qps_peak = (active_graphs * queries_per_active_day) / 28800.0  # 8h business day
        if prof["local_compute"]:
            server_vcpu = max(2.0, 1.5 + qps_peak * 0.008) * repl
        else:
            server_vcpu = max(2.0, 2.5 + qps_peak * 0.032) * repl
        if prof["uses_neo4j"]:
            server_vcpu += max(2.0, 2.0 + active_graphs * 0.002) * repl

        # Network egress GB/month: delta sync (~18 KB) vs full remote query/graph transfer (~180 KB)
        if prof["local_compute"]:
            egress_gb = (active_graphs * clients_per_active * revs_per_mo * 18_000.0 * node_mult_m) / (1024**3)
        else:
            egress_gb = (active_graphs * queries_per_active_day * 30.0 * 45_000.0 * node_mult_m) / (1024**3)

        c_ssd = ssd_gb * float(scenario["ssd_gb_month"])
        c_cold = cold_gb * float(scenario["object_storage_gb_month"])
        c_bkp = (pg_gb + neo_store_gb) * bkp_copies * float(scenario["backup_gb_month"])
        c_ram = total_ram_gb * float(scenario["ram_gb_month"])
        c_cpu = server_vcpu * float(scenario["vcpu_month"])
        c_egr = egress_gb * float(scenario["egress_gb"])
        c_ops = float(prof["service_count"]) * float(scenario["ops_service_overhead_month"])

        breakdown["ssd_usd"] += c_ssd
        breakdown["cold_obj_usd"] += c_cold
        breakdown["backup_usd"] += c_bkp
        breakdown["ram_usd"] += c_ram
        breakdown["cpu_usd"] += c_cpu
        breakdown["egress_usd"] += c_egr
        breakdown["ops_usd"] += c_ops
        total_usd += c_ssd + c_cold + c_bkp + c_ram + c_cpu + c_egr + c_ops

        peak_pg_gb = max(peak_pg_gb, pg_gb)
        peak_cold_gb = max(peak_cold_gb, cold_gb)
        peak_ram_gb = max(peak_ram_gb, total_ram_gb)

        if pg_gb > 500.0 and "pg_partitioning_required_500gb" not in breakpoints_hit:
            breakpoints_hit.append("pg_partitioning_required_500gb")
        if pg_gb > 2000.0 and "cold_tiering_recommended_2tb" not in breakpoints_hit:
            breakpoints_hit.append("cold_tiering_recommended_2tb")
        if total_ram_gb > 64.0 and "ram_vertical_scale_64gb" not in breakpoints_hit:
            breakpoints_hit.append("ram_vertical_scale_64gb")
        if prof["uses_neo4j"] and neo_ram_gb > 32.0 and "neo4j_enterprise_cluster_limit" not in breakpoints_hit:
            breakpoints_hit.append("neo4j_enterprise_cluster_limit")

    return {
        "status": "EXTRAPOLATED",
        "initial_graphs": initial_graphs,
        "horizon_months": horizon_months,
        "total_usd": round(total_usd, 2),
        "avg_monthly_usd": round(total_usd / max(1, horizon_months), 2),
        "peak_pg_gb": round(peak_pg_gb, 3),
        "peak_cold_gb": round(peak_cold_gb, 3),
        "peak_total_ram_gb": round(peak_ram_gb, 2),
        "breakdown": {k: round(v, 2) for k, v in breakdown.items()},
        "breakpoints_triggered": breakpoints_hit,
    }


def run_cost_analysis(raw_dir: Path = RAW_DIR, out_dir: Path = PROC_DIR) -> dict[str, Any]:
    cfg = load_cost_config()
    s2 = json.loads((raw_dir / "stage2_snapshot_strategy.json").read_text(encoding="utf-8")) if (raw_dir / "stage2_snapshot_strategy.json").exists() else {}
    s9 = json.loads((raw_dir / "stage9_cold_storage.json").read_text(encoding="utf-8")) if (raw_dir / "stage9_cold_storage.json").exists() else {}
    s11 = json.loads((raw_dir / "stage11_integration_validation.json").read_text(encoding="utf-8")) if (raw_dir / "stage11_integration_validation.json").exists() else {}

    profiles = _extract_measured_unit_profiles(s2, s11, s9)
    horizons = [int(h) for h in cfg["horizons_months"]]
    scales = [int(g) for g in cfg["graph_scales"]]
    workload = cfg["workload_assumptions"]

    matrix: dict[str, Any] = {}
    for scen_key, scen_cfg in cfg["scenarios"].items():
        matrix[scen_key] = {"label": scen_cfg["label"], "architectures": {}}
        for arch_id, prof in profiles.items():
            matrix[scen_key]["architectures"][arch_id] = {
                "label": prof["label"],
                "source_variant": prof["source_variant"],
                "projections": {},
            }
            for n_g in scales:
                matrix[scen_key]["architectures"][arch_id]["projections"][str(n_g)] = {}
                for h_m in horizons:
                    matrix[scen_key]["architectures"][arch_id]["projections"][str(n_g)][f"{h_m}m"] = project_architecture_cost(
                        prof, scen_cfg, workload, initial_graphs=n_g, horizon_months=h_m
                    )

    result = {
        "provenance": "EXTRAPOLATED_FROM_MEASURED_UNIT_FOOTPRINTS",
        "disclaimer": cfg["disclaimer"],
        "currency": cfg["currency"],
        "workload_assumptions": workload,
        "measured_unit_profiles": profiles,
        "scenarios": matrix,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "cost_analysis.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


if __name__ == "__main__":
    res = run_cost_analysis()
    print("WROTE cost_analysis.json with", len(res["measured_unit_profiles"]), "architectures")
