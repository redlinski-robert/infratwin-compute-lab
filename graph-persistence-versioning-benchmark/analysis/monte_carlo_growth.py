"""Analysis Type A (Section 14): Monte Carlo Data Growth & Resource Consumption Forecasting.

Models joint epistemic/aleatoric uncertainty over:
- number of users / organizations
- number of graphs & annual growth rate
- graph node size
- snapshotting frequency
- percentage of changed elements per revision
- historical read ratio & active graph ratio
- unit infrastructure cost multipliers

Produces deterministic 10,000-draw percentile distributions (p05..p99) for 1y, 3y, and 5y
disk footprint, RAM footprint, WAL volume, and 3-year TCO across P01, P07, P09, and P10.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import yaml

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

RAW_DIR = BENCH02_ROOT / "results" / "raw"
PROC_DIR = BENCH02_ROOT / "results" / "processed"
COST_CFG = BENCH02_ROOT / "configs" / "cost-model.yaml"


def _pct_summary(arr: np.ndarray) -> dict[str, float]:
    return {
        "mean": round(float(np.mean(arr)), 3),
        "std": round(float(np.std(arr, ddof=1)), 3),
        "p05": round(float(np.percentile(arr, 5.0)), 3),
        "p25": round(float(np.percentile(arr, 25.0)), 3),
        "p50": round(float(np.percentile(arr, 50.0)), 3),
        "p75": round(float(np.percentile(arr, 75.0)), 3),
        "p90": round(float(np.percentile(arr, 90.0)), 3),
        "p95": round(float(np.percentile(arr, 95.0)), 3),
        "p99": round(float(np.percentile(arr, 99.0)), 3),
    }


def run_monte_carlo_growth_forecast(
    *,
    n_draws: int = 10_000,
    seed: int = 20261207,
    raw_dir: Path = RAW_DIR,
    out_dir: Path = PROC_DIR,
) -> dict[str, Any]:
    s2 = json.loads((raw_dir / "stage2_snapshot_strategy.json").read_text(encoding="utf-8"))
    cost_cfg = yaml.safe_load(COST_CFG.read_text(encoding="utf-8"))
    std_scen = cost_cfg["scenarios"]["standard_managed_cloud"]
    measured_nodes = max(1, int(s2.get("n_nodes", 500)))

    # Calibrate measured bytes_per_rev curves across change_pct for P01, P02, P03, P07, P09, P10
    by_pct = s2.get("by_change_pct", {})
    pct_points = sorted(float(k.rstrip("%")) for k in by_pct.keys())

    def _bpr_at_5pct(vid: str) -> float:
        ref = by_pct.get("5.0%") or by_pct.get(f"{pct_points[len(pct_points)//2]:.1f}%", {})
        e = ref.get(vid, {})
        if e.get("status") == "MEASURED" and e.get("bytes_per_rev"):
            if vid == "P10":
                pt = e.get("footprint", {}).get("per_table", {})
                revs = max(1, int(e.get("revisions_measured", 1)))
                hist_b = int(pt.get("p10_snapshots", {}).get("total_bytes", 0)) + int(pt.get("p10_outbox", {}).get("total_bytes", 0))
                if hist_b > 0:
                    return (float(hist_b) / revs) / measured_nodes
            return float(e["bytes_per_rev"]) / measured_nodes  # bytes per node per revision
        # Fallback to P07 if P09/P10 absent
        fb = ref.get("P07", {})
        return float(fb.get("bytes_per_rev", 5000.0)) / measured_nodes

    def _delta_elasticity(vid: str) -> float:
        """Empirical slope sensitivity of bytes/rev to change_pct (0 = full snapshot insensitive, >0 = delta sensitive)."""
        if vid in ("P01", "P02", "P10"):
            return 0.02
        return 0.65

    rng = np.random.default_rng(seed)

    # Sample uncertain enterprise multi-tenant adoption & workload parameters (lognormal / triangular)
    n_users = rng.triangular(50.0, 400.0, 2500.0, size=n_draws)
    graphs_per_user = rng.triangular(5.0, 25.0, 120.0, size=n_draws)
    initial_graphs = n_users * graphs_per_user  # ~250 .. 300,000 graphs
    avg_nodes = rng.lognormal(mean=np.log(800.0), sigma=0.55, size=n_draws)
    avg_nodes = np.clip(avg_nodes, 100.0, 15_000.0)
    revs_per_month = rng.triangular(4.0, 20.0, 90.0, size=n_draws)
    change_pct = rng.triangular(0.5, 5.0, 25.0, size=n_draws)
    annual_growth = rng.triangular(0.10, 0.35, 0.85, size=n_draws)
    active_ratio = rng.triangular(0.02, 0.06, 0.20, size=n_draws)
    hist_read_ratio = rng.triangular(0.05, 0.15, 0.45, size=n_draws)
    cost_mult = rng.triangular(0.65, 1.0, 1.60, size=n_draws)

    # Evaluate 1y (12m), 3y (36m), 5y (60m) for P01, P02, P03, P07, P09, P10
    variants_eval = [
        ("P01", "PG Full JSONB", False, False),
        ("P02", "PG Binary Compressed", False, False),
        ("P03", "PG Relational Temporal", False, False),
        ("P07", "PG Checkpoint + Delta", False, False),
        ("P09", "PG + Cold Object Storage", False, True),
        ("P10", "PG + Neo4j Reference", True, False),
    ]

    horizons = {"1y": 12, "3y": 36, "5y": 60}
    forecasts: dict[str, Any] = {}
    samples_3y_disk: dict[str, list[float]] = {}
    samples_3y_cost: dict[str, list[float]] = {}

    for vid, label, uses_neo4j, uses_cold in variants_eval:
        bpr_per_node = _bpr_at_5pct(vid)
        elast = _delta_elasticity(vid)
        # Scale bytes/rev smoothly with sampled change_pct relative to 5.0% baseline
        eff_bpr_node = bpr_per_node * ((1.0 - elast) + elast * (change_pct / 5.0))
        forecasts[vid] = {"label": label, "horizons": {}}

        for h_label, months in horizons.items():
            # Integrate cumulative revisions over `months` with compound graph growth
            growth_factor_end = (1.0 + annual_growth) ** (months / 12.0)
            avg_graphs = initial_graphs * 0.5 * (1.0 + growth_factor_end)
            end_graphs = initial_graphs * growth_factor_end
            total_revs = avg_graphs * (revs_per_month * months + 1.0)

            # Non-linear index overhead above 10M rows
            nonlin = np.where(total_revs > 10_000_000, 1.18, 1.0) * np.where(total_revs > 100_000_000, 1.22, 1.0)
            raw_disk_gb = (total_revs * avg_nodes * eff_bpr_node * nonlin) / (1024**3)
            pg_curr_gb = ((end_graphs * avg_nodes * 1900.0) / (1024**3)) if uses_neo4j else np.zeros(n_draws)
            neo_disk_gb = ((end_graphs * avg_nodes * 1850.0) / (1024**3)) if uses_neo4j else np.zeros(n_draws)

            if uses_cold:
                hot_frac = np.minimum(1.0, 6.0 / months)
                pg_disk_gb = raw_disk_gb * np.maximum(0.10, hot_frac) + pg_curr_gb
                cold_disk_gb = np.maximum(0.0, raw_disk_gb - (raw_disk_gb * np.maximum(0.10, hot_frac)))
            else:
                pg_disk_gb = raw_disk_gb + pg_curr_gb
                cold_disk_gb = np.zeros(n_draws)

            # Peak RAM (GB): PG working set + active graph cache + optional Neo4j JVM
            active_g = np.maximum(1.0, end_graphs * active_ratio)
            pg_ram_gb = np.maximum(2.0, 2.0 + 0.08 * (pg_disk_gb * active_ratio * 5.0) + 0.00012 * end_graphs)
            cache_ram_gb = (active_g * avg_nodes * 2600.0) / (1024**3)
            neo_ram_gb = np.maximum(2.0, 1.5 + neo_disk_gb * 0.45) if uses_neo4j else np.zeros(n_draws)
            total_ram_gb = (pg_ram_gb + neo_ram_gb) * float(std_scen["replication_factor"]) + cache_ram_gb

            # Cumulative horizon USD cost (standard managed cloud * cost_mult)
            repl = float(std_scen["replication_factor"])
            ssd_cost = (pg_disk_gb + neo_disk_gb) * repl * float(std_scen["ssd_gb_month"]) * months * 0.55
            cold_cost = cold_disk_gb * float(std_scen["object_storage_gb_month"]) * months * 0.55
            bkp_cost = (pg_disk_gb + neo_disk_gb) * float(std_scen["backup_retention_copies"]) * float(std_scen["backup_gb_month"]) * months * 0.55
            ram_cost = total_ram_gb * float(std_scen["ram_gb_month"]) * months * 0.70
            n_svcs = 2 if (uses_neo4j or uses_cold) else 1
            cpu_base = (4.0 if uses_neo4j else 2.0) * repl + active_g * 0.004 * (1.0 + hist_read_ratio)
            cpu_cost = cpu_base * float(std_scen["vcpu_month"]) * months * 0.70
            ops_cost = n_svcs * float(std_scen["ops_service_overhead_month"]) * months
            total_cost = (ssd_cost + cold_cost + bkp_cost + ram_cost + cpu_cost + ops_cost) * cost_mult

            # Probability of exceeding key operational thresholds
            p_exceed_1tb_pg = float(np.mean(pg_disk_gb > 1024.0))
            p_exceed_64gb_ram = float(np.mean(total_ram_gb > 64.0))

            forecasts[vid]["horizons"][h_label] = {
                "status": "EXTRAPOLATED",
                "pg_disk_gb": _pct_summary(pg_disk_gb),
                "cold_disk_gb": _pct_summary(cold_disk_gb),
                "total_disk_gb": _pct_summary(pg_disk_gb + cold_disk_gb + neo_disk_gb),
                "peak_ram_gb": _pct_summary(total_ram_gb),
                "cumulative_cost_usd": _pct_summary(total_cost),
                "prob_pg_disk_gt_1tb": round(p_exceed_1tb_pg, 4),
                "prob_ram_gt_64gb": round(p_exceed_64gb_ram, 4),
            }
            if h_label == "3y":
                # Keep deterministic 500-point subsample for histogram/KDE plotting without huge JSON
                samples_3y_disk[vid] = [round(float(x), 3) for x in (pg_disk_gb + cold_disk_gb + neo_disk_gb)[:500]]
                samples_3y_cost[vid] = [round(float(x), 2) for x in total_cost[:500]]

    result = {
        "provenance": "EXTRAPOLATED_MONTE_CARLO_GROWTH",
        "n_draws": n_draws,
        "seed": seed,
        "input_distributions": {
            "n_users": "Triangular(50, 400, 2500)",
            "graphs_per_user": "Triangular(5, 25, 120)",
            "avg_nodes_per_graph": "LogNormal(mu=ln(800), sigma=0.55) clipped [100, 15000]",
            "revisions_per_graph_per_month": "Triangular(4, 20, 90)",
            "change_pct": "Triangular(0.5%, 5%, 25%)",
            "annual_graph_growth": "Triangular(10%, 35%, 85%)",
            "active_graph_ratio": "Triangular(2%, 6%, 20%)",
            "cost_multiplier": "Triangular(0.65, 1.00, 1.60)",
        },
        "forecasts": forecasts,
        "plot_samples_3y": {"disk_gb": samples_3y_disk, "cost_usd": samples_3y_cost},
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "monte_carlo_growth.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


if __name__ == "__main__":
    res = run_monte_carlo_growth_forecast()
    print("WROTE monte_carlo_growth.json for", list(res["forecasts"].keys()))
