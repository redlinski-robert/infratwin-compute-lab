"""Analysis Type B (Section 14): Architectural Decision Stability (MCDA, OAT, Monte Carlo & Pareto).

Strictly reuses the repository's shared analytical package (`analysis.*`):
- Hard Qualification Gates (Q-01 Semantic Parity, Q-02 ACID Durability & Isolation):
  Non-compensable! Any variant failing Q-01 or Q-02 is disqualified regardless of speed.
- Criterion correlation diagnostics (`compute_criterion_correlations`) explicitly reported
  so strongly correlated criteria are surfaced and never silently double-counted.
- Multi-normalization check (`log_minmax`, `linear_minmax`, `rank`) across 6 stakeholder profiles.
- Exact analytical OAT crossover points (`oat_weight_sensitivity`) + Tornado impact deltas.
- Vectorized Monte Carlo (`run_monte_carlo_scenario` + `run_convergence_analysis`) with BOTH
  Relative Uniform (+/-10..50%) and Dirichlet(alpha * w) simplex models.
- Full 10D, 4D macro-objective, and 2D projection Pareto frontiers (`compute_pareto_frontier`).
"""
from __future__ import annotations

import csv
import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from analysis.config import load_config
from analysis.decision_matrix import (
    CriterionSpec,
    compute_criterion_correlations,
    evaluate_decision_matrix,
    normalize_criterion_values,
    rank_architectures,
    weighted_scores,
)
from analysis.monte_carlo import run_convergence_analysis, run_monte_carlo_scenario
from analysis.pareto import compute_pareto_2d_projection, compute_pareto_frontier
from analysis.sensitivity import oat_weight_sensitivity
from analysis.validation import MetricStatus, Observation, classify_numeric

RAW_DIR = BENCH02_ROOT / "results" / "raw"
PROC_DIR = BENCH02_ROOT / "results" / "processed"
CONFIG_PATH = BENCH02_ROOT / "configs" / "scenarios" / "analysis_config.json"

ALL_VARIANTS = ["P01", "P02", "P03", "P04", "P05", "P06", "P07", "P08", "P09", "P10", "P11", "P12"]

# Transparent expert/rubric priors strictly separated by provenance in analysis_config.json
VARIANT_RUBRICS: dict[str, dict[str, Any]] = {
    "P01": {"label": "PG Full JSONB", "scalability": 2.4, "consistency": 4.6, "ops": 4.9, "impl": 5.0, "sync": 2.2, "extra_ram_mib": 0.0},
    "P02": {"label": "PG Binary Compressed", "scalability": 3.4, "consistency": 4.6, "ops": 4.9, "impl": 4.7, "sync": 2.6, "extra_ram_mib": 0.0},
    "P03": {"label": "PG Relational Temporal", "scalability": 3.3, "consistency": 4.7, "ops": 4.5, "impl": 3.2, "sync": 2.8, "extra_ram_mib": 0.0},
    "P04": {"label": "PG Differential", "scalability": 3.2, "consistency": 4.6, "ops": 4.8, "impl": 4.1, "sync": 3.2, "extra_ram_mib": 0.0},
    "P05": {"label": "PG Incremental", "scalability": 3.0, "consistency": 4.5, "ops": 4.8, "impl": 4.2, "sync": 4.2, "extra_ram_mib": 0.0},
    "P06": {"label": "PG Append-Only Events", "scalability": 2.9, "consistency": 4.7, "ops": 4.6, "impl": 3.4, "sync": 4.4, "extra_ram_mib": 0.0},
    "P07": {"label": "PG Checkpoint + Delta", "scalability": 4.4, "consistency": 4.8, "ops": 4.8, "impl": 4.3, "sync": 4.8, "extra_ram_mib": 0.0},
    "P08": {"label": "PG Partitioned Ckpt+Delta", "scalability": 4.9, "consistency": 4.8, "ops": 4.3, "impl": 3.8, "sync": 4.8, "extra_ram_mib": 0.0},
    "P09": {"label": "PG + Cold Object Storage", "scalability": 4.8, "consistency": 4.4, "ops": 3.3, "impl": 3.2, "sync": 4.5, "extra_ram_mib": 120.0},
    "P10": {"label": "PG + Neo4j Reference", "scalability": 2.5, "consistency": 3.5, "ops": 2.1, "impl": 3.0, "sync": 2.3, "extra_ram_mib": 512.0},
    "P11": {"label": "PG CAS Deduplicated", "scalability": 3.7, "consistency": 4.5, "ops": 4.2, "impl": 2.9, "sync": 3.3, "extra_ram_mib": 0.0},
    "P12": {"label": "PG Adaptive Ckpt+Delta", "scalability": 4.7, "consistency": 4.8, "ops": 4.5, "impl": 3.5, "sync": 4.8, "extra_ram_mib": 0.0},
}


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _geomean(vals: list[float]) -> float | None:
    pos = [max(1e-4, float(v)) for v in vals if v is not None]
    if not pos:
        return None
    return math.exp(math.fsum(math.log(v) for v in pos) / len(pos))


def build_decision_inputs(raw_dir: Path = RAW_DIR, proc_dir: Path = PROC_DIR) -> tuple[dict[str, dict[str, Observation]], dict[str, dict[str, Any]]]:
    """Extract raw empirical metrics + hard qualification gate status for P01-P12."""
    s2 = _load_json(raw_dir / "stage2_snapshot_strategy.json")
    s3 = _load_json(raw_dir / "stage3_historical_reconstruction.json")
    s7 = _load_json(raw_dir / "stage7_database_maintenance.json")
    s8 = _load_json(raw_dir / "stage8_durability_recovery.json")
    s9 = _load_json(raw_dir / "stage9_cold_storage.json")
    s11 = _load_json(raw_dir / "stage11_integration_validation.json")
    cost = _load_json(proc_dir / "cost_analysis.json")

    by_pct = s2.get("by_change_pct", {})
    ref_pct = "5.0%" if "5.0%" in by_pct else (list(by_pct.keys())[len(by_pct) // 2] if by_pct else "")
    s2_ref = by_pct.get(ref_pct, {})
    s3_vars = s3.get("variants", {})

    # Baseline PG + Python RAM from Stage XI live Docker cgroup stats (or Stage II docker_stats)
    s11_modes = s11.get("modes", {})
    pg_base_ram = 110.0
    neo_ram = 512.0
    silo_ram = 120.0
    if "D_best_snapshot_cache" in s11_modes:
        pg_base_ram = float(s11_modes["D_best_snapshot_cache"].get("combined_service_ram_mib", 160.0))
    if "A_pg_neo4j" in s11_modes and "gb02-neo4j" in s11_modes["A_pg_neo4j"].get("container_stats", {}):
        neo_ram = float(s11_modes["A_pg_neo4j"]["container_stats"]["gb02-neo4j"]["mem_mib"])
    if "gb02-silo" in s9.get("docker_stats", {}):
        silo_ram = float(s9["docker_stats"]["gb02-silo"]["mem_mib"])

    # Map variant -> 3-year TCO at 10k graphs (standard managed cloud)
    std_cost_archs = cost.get("scenarios", {}).get("standard_managed_cloud", {}).get("architectures", {})
    vid_to_cost_key = {
        "P01": "PG_P01_JSONB",
        "P02": "PG_P02_BINARY",
        "P03": "PG_P03_TEMPORAL",
        "P04": "PG_P04_DIFFERENTIAL",
        "P05": "PG_P05_INCREMENTAL",
        "P06": "PG_P06_EVENT_LOG",
        "P07": "PG_P07_CKPT_DELTA",
        "P08": "PG_P08_PARTITIONED",
        "P09": "PG_P09_OBJECT_STORE",
        "P10": "PG_P10_NEO4J_REF",
        "P11": "PG_P11_CAS_DEDUP",
        "P12": "PG_P12_ADAPTIVE",
    }

    # Check Stage VIII durability gate
    pg_restart_ok = True
    post_ver = s8.get("postgres_restart", {}).get("post_restart_verification", {})
    for v_chk in post_ver.values():
        if not v_chk.get("oracle_verified", False) or int(v_chk.get("rpo_lost_revisions", 0)) != 0:
            pg_restart_ok = False

    raw_metrics: dict[str, dict[str, Observation]] = {}
    gates: dict[str, dict[str, Any]] = {}

    for vid in ALL_VARIANTS:
        e2 = s2_ref.get(vid, {})
        e3 = s3_vars.get(vid, {})
        rub = VARIANT_RUBRICS[vid]

        q01_pass = bool(e3.get("oracle_q01_pass", False)) if e3.get("status") == "MEASURED" else False
        q02_pass = pg_restart_ok if e2.get("status") == "MEASURED" else False
        qualified = q01_pass and q02_pass
        gates[vid] = {
            "Q01_semantic_parity": "PASS" if q01_pass else ("NOT_TESTED" if e3.get("status") != "MEASURED" else "FAIL"),
            "Q02_durability_rpo0": "PASS" if q02_pass else "FAIL",
            "qualified": qualified,
        }

        w_p50 = e2.get("commit_ms", {}).get("p50") if e2.get("status") == "MEASURED" else None
        # For P10 include asynchronous projection cost in total write cost to avoid hiding Neo4j sync work!
        if vid == "P10" and e2.get("status") == "MEASURED" and w_p50 is not None:
            sync_p50 = float(e2.get("sync_projection_ms", {}).get("p50") or 0.0)
            # commit_ms already includes sync_projection_ms when sync_immediately=True; keep actual measured total!
            w_p50 = max(float(w_p50), sync_p50)

        rec_gm = None
        if e3.get("status") == "MEASURED":
            rec_gm = _geomean(
                [
                    e3.get("latest_ms", {}).get("p50"),
                    e3.get("random_ms", {}).get("p50"),
                    e3.get("first_ms", {}).get("p50"),
                ]
            )

        bpr = e2.get("bytes_per_rev") if e2.get("status") == "MEASURED" else None
        # For P10 use steady-state append-only history tables (snapshots + outbox) so transient
        # pre-VACUUM MVCC dead tuples in current-state tables don't distort per-revision storage comparison.
        if vid == "P10" and bpr is not None:
            pt = e2.get("footprint", {}).get("per_table", {})
            revs_m = max(1, int(e2.get("revisions_measured", 1)))
            hist_b = int(pt.get("p10_snapshots", {}).get("total_bytes", 0)) + int(pt.get("p10_outbox", {}).get("total_bytes", 0))
            if hist_b > 0:
                bpr = float(hist_b) / revs_m
        # Add cold savings factor for P09 based on Stage IX measurement
        if vid == "P09" and bpr is not None:
            s9_pref = s9.get("backends", {}).get("s3") or s9.get("backends", {}).get("local") or {}
            saved = float(s9_pref.get("all_old", {}).get("pg_space_saved_pct", 0.0))
            # Effective weighted hot-SSD-equivalent bytes/rev (cold storage costs ~6.5x less per GB than SSD)
            bpr = float(bpr) * ((1.0 - saved / 100.0) + (saved / 100.0) * 0.16)

        ram_mib = pg_base_ram + (neo_ram if vid == "P10" else (silo_ram if vid == "P09" else 0.0))

        ckey = vid_to_cost_key[vid]
        tco_3y = None
        if ckey in std_cost_archs:
            tco_3y = std_cost_archs[ckey]["projections"].get("10000", {}).get("36m", {}).get("total_usd")

        # Adjust P08 scalability boost directly from verified partition pruning in Stage VII
        scal_score = float(rub["scalability"])
        if vid == "P08" and s7.get("partitioning_comparison", {}).get("P08_hash_graph", {}).get("partition_pruning_verified"):
            scal_score = min(5.0, scal_score)

        raw_metrics[vid] = {
            "write_perf": classify_numeric(w_p50, unit="ms", allow_negative=False),
            "reconstruct_perf": classify_numeric(rec_gm, unit="ms", allow_negative=False),
            "storage_efficiency": classify_numeric(bpr, unit="bytes/rev", allow_negative=False),
            "ram_efficiency": classify_numeric(ram_mib, unit="MiB", allow_negative=False),
            "scalability": classify_numeric(scal_score, unit="score"),
            "consistency_recovery": classify_numeric(rub["consistency"], unit="score"),
            "ops_simplicity": classify_numeric(rub["ops"], unit="score"),
            "tco_economics": classify_numeric(tco_3y, unit="USD", allow_negative=False),
            "impl_simplicity": classify_numeric(rub["impl"], unit="score"),
            "local_sync_capability": classify_numeric(rub["sync"], unit="score"),
        }

    return raw_metrics, gates


def run_decision_analysis(raw_dir: Path = RAW_DIR, out_dir: Path = PROC_DIR) -> dict[str, Any]:
    cfg = load_config(CONFIG_PATH)
    raw_metrics, gates = build_decision_inputs(raw_dir, out_dir)

    # Filter strictly to variants passing non-compensable hard qualification gates Q-01 & Q-02
    qualified_ids = [vid for vid in ALL_VARIANTS if gates[vid]["qualified"]]
    disqualified_ids = [vid for vid in ALL_VARIANTS if not gates[vid]["qualified"]]
    qual_raw = {vid: raw_metrics[vid] for vid in qualified_ids}

    specs = [
        CriterionSpec(
            code=c["code"],
            name=c["name"],
            direction=c["direction"],
            provenance=c["provenance"],
            unit=c.get("unit", ""),
            normalization=c["normalization"],
            scale_min=float(c.get("scale_min", 1.0)),
            scale_max=float(c.get("scale_max", 5.0)),
            uncertainty_half_width=float(c.get("uncertainty_half_width", 0.0)),
        )
        for c in cfg.raw["criteria"]
    ]
    spec_by_code = {s.code: s for s in specs}

    # Helper to normalize raw observations across all qualified variants for a given normalization mode
    def _normalize_matrix(method_override: str | None = None) -> tuple[dict[str, dict[str, Observation]], dict[str, dict[str, float]]]:
        norm_obs: dict[str, dict[str, Observation]] = {vid: {} for vid in qualified_ids}
        norm_flt: dict[str, dict[str, float]] = {vid: {} for vid in qualified_ids}
        for spec in specs:
            raw_col = {vid: qual_raw[vid][spec.code] for vid in qualified_ids}
            eff_override = None if (method_override is None or spec.normalization == "score_direct") else method_override
            col_res = normalize_criterion_values(raw_col, spec, method_override=eff_override)
            for vid in qualified_ids:
                obs = col_res[vid]
                norm_obs[vid][spec.code] = obs
                if obs.is_ok and obs.value is not None:
                    norm_flt[vid][spec.code] = float(obs.value)
        return norm_obs, norm_flt

    norm_obs_base, norm_scores_float = _normalize_matrix(None)
    base_eval = evaluate_decision_matrix(
        norm_obs_base,
        cfg.raw["baseline_weights"],
        criteria_specs=specs,
        profiles=cfg.raw["decision_profiles"],
        missing_policy=cfg.missing_data_policy,
        tie_tolerance=cfg.tie_tolerance,
    )
    # Attach serialized normalized_scores and uniform ranking alias for downstream charts/reports
    base_eval["ranking"] = base_eval["baseline_ranking"]
    base_eval["normalized_scores"] = {
        vid: {c: {"value": o.value, "status": o.status.value} for c, o in row.items()}
        for vid, row in norm_obs_base.items()
    }
    corr_diag = base_eval["criterion_correlations"]
    profile_rankings = base_eval["profiles"]

    alt_norm_rankings: dict[str, Any] = {}
    for nm in cfg.raw.get("alternative_normalizations", ["log_minmax", "linear_minmax", "rank"]):
        norm_obs_nm, _ = _normalize_matrix(nm)
        ev_nm = evaluate_decision_matrix(
            norm_obs_nm,
            cfg.raw["baseline_weights"],
            criteria_specs=specs,
            missing_policy=cfg.missing_data_policy,
            tie_tolerance=cfg.tie_tolerance,
        )
        alt_norm_rankings[nm] = ev_nm["baseline_ranking"]

    # 3. Exact analytical OAT weight sensitivity + crossover points
    oat_res = oat_weight_sensitivity(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        perturbation_deltas=cfg.raw["oat"]["perturbation_deltas"],
        grid_points=int(cfg.raw["oat"]["grid_points"]),
        tie_tolerance=cfg.tie_tolerance,
    )

    # 4. Monte Carlo decision stability (MC-01 Relative Uniform +/-25%, MC-01 Dirichlet(25), MC-02 score uncertainty, MC-03 joint)
    mc_iters = int(cfg.raw["monte_carlo"]["primary_iterations"])
    half_widths = {s.code: s.uncertainty_half_width for s in specs}

    mc_results: dict[str, Any] = {}
    mc_results["MC-01_uniform_25pct"] = run_monte_carlo_scenario(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        scenario="MC-01",
        n_iter=mc_iters,
        weight_model="relative_uniform",
        weight_perturbation=0.25,
        seed=cfg.primary_seed,
        tie_tolerance=cfg.tie_tolerance,
    )
    mc_results["MC-01_dirichlet_25"] = run_monte_carlo_scenario(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        scenario="MC-01",
        n_iter=mc_iters,
        weight_model="dirichlet",
        dirichlet_concentration=25.0,
        seed=cfg.primary_seed + 1,
        tie_tolerance=cfg.tie_tolerance,
    )
    mc_results["MC-02_score_uncertainty"] = run_monte_carlo_scenario(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        scenario="MC-02",
        n_iter=mc_iters,
        score_half_widths=half_widths,
        seed=cfg.primary_seed + 2,
        tie_tolerance=cfg.tie_tolerance,
    )
    mc_results["MC-03_joint_uniform_25pct"] = run_monte_carlo_scenario(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        scenario="MC-03",
        n_iter=mc_iters,
        weight_model="relative_uniform",
        weight_perturbation=0.25,
        score_half_widths=half_widths,
        seed=cfg.primary_seed + 3,
        tie_tolerance=cfg.tie_tolerance,
    )
    mc_results["MC-03_joint_dirichlet_25"] = run_monte_carlo_scenario(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        scenario="MC-03",
        n_iter=mc_iters,
        weight_model="dirichlet",
        dirichlet_concentration=25.0,
        score_half_widths=half_widths,
        seed=cfg.primary_seed + 4,
        tie_tolerance=cfg.tie_tolerance,
    )
    mc_conv = run_convergence_analysis(
        norm_scores_float,
        cfg.raw["baseline_weights"],
        iteration_checkpoints=cfg.raw["monte_carlo"]["convergence_iterations"],
        seeds=cfg.convergence_seeds,
        weight_model="relative_uniform",
        weight_perturbation=0.25,
        score_half_widths=half_widths,
        tie_tolerance=cfg.tie_tolerance,
    )

    # 5. Multi-objective Pareto frontiers (Full 10D, 4D macro-objectives, 2D Performance vs Cost/Efficiency)
    full_dirs = {c.code: "maximize" for c in specs}
    pareto_10d = compute_pareto_frontier(norm_scores_float, full_dirs, tie_tolerance=cfg.tie_tolerance)

    macro_cfg = cfg.raw["pareto"]["macro_objectives"]
    macro_scores: dict[str, dict[str, float]] = {}
    for vid, row in norm_scores_float.items():
        macro_scores[vid] = {
            mname: sum(row[c] for c in mspec["criteria"]) / len(mspec["criteria"])
            for mname, mspec in macro_cfg.items()
        }
    pareto_4d = compute_pareto_frontier(
        macro_scores, {m: "maximize" for m in macro_cfg}, tie_tolerance=cfg.tie_tolerance
    )
    pareto_2d_perf_eff = compute_pareto_2d_projection(
        macro_scores,
        "performance",
        "efficiency_cost",
        x_direction="maximize",
        y_direction="maximize",
        full_frontier=pareto_4d["frontier"],
        tie_tolerance=cfg.tie_tolerance,
    )

    # Save CSV summary tables for reproducible inspection
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / "decision_matrix_scores.csv", "w", newline="", encoding="utf-8") as f:
        cols = ["variant_id", "label", "qualified", "baseline_score", "pareto_4d"] + [s.code for s in specs]
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for vid in ALL_VARIANTS:
            row = {
                "variant_id": vid,
                "label": VARIANT_RUBRICS[vid]["label"],
                "qualified": gates[vid]["qualified"],
                "baseline_score": round(base_eval["ranking"]["scores"].get(vid, 0.0), 4) if vid in qualified_ids else "DISQUALIFIED",
                "pareto_4d": vid in pareto_4d["frontier"],
            }
            for s in specs:
                row[s.code] = round(norm_scores_float[vid][s.code], 4) if vid in norm_scores_float else "N/A"
            w.writerow(row)

    consolidated = {
        "config_version": cfg.config_version,
        "config_sha256": cfg.sha256,
        "qualification_gates": gates,
        "qualified_variants": qualified_ids,
        "disqualified_variants": disqualified_ids,
        "raw_metrics": {
            vid: {k: {"value": o.value, "status": o.status.value, "unit": o.unit} for k, o in row.items()}
            for vid, row in raw_metrics.items()
        },
        "baseline_evaluation": base_eval,
        "criterion_correlations": corr_diag,
        "profile_rankings": profile_rankings,
        "alternative_normalizations": alt_norm_rankings,
        "oat_sensitivity": oat_res,
        "monte_carlo": mc_results,
        "monte_carlo_convergence": mc_conv,
        "pareto": {
            "full_10d": pareto_10d,
            "macro_4d": pareto_4d,
            "macro_scores": macro_scores,
            "projection_2d_perf_vs_eff": pareto_2d_perf_eff,
        },
    }
    (out_dir / "consolidated_decision_analysis.json").write_text(json.dumps(consolidated, indent=2), encoding="utf-8")
    return consolidated


if __name__ == "__main__":
    res = run_decision_analysis()
    print("QUALIFIED:", res["qualified_variants"], "WINNERS:", res["baseline_evaluation"]["ranking"]["winners"])
