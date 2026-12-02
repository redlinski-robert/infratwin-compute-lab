"""Objective Pre-Registered Decision Matrix & +/-20% Weight Sensitivity Analysis (INFRA-381).

Uses the EXACT 12 frozen criterion weights from docs/PRE_REGISTERED_CRITERIA.md (frozen BEFORE
benchmarks ran). Perturbs each weight individually by +/-20% (renormalized to 100%) AND runs
10,000 deterministic Monte Carlo simultaneous +/-20% weight perturbations to test winner stability.
"""
from __future__ import annotations

import json
import random
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
RESULTS_DIR = ROOT / "results"

# EXACT frozen weights from docs/PRE_REGISTERED_CRITERIA.md (sum = 100.0)
FROZEN_WEIGHTS: dict[str, float] = {
    "compute_performance_heavy_and_e2e": 16.0,
    "memory_footprint_and_headroom": 12.0,
    "local_first_compat_and_packaging": 12.0,
    "total_maintenance_cost_1_vs_2_ecosystems": 12.0,
    "dev_velocity_and_feature_ease": 10.0,
    "integration_and_serialization_overhead": 8.0,
    "migration_cost_and_timeline_risk": 7.0,
    "determinism_type_safety_and_correctness": 7.0,
    "security_and_process_boundary": 5.0,
    "regression_and_operational_risk": 4.0,
    "library_ecosystem_fit": 4.0,
    "deployment_complexity_and_oss_dx": 3.0,
}
assert abs(sum(FROZEN_WEIGHTS.values()) - 100.0) < 1e-9

# Evidence-grounded scores (1 = very poor .. 5 = excellent) anchored to results/benchmark_results.json
SCORES: dict[str, dict[str, float]] = {
    "Variant A (Initial PoC Python)": {
        "compute_performance_heavy_and_e2e": 1.5,
        "memory_footprint_and_headroom": 2.0,
        "local_first_compat_and_packaging": 4.5,
        "total_maintenance_cost_1_vs_2_ecosystems": 4.0,
        "dev_velocity_and_feature_ease": 3.5,
        "integration_and_serialization_overhead": 5.0,
        "migration_cost_and_timeline_risk": 5.0,
        "determinism_type_safety_and_correctness": 3.0,
        "security_and_process_boundary": 4.0,
        "regression_and_operational_risk": 3.5,
        "library_ecosystem_fit": 5.0,
        "deployment_complexity_and_oss_dx": 4.5,
    },
    "Variant B (Refined Python)": {
        "compute_performance_heavy_and_e2e": 4.0,
        "memory_footprint_and_headroom": 4.2,
        "local_first_compat_and_packaging": 4.5,
        "total_maintenance_cost_1_vs_2_ecosystems": 4.5,
        "dev_velocity_and_feature_ease": 4.5,
        "integration_and_serialization_overhead": 5.0,
        "migration_cost_and_timeline_risk": 4.2,
        "determinism_type_safety_and_correctness": 4.0,
        "security_and_process_boundary": 4.2,
        "regression_and_operational_risk": 4.0,
        "library_ecosystem_fit": 5.0,
        "deployment_complexity_and_oss_dx": 4.5,
    },
    "Variant C (Hybrid Python + C#/.NET)": {
        "compute_performance_heavy_and_e2e": 4.2,
        "memory_footprint_and_headroom": 3.0,
        "local_first_compat_and_packaging": 2.5,
        "total_maintenance_cost_1_vs_2_ecosystems": 2.0,
        "dev_velocity_and_feature_ease": 2.8,
        "integration_and_serialization_overhead": 2.0,
        "migration_cost_and_timeline_risk": 2.2,
        "determinism_type_safety_and_correctness": 4.3,
        "security_and_process_boundary": 3.8,
        "regression_and_operational_risk": 2.5,
        "library_ecosystem_fit": 4.5,
        "deployment_complexity_and_oss_dx": 2.2,
    },
    "Variant D (Full .NET - Reference Only)": {
        "compute_performance_heavy_and_e2e": 4.8,
        "memory_footprint_and_headroom": 4.0,
        "local_first_compat_and_packaging": 3.0,
        "total_maintenance_cost_1_vs_2_ecosystems": 3.0,
        "dev_velocity_and_feature_ease": 2.5,
        "integration_and_serialization_overhead": 4.5,
        "migration_cost_and_timeline_risk": 1.0,
        "determinism_type_safety_and_correctness": 4.8,
        "security_and_process_boundary": 4.2,
        "regression_and_operational_risk": 1.5,
        "library_ecosystem_fit": 2.5,
        "deployment_complexity_and_oss_dx": 3.0,
    },
}


def compute_weighted(weights: dict[str, float], score_table: dict[str, dict[str, float]]) -> dict[str, float]:
    total_w = sum(weights.values())
    out: dict[str, float] = {}
    for variant, crit_scores in score_table.items():
        val = sum((weights[k] / total_w) * crit_scores[k] for k in weights)
        out[variant] = round(val, 4)
    return out


def run_analysis() -> dict[str, Any]:
    baseline = compute_weighted(FROZEN_WEIGHTS, SCORES)
    baseline_ranked = sorted(baseline.items(), key=lambda x: -x[1])
    baseline_winner = baseline_ranked[0][0]

    # 1. One-at-a-time +/-20% weight perturbation (renormalized)
    oat_results = []
    winner_flips_oat = 0
    for crit in FROZEN_WEIGHTS:
        for delta in (-0.20, +0.20):
            w = dict(FROZEN_WEIGHTS)
            w[crit] = w[crit] * (1.0 + delta)
            res = compute_weighted(w, SCORES)
            ranked = sorted(res.items(), key=lambda x: -x[1])
            winner = ranked[0][0]
            margin = round(ranked[0][1] - ranked[1][1], 4)
            if winner != baseline_winner:
                winner_flips_oat += 1
            oat_results.append(
                {
                    "criterion": crit,
                    "delta_pct": int(delta * 100),
                    "winner": winner,
                    "margin_over_runner_up": margin,
                    "scores": res,
                }
            )

    # 2. 10,000 deterministic Monte Carlo simultaneous +/-20% weight perturbations
    rng = random.Random(20261202)
    win_counts: dict[str, int] = {v: 0 for v in SCORES}
    min_margin = 999.0
    for _ in range(10_000):
        w = {k: v * rng.uniform(0.80, 1.20) for k, v in FROZEN_WEIGHTS.items()}
        res = compute_weighted(w, SCORES)
        ranked = sorted(res.items(), key=lambda x: -x[1])
        win_counts[ranked[0][0]] += 1
        margin = ranked[0][1] - ranked[1][1]
        if margin < min_margin:
            min_margin = margin

    # 3. Stress scenario: "Future Ultra-Heavy Compute" (what if binary IPC/Arrow eliminates
    #    JSON overhead and workloads shift to 10M+ DES / Monte Carlo / continuous AST sweeps?)
    future_scores = {v: dict(s) for v, s in SCORES.items()}
    future_scores["Variant B (Refined Python)"]["compute_performance_heavy_and_e2e"] = 2.5
    future_scores["Variant C (Hybrid Python + C#/.NET)"]["compute_performance_heavy_and_e2e"] = 5.0
    future_scores["Variant C (Hybrid Python + C#/.NET)"]["integration_and_serialization_overhead"] = 3.5
    future_scores["Variant C (Hybrid Python + C#/.NET)"]["memory_footprint_and_headroom"] = 4.0
    future_baseline = compute_weighted(FROZEN_WEIGHTS, future_scores)

    report = {
        "frozen_weights_pct": FROZEN_WEIGHTS,
        "evidence_scores": SCORES,
        "baseline_weighted_scores": baseline,
        "baseline_ranking": [{"variant": k, "score": v} for k, v in baseline_ranked],
        "baseline_winner": baseline_winner,
        "baseline_margin_b_over_c": round(
            baseline["Variant B (Refined Python)"] - baseline["Variant C (Hybrid Python + C#/.NET)"], 4
        ),
        "baseline_margin_b_over_runner_up": round(baseline_ranked[0][1] - baseline_ranked[1][1], 4),
        "one_at_a_time_pm20_cases": len(oat_results),
        "one_at_a_time_winner_flips": winner_flips_oat,
        "monte_carlo_10k_pm20_win_counts": win_counts,
        "monte_carlo_10k_min_margin": round(min_margin, 4),
        "future_ultra_heavy_stress_scenario_scores": future_baseline,
        "oat_details": oat_results,
    }
    out_path = RESULTS_DIR / "sensitivity_analysis.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "oat_details"}, indent=2))
    return report


if __name__ == "__main__":
    run_analysis()
