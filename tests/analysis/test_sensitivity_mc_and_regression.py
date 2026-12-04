"""Deterministic unit & regression tests for OAT sensitivity, Monte Carlo & Experiment 04 integration."""
from __future__ import annotations

import csv
import itertools
import json
import math
import sys
from pathlib import Path

import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
EXP04_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
if str(EXP04_ROOT) not in sys.path:
    sys.path.insert(0, str(EXP04_ROOT))

from analysis.monte_carlo import (
    run_convergence_analysis,
    run_monte_carlo_scenario,
    sample_weights_dirichlet,
    sample_weights_relative_uniform,
)
from analysis.sensitivity import oat_weight_sensitivity, renormalize_weights_oat
from benchmarks.exp04_adapter import run_analysis, validate_exp04_raw_data


# =====================================================================
# 1. OAT NORMALIZATION & EXACT CROSSOVER ORACLE
# =====================================================================

def test_oat_renormalization_preserves_sum_and_proportions_and_boundaries() -> None:
    base = {"a": 0.2, "b": 0.3, "c": 0.5}
    for t in (0.0, 0.1, 0.2, 0.5, 0.8, 1.0):
        w = renormalize_weights_oat(base, "a", t)
        assert math.fsum(w.values()) == pytest.approx(1.0, abs=1e-12)
        assert all(v >= 0.0 for v in w.values())
        assert w["a"] == pytest.approx(t, abs=1e-12)
        if t < 1.0:
            # Remaining ratio b / c MUST stay strictly 0.3 / 0.5 = 0.6
            assert w["b"] / w["c"] == pytest.approx(0.6, abs=1e-12)

    with pytest.raises(ValueError):
        renormalize_weights_oat(base, "a", -0.05)
    with pytest.raises(ValueError):
        renormalize_weights_oat(base, "a", 1.05)


def test_oat_analytical_crossover_matches_exact_hand_oracle_and_fine_grid() -> None:
    # Exact hand oracle:
    # 2 criteria (c1, c2), base weights = (0.5, 0.5)
    # A = (5.0, 2.0) -> S_A(t) = 2 + 3t
    # B = (2.0, 4.0) -> S_B(t) = 4 - 2t
    # Crossover: 2 + 3t = 4 - 2t => 5t = 2 => t* = 0.40, score = 3.20
    # At base w_c1 = 0.50: A wins (3.5 vs 3.0); stability interval for c1 = [0.40, 1.0]
    scores = {"A": {"c1": 5.0, "c2": 2.0}, "B": {"c1": 2.0, "c2": 4.0}}
    weights = {"c1": 0.5, "c2": 0.5}
    oat = oat_weight_sensitivity(scores, weights)

    c1_info = oat["per_criterion"]["c1"]
    assert len(c1_info["crossovers"]) == 1
    cp = c1_info["crossovers"][0]
    assert cp["crossover_weight"] == pytest.approx(0.40, abs=1e-12)
    assert cp["score_at_crossover"] == pytest.approx(3.20, abs=1e-12)
    assert cp["winner_below"] == ["B"]
    assert cp["winner_above"] == ["A"]
    assert c1_info["stability_interval"][0] == pytest.approx(0.40, abs=1e-12)
    assert c1_info["stability_interval"][1] == pytest.approx(1.0, abs=1e-12)

    # Brute-force grid oracle verification across 1,001 points
    for i in range(1001):
        t = i / 1000.0
        w_t = renormalize_weights_oat(weights, "c1", t)
        sa = w_t["c1"] * 5.0 + w_t["c2"] * 2.0
        sb = w_t["c1"] * 2.0 + w_t["c2"] * 4.0
        if t < 0.399:
            assert sb > sa
        elif t > 0.401:
            assert sa > sb


# =====================================================================
# 2. MONTE CARLO: DOMINANCE, TIES, ORDER INVARIANCE, SEED REPRO, DIRICHLET
# =====================================================================

def test_mc_dominating_identical_tie_split_and_seed_reproducibility() -> None:
    weights = {"c1": 0.5, "c2": 0.5}

    # 1. Strictly dominating architecture wins 100% under any positive weights
    dom_mat = {"DOM": {"c1": 5.0, "c2": 5.0}, "SUB": {"c1": 2.0, "c2": 2.0}}
    r1 = run_monte_carlo_scenario(dom_mat, weights, scenario="MC-01", n_iter=2000, seed=101, weight_perturbation=0.50)
    r2 = run_monte_carlo_scenario(dom_mat, weights, scenario="MC-01", n_iter=2000, seed=101, weight_perturbation=0.50)
    assert r1 == r2  # exact reproducibility
    assert r1["variants"]["DOM"]["sole_win_rate"] == 1.0
    assert r1["variants"]["DOM"]["proportional_win_share"] == 1.0
    assert r1["any_tie_rate"] == 0.0

    # 2. Identical architectures -> 100% ties, 0% sole wins, exact 1/3 proportional share each
    id_mat = {"A": {"c1": 4.0, "c2": 3.0}, "B": {"c1": 4.0, "c2": 3.0}, "C": {"c1": 4.0, "c2": 3.0}}
    ri = run_monte_carlo_scenario(id_mat, weights, scenario="MC-01", n_iter=1500, seed=202)
    assert ri["any_tie_rate"] == 1.0
    for k in ("A", "B", "C"):
        assert ri["variants"][k]["sole_win_rate"] == 0.0
        assert ri["variants"][k]["tie_win_rate"] == 1.0
        assert ri["variants"][k]["proportional_win_share"] == pytest.approx(1.0 / 3.0, abs=1e-12)

    # 3. Order invariance across all permutations of keys
    asym = {"A": {"c1": 4.8, "c2": 2.4}, "B": {"c1": 3.6, "c2": 3.6}, "C": {"c1": 2.5, "c2": 4.7}}
    ref_mc = run_monte_carlo_scenario(asym, weights, scenario="MC-01", n_iter=3000, seed=303, weight_perturbation=0.50)
    for perm in itertools.permutations(["A", "B", "C"]):
        p_mat = {k: asym[k] for k in perm}
        res_p = run_monte_carlo_scenario(p_mat, weights, scenario="MC-01", n_iter=3000, seed=303, weight_perturbation=0.50)
        for k in ("A", "B", "C"):
            assert res_p["variants"][k]["proportional_win_share"] == pytest.approx(
                ref_mc["variants"][k]["proportional_win_share"], abs=1e-12
            )
    # Proportional win shares always sum strictly to 1.0
    assert sum(ref_mc["variants"][k]["proportional_win_share"] for k in asym) == pytest.approx(1.0, abs=1e-12)


def test_dirichlet_moments_and_uniform_non_equivalence() -> None:
    base_w = np.array([0.5, 0.3, 0.2], dtype=np.float64)
    alpha = 40.0
    rng = np.random.default_rng(20261204)
    draws = sample_weights_dirichlet(base_w, 40_000, alpha, rng)

    # Rows sum to 1 and strictly positive
    assert np.allclose(np.sum(draws, axis=1), 1.0, atol=1e-12)
    assert np.all(draws > 0.0)
    # Theoretical mean = w_i; theoretical var = w_i*(1-w_i)/(alpha+1)
    emp_mean = np.mean(draws, axis=0)
    emp_var = np.var(draws, axis=0, ddof=1)
    theo_var = base_w * (1.0 - base_w) / (alpha + 1.0)
    assert np.allclose(emp_mean, base_w, atol=0.005)
    assert np.allclose(emp_var, theo_var, rtol=0.08)

    # Relative uniform perturbation keeps exact zeros at zero and stays bounded
    w_with_zero = np.array([0.6, 0.4, 0.0], dtype=np.float64)
    u_draws = sample_weights_relative_uniform(w_with_zero, 5_000, 0.25, np.random.default_rng(7))
    assert np.all(u_draws[:, 2] == 0.0)
    assert np.allclose(np.sum(u_draws, axis=1), 1.0, atol=1e-12)


def test_mc_convergence_and_mc04_measurement_propagation() -> None:
    scores = {
        "A": {"c1": 4.2, "c2": 3.8},
        "B": {"c1": 3.9, "c2": 4.1},
    }
    weights = {"c1": 0.5, "c2": 0.5}

    # MC-04 custom empirical sampler
    def sampler(n_iter: int, rng: np.random.Generator, vids, crits):
        out = np.empty((n_iter, len(vids), len(crits)), dtype=np.float64)
        for vi, v in enumerate(vids):
            for ci, c in enumerate(crits):
                out[:, vi, ci] = scores[v][c] + rng.normal(0.0, 0.25, size=n_iter)
        return np.clip(out, 1.0, 5.0)

    conv = run_convergence_analysis(
        scores,
        weights,
        scenario="MC-04",
        iteration_checkpoints=(500, 2000, 5000),
        seeds=(11, 22, 33),
        measurement_score_sampler=sampler,
        target_max_mcse=0.015,
        target_max_delta=0.02,
    )
    assert len(conv["checkpoints"]) == 3
    assert conv["recommended_iterations"] in (500, 2000, 5000)
    assert len(conv["multi_seed_verification"]["runs"]) == 3
    # MCSE decreases monotonically as N increases
    mcses = [c["max_mcse"] for c in conv["checkpoints"]]
    assert mcses[2] < mcses[0]


# =====================================================================
# 3. EXP-04 REGRESSION & CHART-DATA CONSISTENCY
# =====================================================================

def test_exp04_raw_validation_and_pipeline_consistency(tmp_path: Path) -> None:
    raw_dir = EXP04_ROOT / "results" / "raw"
    if not raw_dir.exists():
        pytest.skip("Experiment 04 raw dataset not present")

    val = validate_exp04_raw_data(raw_dir)
    assert val["core_metrics_valid"] is True
    # Strict local M check MUST expose that L03/L04 local 256m heap FAILED (not coerced to 0!)
    assert val["strict_local_m_report"]["valid"] is False
    failed_statuses = {iss["status"] for iss in val["strict_local_m_report"]["issues"]}
    assert "FAILED" in failed_statuses

    # Run full analysis into tmp_path and verify JSON <-> CSV exact numerical consistency
    proc_dir = tmp_path / "processed"
    charts_dir = tmp_path / "charts"
    run_analysis(
        raw_dir,
        proc_dir,
        charts_dir,
        run_label="TEST-EXP-04",
        generate_charts=True,
        manifest_path=tmp_path / "manifest.json",
    )
    json_data = json.loads((proc_dir / "consolidated_analysis.json").read_text(encoding="utf-8"))
    assert json_data["config_version"] == "GRAPH-BENCH-01-v1.0"

    # Verify CSV numerical values match JSON values strictly
    csv_path = proc_dir / "decision_matrix_scores.csv"
    assert csv_path.exists()
    with csv_path.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 9
    json_scores = json_data["decision_matrix"]["baseline_ranking"]["scores"]
    json_mc03 = json_data["monte_carlo"]["MC-03_uniform_pm25"]["variants"]
    for row in rows:
        aid = row["arch_id"]
        assert float(row["baseline_score"]) == pytest.approx(json_scores[aid], abs=1e-4)
        assert float(row["mc03_pm25_prop_win_pct"]) == pytest.approx(100.0 * json_mc03[aid]["proportional_win_share"], abs=1e-2)
        assert row["pareto_11d"] == str(aid in json_data["pareto"]["full_11_criteria"]["frontier"])

    # Verify crossover #4 reflects single-client S01 vs shared persistent query break-even
    cp_s01 = next(c for c in json_data["crossovers"] if c["pair"].startswith("On-demand (S01)"))
    assert cp_s01["crossover_detected"] is True

    # If matplotlib is available in this runtime, verify chart manifest and numerical consistency
    try:
        import matplotlib  # noqa: F401
    except ImportError:
        return
    cmanifest = charts_dir / "charts_manifest.json"
    assert cmanifest.exists()
    cm = json.loads(cmanifest.read_text(encoding="utf-8"))
    assert cm["chart_count"] == 15
    for entry in cm["charts"]:
        fmts = {fl["format"] for fl in entry["files"]}
        assert "png" in fmts and "svg" in fmts
        for fl in entry["files"]:
            assert fl["bytes"] > 1000


def test_chart_rendered_values_match_input_json_when_matplotlib_installed(tmp_path: Path) -> None:
    matplotlib = pytest.importorskip("matplotlib")
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from analysis.visualization.charts import plot_rank_distribution, plot_score_distributions

    mc_mock = {
        "variants": {
            "ARCH-A": {
                "mean_rank": 1.2,
                "rank_probabilities": {"1": 0.8, "2": 0.2},
                "score_distribution": {"mean": 4.2, "std": 0.1, "min": 3.9, "p05": 4.0, "p50": 4.2, "p95": 4.4, "max": 4.5},
            },
            "ARCH-B": {
                "mean_rank": 1.8,
                "rank_probabilities": {"1": 0.2, "2": 0.8},
                "score_distribution": {"mean": 3.8, "std": 0.1, "min": 3.5, "p05": 3.6, "p50": 3.8, "p95": 4.0, "max": 4.1},
            },
        }
    }
    files1 = plot_rank_distribution(mc_mock, tmp_path, "test_ranks", formats=("png", "svg"))
    files2 = plot_score_distributions(mc_mock, tmp_path, "test_scores", baseline_scores={"ARCH-A": 4.25, "ARCH-B": 3.75}, formats=("png", "svg"))
    assert len(files1) == 2 and len(files2) == 2
    svg_txt = (tmp_path / "test_ranks.svg").read_text(encoding="utf-8")
    # Rendered SVG text labels must contain exact percentage values derived from mc_mock (80.0%, 20.0%)
    assert "80.0%" in svg_txt and "20.0%" in svg_txt
    plt.close("all")
