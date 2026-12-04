"""Deterministic unit and reference-oracle tests for validation, config, stats, decision matrix & Pareto."""
from __future__ import annotations

import itertools
import json
import math
from pathlib import Path

import numpy as np
import pytest

from analysis.config import load_config, validate_config
from analysis.decision_matrix import (
    CriterionSpec,
    compute_criterion_correlations,
    evaluate_decision_matrix,
    normalize_criterion_values,
    rank_architectures,
    weighted_scores,
)
from analysis.pareto import compute_pareto_2d_projection, compute_pareto_frontier
from analysis.statistical_methods import (
    bootstrap_ci,
    bootstrap_relative_reduction,
    cliffs_delta,
    group_bootstrap_ci,
    lag1_autocorrelation,
    linear_percentile,
    mc_proportion_ci,
    summarize_distribution,
)
from analysis.validation import (
    MetricStatus,
    Observation,
    classify_numeric,
    validate_required_metrics,
    validate_weights,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
EXP04_CFG_PATH = REPO_ROOT / "graph-processing-architecture-benchmark" / "scenarios" / "analysis_config.json"


# =====================================================================
# 1. MISSING DATA, ZERO VALUES, NaN & INFINITY VALIDATION
# =====================================================================

def test_zero_is_distinct_from_missing_failed_na_invalid() -> None:
    o_zero = classify_numeric(0.0, unit="ms")
    o_int_zero = classify_numeric(0, unit="count")
    o_none = classify_numeric(None, unit="ms")
    o_failed = classify_numeric(None, status_hint="RESOURCE_LIMIT_EXCEEDED_OR_ERROR")
    o_na = classify_numeric("SKIPPED_MEMORY_GUARD")
    o_nan = classify_numeric(float("nan"))
    o_inf = classify_numeric(float("inf"))
    o_ninf = classify_numeric(float("-inf"))
    o_bool = classify_numeric(True)

    assert o_zero.status == MetricStatus.OK and o_zero.value == 0.0
    assert o_int_zero.status == MetricStatus.OK and o_int_zero.value == 0.0
    assert o_none.status == MetricStatus.MISSING and o_none.value is None
    assert o_failed.status == MetricStatus.FAILED and o_failed.value is None
    assert o_na.status == MetricStatus.NOT_APPLICABLE and o_na.value is None
    assert o_nan.status == MetricStatus.INVALID
    assert o_inf.status == MetricStatus.INVALID
    assert o_ninf.status == MetricStatus.INVALID
    assert o_bool.status == MetricStatus.INVALID


def test_missing_data_never_increases_architecture_score() -> None:
    weights = {"c1": 0.5, "c2": 0.5}
    complete = {"A": {"c1": 5.0, "c2": 1.0}, "B": {"c1": 3.0, "c2": 3.0}}
    with_missing = {"A": {"c1": 5.0, "c2": None}, "B": {"c1": 3.0, "c2": 3.0}}

    # strict_error rejects missing
    with pytest.raises(ValueError):
        weighted_scores(with_missing, weights, missing_policy="strict_error")

    # worst_bound substitutes scale_min=1.0 -> A cannot exceed its score with any valid c2 >= 1.0
    sc_complete, _ = weighted_scores(complete, weights, missing_policy="strict_error")
    sc_worst, flagged = weighted_scores(with_missing, weights, missing_policy="worst_bound", scale_min=1.0)
    assert sc_worst["A"] <= sc_complete["A"]
    assert sc_worst["A"] == pytest.approx(3.0)
    assert "A" in flagged

    # Even if A had c2=2.0 (above min), removing c2 must strictly lower A's score, never raise it
    complete_higher = {"A": {"c1": 5.0, "c2": 2.0}, "B": {"c1": 3.0, "c2": 3.0}}
    sc_higher, _ = weighted_scores(complete_higher, weights)
    assert sc_worst["A"] < sc_higher["A"]

    # exclude_variant excludes A completely
    sc_excl, flagged_excl = weighted_scores(with_missing, weights, missing_policy="exclude_variant")
    assert "A" not in sc_excl and "B" in sc_excl
    assert "A" in flagged_excl


@pytest.mark.parametrize(
    "bad_weights",
    [
        {},
        {"a": 0.0, "b": 0.0},
        {"a": -0.1, "b": 1.1},
        {"a": float("nan"), "b": 1.0},
        {"a": float("inf"), "b": 1.0},
    ],
)
def test_invalid_and_all_zero_weights_rejected(bad_weights: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        validate_weights(bad_weights)


def test_invalid_optimization_direction_rejected() -> None:
    with pytest.raises(ValueError):
        CriterionSpec(code="x", name="X", direction="up", provenance="measured")  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        compute_pareto_frontier({"A": {"x": 1.0}}, {"x": "down"})  # type: ignore[dict-item]


def test_required_metrics_validator() -> None:
    recs = {
        "V1": {"lat": 12.5, "err": 0.0},
        "V2": {"lat": Observation(None, MetricStatus.FAILED, note="OOM"), "err": None},
    }
    rep = validate_required_metrics(recs, ["lat", "err"])
    assert not rep.valid
    assert rep.ok_count == 2
    assert len(rep.issues) == 2


# =====================================================================
# 2. HAND-CALCULATED DECISION MATRIX, TIES, SINGLE VARIANT & ORDER INVARIANCE
# =====================================================================

def test_small_matrix_reference_oracle_and_order_invariance() -> None:
    # Exact hand-calculated oracle:
    # weights = {c1: 0.6, c2: 0.4}
    # A: 0.6*4 + 0.4*2 = 3.2
    # B: 0.6*3 + 0.4*5 = 3.8
    # C: 0.6*4 + 0.4*3.5 = 3.8 (exact tie with B!)
    base_matrix = {
        "A": {"c1": 4.0, "c2": 2.0},
        "B": {"c1": 3.0, "c2": 5.0},
        "C": {"c1": 4.0, "c2": 3.5},
    }
    weights = {"c1": 60.0, "c2": 40.0}

    ref_scores, _ = weighted_scores(base_matrix, weights)
    assert ref_scores["A"] == pytest.approx(3.2, abs=1e-12)
    assert ref_scores["B"] == pytest.approx(3.8, abs=1e-12)
    assert ref_scores["C"] == pytest.approx(3.8, abs=1e-12)

    ref_rank = rank_architectures(ref_scores, tie_tolerance=1e-9)
    assert ref_rank.is_tie_for_first is True
    assert ref_rank.winners == ["B", "C"]
    assert ref_rank.tiers[0]["rank"] == 1
    assert ref_rank.tiers[1]["rank"] == 3  # competition ranking after 2-way tie
    assert ref_rank.margin_to_second == pytest.approx(0.6, abs=1e-12)

    # All 6 permutations of input dict keys MUST produce bit-identical ranking and winners
    for perm in itertools.permutations(["A", "B", "C"]):
        permuted = {k: base_matrix[k] for k in perm}
        sc_p, _ = weighted_scores(permuted, weights)
        rk_p = rank_architectures(sc_p, tie_tolerance=1e-9)
        assert rk_p.winners == ref_rank.winners
        assert rk_p.tiers == ref_rank.tiers
        assert rk_p.margin_to_second == pytest.approx(ref_rank.margin_to_second, abs=1e-12)


def test_identical_architectures_and_single_architecture() -> None:
    ident = {"X": {"c1": 3.5, "c2": 4.0}, "Y": {"c1": 3.5, "c2": 4.0}, "Z": {"c1": 3.5, "c2": 4.0}}
    sc, _ = weighted_scores(ident, {"c1": 0.3, "c2": 0.7})
    rk = rank_architectures(sc, tie_tolerance=1e-9)
    assert rk.is_tie_for_first is True
    assert rk.winners == ["X", "Y", "Z"]
    assert rk.margin_to_second == 0.0

    single = {"ONLY": {"c1": 4.2, "c2": 2.8}}
    sc1, _ = weighted_scores(single, {"c1": 0.5, "c2": 0.5})
    rk1 = rank_architectures(sc1)
    assert rk1.winners == ["ONLY"]
    assert rk1.is_tie_for_first is False
    assert rk1.margin_to_second is None


def test_no_premature_rounding_preserves_small_differences() -> None:
    # Difference of 0.00004 would vanish under 4-decimal rounding but must stay exact in float64
    mat = {"A": {"c1": 4.00004}, "B": {"c1": 4.00000}}
    sc, _ = weighted_scores(mat, {"c1": 1.0})
    rk_tight = rank_architectures(sc, tie_tolerance=1e-9)
    rk_loose = rank_architectures(sc, tie_tolerance=1e-3)
    assert rk_tight.winners == ["A"]
    assert rk_loose.winners == ["A", "B"]
    assert rk_loose.is_tie_for_first is True


def test_normalization_methods_and_zero_preservation() -> None:
    spec_min = CriterionSpec(code="lat", name="Lat", direction="minimize", provenance="measured", normalization="linear_minmax")
    res = normalize_criterion_values({"A": 0.0, "B": 50.0, "C": 100.0, "D": None}, spec_min)
    assert res["A"].value == pytest.approx(5.0)
    assert res["B"].value == pytest.approx(3.0)
    assert res["C"].value == pytest.approx(1.0)
    assert res["D"].status == MetricStatus.MISSING and res["D"].value is None

    # Rank normalization handles ties symmetrically
    res_rank = normalize_criterion_values({"A": 10.0, "B": 10.0, "C": 30.0}, spec_min, method_override="rank")
    assert res_rank["A"].value == pytest.approx(res_rank["B"].value)
    assert res_rank["A"].value > res_rank["C"].value


# =====================================================================
# 3. PARETO FRONTIER EDGE CASES
# =====================================================================

def test_pareto_dominance_equal_mixed_directions_missing_and_2d_vs_full() -> None:
    # A dominates B strictly; C equals A (neither dominates the other);
    # D trades off c3 to remain full-3D Pareto even though dominated in 2D (c1, c2);
    # E has missing c2 -> excluded.
    variants = {
        "A": {"lat": 10.0, "rps": 100.0, "simplicity": 2.0},
        "B": {"lat": 20.0, "rps": 80.0, "simplicity": 2.0},
        "C": {"lat": 10.0, "rps": 100.0, "simplicity": 2.0},
        "D": {"lat": 30.0, "rps": 70.0, "simplicity": 5.0},
        "E": {"lat": 5.0, "rps": None, "simplicity": 5.0},
    }
    dirs = {"lat": "minimize", "rps": "maximize", "simplicity": "maximize"}
    full = compute_pareto_frontier(variants, dirs, missing_policy="exclude")
    assert full["frontier"] == ["A", "C", "D"]
    assert "B" in full["dominated_by"] and set(full["dominated_by"]["B"]) == {"A", "C"}
    assert "E" in full["excluded_variants"]

    # 2D projection on (lat, rps) excludes D from 2D frontier while recording full_only_variants=["D"]
    proj = compute_pareto_2d_projection(
        variants,
        "lat",
        "rps",
        x_direction="minimize",
        y_direction="maximize",
        full_frontier=full["frontier"],
    )
    assert proj["frontier_2d"] == ["A", "C"]
    assert proj["full_only_variants"] == ["D"]

    # Single variant is always Pareto-optimal
    p1 = compute_pareto_frontier({"ONLY": {"lat": 5.0}}, {"lat": "minimize"})
    assert p1["frontier"] == ["ONLY"]

    # Order independence
    rev_vars = {k: variants[k] for k in reversed(list(variants.keys()))}
    assert compute_pareto_frontier(rev_vars, dirs)["frontier"] == full["frontier"]


# =====================================================================
# 4. STATISTICAL METHODS & KNOWN-DISTRIBUTION ORACLES
# =====================================================================

def test_statistical_oracles_quantiles_cliffs_delta_bootstrap_and_binomial_ci() -> None:
    # Linear median on even n=10 matches exact average of 5th and 6th sorted elements
    vals = [1.0, 2.0, 3.0, 4.0, 10.0, 30.0, 40.0, 50.0, 60.0, 70.0]
    assert linear_percentile(vals, 50.0) == pytest.approx(20.0)
    assert linear_percentile([], 50.0) is None

    # Exact Cliff's Delta manual oracle: a=[1, 2, 3], b=[2, 4] -> pairs (1,2)<,(1,4)<,(2,2)=,(2,4)<,(3,2)>,(3,4)<
    # gt=1, lt=4, total=6 -> delta = (1 - 4)/6 = -0.5 (large)
    cd = cliffs_delta([1.0, 2.0, 3.0], [2.0, 4.0])
    assert cd["delta"] == pytest.approx(-0.5, abs=1e-12)
    assert cd["magnitude"] == "large"
    assert cliffs_delta([], [1.0])["delta"] is None

    # Bootstrap CI on known Gaussian sample N(100, 5^2) contains true mean 100 and is reproducible
    rng = np.random.default_rng(42)
    sample = rng.normal(100.0, 5.0, size=200).tolist()
    ci1 = bootstrap_ci(sample, stat="mean", n_boot=2000, seed=123)
    ci2 = bootstrap_ci(sample, stat="mean", n_boot=2000, seed=123)
    assert ci1 == ci2
    assert ci1["ci_low"] < 100.0 < ci1["ci_high"]

    # Empty sample returns MISSING, never 0.0
    empty_dist = summarize_distribution([])
    assert empty_dist["status"] == MetricStatus.MISSING.value
    assert empty_dist["p50"] is None
    empty_rel = bootstrap_relative_reduction([], [1.0, 2.0])
    assert empty_rel["status"] == MetricStatus.MISSING.value
    assert empty_rel["rel_pct"] is None

    # Positive AR(1)-like monotone trend has high positive lag-1 autocorrelation -> dependence_warning=True
    trend = [float(i) for i in range(20)]
    r1 = lag1_autocorrelation(trend)
    assert r1 is not None and r1 > 0.7
    dist_trend = summarize_distribution(trend, n_boot=500, seed=7)
    assert dist_trend["dependence"]["dependence_warning"] is True
    assert dist_trend["ci_median_block"] is not None

    # Group/cluster bootstrap reproduces deterministically
    groups = [[10.0, 11.0, 12.0], [14.0, 15.0, 16.0], [9.0, 10.5, 11.5], [12.0, 13.0, 14.0]]
    gb1 = group_bootstrap_ci(groups, stat="mean", n_boot=500, seed=99)
    gb2 = group_bootstrap_ci(groups, stat="mean", n_boot=500, seed=99)
    assert gb1 == gb2
    assert gb1["ci_low"] < gb1["estimate"] < gb1["ci_high"]

    # Clopper-Pearson exact 95% CI reference oracle for k=0/100: [0.0, 1 - 0.025^(1/100)] = [0.0, 0.03621669...]
    ci_zero = mc_proportion_ci(0, 100, confidence_level=0.95)
    assert ci_zero["clopper_pearson_ci"][0] == 0.0
    assert ci_zero["clopper_pearson_ci"][1] == pytest.approx(1.0 - (0.025 ** (1.0 / 100.0)), abs=1e-6)
    # For k=100/100: [0.025^(1/100), 1.0] = [0.9637833..., 1.0]
    ci_all = mc_proportion_ci(100, 100, confidence_level=0.95)
    assert ci_all["clopper_pearson_ci"][0] == pytest.approx(0.025 ** (1.0 / 100.0), abs=1e-6)
    assert ci_all["clopper_pearson_ci"][1] == 1.0
    # Wilson CI at 50/100 is symmetric around 0.5
    ci_half = mc_proportion_ci(50, 100, confidence_level=0.95)
    assert ci_half["wilson_ci"][0] + ci_half["wilson_ci"][1] == pytest.approx(1.0, abs=1e-9)
    assert ci_half["mcse"] == pytest.approx(0.05, abs=1e-12)


# =====================================================================
# 5. DECLARATIVE CONFIG VALIDATION
# =====================================================================

def test_exp04_declarative_config_valid_and_rejects_bad_mutations() -> None:
    cfg = load_config(EXP04_CFG_PATH)
    assert cfg.config_version == "GRAPH-BENCH-01-v1.0"
    assert len(cfg.sha256) == 64

    bad = json.loads(EXP04_CFG_PATH.read_text(encoding="utf-8"))
    bad["baseline_weights"]["local_perf"] = -5.0
    errs = validate_config(bad)
    assert any("baseline_weights" in e for e in errs)

    bad2 = json.loads(EXP04_CFG_PATH.read_text(encoding="utf-8"))
    bad2["missing_data"]["decision_matrix_policy"] = "coerce_to_zero"
    errs2 = validate_config(bad2)
    assert any("decision_matrix_policy" in e for e in errs2)
