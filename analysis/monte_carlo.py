"""Vectorized NumPy Monte Carlo sensitivity engine with tie accounting & convergence analysis.

Supports:
- Two documented, non-equivalent weight sampling models:
  1. Relative uniform perturbation + renormalization (bounded multiplicative support)
  2. Dirichlet(alpha * w) distribution on the simplex (unbounded simplex support)
- Five structured uncertainty scenarios:
  - MC-01: Weights only (across +/-10%, +/-20%, +/-25%, +/-50% and Dirichlet alphas)
  - MC-02: Score uncertainty only (distinguishing expert vs estimated vs measured criteria)
  - MC-03: Joint weights + score uncertainty (zero double-counting on measured criteria)
  - MC-04: Empirical measurement uncertainty propagated directly through scoring/normalization
  - MC-05: Alternative stakeholder decision profiles under uncertainty
- Exact tie tracking (sole wins, tie wins, proportional tie-split win share)
- Convergence analysis across iteration counts (e.g. 1k..50k) and multiple independent seeds,
  with MCSE, Wilson CI, Clopper-Pearson CI, rank distributions, and data-driven N selection.
"""
from __future__ import annotations

import math
from typing import Any, Callable, Literal, Mapping, Sequence

import numpy as np

from analysis.decision_matrix import rank_architectures
from analysis.statistical_methods import mc_proportion_ci
from analysis.validation import is_valid_number, validate_weights


def sample_weights_relative_uniform(
    base_weights: np.ndarray,
    n_iter: int,
    perturbation: float,
    rng: np.random.Generator,
) -> np.ndarray:
    """Draw (n_iter, K) weights via multiplicative Uniform(1-p, 1+p) and renormalization.

    Assumptions:
    - Independent bounded relative perturbations around baseline weights.
    - Exact zero baseline weights stay zero.
    - No artificial floor distortion (weights remain strictly non-negative).
    """
    if not (0.0 < perturbation <= 1.0):
        raise ValueError(f"perturbation must be in (0, 1], got {perturbation}.")
    lo = max(0.0, 1.0 - perturbation)
    hi = 1.0 + perturbation
    k = base_weights.size
    factors = rng.uniform(lo, hi, size=(n_iter, k))
    raw = base_weights[None, :] * factors
    row_sums = np.sum(raw, axis=1, keepdims=True)
    # Guard degenerate draw where all factors hit 0 simultaneously
    zero_rows = row_sums[:, 0] <= 1e-15
    if np.any(zero_rows):
        raw[zero_rows] = base_weights[None, :]
        row_sums = np.sum(raw, axis=1, keepdims=True)
    return raw / row_sums


def sample_weights_dirichlet(
    base_weights: np.ndarray,
    n_iter: int,
    concentration: float,
    rng: np.random.Generator,
) -> np.ndarray:
    """Draw (n_iter, K) weights from Dirichlet(concentration * base_weights).

    Assumptions:
    - Unbounded support over the positive weight simplex for criteria with w_j > 0.
    - Mean equals base_weights; variance equals w_j*(1-w_j)/(concentration + 1).
    - Exhibits negative off-diagonal covariance between criterion weights.
    - Not mathematically equivalent to bounded multiplicative uniform perturbation.
    """
    if concentration <= 0.0 or not is_valid_number(concentration):
        raise ValueError(f"Dirichlet concentration must be positive, got {concentration}.")
    pos_mask = base_weights > 0.0
    if not np.any(pos_mask):
        raise ValueError("Dirichlet sampling requires at least one positive base weight.")
    alpha = concentration * base_weights[pos_mask]
    drawn_pos = rng.dirichlet(alpha, size=n_iter)
    if np.all(pos_mask):
        return drawn_pos
    out = np.zeros((n_iter, base_weights.size), dtype=np.float64)
    out[:, pos_mask] = drawn_pos
    return out


def summarize_mc_score_draws(
    total_scores: np.ndarray,
    variant_ids: Sequence[str],
    baseline_ranking_order: Sequence[str] | None = None,
    *,
    tie_tolerance: float = 1e-9,
    confidence_level: float = 0.95,
) -> dict[str, Any]:
    """Aggregate an (N_iter, M_variants) float64 score array into full MC statistics.

    All tie, rank, and win-share computations are strictly invariant to column permutation.
    """
    n_iter, m = total_scores.shape
    if n_iter <= 0 or m <= 0:
        raise ValueError("total_scores must have positive dimensions.")

    # Winner detection with exact tolerance (order-independent)
    max_per_draw = np.max(total_scores, axis=1, keepdims=True)
    is_win = (max_per_draw - total_scores) <= tie_tolerance
    n_winners = np.sum(is_win, axis=1)  # shape (n_iter,)

    any_tie_mask = n_winners > 1
    any_tie_count = int(np.sum(any_tie_mask))
    sole_win_mask = is_win & (n_winners[:, None] == 1)
    tie_win_mask = is_win & (n_winners[:, None] > 1)
    prop_win_weights = np.where(is_win, 1.0 / n_winners[:, None], 0.0)

    # Competition rank per draw: rank[i, a] = 1 + count_b(score[i, b] > score[i, a] + eps)
    # Vectorized via (n_iter, m, m) broadcast (fast for typical m <= 30; chunked if large)
    if m <= 30 and n_iter * m * m <= 25_000_000:
        gt_mat = total_scores[:, None, :] > (total_scores[:, :, None] + tie_tolerance)
        ranks = 1 + np.sum(gt_mat, axis=2)  # shape (n_iter, m)
    else:
        ranks = np.empty((n_iter, m), dtype=np.int32)
        chunk = max(1, 25_000_000 // (m * m))
        for start in range(0, n_iter, chunk):
            end = min(n_iter, start + chunk)
            sub = total_scores[start:end]
            gt_mat = sub[:, None, :] > (sub[:, :, None] + tie_tolerance)
            ranks[start:end] = 1 + np.sum(gt_mat, axis=2)

    # Baseline rank order stability
    exact_full_order_matches = None
    exact_top3_matches = None
    if baseline_ranking_order is not None and len(baseline_ranking_order) == m:
        idx_map = {vid: idx for idx, vid in enumerate(variant_ids)}
        base_cols = [idx_map[v] for v in baseline_ranking_order]
        ordered_scores = total_scores[:, base_cols]
        # Strict non-increasing order check (allowing ties within tolerance)
        non_inc = np.all(ordered_scores[:, :-1] + tie_tolerance >= ordered_scores[:, 1:], axis=1) if m > 1 else np.ones(n_iter, dtype=bool)
        exact_full_order_matches = float(np.mean(non_inc))
        k3 = min(3, m)
        if k3 > 1:
            top3_ok = np.all(ordered_scores[:, : k3 - 1] + tie_tolerance >= ordered_scores[:, 1:k3], axis=1)
            # Also check 3rd beats or ties remaining
            if m > k3:
                rest_max = np.max(ordered_scores[:, k3:], axis=1)
                top3_ok = top3_ok & (ordered_scores[:, k3 - 1] + tie_tolerance >= rest_max)
            exact_top3_matches = float(np.mean(top3_ok))
        else:
            exact_top3_matches = 1.0

    # Margin between #1 and #2 per draw
    sorted_desc = np.sort(total_scores, axis=1)[:, ::-1]
    margins = (sorted_desc[:, 0] - sorted_desc[:, 1]) if m >= 2 else np.zeros(n_iter, dtype=np.float64)

    per_variant: dict[str, Any] = {}
    for col, vid in enumerate(variant_ids):
        sole_c = int(np.sum(sole_win_mask[:, col]))
        tie_c = int(np.sum(tie_win_mask[:, col]))
        prop_sum = float(np.sum(prop_win_weights[:, col]))
        sole_ci = mc_proportion_ci(sole_c, n_iter, confidence_level=confidence_level)
        prop_ci = mc_proportion_ci(prop_sum, n_iter, confidence_level=confidence_level)

        col_ranks = ranks[:, col]
        rank_probs = {str(r): float(np.mean(col_ranks == r)) for r in range(1, m + 1)}
        col_sc = total_scores[:, col]
        per_variant[vid] = {
            "sole_wins": sole_c,
            "sole_win_rate": sole_c / n_iter,
            "sole_win_mcse": sole_ci["mcse"],
            "sole_win_wilson_ci": sole_ci["wilson_ci"],
            "sole_win_clopper_pearson_ci": sole_ci["clopper_pearson_ci"],
            "tie_wins": tie_c,
            "tie_win_rate": tie_c / n_iter,
            "proportional_win_share": prop_sum / n_iter,
            "proportional_win_mcse": prop_ci["mcse"],
            "proportional_win_wilson_ci": prop_ci["wilson_ci"],
            "top2_rate": float(np.mean(col_ranks <= 2)),
            "mean_rank": float(np.mean(col_ranks)),
            "rank_probabilities": rank_probs,
            "score_distribution": {
                "mean": float(np.mean(col_sc)),
                "std": float(np.std(col_sc, ddof=1)) if n_iter > 1 else 0.0,
                "min": float(np.min(col_sc)),
                "p05": float(np.percentile(col_sc, 5.0, method="linear")),
                "p50": float(np.percentile(col_sc, 50.0, method="linear")),
                "p95": float(np.percentile(col_sc, 95.0, method="linear")),
                "max": float(np.max(col_sc)),
            },
        }

    return {
        "n_iterations": n_iter,
        "tie_tolerance": tie_tolerance,
        "confidence_level": confidence_level,
        "any_tie_count": any_tie_count,
        "any_tie_rate": any_tie_count / n_iter,
        "margin_distribution": {
            "mean": float(np.mean(margins)),
            "min": float(np.min(margins)),
            "p05": float(np.percentile(margins, 5.0, method="linear")),
            "p50": float(np.percentile(margins, 50.0, method="linear")),
            "p95": float(np.percentile(margins, 95.0, method="linear")),
            "max": float(np.max(margins)),
        },
        "order_stability": {
            "exact_full_order_rate": exact_full_order_matches,
            "exact_top3_order_rate": exact_top3_matches,
        },
        "variants": per_variant,
        "ci_interpretation_disclaimer": (
            "Confidence intervals quantify Monte Carlo simulation error of the specified decision "
            "model under its stated weight/score uncertainty assumptions, NOT the objective "
            "probability that an architecture is optimal in a real production environment."
        ),
    }


def _perturb_scores_vectorized(
    base_scores: np.ndarray,
    half_widths: np.ndarray,
    n_iter: int,
    rng: np.random.Generator,
    *,
    distribution: Literal["triangular", "uniform"] = "triangular",
    scale_min: float = 1.0,
    scale_max: float = 5.0,
) -> np.ndarray:
    """Perturb (M, K) base scores into (n_iter, M, K) respecting per-criterion half-widths.

    Criteria with half_width == 0.0 remain strictly unperturbed (preventing double-counting).
    """
    m, k = base_scores.shape
    out = np.broadcast_to(base_scores[None, :, :], (n_iter, m, k)).copy()
    active_cols = np.nonzero(half_widths > 0.0)[0]
    if active_cols.size == 0:
        return out
    for c in active_cols:
        hw = float(half_widths[c])
        if distribution == "triangular":
            noise = rng.triangular(-hw, 0.0, hw, size=(n_iter, m))
        elif distribution == "uniform":
            noise = rng.uniform(-hw, hw, size=(n_iter, m))
        else:
            raise ValueError(f"Unsupported score perturbation distribution: '{distribution}'")
        out[:, :, c] = np.clip(out[:, :, c] + noise, scale_min, scale_max)
    return out


def run_monte_carlo_scenario(
    score_matrix: Mapping[str, Mapping[str, float]],
    base_weights: Mapping[str, float],
    *,
    scenario: Literal["MC-01", "MC-02", "MC-03", "MC-04", "MC-05"],
    n_iter: int = 10_000,
    seed: int = 20261204,
    weight_model: Literal["relative_uniform", "dirichlet", "fixed"] = "relative_uniform",
    weight_perturbation: float = 0.25,
    dirichlet_concentration: float = 50.0,
    score_half_widths: Mapping[str, float] | None = None,
    score_distribution: Literal["triangular", "uniform"] = "triangular",
    measurement_score_sampler: Callable[[int, np.random.Generator, Sequence[str], Sequence[str]], np.ndarray] | None = None,
    tie_tolerance: float = 1e-9,
    confidence_level: float = 0.95,
    scale_min: float = 1.0,
    scale_max: float = 5.0,
    return_raw_scores: bool = False,
) -> dict[str, Any]:
    """Execute one Monte Carlo scenario (MC-01..MC-05) in vectorized float64 NumPy.

    When measurement_score_sampler is supplied (MC-04 or combined MC-03), it must return an
    (n_iter, M_variants, K_criteria) float64 array aligned to sorted variant_ids & criteria.
    To avoid double-counting, pass score_half_widths=0.0 for criteria already resampled by
    measurement_score_sampler.
    """
    norm_w_map = validate_weights(base_weights, normalize=True)
    criteria = sorted(norm_w_map.keys())
    vids = sorted(score_matrix.keys())
    if not vids:
        raise ValueError("score_matrix must not be empty.")

    w_vec = np.array([norm_w_map[c] for c in criteria], dtype=np.float64)
    s_mat = np.array([[float(score_matrix[v][c]) for c in criteria] for v in vids], dtype=np.float64)
    if not np.all(np.isfinite(s_mat)):
        raise ValueError("score_matrix contains NaN or infinite values.")

    # Baseline canonical order for rank stability tracking
    base_totals = s_mat @ w_vec
    base_rk = rank_architectures({vids[i]: float(base_totals[i]) for i in range(len(vids))}, tie_tolerance=tie_tolerance)
    base_order = [m for tier in base_rk.tiers for m in tier["members"]]

    rng = np.random.default_rng(seed)

    # 1. Sample weights (n_iter, K)
    if scenario in ("MC-02", "MC-04") or weight_model == "fixed":
        w_draws = np.broadcast_to(w_vec[None, :], (n_iter, len(criteria)))
        eff_weight_model = "fixed"
    elif weight_model == "relative_uniform":
        w_draws = sample_weights_relative_uniform(w_vec, n_iter, weight_perturbation, rng)
        eff_weight_model = f"relative_uniform_pm{int(round(weight_perturbation * 100))}pct"
    elif weight_model == "dirichlet":
        w_draws = sample_weights_dirichlet(w_vec, n_iter, dirichlet_concentration, rng)
        eff_weight_model = f"dirichlet_alpha_{dirichlet_concentration:g}"
    else:
        raise ValueError(f"Unsupported weight_model: '{weight_model}'")

    # 2. Sample or construct score tensor (n_iter, M, K)
    hw_vec = np.array([float((score_half_widths or {}).get(c, 0.0)) for c in criteria], dtype=np.float64)
    if scenario == "MC-01":
        # Weights only: fast matrix multiply (n_iter, K) @ (K, M) -> (n_iter, M)
        total_scores = w_draws @ s_mat.T
        score_model_desc = "fixed_baseline_scores"
    elif scenario == "MC-04":
        if measurement_score_sampler is None:
            raise ValueError("MC-04 requires a measurement_score_sampler callback.")
        s_draws = measurement_score_sampler(n_iter, rng, vids, criteria)
        if s_draws.shape != (n_iter, len(vids), len(criteria)):
            raise ValueError(f"measurement_score_sampler returned shape {s_draws.shape}, expected {(n_iter, len(vids), len(criteria))}")
        total_scores = np.einsum("nmk,nk->nm", s_draws, w_draws, optimize=True)
        score_model_desc = "empirical_measurement_propagation"
    elif scenario in ("MC-02", "MC-03", "MC-05"):
        if measurement_score_sampler is not None:
            s_draws = measurement_score_sampler(n_iter, rng, vids, criteria)
            if s_draws.shape != (n_iter, len(vids), len(criteria)):
                raise ValueError(f"measurement_score_sampler returned shape {s_draws.shape}, expected {(n_iter, len(vids), len(criteria))}")
            # Apply additive uncertainty ONLY on criteria with hw > 0 (expert/rubric), never double-counting measured ones
            active_cols = np.nonzero(hw_vec > 0.0)[0]
            for c in active_cols:
                hw = float(hw_vec[c])
                noise = (
                    rng.triangular(-hw, 0.0, hw, size=(n_iter, len(vids)))
                    if score_distribution == "triangular"
                    else rng.uniform(-hw, hw, size=(n_iter, len(vids)))
                )
                s_draws[:, :, c] = np.clip(s_draws[:, :, c] + noise, scale_min, scale_max)
            score_model_desc = f"empirical_bootstrap_plus_{score_distribution}_non_measured"
        else:
            s_draws = _perturb_scores_vectorized(
                s_mat,
                hw_vec,
                n_iter,
                rng,
                distribution=score_distribution,
                scale_min=scale_min,
                scale_max=scale_max,
            )
            score_model_desc = f"{score_distribution}_score_uncertainty" if np.any(hw_vec > 0.0) else "fixed_baseline_scores"
        total_scores = np.einsum("nmk,nk->nm", s_draws, w_draws, optimize=True)
    else:
        raise ValueError(f"Unknown scenario '{scenario}'")

    summary = summarize_mc_score_draws(
        total_scores,
        vids,
        baseline_ranking_order=base_order,
        tie_tolerance=tie_tolerance,
        confidence_level=confidence_level,
    )
    summary["scenario"] = scenario
    summary["seed"] = seed
    summary["weight_model"] = eff_weight_model
    summary["score_model"] = score_model_desc
    if return_raw_scores:
        summary["raw_total_scores"] = total_scores
        summary["variant_order"] = vids
    return summary


def run_convergence_analysis(
    score_matrix: Mapping[str, Mapping[str, float]],
    base_weights: Mapping[str, float],
    *,
    scenario: Literal["MC-01", "MC-02", "MC-03", "MC-04", "MC-05"] = "MC-03",
    iteration_checkpoints: Sequence[int] = (1_000, 5_000, 10_000, 25_000, 50_000),
    seeds: Sequence[int] = (20261204, 20261205, 20261206, 20261207, 20261208),
    weight_model: Literal["relative_uniform", "dirichlet", "fixed"] = "relative_uniform",
    weight_perturbation: float = 0.25,
    dirichlet_concentration: float = 50.0,
    score_half_widths: Mapping[str, float] | None = None,
    score_distribution: Literal["triangular", "uniform"] = "triangular",
    measurement_score_sampler: Callable[[int, np.random.Generator, Sequence[str], Sequence[str]], np.ndarray] | None = None,
    tie_tolerance: float = 1e-9,
    confidence_level: float = 0.95,
    target_max_mcse: float = 0.005,
    target_max_delta: float = 0.005,
) -> dict[str, Any]:
    """Assess Monte Carlo convergence across iteration counts and independent seeds.

    Draws a single stream of max(iteration_checkpoints) for the primary seed and evaluates
    prefix checkpoints (plus independent fresh runs per seed at the selected/largest checkpoint)
    to measure stability, MCSE, Wilson/Clopper-Pearson CIs, and select N objectively.
    """
    ckpts = sorted(set(int(n) for n in iteration_checkpoints))
    if not ckpts or ckpts[0] <= 0:
        raise ValueError("iteration_checkpoints must contain positive integers.")
    seed_list = [int(s) for s in seeds]
    if not seed_list:
        raise ValueError("seeds must contain at least one integer.")

    max_n = ckpts[-1]
    primary_seed = seed_list[0]
    full_primary = run_monte_carlo_scenario(
        score_matrix,
        base_weights,
        scenario=scenario,
        n_iter=max_n,
        seed=primary_seed,
        weight_model=weight_model,
        weight_perturbation=weight_perturbation,
        dirichlet_concentration=dirichlet_concentration,
        score_half_widths=score_half_widths,
        score_distribution=score_distribution,
        measurement_score_sampler=measurement_score_sampler,
        tie_tolerance=tie_tolerance,
        confidence_level=confidence_level,
        return_raw_scores=True,
    )
    raw_scores: np.ndarray = full_primary.pop("raw_total_scores")
    vids: list[str] = full_primary.pop("variant_order")

    # Baseline order for order-stability tracking
    norm_w_map = validate_weights(base_weights, normalize=True)
    criteria = sorted(norm_w_map.keys())
    w_vec = np.array([norm_w_map[c] for c in criteria], dtype=np.float64)
    s_mat = np.array([[float(score_matrix[v][c]) for c in criteria] for v in vids], dtype=np.float64)
    base_totals = s_mat @ w_vec
    base_rk = rank_architectures({vids[i]: float(base_totals[i]) for i in range(len(vids))}, tie_tolerance=tie_tolerance)
    base_order = [m for tier in base_rk.tiers for m in tier["members"]]

    checkpoint_results: list[dict[str, Any]] = []
    prev_shares: dict[str, float] | None = None
    recommended_n: int | None = None

    for n in ckpts:
        sub_summary = summarize_mc_score_draws(
            raw_scores[:n],
            vids,
            baseline_ranking_order=base_order,
            tie_tolerance=tie_tolerance,
            confidence_level=confidence_level,
        )
        shares = {v: sub_summary["variants"][v]["proportional_win_share"] for v in vids}
        mcses = {v: sub_summary["variants"][v]["proportional_win_mcse"] for v in vids}
        max_mcse = max(mcses.values()) if mcses else 0.0
        if prev_shares is not None:
            deltas = {v: shares[v] - prev_shares[v] for v in vids}
            max_abs_delta: float | None = max(abs(d) for d in deltas.values())
        else:
            deltas = None
            max_abs_delta = None

        converged_here = (
            max_mcse <= target_max_mcse
            and (max_abs_delta is not None and max_abs_delta <= target_max_delta)
        )
        if converged_here and recommended_n is None:
            recommended_n = n

        checkpoint_results.append(
            {
                "n_iterations": n,
                "proportional_win_shares": shares,
                "sole_win_rates": {v: sub_summary["variants"][v]["sole_win_rate"] for v in vids},
                "tie_rates": {v: sub_summary["variants"][v]["tie_win_rate"] for v in vids},
                "any_tie_rate": sub_summary["any_tie_rate"],
                "mcse": mcses,
                "max_mcse": max_mcse,
                "wilson_ci": {v: sub_summary["variants"][v]["proportional_win_wilson_ci"] for v in vids},
                "delta_from_prev": deltas,
                "max_abs_delta_from_prev": max_abs_delta,
                "order_stability": sub_summary["order_stability"],
                "converged": converged_here,
            }
        )
        prev_shares = shares

    if recommended_n is None:
        recommended_n = max_n

    # Multi-seed verification at recommended_n (or 10_000 if recommended_n < 10_000)
    seed_eval_n = recommended_n
    seed_runs: list[dict[str, Any]] = []
    for s in seed_list:
        res_s = run_monte_carlo_scenario(
            score_matrix,
            base_weights,
            scenario=scenario,
            n_iter=seed_eval_n,
            seed=s,
            weight_model=weight_model,
            weight_perturbation=weight_perturbation,
            dirichlet_concentration=dirichlet_concentration,
            score_half_widths=score_half_widths,
            score_distribution=score_distribution,
            measurement_score_sampler=measurement_score_sampler,
            tie_tolerance=tie_tolerance,
            confidence_level=confidence_level,
        )
        seed_runs.append(
            {
                "seed": s,
                "proportional_win_shares": {v: res_s["variants"][v]["proportional_win_share"] for v in vids},
                "any_tie_rate": res_s["any_tie_rate"],
            }
        )

    cross_seed_stats: dict[str, Any] = {}
    for v in vids:
        vals = np.array([sr["proportional_win_shares"][v] for sr in seed_runs], dtype=np.float64)
        cross_seed_stats[v] = {
            "mean_win_share": float(np.mean(vals)),
            "std_across_seeds": float(np.std(vals, ddof=1)) if vals.size >= 2 else 0.0,
            "min_across_seeds": float(np.min(vals)),
            "max_across_seeds": float(np.max(vals)),
            "max_spread": float(np.max(vals) - np.min(vals)),
        }

    return {
        "scenario": scenario,
        "weight_model": full_primary["weight_model"],
        "score_model": full_primary["score_model"],
        "primary_seed": primary_seed,
        "checkpoints": checkpoint_results,
        "convergence_criteria": {
            "target_max_mcse": target_max_mcse,
            "target_max_delta": target_max_delta,
        },
        "recommended_iterations": recommended_n,
        "multi_seed_verification": {
            "n_iterations": seed_eval_n,
            "seeds": seed_list,
            "runs": seed_runs,
            "cross_seed_summary": cross_seed_stats,
            "max_cross_seed_spread": max(x["max_spread"] for x in cross_seed_stats.values()),
        },
        "full_max_n_summary": full_primary,
    }
