"""Exact One-at-a-Time (OAT) weight sensitivity analysis with closed-form crossover points.

When varying a single criterion weight w_k to target value t in [0, 1] while keeping
sum(w) == 1 and preserving the relative proportions of all remaining criteria j != k:
    w_j(t) = (1 - t) * w_j / (1 - w_k)

Every architecture's weighted score is an exact affine function of t:
    S_a(t) = R_{a,-k} + t * (x_{a,k} - R_{a,-k})

This module solves the upper envelope analytically to find exact winner-flip thresholds
and exact stability intervals [t_low, t_high] in [0, 1] without grid discretization error.
"""
from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from analysis.decision_matrix import rank_architectures, weighted_scores
from analysis.validation import is_valid_number, validate_weights


def renormalize_weights_oat(
    base_weights: Mapping[str, float],
    criterion: str,
    target_weight: float,
) -> dict[str, float]:
    """Set a single criterion weight to target_weight in [0, 1] and rescale others proportionally."""
    norm = validate_weights(base_weights, normalize=True)
    if criterion not in norm:
        raise ValueError(f"Criterion '{criterion}' not found in weights.")
    if not is_valid_number(target_weight):
        raise ValueError(f"target_weight must be a finite number, got {target_weight!r}.")
    t = float(target_weight)
    if t < 0.0 or t > 1.0:
        raise ValueError(f"target_weight must lie in [0, 1], got {t}.")

    others = [c for c in sorted(norm.keys()) if c != criterion]
    if not others:
        if abs(t - 1.0) > 1e-12:
            raise ValueError("With a single criterion, weight must equal 1.0.")
        return {criterion: 1.0}

    rem_base = math.fsum(norm[c] for c in others)
    rem_target = 1.0 - t

    out: dict[str, float] = {criterion: t}
    if rem_target <= 1e-15:
        for c in others:
            out[c] = 0.0
        out[criterion] = 1.0
        return out

    if rem_base <= 1e-15:
        # Degenerate boundary: base_weight[criterion] == 1.0; distribute remainder uniformly
        share = rem_target / len(others)
        for c in others:
            out[c] = share
        return out

    scale = rem_target / rem_base
    for c in others:
        out[c] = norm[c] * scale
    return out


def _upper_envelope_segments(
    lines: dict[str, tuple[float, float]],
    tie_tolerance: float = 1e-9,
) -> list[dict[str, Any]]:
    """Compute exact piecewise-linear winning segments on t in [0, 1] for S_a(t) = a0 + a1 * t."""
    vids = sorted(lines.keys())
    # Collect all pairwise intersection points inside (0, 1)
    breakpoints: list[float] = [0.0, 1.0]
    for i in range(len(vids)):
        a0, a1 = lines[vids[i]]
        for j in range(i + 1, len(vids)):
            b0, b1 = lines[vids[j]]
            denom = a1 - b1
            if abs(denom) > 1e-15:
                t_cross = (b0 - a0) / denom
                if 1e-12 < t_cross < 1.0 - 1e-12:
                    breakpoints.append(t_cross)

    breakpoints.sort()
    # Deduplicate near-identical breakpoints
    unique_bp: list[float] = [breakpoints[0]]
    for bp in breakpoints[1:]:
        if bp - unique_bp[-1] > 1e-11:
            unique_bp.append(bp)

    raw_segments: list[dict[str, Any]] = []
    for t0, t1 in zip(unique_bp, unique_bp[1:]):
        tm = 0.5 * (t0 + t1)
        scores_m = {vid: lines[vid][0] + lines[vid][1] * tm for vid in vids}
        rk = rank_architectures(scores_m, tie_tolerance=tie_tolerance)
        raw_segments.append(
            {
                "t_start": t0,
                "t_end": t1,
                "winners": rk.winners,
            }
        )

    # Merge adjacent segments with the exact same winner set
    merged: list[dict[str, Any]] = []
    for seg in raw_segments:
        if merged and merged[-1]["winners"] == seg["winners"]:
            merged[-1]["t_end"] = seg["t_end"]
        else:
            merged.append(dict(seg))
    return merged


def oat_weight_sensitivity(
    score_matrix: Mapping[str, Mapping[str, float]],
    base_weights: Mapping[str, float],
    *,
    perturbation_deltas: Sequence[float] = (-0.50, -0.25, -0.20, -0.10, 0.10, 0.20, 0.25, 0.50),
    grid_points: int = 101,
    tie_tolerance: float = 1e-9,
) -> dict[str, Any]:
    """Run exact analytical OAT sensitivity plus discrete perturbation checks for all criteria."""
    norm_w = validate_weights(base_weights, normalize=True)
    criteria = sorted(norm_w.keys())
    base_scores, _ = weighted_scores(score_matrix, norm_w, missing_policy="strict_error")
    base_rank = rank_architectures(base_scores, tie_tolerance=tie_tolerance)
    base_winners = base_rank.winners
    vids = sorted(base_scores.keys())

    per_criterion: dict[str, Any] = {}
    all_crossover_points: list[dict[str, Any]] = []
    flips_by_delta: dict[str, list[dict[str, Any]]] = {f"{int(round(d * 100)):+d}%": [] for d in perturbation_deltas}

    for crit in criteria:
        w0 = norm_w[crit]
        others = [c for c in criteria if c != crit]
        rem_base = math.fsum(norm_w[c] for c in others)

        # Build exact affine score line S_a(t) = intercept + slope * t for t = w_crit in [0, 1]
        lines: dict[str, tuple[float, float]] = {}
        for vid in vids:
            x_k = float(score_matrix[vid][crit])
            if not others:
                lines[vid] = (x_k, 0.0)
            elif rem_base <= 1e-15:
                r_other = math.fsum(float(score_matrix[vid][c]) for c in others) / len(others)
                lines[vid] = (r_other, x_k - r_other)
            else:
                r_other = math.fsum((norm_w[c] / rem_base) * float(score_matrix[vid][c]) for c in others)
                lines[vid] = (r_other, x_k - r_other)

        segments = _upper_envelope_segments(lines, tie_tolerance=tie_tolerance)

        # Identify stability interval containing baseline weight w0
        stab_lo, stab_hi = 0.0, 1.0
        for seg in segments:
            if seg["t_start"] - 1e-12 <= w0 <= seg["t_end"] + 1e-12:
                stab_lo = seg["t_start"]
                stab_hi = seg["t_end"]
                break

        crossovers: list[dict[str, Any]] = []
        for s_prev, s_next in zip(segments, segments[1:]):
            t_flip = s_next["t_start"]
            sc_at_flip = {vid: lines[vid][0] + lines[vid][1] * t_flip for vid in vids}
            top_sc = max(sc_at_flip.values())
            cp = {
                "criterion": crit,
                "baseline_weight": w0,
                "crossover_weight": t_flip,
                "delta_from_baseline_abs": t_flip - w0,
                "delta_from_baseline_rel_pct": (100.0 * (t_flip - w0) / w0) if w0 > 1e-12 else None,
                "winner_below": s_prev["winners"],
                "winner_above": s_next["winners"],
                "score_at_crossover": top_sc,
            }
            crossovers.append(cp)
            all_crossover_points.append(cp)

        # Discrete multiplicative perturbations (clamped cleanly to [0, 1], sum == 1)
        discrete_checks: list[dict[str, Any]] = []
        for delta in perturbation_deltas:
            label = f"{int(round(delta * 100)):+d}%"
            raw_target = w0 * (1.0 + float(delta))
            clamped = raw_target < 0.0 or raw_target > 1.0
            target = max(0.0, min(1.0, raw_target))
            w_mod = renormalize_weights_oat(norm_w, crit, target)
            sc_mod, _ = weighted_scores(score_matrix, w_mod, missing_policy="strict_error")
            rk_mod = rank_architectures(sc_mod, tie_tolerance=tie_tolerance)
            flipped = rk_mod.winners != base_winners
            rec = {
                "delta_label": label,
                "delta": float(delta),
                "target_weight": target,
                "clamped": clamped,
                "winners": rk_mod.winners,
                "is_tie": rk_mod.is_tie_for_first,
                "margin_to_second": rk_mod.margin_to_second,
                "flipped": flipped,
            }
            discrete_checks.append(rec)
            if flipped:
                flips_by_delta[label].append({"criterion": crit, **rec})

        # Evaluate curve on uniform grid in [0, 1] for plotting
        grid_t = [i / max(1, grid_points - 1) for i in range(grid_points)]
        grid_scores = {vid: [lines[vid][0] + lines[vid][1] * t for t in grid_t] for vid in vids}

        # Minimum absolute/relative shift from w0 needed to cause a winner change
        dist_down = (w0 - stab_lo) if stab_lo > 1e-12 else None
        dist_up = (stab_hi - w0) if stab_hi < 1.0 - 1e-12 else None
        min_abs_flip = min((d for d in (dist_down, dist_up) if d is not None), default=None)
        min_rel_flip_pct = (100.0 * min_abs_flip / w0) if (min_abs_flip is not None and w0 > 1e-12) else None

        per_criterion[crit] = {
            "criterion": crit,
            "baseline_weight": w0,
            "stability_interval": [stab_lo, stab_hi],
            "min_abs_shift_to_flip": min_abs_flip,
            "min_rel_shift_to_flip_pct": min_rel_flip_pct,
            "segments": segments,
            "crossovers": crossovers,
            "discrete_checks": discrete_checks,
            "curve_grid_weights": grid_t,
            "curve_grid_scores": grid_scores,
        }

    return {
        "baseline_winners": base_winners,
        "baseline_scores": base_rank.scores,
        "tie_tolerance": tie_tolerance,
        "per_criterion": per_criterion,
        "crossover_points": sorted(all_crossover_points, key=lambda x: (x["criterion"], x["crossover_weight"])),
        "flips_by_delta": flips_by_delta,
        "any_flip_within_pm25": bool(flips_by_delta.get("-25%") or flips_by_delta.get("+25%")),
        "any_flip_within_pm50": bool(flips_by_delta.get("-50%") or flips_by_delta.get("+50%")),
        "any_flip_in_full_0_1": len(all_crossover_points) > 0,
    }
