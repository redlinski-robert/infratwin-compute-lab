"""Multi-criteria decision matrix normalization, scoring, tie-aware ranking & diagnostics.

Guarantees:
- Full float64 precision throughout normalization and scoring (zero premature rounding).
- Explicit provenance tags per criterion: measured, modeled, estimated, expert.
- Missing measurements never inflate a variant's score (strict_error, worst_bound, or exclude_variant).
- Order-independent ranking with configurable numerical tie tolerance and co-winner reporting.
- Criterion correlation diagnostics to expose potential double-counting or redundancy.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal, Mapping, Sequence

import numpy as np

from analysis.validation import MetricStatus, Observation, classify_numeric, is_valid_number, validate_weights


@dataclass(frozen=True)
class CriterionSpec:
    """Declarative specification of a single decision criterion."""

    code: str
    name: str
    direction: Literal["maximize", "minimize"]
    provenance: Literal["measured", "modeled", "estimated", "expert"]
    unit: str = ""
    normalization: Literal["log_minmax", "linear_minmax", "piecewise_linear", "rank", "score_direct"] = "score_direct"
    scale_min: float = 1.0
    scale_max: float = 5.0
    bounds: tuple[float, float] | None = None
    anchors: tuple[tuple[float, float], ...] | None = None
    uncertainty_half_width: float = 0.0
    equal_value_score: float | None = None

    def __post_init__(self) -> None:
        if self.direction not in ("maximize", "minimize"):
            raise ValueError(f"Invalid optimization direction '{self.direction}' for criterion '{self.code}'.")
        if self.scale_max <= self.scale_min:
            raise ValueError(f"scale_max ({self.scale_max}) must exceed scale_min ({self.scale_min}).")
        if self.uncertainty_half_width < 0.0 or not is_valid_number(self.uncertainty_half_width):
            raise ValueError(f"Invalid uncertainty_half_width: {self.uncertainty_half_width}")


@dataclass(frozen=True)
class RankingResult:
    """Order-independent ranking result with explicit tie tiers and co-winners."""

    scores: dict[str, float]
    tiers: list[dict[str, Any]]
    winners: list[str]
    is_tie_for_first: bool
    margin_to_second: float | None
    tie_tolerance: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "scores": dict(self.scores),
            "tiers": list(self.tiers),
            "winners": list(self.winners),
            "is_tie_for_first": self.is_tie_for_first,
            "margin_to_second": self.margin_to_second,
            "tie_tolerance": self.tie_tolerance,
        }


def _extract_observation(raw: Observation | float | None) -> Observation:
    if isinstance(raw, Observation):
        return raw
    return classify_numeric(raw)


def _piecewise_linear(val: float, anchors: Sequence[tuple[float, float]], scale_min: float, scale_max: float) -> float:
    if len(anchors) < 2:
        raise ValueError("piecewise_linear requires at least 2 anchor points.")
    sorted_a = sorted((float(x), float(y)) for x, y in anchors)
    for i in range(len(sorted_a) - 1):
        if sorted_a[i + 1][0] <= sorted_a[i][0]:
            raise ValueError(f"piecewise_linear anchors must have strictly increasing x values: {sorted_a}")
    if val <= sorted_a[0][0]:
        out = sorted_a[0][1]
    elif val >= sorted_a[-1][0]:
        out = sorted_a[-1][1]
    else:
        out = sorted_a[-1][1]
        for (x0, y0), (x1, y1) in zip(sorted_a, sorted_a[1:]):
            if x0 <= val <= x1:
                t = (val - x0) / (x1 - x0)
                out = y0 + t * (y1 - y0)
                break
    return max(scale_min, min(scale_max, out))


def normalize_criterion_values(
    raw_by_variant: Mapping[str, Observation | float | None],
    spec: CriterionSpec,
    *,
    method_override: str | None = None,
    log_floor: float = 1e-6,
) -> dict[str, Observation]:
    """Normalize raw metric values for a single criterion onto [scale_min, scale_max].

    Preserves missing/failed/invalid Observation statuses (never coerces missing to 0.0).
    Returns full float64 precision without intermediate rounding.
    """
    method = method_override or spec.normalization
    if spec.direction not in ("maximize", "minimize"):
        raise ValueError(f"Invalid optimization direction '{spec.direction}'.")

    obs_map = {vid: _extract_observation(v) for vid, v in raw_by_variant.items()}
    valid_ids = sorted(vid for vid, o in obs_map.items() if o.is_ok and o.value is not None)
    if not valid_ids:
        return obs_map

    vals = {vid: float(obs_map[vid].value) for vid in valid_ids}  # type: ignore[arg-type]
    lo_s, hi_s = spec.scale_min, spec.scale_max
    span_s = hi_s - lo_s
    eq_score = spec.equal_value_score if spec.equal_value_score is not None else 0.5 * (lo_s + hi_s)

    out: dict[str, Observation] = {vid: obs for vid, obs in obs_map.items() if not obs.is_ok}

    if method == "score_direct":
        for vid in valid_ids:
            v = vals[vid]
            if v < lo_s - 1e-12 or v > hi_s + 1e-12:
                out[vid] = Observation(None, MetricStatus.INVALID, unit=spec.unit, note=f"score {v} outside [{lo_s}, {hi_s}]")
            else:
                out[vid] = Observation(max(lo_s, min(hi_s, v)), MetricStatus.OK, unit="score")
        return out

    if method == "piecewise_linear":
        if not spec.anchors:
            raise ValueError(f"Criterion '{spec.code}' uses piecewise_linear without anchors.")
        for vid in valid_ids:
            sc = _piecewise_linear(vals[vid], spec.anchors, lo_s, hi_s)
            out[vid] = Observation(sc, MetricStatus.OK, unit="score")
        return out

    if method == "rank":
        # Average rank normalization (handles ties cleanly and order-independently)
        n = len(valid_ids)
        if n == 1:
            out[valid_ids[0]] = Observation(eq_score, MetricStatus.OK, unit="score")
            return out
        arr = np.array([vals[vid] for vid in valid_ids], dtype=np.float64)
        directed = arr if spec.direction == "maximize" else -arr
        # Compute average ranks in [0, n-1] where higher directed value gets higher rank
        ranks = np.empty(n, dtype=np.float64)
        for i in range(n):
            lt = float(np.sum(directed < directed[i] - 1e-12))
            eq = float(np.sum(np.abs(directed - directed[i]) <= 1e-12))
            ranks[i] = lt + 0.5 * (eq - 1.0)
        if np.max(directed) - np.min(directed) <= 1e-12:
            for vid in valid_ids:
                out[vid] = Observation(eq_score, MetricStatus.OK, unit="score")
        else:
            for idx, vid in enumerate(valid_ids):
                sc = lo_s + span_s * (float(ranks[idx]) / (n - 1.0))
                out[vid] = Observation(max(lo_s, min(hi_s, sc)), MetricStatus.OK, unit="score")
        return out

    if method == "linear_minmax":
        vmin = spec.bounds[0] if spec.bounds is not None else min(vals.values())
        vmax = spec.bounds[1] if spec.bounds is not None else max(vals.values())
        if vmax <= vmin + 1e-15:
            for vid in valid_ids:
                out[vid] = Observation(eq_score, MetricStatus.OK, unit="score")
            return out
        for vid in valid_ids:
            t = (vals[vid] - vmin) / (vmax - vmin)
            if spec.direction == "minimize":
                t = 1.0 - t
            sc = max(lo_s, min(hi_s, lo_s + span_s * t))
            out[vid] = Observation(sc, MetricStatus.OK, unit="score")
        return out

    if method == "log_minmax":
        vmin = spec.bounds[0] if spec.bounds is not None else min(vals.values())
        vmax = spec.bounds[1] if spec.bounds is not None else max(vals.values())
        if vmin < 0.0:
            raise ValueError(f"log_minmax requires non-negative values for '{spec.code}', got min={vmin}.")
        lmin = math.log10(max(vmin, log_floor))
        lmax = math.log10(max(vmax, log_floor))
        if lmax <= lmin + 1e-15:
            for vid in valid_ids:
                out[vid] = Observation(eq_score, MetricStatus.OK, unit="score")
            return out
        for vid in valid_ids:
            lv = math.log10(max(vals[vid], log_floor))
            t = (lv - lmin) / (lmax - lmin)
            if spec.direction == "minimize":
                t = 1.0 - t
            sc = max(lo_s, min(hi_s, lo_s + span_s * t))
            out[vid] = Observation(sc, MetricStatus.OK, unit="score")
        return out

    raise ValueError(f"Unsupported normalization method '{method}'.")


def weighted_scores(
    score_matrix: Mapping[str, Mapping[str, Observation | float | None]],
    weights: Mapping[str, float],
    *,
    missing_policy: Literal["strict_error", "worst_bound", "exclude_variant"] = "strict_error",
    scale_min: float = 1.0,
) -> tuple[dict[str, float], dict[str, list[dict[str, Any]]]]:
    """Compute full-precision weighted scores with strict missing-data guarantees.

    Missing values NEVER increase an architecture's score:
    - strict_error: raise ValueError on any missing/failed/invalid criterion
    - worst_bound: substitute scale_min (strict lower bound of scale) and record imputation
    - exclude_variant: exclude variant from scored pool and record missing criteria
    """
    if not score_matrix:
        raise ValueError("score_matrix must not be empty.")
    norm_w = validate_weights(weights, normalize=True)
    criteria = sorted(norm_w.keys())

    totals: dict[str, float] = {}
    flagged: dict[str, list[dict[str, Any]]] = {}

    for vid in sorted(score_matrix.keys()):
        row = score_matrix[vid]
        missing_entries: list[dict[str, Any]] = []
        values_for_variant: dict[str, float] = {}
        for crit in criteria:
            obs = _extract_observation(row.get(crit))
            if obs.is_ok and obs.value is not None:
                values_for_variant[crit] = float(obs.value)
            else:
                missing_entries.append({"criterion": crit, "status": obs.status.value, "note": obs.note})

        if missing_entries:
            if missing_policy == "strict_error":
                raise ValueError(f"Variant '{vid}' has invalid/missing criteria: {missing_entries}")
            flagged[vid] = missing_entries
            if missing_policy == "exclude_variant":
                continue
            if missing_policy == "worst_bound":
                for entry in missing_entries:
                    values_for_variant[entry["criterion"]] = float(scale_min)
            else:
                raise ValueError(f"Unsupported missing_policy: '{missing_policy}'")

        # Stable summation in canonical criterion order (independent of input dict ordering)
        totals[vid] = math.fsum(norm_w[c] * values_for_variant[c] for c in criteria)

    return totals, flagged


def rank_architectures(
    scores: Mapping[str, float],
    *,
    tie_tolerance: float = 1e-9,
) -> RankingResult:
    """Rank architectures independently of input ordering with explicit tie grouping."""
    if not scores:
        raise ValueError("Cannot rank an empty scores mapping.")
    if tie_tolerance < 0.0 or not is_valid_number(tie_tolerance):
        raise ValueError(f"tie_tolerance must be finite and non-negative, got {tie_tolerance}.")

    for vid, sc in scores.items():
        if not is_valid_number(sc):
            raise ValueError(f"Non-finite score for '{vid}': {sc!r}")

    # Canonical descending score order; alphabetical tie-break affects ONLY display list order,
    # never tier membership or rank assignment.
    ordered = sorted(((float(sc), vid) for vid, sc in scores.items()), key=lambda t: (-t[0], t[1]))

    tiers: list[dict[str, Any]] = []
    idx = 0
    n = len(ordered)
    while idx < n:
        rank_num = idx + 1  # standard competition ranking (1, 1, 3, ...)
        tier_top = ordered[idx][0]
        members: list[str] = []
        member_scores: dict[str, float] = {}
        while idx < n and (tier_top - ordered[idx][0]) <= tie_tolerance:
            sc_i, vid_i = ordered[idx]
            members.append(vid_i)
            member_scores[vid_i] = sc_i
            idx += 1
        members.sort()
        tiers.append(
            {
                "rank": rank_num,
                "members": members,
                "scores": {m: member_scores[m] for m in members},
                "max_score": tier_top,
                "min_score": min(member_scores.values()),
                "is_tie": len(members) > 1,
            }
        )

    winners = list(tiers[0]["members"])
    if n == 1:
        margin: float | None = None
    elif len(tiers) == 1:
        margin = 0.0
    else:
        margin = tiers[0]["min_score"] - tiers[1]["max_score"]

    canonical_scores = {vid: float(scores[vid]) for _, vid in ordered}
    return RankingResult(
        scores=canonical_scores,
        tiers=tiers,
        winners=winners,
        is_tie_for_first=len(winners) > 1,
        margin_to_second=margin,
        tie_tolerance=tie_tolerance,
    )


def _spearman_rank(x: np.ndarray) -> np.ndarray:
    """Average-rank transform for Spearman correlation without SciPy."""
    n = x.size
    ranks = np.empty(n, dtype=np.float64)
    for i in range(n):
        lt = float(np.sum(x < x[i] - 1e-12))
        eq = float(np.sum(np.abs(x - x[i]) <= 1e-12))
        ranks[i] = lt + 0.5 * (eq - 1.0)
    return ranks


def compute_criterion_correlations(
    score_matrix: Mapping[str, Mapping[str, float]],
    criteria: Sequence[str],
    *,
    high_corr_threshold: float = 0.85,
) -> dict[str, Any]:
    """Compute pairwise Pearson & Spearman correlations across criteria to flag redundancy."""
    vids = sorted(score_matrix.keys())
    k = len(criteria)
    mat = np.array([[float(score_matrix[v][c]) for c in criteria] for v in vids], dtype=np.float64)

    pearson: dict[str, dict[str, float | None]] = {c: {} for c in criteria}
    spearman: dict[str, dict[str, float | None]] = {c: {} for c in criteria}
    flagged_pairs: list[dict[str, Any]] = []

    for i in range(k):
        xi = mat[:, i]
        rxi = _spearman_rank(xi)
        for j in range(k):
            xj = mat[:, j]
            rxj = _spearman_rank(xj)
            if np.std(xi) <= 1e-12 or np.std(xj) <= 1e-12:
                pr: float | None = None
                sr: float | None = None
            else:
                pr = float(np.corrcoef(xi, xj)[0, 1])
                sr = float(np.corrcoef(rxi, rxj)[0, 1])
            pearson[criteria[i]][criteria[j]] = pr
            spearman[criteria[i]][criteria[j]] = sr
            if j > i and pr is not None and abs(pr) >= high_corr_threshold:
                flagged_pairs.append(
                    {
                        "criterion_a": criteria[i],
                        "criterion_b": criteria[j],
                        "pearson_r": pr,
                        "spearman_rho": sr,
                    }
                )

    flagged_pairs.sort(key=lambda item: -abs(float(item["pearson_r"])))
    return {
        "n_variants": len(vids),
        "criteria": list(criteria),
        "high_corr_threshold": high_corr_threshold,
        "pearson": pearson,
        "spearman": spearman,
        "highly_correlated_pairs": flagged_pairs,
    }


def evaluate_decision_matrix(
    score_matrix: Mapping[str, Mapping[str, Observation | float | None]],
    weights: Mapping[str, float],
    *,
    criteria_specs: Sequence[CriterionSpec] | None = None,
    profiles: Mapping[str, Mapping[str, float]] | None = None,
    tie_tolerance: float = 1e-9,
    missing_policy: Literal["strict_error", "worst_bound", "exclude_variant"] = "strict_error",
    scale_min: float = 1.0,
) -> dict[str, Any]:
    """Full decision matrix evaluation: baseline ranking, profiles, provenance & correlations."""
    base_scores, flagged = weighted_scores(
        score_matrix,
        weights,
        missing_policy=missing_policy,
        scale_min=scale_min,
    )
    if not base_scores:
        raise ValueError("No eligible variants remain after applying missing_policy.")
    base_rank = rank_architectures(base_scores, tie_tolerance=tie_tolerance)

    profile_out: dict[str, Any] = {}
    if profiles:
        for pname, pw in profiles.items():
            pscores, _ = weighted_scores(
                score_matrix,
                pw,
                missing_policy=missing_policy,
                scale_min=scale_min,
            )
            prank = rank_architectures(pscores, tie_tolerance=tie_tolerance)
            profile_out[pname] = prank.to_dict()

    # Build clean numeric submatrix for correlation diagnostics
    criteria_list = [c.code for c in criteria_specs] if criteria_specs else sorted(weights.keys())
    clean_mat: dict[str, dict[str, float]] = {}
    for vid in sorted(base_scores.keys()):
        clean_mat[vid] = {}
        for c in criteria_list:
            obs = _extract_observation(score_matrix[vid].get(c))
            clean_mat[vid][c] = float(obs.value) if (obs.is_ok and obs.value is not None) else float(scale_min)

    corr = compute_criterion_correlations(clean_mat, criteria_list) if len(clean_mat) >= 3 else None

    provenance_summary: dict[str, Any] = {}
    if criteria_specs:
        norm_w = validate_weights(weights, normalize=True)
        by_prov: dict[str, list[str]] = {}
        weight_by_prov: dict[str, float] = {}
        for spec in criteria_specs:
            by_prov.setdefault(spec.provenance, []).append(spec.code)
            weight_by_prov[spec.provenance] = weight_by_prov.get(spec.provenance, 0.0) + norm_w.get(spec.code, 0.0)
        provenance_summary = {
            "criteria_by_provenance": by_prov,
            "weight_share_by_provenance": weight_by_prov,
        }

    return {
        "normalized_baseline_weights": validate_weights(weights, normalize=True),
        "baseline_ranking": base_rank.to_dict(),
        "flagged_missing_variants": flagged,
        "profiles": profile_out,
        "criterion_correlations": corr,
        "provenance_summary": provenance_summary,
    }
