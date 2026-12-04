"""Statistical methods: quantiles, Bootstrap CIs, Cliff's Delta, dependence & binomial CIs.

Design rules:
- Zero premature rounding on intermediate or returned numeric calculations.
- Missing/empty inputs return None (never fabricated 0.0).
- Supports vectorized NumPy i.i.d. percentile bootstrap, circular block bootstrap
  for serially correlated runs, and hierarchical group/cluster bootstrap.
- Outliers are flagged via Tukey 1.5*IQR without removal; sensitivity statistics
  excluding flagged outliers are reported alongside the full-sample estimate.
"""
from __future__ import annotations

import math
from typing import Any, Callable, Sequence

import numpy as np

from analysis.validation import MetricStatus, clean_numeric_series


def linear_percentile(values: Sequence[float], q: float) -> float | None:
    """Compute percentile q in [0, 100] with standard linear interpolation (Type 7)."""
    if not (0.0 <= q <= 100.0):
        raise ValueError(f"Percentile q must be in [0, 100], got {q}.")
    clean, rejected = clean_numeric_series(values)
    if rejected:
        raise ValueError(f"Invalid observations in linear_percentile: {[r.note for r in rejected[:3]]}")
    if not clean:
        return None
    arr = np.asarray(clean, dtype=np.float64)
    return float(np.percentile(arr, q, method="linear"))


def lag1_autocorrelation(values: Sequence[float]) -> float | None:
    """Sample lag-1 autocorrelation r_1 for detecting serial dependence within a run."""
    clean, rejected = clean_numeric_series(values)
    if rejected:
        raise ValueError(f"Invalid observations in lag1_autocorrelation: {[r.note for r in rejected[:3]]}")
    n = len(clean)
    if n < 4:
        return None
    arr = np.asarray(clean, dtype=np.float64)
    mean_v = float(np.mean(arr))
    centered = arr - mean_v
    denom = float(np.dot(centered, centered))
    if denom <= 1e-18:
        return 0.0
    num = float(np.dot(centered[:-1], centered[1:]))
    return num / denom


def _stat_matrix(samples: np.ndarray, stat: str) -> np.ndarray:
    """Apply a summary statistic along axis=1 of a (n_boot, n) float64 array."""
    if stat == "median":
        return np.median(samples, axis=1)
    if stat == "mean":
        return np.mean(samples, axis=1)
    if stat == "p95":
        return np.percentile(samples, 95.0, axis=1, method="linear")
    if stat == "p99":
        return np.percentile(samples, 99.0, axis=1, method="linear")
    raise ValueError(f"Unsupported bootstrap statistic: '{stat}'")


def _sample_indices(
    rng: np.random.Generator,
    n: int,
    n_boot: int,
    block_size: int | None,
) -> np.ndarray:
    """Draw bootstrap index matrix of shape (n_boot, n) (i.i.d. or circular block)."""
    if block_size is None or block_size <= 1 or n <= 2:
        return rng.integers(0, n, size=(n_boot, n))

    b = min(int(block_size), n)
    n_blocks = int(math.ceil(n / b))
    starts = rng.integers(0, n, size=(n_boot, n_blocks))
    offsets = np.arange(b, dtype=np.int64)[None, None, :]
    idx = (starts[:, :, None] + offsets) % n
    return idx.reshape(n_boot, n_blocks * b)[:, :n]


def bootstrap_ci(
    values: Sequence[float],
    *,
    stat: str = "median",
    confidence_level: float = 0.95,
    n_boot: int = 2000,
    seed: int = 20261204,
    block_size: int | None = None,
) -> dict[str, Any]:
    """Vectorized percentile bootstrap confidence interval (i.i.d. or circular block)."""
    if not (0.0 < confidence_level < 1.0):
        raise ValueError(f"confidence_level must be in (0, 1), got {confidence_level}.")
    if n_boot <= 0:
        raise ValueError(f"n_boot must be positive, got {n_boot}.")

    clean, rejected = clean_numeric_series(values)
    if rejected:
        raise ValueError(f"Invalid observations in bootstrap_ci: {[r.note for r in rejected[:3]]}")
    n = len(clean)
    if n == 0:
        return {
            "status": MetricStatus.MISSING.value,
            "n": 0,
            "stat": stat,
            "estimate": None,
            "ci_low": None,
            "ci_high": None,
            "bootstrap_se": None,
            "method": "missing",
        }

    arr = np.asarray(clean, dtype=np.float64)
    est = float(_stat_matrix(arr[None, :], stat)[0])
    if n == 1:
        return {
            "status": MetricStatus.OK.value,
            "n": 1,
            "stat": stat,
            "estimate": est,
            "ci_low": est,
            "ci_high": est,
            "bootstrap_se": 0.0,
            "method": "degenerate_single_observation",
            "small_sample_warning": True,
        }

    rng = np.random.default_rng(seed)
    idx = _sample_indices(rng, n, n_boot, block_size)
    boots = _stat_matrix(arr[idx], stat)

    alpha = 1.0 - confidence_level
    lo = float(np.percentile(boots, 100.0 * (alpha / 2.0), method="linear"))
    hi = float(np.percentile(boots, 100.0 * (1.0 - alpha / 2.0), method="linear"))
    se = float(np.std(boots, ddof=1)) if n_boot > 1 else 0.0

    return {
        "status": MetricStatus.OK.value,
        "n": n,
        "stat": stat,
        "estimate": est,
        "ci_low": lo,
        "ci_high": hi,
        "bootstrap_se": se,
        "n_boot": n_boot,
        "confidence_level": confidence_level,
        "block_size": int(block_size) if (block_size and block_size > 1) else 1,
        "method": "circular_block_bootstrap" if (block_size and block_size > 1) else "iid_percentile_bootstrap",
        "small_sample_warning": n < 10,
    }


def group_bootstrap_ci(
    groups: Sequence[Sequence[float]],
    *,
    stat: str = "median",
    confidence_level: float = 0.95,
    n_boot: int = 2000,
    seed: int = 20261204,
    two_stage: bool = True,
) -> dict[str, Any]:
    """Hierarchical cluster/group bootstrap preserving run-level dependence.

    Resamples entire experimental groups/runs with replacement; when two_stage=True,
    also resamples observations within each selected group.
    """
    cleaned_groups: list[np.ndarray] = []
    for g in groups:
        vals, rejected = clean_numeric_series(g)
        if rejected:
            raise ValueError(f"Invalid observations in group_bootstrap_ci: {[r.note for r in rejected[:3]]}")
        if vals:
            cleaned_groups.append(np.asarray(vals, dtype=np.float64))

    g_count = len(cleaned_groups)
    if g_count == 0:
        return {
            "status": MetricStatus.MISSING.value,
            "n_groups": 0,
            "total_n": 0,
            "estimate": None,
            "ci_low": None,
            "ci_high": None,
        }

    pooled = np.concatenate(cleaned_groups)
    est = float(_stat_matrix(pooled[None, :], stat)[0])
    if g_count == 1:
        return {
            "status": MetricStatus.OK.value,
            "n_groups": 1,
            "total_n": int(pooled.size),
            "estimate": est,
            "ci_low": est,
            "ci_high": est,
            "method": "degenerate_single_group",
            "small_sample_warning": True,
        }

    rng = np.random.default_rng(seed)
    boots = np.empty(n_boot, dtype=np.float64)
    for i in range(n_boot):
        chosen_idx = rng.integers(0, g_count, size=g_count)
        parts = []
        for gi in chosen_idx:
            g_arr = cleaned_groups[int(gi)]
            if two_stage and g_arr.size > 1:
                parts.append(g_arr[rng.integers(0, g_arr.size, size=g_arr.size)])
            else:
                parts.append(g_arr)
        sample = np.concatenate(parts)
        boots[i] = float(_stat_matrix(sample[None, :], stat)[0])

    alpha = 1.0 - confidence_level
    return {
        "status": MetricStatus.OK.value,
        "n_groups": g_count,
        "total_n": int(pooled.size),
        "stat": stat,
        "estimate": est,
        "ci_low": float(np.percentile(boots, 100.0 * (alpha / 2.0), method="linear")),
        "ci_high": float(np.percentile(boots, 100.0 * (1.0 - alpha / 2.0), method="linear")),
        "bootstrap_se": float(np.std(boots, ddof=1)) if n_boot > 1 else 0.0,
        "method": "two_stage_cluster_bootstrap" if two_stage else "cluster_bootstrap",
        "small_sample_warning": g_count < 10,
    }


def cliffs_delta(
    a: Sequence[float],
    b: Sequence[float],
    *,
    compute_ci: bool = False,
    confidence_level: float = 0.95,
    n_boot: int = 1000,
    seed: int = 20261204,
) -> dict[str, Any]:
    """Exact vectorized Cliff's Delta non-parametric effect size in [-1, 1].

    Positive delta means sample A tends to have larger values than sample B.
    Uses Romano et al. (2006) magnitude thresholds: 0.147 / 0.33 / 0.474.
    """
    ca, ra = clean_numeric_series(a)
    cb, rb = clean_numeric_series(b)
    if ra or rb:
        raise ValueError("Invalid observations (NaN/Inf/non-numeric) passed to cliffs_delta.")
    if not ca or not cb:
        return {
            "status": MetricStatus.MISSING.value,
            "n_a": len(ca),
            "n_b": len(cb),
            "delta": None,
            "magnitude": "N/A",
            "p_a_gt_b": None,
            "p_a_lt_b": None,
            "p_tie": None,
        }

    arr_a = np.asarray(ca, dtype=np.float64)
    arr_b = np.asarray(cb, dtype=np.float64)
    total = arr_a.size * arr_b.size
    diff = arr_a[:, None] - arr_b[None, :]
    gt = int(np.sum(diff > 0.0))
    lt = int(np.sum(diff < 0.0))
    ties = total - gt - lt
    delta = (gt - lt) / total

    ad = abs(delta)
    if ad < 0.147:
        mag = "negligible"
    elif ad < 0.33:
        mag = "small"
    elif ad < 0.474:
        mag = "medium"
    else:
        mag = "large"

    out: dict[str, Any] = {
        "status": MetricStatus.OK.value,
        "n_a": int(arr_a.size),
        "n_b": int(arr_b.size),
        "delta": float(delta),
        "magnitude": mag,
        "p_a_gt_b": float(gt / total),
        "p_a_lt_b": float(lt / total),
        "p_tie": float(ties / total),
    }

    if compute_ci:
        rng = np.random.default_rng(seed)
        boots = np.empty(n_boot, dtype=np.float64)
        for i in range(n_boot):
            sa = arr_a[rng.integers(0, arr_a.size, size=arr_a.size)]
            sb = arr_b[rng.integers(0, arr_b.size, size=arr_b.size)]
            d_mat = sa[:, None] - sb[None, :]
            boots[i] = (np.sum(d_mat > 0.0) - np.sum(d_mat < 0.0)) / total
        alpha = 1.0 - confidence_level
        out["ci_low"] = float(np.percentile(boots, 100.0 * (alpha / 2.0), method="linear"))
        out["ci_high"] = float(np.percentile(boots, 100.0 * (1.0 - alpha / 2.0), method="linear"))

    return out


def summarize_distribution(
    values: Sequence[float] | None,
    *,
    confidence_level: float = 0.95,
    n_boot: int = 2000,
    seed: int = 20261204,
    block_size: int | None = None,
) -> dict[str, Any]:
    """Comprehensive full-precision statistical summary with dependence and outlier diagnostics."""
    if values is None:
        return {
            "status": MetricStatus.MISSING.value,
            "n": 0,
            "p50": None,
            "p95": None,
            "p99": None,
            "mean": None,
            "stdev": None,
            "iqr": None,
            "cv_pct": None,
            "ci_median": None,
            "ci_median_block": None,
            "outliers": {"count": 0, "indices": [], "values": []},
        }

    clean, rejected = clean_numeric_series(values)
    if rejected:
        raise ValueError(f"Invalid observations in summarize_distribution: {[r.note for r in rejected[:3]]}")
    n = len(clean)
    if n == 0:
        return {
            "status": MetricStatus.MISSING.value,
            "n": 0,
            "p50": None,
            "p95": None,
            "p99": None,
            "mean": None,
            "stdev": None,
            "iqr": None,
            "cv_pct": None,
            "ci_median": None,
            "ci_median_block": None,
            "outliers": {"count": 0, "indices": [], "values": []},
        }

    arr = np.asarray(clean, dtype=np.float64)
    q25 = float(np.percentile(arr, 25.0, method="linear"))
    q50 = float(np.percentile(arr, 50.0, method="linear"))
    q75 = float(np.percentile(arr, 75.0, method="linear"))
    q95 = float(np.percentile(arr, 95.0, method="linear"))
    q99 = float(np.percentile(arr, 99.0, method="linear"))
    iqr = q75 - q25
    mean_v = float(np.mean(arr))
    stdev_v = float(np.std(arr, ddof=1)) if n >= 2 else None
    cv_pct = (100.0 * stdev_v / mean_v) if (stdev_v is not None and abs(mean_v) > 1e-12) else None

    # Tukey 1.5*IQR outlier flagging (never deleting outliers from primary stats)
    lo_fence = q25 - 1.5 * iqr
    hi_fence = q75 + 1.5 * iqr
    out_mask = (arr < lo_fence) | (arr > hi_fence)
    out_idx = [int(i) for i in np.nonzero(out_mask)[0]]
    out_vals = [float(arr[i]) for i in out_idx]
    inliers = arr[~out_mask]
    median_no_out = float(np.median(inliers)) if inliers.size > 0 else None
    mean_no_out = float(np.mean(inliers)) if inliers.size > 0 else None

    # Lag-1 autocorrelation dependence check
    r1 = lag1_autocorrelation(clean)
    bartlett_thr = (2.0 / math.sqrt(n)) if n >= 4 else None
    dep_warn = bool(r1 is not None and bartlett_thr is not None and abs(r1) > bartlett_thr)

    ci_iid = bootstrap_ci(
        clean,
        stat="median",
        confidence_level=confidence_level,
        n_boot=n_boot,
        seed=seed,
        block_size=None,
    )
    auto_block = block_size if block_size is not None else (max(2, int(round(n ** (1.0 / 3.0)))) if n >= 6 else None)
    ci_block = (
        bootstrap_ci(
            clean,
            stat="median",
            confidence_level=confidence_level,
            n_boot=n_boot,
            seed=seed + 17,
            block_size=auto_block,
        )
        if auto_block and auto_block > 1
        else None
    )

    return {
        "status": MetricStatus.OK.value,
        "n": n,
        "min": float(np.min(arr)),
        "q25": q25,
        "p50": q50,
        "q75": q75,
        "p95": q95,
        "p99": q99,
        "max": float(np.max(arr)),
        "mean": mean_v,
        "stdev": stdev_v,
        "iqr": iqr,
        "cv_pct": cv_pct,
        "ci_median": [ci_iid["ci_low"], ci_iid["ci_high"]],
        "ci_median_detail": ci_iid,
        "ci_median_block": [ci_block["ci_low"], ci_block["ci_high"]] if ci_block else None,
        "dependence": {
            "lag1_autocorr": r1,
            "bartlett_threshold": bartlett_thr,
            "dependence_warning": dep_warn,
            "small_sample_warning": n < 10,
        },
        "outliers": {
            "rule": "Tukey 1.5*IQR (flagged only, retained in all primary estimates)",
            "lower_fence": lo_fence,
            "upper_fence": hi_fence,
            "count": len(out_idx),
            "indices": out_idx,
            "values": out_vals,
            "sensitivity_median_without_outliers": median_no_out,
            "sensitivity_mean_without_outliers": mean_no_out,
        },
    }


def bootstrap_relative_reduction(
    baseline_vals: Sequence[float] | None,
    candidate_vals: Sequence[float] | None,
    *,
    confidence_level: float = 0.95,
    n_boot: int = 2000,
    seed: int = 20261204,
    block_size: int | None = None,
) -> dict[str, Any]:
    """Compare baseline (e.g. Python) vs candidate (e.g. C#) with bootstrap CI & Cliff's Delta."""
    if baseline_vals is None or candidate_vals is None:
        return {
            "status": MetricStatus.MISSING.value,
            "n_baseline": 0,
            "n_candidate": 0,
            "baseline_p50": None,
            "candidate_p50": None,
            "speedup": None,
            "abs_diff": None,
            "abs_ci": None,
            "rel_pct": None,
            "rel_ci": None,
            "ci_excludes_zero": None,
            "cliffs_delta": None,
            "cliffs_magnitude": "N/A",
        }

    cb, rb = clean_numeric_series(baseline_vals)
    cc, rc = clean_numeric_series(candidate_vals)
    if rb or rc:
        raise ValueError("Invalid observations passed to bootstrap_relative_reduction.")
    if not cb or not cc:
        return {
            "status": MetricStatus.MISSING.value,
            "n_baseline": len(cb),
            "n_candidate": len(cc),
            "baseline_p50": None,
            "candidate_p50": None,
            "speedup": None,
            "abs_diff": None,
            "abs_ci": None,
            "rel_pct": None,
            "rel_ci": None,
            "ci_excludes_zero": None,
            "cliffs_delta": None,
            "cliffs_magnitude": "N/A",
        }

    ab = np.asarray(cb, dtype=np.float64)
    ac = np.asarray(cc, dtype=np.float64)
    med_b = float(np.median(ab))
    med_c = float(np.median(ac))
    abs_diff = med_b - med_c
    rel_pct = (100.0 * abs_diff / med_b) if abs(med_b) > 1e-12 else None
    speedup = (med_b / med_c) if abs(med_c) > 1e-12 else None

    rng = np.random.default_rng(seed)
    idx_b = _sample_indices(rng, ab.size, n_boot, block_size)
    idx_c = _sample_indices(rng, ac.size, n_boot, block_size)
    mb = np.median(ab[idx_b], axis=1)
    mc = np.median(ac[idx_c], axis=1)
    abs_boots = mb - mc

    alpha = 1.0 - confidence_level
    lo_q = 100.0 * (alpha / 2.0)
    hi_q = 100.0 * (1.0 - alpha / 2.0)
    abs_ci = [
        float(np.percentile(abs_boots, lo_q, method="linear")),
        float(np.percentile(abs_boots, hi_q, method="linear")),
    ]

    valid_rel_mask = np.abs(mb) > 1e-12
    if np.any(valid_rel_mask):
        rel_boots = 100.0 * (mb[valid_rel_mask] - mc[valid_rel_mask]) / mb[valid_rel_mask]
        rel_ci = [
            float(np.percentile(rel_boots, lo_q, method="linear")),
            float(np.percentile(rel_boots, hi_q, method="linear")),
        ]
        ci_excl_zero = bool(rel_ci[0] > 0.0 or rel_ci[1] < 0.0)
    else:
        rel_ci = None
        ci_excl_zero = None

    cd = cliffs_delta(cb, cc)
    return {
        "status": MetricStatus.OK.value,
        "n_baseline": int(ab.size),
        "n_candidate": int(ac.size),
        "baseline_p50": med_b,
        "candidate_p50": med_c,
        "speedup": speedup,
        "abs_diff": abs_diff,
        "abs_ci": abs_ci,
        "rel_pct": rel_pct,
        "rel_ci": rel_ci,
        "ci_excludes_zero": ci_excl_zero,
        "cliffs_delta": cd["delta"],
        "cliffs_magnitude": cd["magnitude"],
        "small_sample_warning": bool(ab.size < 10 or ac.size < 10),
    }


def _normal_z(confidence_level: float) -> float:
    """Inverse standard normal quantile z_{1 - alpha/2} via Acklam rational approximation."""
    p = 0.5 + confidence_level / 2.0
    if not (0.5 < p < 1.0):
        raise ValueError(f"Invalid confidence_level: {confidence_level}")
    # Peter John Acklam high-accuracy rational approximation (rel error < 1.15e-9)
    a = [
        -3.969683028665376e01,
        2.209460984245205e02,
        -2.759285104469687e02,
        1.383577518672690e02,
        -3.066479806614716e01,
        2.506628277459239e00,
    ]
    b = [
        -5.447609879822406e01,
        1.615858368580409e02,
        -1.556989798598866e02,
        6.680131188771972e01,
        -1.328068155288572e01,
    ]
    c = [
        -7.784894002430293e-03,
        -3.223964580411365e-01,
        -2.400758277161838e00,
        -2.549732539343734e00,
        4.374664141464968e00,
        2.938163982698783e00,
    ]
    d = [
        7.784695709041462e-03,
        3.224671290700398e-01,
        2.445134137142996e00,
        3.754408661907416e00,
    ]
    p_high = 1.0 - 0.02425
    if p <= p_high:
        q = p - 0.5
        r = q * q
        return (
            (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
            / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0)
        )
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
        (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
    )


def _betacf(a: float, b: float, x: float) -> float:
    """Continued fraction for incomplete beta I_x(a, b) via modified Lentz algorithm."""
    fpmin = 1e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, 201):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 3e-12:
            break
    return h


def _regularized_beta(x: float, a: float, b: float) -> float:
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log(1.0 - x))
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def _beta_quantile(prob: float, a: float, b: float) -> float:
    """Exact Beta(a, b) quantile by monotone bisection on regularized incomplete beta."""
    lo, hi = 0.0, 1.0
    for _ in range(70):
        mid = 0.5 * (lo + hi)
        if _regularized_beta(mid, a, b) < prob:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def mc_proportion_ci(
    successes: float,
    n_trials: int,
    *,
    confidence_level: float = 0.95,
) -> dict[str, Any]:
    """Compute Monte Carlo win rate, MCSE, Wilson score CI, and Clopper-Pearson exact CI.

    Note: The CI quantifies Monte Carlo estimation error for the decision model under its
    specified assumptions, not the probability that an architecture is objectively optimal
    in production.
    """
    if n_trials <= 0:
        raise ValueError(f"n_trials must be positive, got {n_trials}.")
    if successes < 0.0 or successes > n_trials + 1e-9:
        raise ValueError(f"successes ({successes}) must lie in [0, {n_trials}].")

    s = min(max(float(successes), 0.0), float(n_trials))
    p = s / n_trials
    mcse = math.sqrt(max(0.0, p * (1.0 - p)) / n_trials)
    z = _normal_z(confidence_level)
    z2 = z * z
    denom = 1.0 + z2 / n_trials
    center = (p + z2 / (2.0 * n_trials)) / denom
    half = (z / denom) * math.sqrt((p * (1.0 - p) / n_trials) + (z2 / (4.0 * n_trials * n_trials)))
    wilson_lo = max(0.0, center - half)
    wilson_hi = min(1.0, center + half)

    alpha = 1.0 - confidence_level
    # Exact Clopper-Pearson applies strictly to integer counts; use rounded count when s is fractional tie share
    k_int = int(round(s))
    cp_lo = 0.0 if k_int <= 0 else _beta_quantile(alpha / 2.0, float(k_int), float(n_trials - k_int + 1))
    cp_hi = 1.0 if k_int >= n_trials else _beta_quantile(1.0 - alpha / 2.0, float(k_int + 1), float(n_trials - k_int))

    return {
        "rate": p,
        "mcse": mcse,
        "wilson_ci": [wilson_lo, wilson_hi],
        "clopper_pearson_ci": [cp_lo, cp_hi],
        "n_trials": n_trials,
        "confidence_level": confidence_level,
    }
