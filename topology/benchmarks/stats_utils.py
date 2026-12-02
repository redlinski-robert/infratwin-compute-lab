"""Statistical, Bootstrap CI, Effect Size, Outlier & Fairness Utilities for MSG-BENCH-02 (Section 22)."""
from __future__ import annotations

import math
import random
import statistics
from typing import Any


def pct(sorted_vals: list[float], p: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    idx = min(n - 1, max(0, int(round((p / 100.0) * (n - 1)))))
    return sorted_vals[idx]


def bootstrap_ci(
    vals: list[float],
    *,
    stat: str = "median",
    n_boot: int = 2000,
    seed: int = 20261202,
    alpha: float = 0.05,
) -> tuple[float, float]:
    if not vals:
        return (0.0, 0.0)
    if len(vals) == 1:
        return (round(vals[0], 3), round(vals[0], 3))
    rng = random.Random(seed)
    n = len(vals)
    boots: list[float] = []
    for _ in range(n_boot):
        sample = [vals[rng.randrange(n)] for _ in range(n)]
        if stat == "mean":
            boots.append(sum(sample) / n)
        elif stat == "p95":
            sample.sort()
            boots.append(pct(sample, 95.0))
        else:
            boots.append(statistics.median(sample))
    boots.sort()
    lo = boots[max(0, int(math.floor((alpha / 2.0) * n_boot)))]
    hi = boots[min(n_boot - 1, int(math.ceil((1.0 - alpha / 2.0) * n_boot)) - 1)]
    return (round(lo, 3), round(hi, 3))


def summarize_samples(vals: list[float], *, seed: int = 20261202) -> dict[str, Any]:
    """Full statistical summary including bootstrap 95% CI and flagged (never deleted) outliers."""
    if not vals:
        return {
            "n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None,
            "mean_ms": None, "iqr_ms": None, "cv_pct": None, "ci95_median": None,
            "ci95_p95": None, "outlier_count": 0, "outlier_values": [],
        }
    s = sorted(vals)
    q25 = pct(s, 25.0)
    q50 = pct(s, 50.0)
    q75 = pct(s, 75.0)
    q95 = pct(s, 95.0)
    q99 = pct(s, 99.0)
    iqr = q75 - q25
    mean_v = statistics.mean(s)
    stdev_v = statistics.stdev(s) if len(s) >= 2 else 0.0
    cv_pct = (100.0 * stdev_v / mean_v) if mean_v > 1e-9 else 0.0

    # Flag Tukey 1.5*IQR outliers transparently WITHOUT removing them (Section 22)
    upper_fence = q75 + 1.5 * iqr
    lower_fence = q25 - 1.5 * iqr
    outliers = [round(v, 3) for v in s if v > upper_fence or v < lower_fence]

    return {
        "n": len(s),
        "p50_ms": round(q50, 3),
        "p95_ms": round(q95, 3),
        "p99_ms": round(q99, 3),
        "max_ms": round(s[-1], 3),
        "mean_ms": round(mean_v, 3),
        "stdev_ms": round(stdev_v, 3),
        "iqr_ms": round(iqr, 3),
        "cv_pct": round(cv_pct, 2),
        "ci95_median": list(bootstrap_ci(s, stat="median", seed=seed)),
        "ci95_p95": list(bootstrap_ci(s, stat="p95", seed=seed + 1)),
        "outlier_count": len(outliers),
        "outlier_values": outliers[:10],
    }


def cliffs_delta(a: list[float], b: list[float]) -> float:
    """Non-parametric effect size Cliff's delta in [-1, 1] (>0 means a tends to exceed b)."""
    if not a or not b:
        return 0.0
    gt = 0
    lt = 0
    for x in a:
        for y in b:
            if x > y:
                gt += 1
            elif x < y:
                lt += 1
    return round((gt - lt) / (len(a) * len(b)), 4)


def jains_fairness_index(values: list[float]) -> float:
    """Compute Jain's fairness index J(x) = (sum x_i)^2 / (n * sum x_i^2) in [1/n, 1]."""
    clean = [max(0.0, float(v)) for v in values]
    n = len(clean)
    if n == 0:
        return 1.0
    s1 = sum(clean)
    s2 = sum(v * v for v in clean)
    if s2 <= 1e-12:
        return 1.0
    return round((s1 * s1) / (n * s2), 4)
