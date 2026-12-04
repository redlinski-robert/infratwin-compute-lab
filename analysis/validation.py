"""Missing-data classification, numeric validation, and weight contract checks.

Explicitly distinguishes five metric states so missing or failed benchmark
measurements are never silently coerced into 0.0 and can never inflate an
architecture's score:
- OK: valid finite numeric observation (including a real measured 0.0)
- MISSING: absent key, None, or empty measurement list
- FAILED: execution failure (OOM, timeout, runtime error, resource limit)
- NOT_APPLICABLE: metric does not apply to a given variant/configuration
- INVALID: NaN, +/-Infinity, boolean, non-numeric, or out-of-domain value
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Mapping, Sequence


class MetricStatus(str, Enum):
    OK = "OK"
    MISSING = "MISSING"
    FAILED = "FAILED"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    INVALID = "INVALID"


@dataclass(frozen=True)
class Observation:
    """Single classified metric observation with explicit provenance and unit."""

    value: float | None
    status: MetricStatus
    unit: str = ""
    note: str = ""

    @property
    def is_ok(self) -> bool:
        return self.status == MetricStatus.OK and self.value is not None

    def to_float_or_nan(self) -> float:
        return float(self.value) if self.is_ok else float("nan")

    def to_dict(self) -> dict[str, Any]:
        return {
            "value": self.value,
            "status": self.status.value,
            "unit": self.unit,
            "note": self.note,
        }


@dataclass
class ValidationReport:
    """Structured result of required-metric validation across variants."""

    valid: bool
    checked_count: int
    ok_count: int
    issues: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "checked_count": self.checked_count,
            "ok_count": self.ok_count,
            "issue_count": len(self.issues),
            "issues": self.issues,
        }


_FAILURE_STATUS_TOKENS = frozenset(
    {
        "ERROR",
        "TIMEOUT",
        "OOM",
        "FAILED",
        "RESOURCE_LIMIT_EXCEEDED",
        "RESOURCE_LIMIT_EXCEEDED_OR_ERROR",
        "TX_MEMORY_POOL_OOM",
        "PARSE_ERROR",
    }
)

_NA_STATUS_TOKENS = frozenset(
    {
        "N/A",
        "NA",
        "NOT_APPLICABLE",
        "SKIPPED_MEMORY_GUARD",
        "SKIPPED_SHARED_LOCAL_HEAP_CAP",
    }
)


def is_valid_number(val: Any) -> bool:
    """Return True strictly for finite real numbers (excluding bool, None, NaN, Inf)."""
    if isinstance(val, bool) or val is None:
        return False
    if not isinstance(val, (int, float)):
        return False
    return math.isfinite(float(val))


def classify_numeric(
    raw: Any,
    *,
    unit: str = "",
    allow_zero: bool = True,
    allow_negative: bool = True,
    status_hint: str | None = None,
    note: str = "",
) -> Observation:
    """Classify a raw metric value without ever conflating missing data with 0.0."""
    if status_hint is not None:
        hint_upper = str(status_hint).strip().upper()
        if hint_upper in _FAILURE_STATUS_TOKENS:
            return Observation(None, MetricStatus.FAILED, unit=unit, note=note or hint_upper)
        if hint_upper in _NA_STATUS_TOKENS:
            return Observation(None, MetricStatus.NOT_APPLICABLE, unit=unit, note=note or hint_upper)

    if raw is None:
        return Observation(None, MetricStatus.MISSING, unit=unit, note=note or "value is None")

    if isinstance(raw, bool):
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or "boolean is not a numeric metric")

    if isinstance(raw, str):
        token = raw.strip().upper()
        if token in ("", "NONE", "NULL"):
            return Observation(None, MetricStatus.MISSING, unit=unit, note=note or f"string token '{raw}'")
        if token in _NA_STATUS_TOKENS:
            return Observation(None, MetricStatus.NOT_APPLICABLE, unit=unit, note=note or token)
        if token in _FAILURE_STATUS_TOKENS:
            return Observation(None, MetricStatus.FAILED, unit=unit, note=note or token)
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or f"non-numeric string '{raw}'")

    if not isinstance(raw, (int, float)):
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or f"unsupported type {type(raw).__name__}")

    fval = float(raw)
    if math.isnan(fval) or math.isinf(fval):
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or f"non-finite value {raw}")
    if not allow_negative and fval < 0.0:
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or f"negative value {fval} disallowed")
    if not allow_zero and fval == 0.0:
        return Observation(None, MetricStatus.INVALID, unit=unit, note=note or "zero value disallowed for this metric")

    return Observation(fval, MetricStatus.OK, unit=unit, note=note)


def clean_numeric_series(
    values: Sequence[Any] | None,
    *,
    allow_negative: bool = True,
    allow_zero: bool = True,
) -> tuple[list[float], list[Observation]]:
    """Separate valid finite numeric observations from invalid/missing entries."""
    if values is None:
        return [], [Observation(None, MetricStatus.MISSING, note="series is None")]
    valid_vals: list[float] = []
    rejected: list[Observation] = []
    for idx, item in enumerate(values):
        obs = classify_numeric(item, allow_zero=allow_zero, allow_negative=allow_negative)
        if obs.is_ok and obs.value is not None:
            valid_vals.append(obs.value)
        else:
            rejected.append(
                Observation(
                    None,
                    obs.status,
                    unit=obs.unit,
                    note=f"index {idx}: {obs.note}",
                )
            )
    return valid_vals, rejected


def validate_required_metrics(
    records: Mapping[str, Mapping[str, Observation | float | None]],
    required_keys: Sequence[str],
    *,
    allow_not_applicable: bool = False,
) -> ValidationReport:
    """Validate that required metrics exist and are valid finite observations."""
    issues: list[dict[str, Any]] = []
    checked = 0
    ok_count = 0
    for variant_id in sorted(records.keys()):
        row = records[variant_id]
        for key in required_keys:
            checked += 1
            if key not in row:
                issues.append(
                    {
                        "variant": variant_id,
                        "metric": key,
                        "status": MetricStatus.MISSING.value,
                        "note": "key absent",
                    }
                )
                continue
            raw = row[key]
            obs = raw if isinstance(raw, Observation) else classify_numeric(raw)
            if obs.is_ok:
                ok_count += 1
            elif allow_not_applicable and obs.status == MetricStatus.NOT_APPLICABLE:
                ok_count += 1
            else:
                issues.append(
                    {
                        "variant": variant_id,
                        "metric": key,
                        "status": obs.status.value,
                        "note": obs.note,
                    }
                )
    return ValidationReport(
        valid=len(issues) == 0,
        checked_count=checked,
        ok_count=ok_count,
        issues=issues,
    )


def validate_weights(
    weights: Mapping[str, float],
    expected_criteria: Sequence[str] | None = None,
    *,
    normalize: bool = True,
) -> dict[str, float]:
    """Validate criterion weights (finite, non-negative, positive sum) and normalize to sum 1.0."""
    if not weights:
        raise ValueError("Weights mapping must not be empty.")

    if expected_criteria is not None:
        exp_set = set(expected_criteria)
        got_set = set(weights.keys())
        missing = sorted(exp_set - got_set)
        extra = sorted(got_set - exp_set)
        if missing or extra:
            raise ValueError(f"Weight criteria mismatch: missing={missing}, unexpected={extra}")

    cleaned: dict[str, float] = {}
    for crit, raw_w in weights.items():
        if not is_valid_number(raw_w):
            raise ValueError(f"Weight for '{crit}' must be a finite number, got {raw_w!r}.")
        fw = float(raw_w)
        if fw < 0.0:
            raise ValueError(f"Weight for '{crit}' must be non-negative, got {fw}.")
        cleaned[crit] = fw

    total = math.fsum(cleaned.values())
    if total <= 0.0:
        raise ValueError("Sum of weights must be strictly positive (all weights are zero).")

    if not normalize:
        return cleaned
    return {crit: val / total for crit, val in cleaned.items()}
