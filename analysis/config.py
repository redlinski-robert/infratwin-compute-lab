"""Declarative configuration loader, validator, and version fingerprinting.

Supports JSON (default, zero extra dependencies) and optional YAML configs,
validates all analytical parameters prior to computation, and binds every
output artifact to a deterministic SHA-256 configuration digest.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from analysis.validation import is_valid_number, validate_weights

try:
    import yaml  # type: ignore
except ImportError:  # pragma: no cover
    yaml = None


VALID_NORMALIZATIONS = frozenset({"log_minmax", "linear_minmax", "piecewise_linear", "rank", "score_direct"})
VALID_MISSING_POLICIES = frozenset({"strict_error", "worst_bound", "exclude_variant"})
VALID_DIRECTIONS = frozenset({"maximize", "minimize"})
VALID_PROVENANCES = frozenset({"measured", "modeled", "estimated", "expert"})


@dataclass(frozen=True)
class AnalysisConfig:
    """Validated declarative configuration for an analytical run."""

    config_version: str
    experiment_id: str
    raw: dict[str, Any]
    sha256: str
    source_path: str | None = None

    @property
    def primary_seed(self) -> int:
        return int(self.raw["seeds"]["primary"])

    @property
    def convergence_seeds(self) -> list[int]:
        return [int(s) for s in self.raw["seeds"]["convergence_seeds"]]

    @property
    def tie_tolerance(self) -> float:
        return float(self.raw["precision"]["tie_tolerance"])

    @property
    def confidence_level(self) -> float:
        return float(self.raw["statistics"]["confidence_level"])

    @property
    def missing_data_policy(self) -> str:
        return str(self.raw["missing_data"]["decision_matrix_policy"])


def compute_config_sha256(cfg: Mapping[str, Any]) -> str:
    canonical = json.dumps(cfg, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_config(cfg: Mapping[str, Any]) -> list[str]:
    """Validate declarative analytical config and return a list of errors (empty = valid)."""
    errors: list[str] = []

    for req_top in (
        "config_version",
        "experiment_id",
        "seeds",
        "precision",
        "statistics",
        "missing_data",
        "criteria",
        "baseline_weights",
        "decision_profiles",
        "monte_carlo",
        "oat",
        "pareto",
        "export",
        "charts",
    ):
        if req_top not in cfg:
            errors.append(f"Missing required top-level section: '{req_top}'")

    if errors:
        return errors

    # Seeds
    seeds = cfg["seeds"]
    if not isinstance(seeds.get("primary"), int) or isinstance(seeds.get("primary"), bool):
        errors.append("seeds.primary must be an integer")
    c_seeds = seeds.get("convergence_seeds", [])
    if not isinstance(c_seeds, list) or len(c_seeds) < 2 or any(not isinstance(s, int) or isinstance(s, bool) for s in c_seeds):
        errors.append("seeds.convergence_seeds must be a list of at least 2 integers")

    # Precision & tie tolerance
    prec = cfg["precision"]
    tol = prec.get("tie_tolerance")
    if not is_valid_number(tol) or float(tol) < 0.0:
        errors.append("precision.tie_tolerance must be a finite non-negative float")

    # Statistics
    st = cfg["statistics"]
    cl = st.get("confidence_level")
    if not is_valid_number(cl) or not (0.5 <= float(cl) < 1.0):
        errors.append("statistics.confidence_level must lie in [0.5, 1.0)")
    nb = st.get("bootstrap_resamples")
    if not isinstance(nb, int) or isinstance(nb, bool) or nb < 100:
        errors.append("statistics.bootstrap_resamples must be an integer >= 100")

    # Missing data policy
    md = cfg["missing_data"]
    if md.get("decision_matrix_policy") not in VALID_MISSING_POLICIES:
        errors.append(f"missing_data.decision_matrix_policy must be one of {sorted(VALID_MISSING_POLICIES)}")

    # Criteria & Weights
    criteria = cfg["criteria"]
    if not isinstance(criteria, list) or not criteria:
        errors.append("criteria must be a non-empty list")
        crit_codes: list[str] = []
    else:
        crit_codes = []
        for idx, c in enumerate(criteria):
            code = c.get("code")
            if not isinstance(code, str) or not code:
                errors.append(f"criteria[{idx}].code must be a non-empty string")
                continue
            crit_codes.append(code)
            if c.get("direction") not in VALID_DIRECTIONS:
                errors.append(f"criteria[{idx}] ('{code}'): invalid direction '{c.get('direction')}'")
            if c.get("provenance") not in VALID_PROVENANCES:
                errors.append(f"criteria[{idx}] ('{code}'): invalid provenance '{c.get('provenance')}'")
            if c.get("normalization") not in VALID_NORMALIZATIONS:
                errors.append(f"criteria[{idx}] ('{code}'): invalid normalization '{c.get('normalization')}'")
        if len(crit_codes) != len(set(crit_codes)):
            errors.append("criteria contains duplicate codes")

    if crit_codes:
        try:
            validate_weights(cfg["baseline_weights"], crit_codes)
        except ValueError as exc:
            errors.append(f"baseline_weights invalid: {exc}")

        profiles = cfg["decision_profiles"]
        if not isinstance(profiles, dict) or not profiles:
            errors.append("decision_profiles must be a non-empty mapping")
        else:
            for pname, pweights in profiles.items():
                try:
                    validate_weights(pweights, crit_codes)
                except ValueError as exc:
                    errors.append(f"decision_profiles['{pname}'] invalid: {exc}")

    # Monte Carlo
    mc = cfg["monte_carlo"]
    iters = mc.get("convergence_iterations", [])
    if not isinstance(iters, list) or not iters or any(not isinstance(n, int) or isinstance(n, bool) or n <= 0 for n in iters):
        errors.append("monte_carlo.convergence_iterations must be a non-empty list of positive integers")
    perts = mc.get("weight_perturbation_ranges", [])
    if not isinstance(perts, list) or not perts or any(not is_valid_number(p) or not (0.0 < float(p) <= 1.0) for p in perts):
        errors.append("monte_carlo.weight_perturbation_ranges must contain floats in (0, 1]")
    alphas = mc.get("dirichlet_concentrations", [])
    if not isinstance(alphas, list) or not alphas or any(not is_valid_number(a) or float(a) <= 0.0 for a in alphas):
        errors.append("monte_carlo.dirichlet_concentrations must contain positive floats")

    # Export
    exp = cfg["export"]
    fmts = exp.get("chart_formats", [])
    if not isinstance(fmts, list) or "png" not in fmts:
        errors.append("export.chart_formats must include 'png'")

    return errors


def load_config(path: str | Path) -> AnalysisConfig:
    """Load and strictly validate a declarative JSON or YAML configuration file."""
    p = Path(path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"Configuration file not found: {p}")
    text = p.read_text(encoding="utf-8")
    if p.suffix.lower() in (".yaml", ".yml"):
        if yaml is None:
            raise RuntimeError("PyYAML is not installed; use JSON configuration or install PyYAML.")
        raw = yaml.safe_load(text)
    else:
        raw = json.loads(text)

    if not isinstance(raw, dict):
        raise ValueError(f"Configuration root must be a JSON/YAML object, got {type(raw).__name__}.")

    errs = validate_config(raw)
    if errs:
        raise ValueError("Invalid analysis configuration:\n- " + "\n- ".join(errs))

    return AnalysisConfig(
        config_version=str(raw["config_version"]),
        experiment_id=str(raw["experiment_id"]),
        raw=raw,
        sha256=compute_config_sha256(raw),
        source_path=str(p),
    )
