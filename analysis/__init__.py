"""Shared methodological analysis package for InfraTwin Compute Lab.

Provides experiment-agnostic statistical analysis, missing-data validation,
multi-criteria decision matrices, exact OAT sensitivity, vectorized Monte Carlo
simulations with convergence diagnostics, multi-objective Pareto frontiers,
declarative configuration validation, and unified Matplotlib visualization.
"""
from __future__ import annotations

from analysis.validation import (
    MetricStatus,
    Observation,
    ValidationReport,
    classify_numeric,
    is_valid_number,
    validate_required_metrics,
    validate_weights,
)
from analysis.config import AnalysisConfig, load_config, validate_config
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
from analysis.decision_matrix import (
    CriterionSpec,
    RankingResult,
    compute_criterion_correlations,
    evaluate_decision_matrix,
    normalize_criterion_values,
    rank_architectures,
    weighted_scores,
)
from analysis.pareto import (
    compute_pareto_frontier,
    compute_pareto_2d_projection,
)
from analysis.sensitivity import (
    oat_weight_sensitivity,
    renormalize_weights_oat,
)
from analysis.monte_carlo import (
    run_convergence_analysis,
    run_monte_carlo_scenario,
    sample_weights_dirichlet,
    sample_weights_relative_uniform,
)

__all__ = [
    "MetricStatus",
    "Observation",
    "ValidationReport",
    "classify_numeric",
    "is_valid_number",
    "validate_required_metrics",
    "validate_weights",
    "AnalysisConfig",
    "load_config",
    "validate_config",
    "bootstrap_ci",
    "bootstrap_relative_reduction",
    "cliffs_delta",
    "group_bootstrap_ci",
    "lag1_autocorrelation",
    "linear_percentile",
    "mc_proportion_ci",
    "summarize_distribution",
    "CriterionSpec",
    "RankingResult",
    "compute_criterion_correlations",
    "evaluate_decision_matrix",
    "normalize_criterion_values",
    "rank_architectures",
    "weighted_scores",
    "compute_pareto_frontier",
    "compute_pareto_2d_projection",
    "oat_weight_sensitivity",
    "renormalize_weights_oat",
    "run_convergence_analysis",
    "run_monte_carlo_scenario",
    "sample_weights_dirichlet",
    "sample_weights_relative_uniform",
]
