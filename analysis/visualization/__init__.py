"""Unified Matplotlib visualization layer for InfraTwin Compute Lab.

Separates figure rendering and PNG/SVG export strictly from analytical computation.
Never embeds hardcoded benchmark results; all plotted values come from processed JSON
and data dictionaries with explicit N/A rendering for missing observations.
"""
from __future__ import annotations

from analysis.visualization.export import (
    CHART_STYLE_PATH,
    ChartRegistry,
    apply_research_style,
    format_metric,
    save_figure,
)
from analysis.visualization.charts import (
    ARCH_PALETTE,
    plot_bootstrap_ci_and_cliffs_delta,
    plot_empirical_distributions,
    plot_mc_convergence,
    plot_oat_sensitivity,
    plot_pareto_frontier,
    plot_rank_distribution,
    plot_ranking_stability_heatmap,
    plot_score_distributions,
    plot_uncertainty_models_comparison,
)

__all__ = [
    "CHART_STYLE_PATH",
    "ChartRegistry",
    "apply_research_style",
    "format_metric",
    "save_figure",
    "ARCH_PALETTE",
    "plot_bootstrap_ci_and_cliffs_delta",
    "plot_empirical_distributions",
    "plot_mc_convergence",
    "plot_oat_sensitivity",
    "plot_pareto_frontier",
    "plot_rank_distribution",
    "plot_ranking_stability_heatmap",
    "plot_score_distributions",
    "plot_uncertainty_models_comparison",
]
