"""Reusable, data-driven research chart builders for InfraTwin Compute Lab.

Every chart builder accepts pure structured dictionaries/arrays produced by the
analysis package and renders missing data explicitly as N/A (never as 0.0).
Zero em-dashes or en-dashes appear in any title, axis label, or annotation.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from analysis.visualization.export import apply_research_style, format_metric, save_figure

# Consistent colorblind-conscious palette for ARCH-A..ARCH-I and general series
ARCH_PALETTE: dict[str, str] = {
    "ARCH-I": "#059669",
    "ARCH-A": "#2563eb",
    "ARCH-B": "#d97706",
    "ARCH-H": "#7c3aed",
    "ARCH-F": "#0891b2",
    "ARCH-G": "#db2777",
    "ARCH-E": "#65a30d",
    "ARCH-D": "#dc2626",
    "ARCH-C": "#475569",
}

DEFAULT_CYCLE = [
    "#059669",
    "#2563eb",
    "#d97706",
    "#7c3aed",
    "#0891b2",
    "#db2777",
    "#65a30d",
    "#dc2626",
    "#475569",
]


def _color_for(key: str, idx: int = 0) -> str:
    return ARCH_PALETTE.get(key, DEFAULT_CYCLE[idx % len(DEFAULT_CYCLE)])


def _annotate_na_bar(ax: plt.Axes, x_pos: float, y_hint: float, label: str = "N/A") -> None:
    ax.text(
        x_pos,
        y_hint,
        label,
        ha="center",
        va="bottom",
        fontsize=7.5,
        fontweight="bold",
        color="#b91c1c",
        bbox={"boxstyle": "round,pad=0.18", "facecolor": "#fef2f2", "edgecolor": "#fca5a5", "linewidth": 0.7},
    )


def plot_mc_convergence(
    convergence_data: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "mc_convergence",
    *,
    top_variants: Sequence[str] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title_suffix: str = "",
) -> list[dict[str, Any]]:
    """Plot Monte Carlo win share convergence with 95% Wilson CI and MCSE vs iterations."""
    apply_research_style()
    ckpts = convergence_data["checkpoints"]
    ns = [int(c["n_iterations"]) for c in ckpts]
    all_vids = sorted(ckpts[-1]["proportional_win_shares"].keys())
    if top_variants is None:
        ordered = sorted(all_vids, key=lambda v: -ckpts[-1]["proportional_win_shares"][v])
        vids = [v for v in ordered if ckpts[-1]["proportional_win_shares"][v] > 0.001][:5]
        if not vids:
            vids = ordered[:3]
    else:
        vids = list(top_variants)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6))
    for i, vid in enumerate(vids):
        col = _color_for(vid, i)
        ys = [100.0 * c["proportional_win_shares"][vid] for c in ckpts]
        lo = [100.0 * c["wilson_ci"][vid][0] for c in ckpts]
        hi = [100.0 * c["wilson_ci"][vid][1] for c in ckpts]
        ax1.plot(ns, ys, marker="o", color=col, label=vid)
        ax1.fill_between(ns, lo, hi, color=col, alpha=0.14)

    rec_n = convergence_data.get("recommended_iterations")
    if rec_n is not None:
        ax1.axvline(rec_n, linestyle=":", color="#334155", linewidth=1.2, label=f"Selected N={rec_n:,}")
    ax1.set_xscale("log")
    ax1.set_xticks(ns)
    ax1.set_xticklabels([f"{n:,}" for n in ns], rotation=15)
    ax1.set_xlabel("Monte Carlo Iterations (N, log scale)")
    ax1.set_ylabel("Proportional Win Share (%, with 95% Wilson CI)")
    ax1.set_ylim(-2.0, 105.0)
    ax1.set_title("Win Share Convergence (Simulation Error Band)")
    ax1.legend(loc="best")

    max_mcses = [100.0 * c["max_mcse"] for c in ckpts]
    ax2.plot(ns, max_mcses, marker="s", color="#2563eb", label="Max MCSE across variants (pp)")
    target_mcse = 100.0 * float(convergence_data["convergence_criteria"]["target_max_mcse"])
    ax2.axhline(target_mcse, linestyle="--", color="#dc2626", linewidth=1.1, label=f"Target MCSE ({target_mcse:.2f} pp)")
    deltas_x = [int(c["n_iterations"]) for c in ckpts if c["max_abs_delta_from_prev"] is not None]
    deltas_y = [100.0 * float(c["max_abs_delta_from_prev"]) for c in ckpts if c["max_abs_delta_from_prev"] is not None]
    if deltas_x:
        ax2.plot(deltas_x, deltas_y, marker="^", color="#d97706", label="Max |delta| from previous N (pp)")
    ax2.set_xscale("log")
    ax2.set_xticks(ns)
    ax2.set_xticklabels([f"{n:,}" for n in ns], rotation=15)
    ax2.set_xlabel("Monte Carlo Iterations (N, log scale)")
    ax2.set_ylabel("Error / Change (percentage points)")
    ax2.set_title("Monte Carlo Standard Error & Step Stability")
    ax2.legend(loc="best")

    scen = convergence_data.get("scenario", "MC")
    fig.suptitle(f"Monte Carlo Convergence Analysis ({scen}{title_suffix})", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_rank_distribution(
    mc_summary: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "rank_distribution",
    *,
    variant_order: Sequence[str] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "Monte Carlo Rank Position Distribution",
) -> list[dict[str, Any]]:
    """Plot stacked probability distribution P(rank = k) for each architecture."""
    apply_research_style()
    variants = mc_summary["variants"]
    if variant_order is None:
        vids = sorted(variants.keys(), key=lambda v: variants[v]["mean_rank"])
    else:
        vids = list(variant_order)
    m = len(vids)
    rank_colors = ["#059669", "#2563eb", "#38bdf8", "#f59e0b", "#fb923c", "#f87171", "#ef4444", "#94a3b8", "#475569"]

    fig, ax = plt.subplots(figsize=(10.5, 4.8))
    y = np.arange(m)
    left = np.zeros(m, dtype=np.float64)
    for r in range(1, m + 1):
        vals = np.array([100.0 * variants[v]["rank_probabilities"][str(r)] for v in vids], dtype=np.float64)
        col = rank_colors[(r - 1) % len(rank_colors)]
        ax.barh(y, vals, left=left, color=col, edgecolor="#ffffff", linewidth=0.5, label=f"Rank {r}")
        for idx, val in enumerate(vals):
            if val >= 8.0:
                ax.text(left[idx] + val / 2.0, idx, f"{val:.1f}%", ha="center", va="center", fontsize=7.5, color="#ffffff", fontweight="bold")
        left += vals

    ax.set_yticks(y)
    ax.set_yticklabels([f"{v} (mean={variants[v]['mean_rank']:.2f})" for v in vids])
    ax.invert_yaxis()
    ax.set_xlim(0.0, 100.0)
    ax.set_xlabel("Share of Monte Carlo Draws (%)")
    ax.set_title(title)
    ax.legend(ncol=min(m, 5), loc="upper center", bbox_to_anchor=(0.5, -0.14))
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_score_distributions(
    mc_summary: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "score_distributions",
    *,
    baseline_scores: Mapping[str, float] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "Final Weighted Score Distributions (p05, Median, p95 & Baseline)",
) -> list[dict[str, Any]]:
    """Plot final architecture score distributions (min-max whisker, p05-p95 bar, median, baseline)."""
    apply_research_style()
    variants = mc_summary["variants"]
    vids = sorted(variants.keys(), key=lambda v: -variants[v]["score_distribution"]["p50"])
    y = np.arange(len(vids))

    fig, ax = plt.subplots(figsize=(10.5, 4.8))
    for i, vid in enumerate(vids):
        sd = variants[vid]["score_distribution"]
        col = _color_for(vid, i)
        ax.plot([sd["min"], sd["max"]], [i, i], color="#94a3b8", linewidth=1.2, zorder=1)
        ax.plot([sd["p05"], sd["p95"]], [i, i], color=col, linewidth=6.5, solid_capstyle="round", alpha=0.75, zorder=2, label="p05 to p95 interval" if i == 0 else None)
        ax.scatter([sd["p50"]], [i], color="#0f172a", s=38, zorder=3, label="MC Median" if i == 0 else None)
        if baseline_scores and vid in baseline_scores:
            ax.scatter([baseline_scores[vid]], [i], marker="D", color="#f59e0b", edgecolor="#0f172a", s=34, zorder=4, label="Deterministic Baseline" if i == 0 else None)
        ax.text(sd["max"] + 0.04, i, f"p50={sd['p50']:.3f} [{sd['p05']:.2f}, {sd['p95']:.2f}]", va="center", fontsize=7.5)

    ax.set_yticks(y)
    ax.set_yticklabels(vids)
    ax.invert_yaxis()
    ax.set_xlim(1.0, 5.65)
    ax.set_xlabel("Composite Weighted Score (1.0 to 5.0)")
    ax.set_title(title)
    ax.legend(loc="lower right")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_ranking_stability_heatmap(
    scenario_win_shares: Mapping[str, Mapping[str, float]],
    out_dir: str | Path,
    stem: str = "ranking_stability_heatmap",
    *,
    variant_order: Sequence[str] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "Winner Stability Across Scenarios, Weight Perturbations & Profiles (%)",
) -> list[dict[str, Any]]:
    """Plot heatmap of proportional win share (%) across architectures x scenarios."""
    apply_research_style()
    scens = list(scenario_win_shares.keys())
    if variant_order is None:
        all_v = sorted({v for d in scenario_win_shares.values() for v in d.keys()})
        vids = sorted(all_v, key=lambda v: -np.mean([scenario_win_shares[s].get(v, 0.0) for s in scens]))
    else:
        vids = list(variant_order)

    mat = np.full((len(vids), len(scens)), np.nan, dtype=np.float64)
    for i, v in enumerate(vids):
        for j, s in enumerate(scens):
            if v in scenario_win_shares[s] and scenario_win_shares[s][v] is not None:
                mat[i, j] = 100.0 * float(scenario_win_shares[s][v])

    fig, ax = plt.subplots(figsize=(max(10.0, 0.95 * len(scens) + 2.5), 5.0))
    im = ax.imshow(np.nan_to_num(mat, nan=-1.0), cmap="YlGn", aspect="auto", vmin=0.0, vmax=100.0)
    ax.set_xticks(range(len(scens)))
    ax.set_xticklabels(scens, rotation=28, ha="right", fontsize=7.8)
    ax.set_yticks(range(len(vids)))
    ax.set_yticklabels(vids)
    for i in range(len(vids)):
        for j in range(len(scens)):
            val = mat[i, j]
            if np.isnan(val):
                txt = "N/A"
                col = "#b91c1c"
            else:
                txt = f"{val:.1f}%"
                col = "#ffffff" if val >= 62.0 else "#0f172a"
            ax.text(j, i, txt, ha="center", va="center", fontsize=7.2, color=col, fontweight="bold" if (not np.isnan(val) and val >= 50.0) else "normal")
    plt.colorbar(im, ax=ax, label="Proportional Win Share (%)")
    ax.set_title(title)
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_oat_sensitivity(
    oat_result: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "oat_sensitivity_crossovers",
    *,
    criteria_to_plot: Sequence[str] | None = None,
    top_variants: Sequence[str] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "One-at-a-Time (OAT) Weight Sensitivity & Exact Winner Crossover Points",
) -> list[dict[str, Any]]:
    """Plot exact OAT score lines across w_k in [0, 1] with winner-flip crossover markers."""
    apply_research_style()
    per_crit = oat_result["per_criterion"]
    if criteria_to_plot is None:
        # Pick criteria that actually exhibit crossovers first, then highest-weight criteria (up to 6 panels)
        with_cp = [c for c, d in per_crit.items() if d["crossovers"]]
        without_cp = sorted([c for c in per_crit if c not in with_cp], key=lambda c: -per_crit[c]["baseline_weight"])
        crits = (with_cp + without_cp)[:6]
    else:
        crits = list(criteria_to_plot)

    if top_variants is None:
        base_sc = oat_result["baseline_scores"]
        vids = sorted(base_sc.keys(), key=lambda v: -base_sc[v])[:4]
        # Ensure any variant that wins at a crossover is also included
        for c in crits:
            for seg in per_crit[c]["segments"]:
                for w in seg["winners"]:
                    if w not in vids:
                        vids.append(w)
    else:
        vids = list(top_variants)

    ncols = 3
    nrows = int(np.ceil(len(crits) / ncols))
    fig, axes = plt.subplots(nrows, ncols, figsize=(12.2, 3.6 * nrows), sharey=True)
    axes_flat = np.atleast_1d(axes).ravel()

    for idx, crit in enumerate(crits):
        ax = axes_flat[idx]
        d = per_crit[crit]
        xs = [100.0 * x for x in d["curve_grid_weights"]]
        for v_idx, vid in enumerate(vids):
            ax.plot(xs, d["curve_grid_scores"][vid], color=_color_for(vid, v_idx), label=vid)
        w0 = 100.0 * d["baseline_weight"]
        ax.axvline(w0, linestyle="--", color="#334155", linewidth=1.0, label="Baseline weight" if idx == 0 else None)
        for cp_i, cp in enumerate(d["crossovers"]):
            wx = 100.0 * cp["crossover_weight"]
            ax.axvline(wx, linestyle=":", color="#dc2626", linewidth=1.2)
            ax.scatter([wx], [cp["score_at_crossover"]], color="#dc2626", s=34, zorder=5)
            close_to_next = (
                cp_i + 1 < len(d["crossovers"])
                and abs(100.0 * d["crossovers"][cp_i + 1]["crossover_weight"] - wx) < 12.0
            )
            if close_to_next:
                xy_off = (-50, -14)
            elif wx > 84.0:
                xy_off = (-48, 6)
            else:
                xy_off = (4, 6)
            ax.annotate(
                f"flip @{wx:.1f}%",
                (wx, cp["score_at_crossover"]),
                xytext=xy_off,
                textcoords="offset points",
                fontsize=7.0,
                color="#b91c1c",
                fontweight="bold",
            )
        lo_s, hi_s = 100.0 * d["stability_interval"][0], 100.0 * d["stability_interval"][1]
        ax.axvspan(lo_s, hi_s, color="#10b981", alpha=0.07)
        ax.set_title(f"{crit} (base={w0:.1f}%, stable=[{lo_s:.1f}%, {hi_s:.1f}%])", fontsize=8.8)
        ax.set_xlabel("Criterion Weight (%)")
        if idx % ncols == 0:
            ax.set_ylabel("Weighted Score (1.0 to 5.0)")

    for j in range(len(crits), len(axes_flat)):
        axes_flat[j].axis("off")

    handles, labels = axes_flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.99), ncol=min(len(labels), 6))
    fig.suptitle(title, fontweight="bold", y=1.03)
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_uncertainty_models_comparison(
    model_summaries: Mapping[str, Mapping[str, Any]],
    out_dir: str | Path,
    stem: str = "uncertainty_models_comparison",
    *,
    top_variants: Sequence[str] | None = None,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "Comparison of Uncertainty Models (MC-01 to MC-05, Uniform vs Dirichlet)",
) -> list[dict[str, Any]]:
    """Grouped bar chart with 95% Wilson CI comparing win shares across uncertainty models."""
    apply_research_style()
    models = list(model_summaries.keys())
    all_vids = sorted(next(iter(model_summaries.values()))["variants"].keys())
    if top_variants is None:
        vids = sorted(
            all_vids,
            key=lambda v: -max(model_summaries[m]["variants"][v]["proportional_win_share"] for m in models),
        )[:4]
    else:
        vids = list(top_variants)

    fig, ax = plt.subplots(figsize=(max(10.5, 1.0 * len(models) + 2.5), 4.9))
    x = np.arange(len(models))
    width = 0.80 / max(1, len(vids))

    for i, vid in enumerate(vids):
        offset = (i - (len(vids) - 1) / 2.0) * width
        vals = [100.0 * model_summaries[m]["variants"][vid]["proportional_win_share"] for m in models]
        err_lo = [
            max(0.0, 100.0 * (model_summaries[m]["variants"][vid]["proportional_win_share"] - model_summaries[m]["variants"][vid]["proportional_win_wilson_ci"][0]))
            for m in models
        ]
        err_hi = [
            max(0.0, 100.0 * (model_summaries[m]["variants"][vid]["proportional_win_wilson_ci"][1] - model_summaries[m]["variants"][vid]["proportional_win_share"]))
            for m in models
        ]
        ax.bar(
            x + offset,
            vals,
            width=width * 0.92,
            yerr=[err_lo, err_hi],
            capsize=2.5,
            color=_color_for(vid, i),
            label=vid,
            error_kw={"linewidth": 0.9, "ecolor": "#0f172a"},
        )

    ax.set_xticks(x)
    ax.set_xticklabels(models, rotation=24, ha="right", fontsize=8.0)
    ax.set_ylim(0.0, 108.0)
    ax.set_ylabel("Proportional Win Share (%, with 95% Wilson CI)")
    ax.set_title(title)
    ax.legend(ncol=min(len(vids), 4), loc="upper right")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_bootstrap_ci_and_cliffs_delta(
    rtt_rows_native: Sequence[Mapping[str, Any]],
    rtt_rows_neo4j: Sequence[Mapping[str, Any]],
    out_dir: str | Path,
    stem: str = "bootstrap_ci_cliffs_delta",
    *,
    operation_label: str = "get_reverse_dependencies",
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Plot C# relative reduction with 95% bootstrap CIs and Cliff's Delta across RTT."""
    apply_research_style()
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.8, 4.7))

    for rows, lbl, col, mk in [
        (rtt_rows_native, "Native (R01 Py vs R02 C#)", "#2563eb", "o"),
        (rtt_rows_neo4j, "Neo4j (R03 Py vs R04 C#)", "#d97706", "^"),
    ]:
        xs, ys, elo, ehi = [], [], [], []
        for r in rows:
            if r.get("status") != "OK" or r.get("rel_pct") is None:
                continue
            xs.append(r["rtt_ms"])
            y = float(r["rel_pct"])
            ys.append(y)
            ci = r.get("rel_ci") or [y, y]
            elo.append(max(0.0, y - float(ci[0])))
            ehi.append(max(0.0, float(ci[1]) - y))
        ax1.errorbar(xs, ys, yerr=[elo, ehi], marker=mk, capsize=3, color=col, label=lbl)

    ax1.axhline(0.0, color="#0f172a", linewidth=0.9)
    for thr, col in [(15, "#64748b"), (10, "#f59e0b"), (5, "#dc2626")]:
        ax1.axhline(thr, linestyle=":", color=col, linewidth=0.9, label=f"{thr}% threshold")
    ax1.set_xlabel("Controlled Kernel tc/netem RTT (ms)")
    ax1.set_ylabel("C# Relative E2E Reduction (%, 95% Bootstrap CI)")
    ax1.set_title(f"Relative Latency Reduction ({operation_label})")
    ax1.legend(fontsize=7.5)

    rtts = [r["rtt_ms"] for r in rtt_rows_native]
    x = np.arange(len(rtts))
    w = 0.36
    nat_d = [r["cliffs_delta"] if r.get("status") == "OK" and r.get("cliffs_delta") is not None else np.nan for r in rtt_rows_native]
    neo_d = [r["cliffs_delta"] if r.get("status") == "OK" and r.get("cliffs_delta") is not None else np.nan for r in rtt_rows_neo4j]
    ax2.bar(x - w / 2, np.nan_to_num(nat_d, nan=0.0), width=w, color="#2563eb", label="Native Cliff's Delta")
    ax2.bar(x + w / 2, np.nan_to_num(neo_d, nan=0.0), width=w, color="#d97706", label="Neo4j Cliff's Delta")
    for idx, (dn, dm) in enumerate(zip(nat_d, neo_d)):
        if np.isnan(dn):
            _annotate_na_bar(ax2, idx - w / 2, 0.05)
        if np.isnan(dm):
            _annotate_na_bar(ax2, idx + w / 2, 0.05)
    for thr in (-0.474, -0.147, 0.147, 0.474):
        ax2.axhline(thr, linestyle=":", color="#64748b", linewidth=0.8)
    ax2.axhline(0.0, color="#0f172a", linewidth=0.9)
    ax2.set_xticks(x)
    ax2.set_xticklabels([f"{r}ms" for r in rtts])
    ax2.set_ylim(-1.08, 1.08)
    ax2.set_xlabel("Controlled Kernel tc/netem RTT (ms)")
    ax2.set_ylabel("Cliff's Delta (+ = Python slower than C#)")
    ax2.set_title("Non-Parametric Effect Size (Cliff's Delta)")
    ax2.legend(fontsize=7.5)

    fig.suptitle(f"Bootstrap 95% CIs & Cliff's Delta Across RTT ({operation_label})", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_pareto_frontier(
    projection_2d: Mapping[str, Any],
    macro_frontier: Sequence[str],
    full_frontier: Sequence[str],
    weighted_scores: Mapping[str, float],
    out_dir: str | Path,
    stem: str = "pareto_frontier",
    *,
    formats: Sequence[str] = ("png", "svg"),
    title: str = "Pareto Frontier: 2D Projection vs 4D Macro vs Full 11-Criterion Frontier",
) -> list[dict[str, Any]]:
    """Plot 2D objective projection clearly distinguishing 2D Pareto, 4D Macro Pareto, Full 11D Pareto & Weighted Score."""
    apply_research_style()
    macro_set = set(macro_frontier)
    full_set = set(full_frontier)
    pts = projection_2d["points"]
    poly = projection_2d["frontier_polyline"]

    fig, ax = plt.subplots(figsize=(10.5, 5.2))
    if len(poly) >= 2:
        ax.plot(
            [p["x"] for p in poly],
            [p["y"] for p in poly],
            linestyle="--",
            color="#059669",
            linewidth=1.6,
            label="2D Projection Pareto Polyline",
            zorder=2,
        )

    plotted_labels: set[str] = set()
    placed_pts: list[tuple[float, float]] = []
    for p in sorted(pts, key=lambda item: (item["x"] is None, item["x"] or 0.0, item["y"] or 0.0)):
        vid = p["variant"]
        if p["x"] is None or p["y"] is None:
            continue
        in_2d = bool(p["on_2d_frontier"])
        in_macro = vid in macro_set
        in_full = vid in full_set
        if in_2d:
            marker, size, edge, grp = "*", 165, "#064e3b", "2D + 4D + 11D Pareto"
        elif in_macro:
            marker, size, edge, grp = "D", 85, "#1e3a8a", "4D Macro + 11D Pareto (dominated in 2D)"
        elif in_full:
            marker, size, edge, grp = "s", 75, "#7c2d12", "Full 11D Pareto only (dominated in 2D/4D)"
        else:
            marker, size, edge, grp = "o", 65, "#334155", "Dominated in all spaces"

        lbl = grp if grp not in plotted_labels else None
        plotted_labels.add(grp)
        ax.scatter(
            [p["x"]],
            [p["y"]],
            marker=marker,
            s=size,
            color=_color_for(vid),
            edgecolor=edge,
            linewidth=1.1,
            label=lbl,
            zorder=4,
        )
        ws = format_metric(weighted_scores.get(vid), 3)
        near_prev = any(abs(p["x"] - px) < 0.35 and abs(p["y"] - py) < 0.25 for px, py in placed_pts)
        xy_off = (7, 7) if near_prev else (6, -12 if p["y"] < 2.75 else 5)
        placed_pts.append((float(p["x"]), float(p["y"])))
        ax.annotate(
            f"{vid} (w={ws})",
            (p["x"], p["y"]),
            xytext=xy_off,
            textcoords="offset points",
            fontsize=8.0,
            fontweight="bold" if in_macro else "normal",
        )

    ax.set_xlabel(f"{projection_2d['x_objective']} ({projection_2d['x_direction']})")
    ax.set_ylabel(f"{projection_2d['y_objective']} ({projection_2d['y_direction']})")
    ax.set_title(title)
    ax.legend(loc="lower right", fontsize=7.8)
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_empirical_distributions(
    series_groups: Mapping[str, Mapping[str, Sequence[float] | None]],
    out_dir: str | Path,
    stem: str = "empirical_distributions",
    *,
    ylabel: str = "Latency (ms, log scale)",
    title: str = "Empirical Measurement Distributions of Key Operations (Explicit N/A for Failures)",
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Plot box + jittered raw sample distributions across panels with explicit N/A handling."""
    apply_research_style()
    panels = list(series_groups.keys())
    fig, axes = plt.subplots(1, len(panels), figsize=(max(11.0, 5.4 * len(panels)), 4.8))
    axes_arr = np.atleast_1d(axes).ravel()

    rng = np.random.default_rng(20261204)
    for ax, panel_name in zip(axes_arr, panels):
        entries = series_groups[panel_name]
        labels = list(entries.keys())
        pos = np.arange(1, len(labels) + 1)
        valid_vals_all: list[float] = []
        for idx, lbl in enumerate(labels):
            raw = entries[lbl]
            if raw is not None and len(raw) > 0:
                arr = np.asarray(raw, dtype=np.float64)
                arr = arr[np.isfinite(arr) & (arr > 0.0)]
                if arr.size > 0:
                    valid_vals_all.extend(arr.tolist())
                    ax.boxplot(
                        [arr],
                        positions=[pos[idx]],
                        widths=0.45,
                        patch_artist=True,
                        boxprops={"facecolor": "#dbeafe", "edgecolor": "#1d4ed8"},
                        medianprops={"color": "#0f172a", "linewidth": 1.8},
                        flierprops={"marker": "x", "markersize": 5, "markeredgecolor": "#dc2626"},
                    )
                    jitter = rng.uniform(-0.12, 0.12, size=arr.size)
                    ax.scatter(pos[idx] + jitter, arr, s=16, alpha=0.65, color="#1d4ed8", zorder=3)

        y_na = min(valid_vals_all) * 1.15 if valid_vals_all else 1.0
        for idx, lbl in enumerate(labels):
            raw = entries[lbl]
            if raw is None or len(raw) == 0:
                _annotate_na_bar(ax, float(pos[idx]), y_na, label="N/A\n(FAILED)")

        if valid_vals_all:
            ax.set_yscale("log")
        ax.set_xticks(pos)
        ax.set_xticklabels(labels, rotation=22, ha="right", fontsize=8.0)
        ax.set_ylabel(ylabel)
        ax.set_title(panel_name)

    fig.suptitle(title, fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)
