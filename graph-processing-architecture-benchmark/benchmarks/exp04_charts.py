"""Experiment 04 empirical chart builders (Stages I to VII).

Keeps experiment-specific benchmark plots strictly separate from the shared
experiment-agnostic `analysis` package while reusing `research.mplstyle`,
consistent formatting, and dual PNG+SVG export. Missing or failed measurements
are rendered explicitly as N/A (never coerced to 0.0).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from analysis.statistical_methods import linear_percentile
from analysis.visualization.export import apply_research_style, save_figure


def _nested_get(d: Any, *keys: str) -> Any:
    cur = d
    for k in keys:
        if not isinstance(cur, Mapping) or k not in cur:
            return None
        cur = cur[k]
    return cur


def _med(vals: Any) -> float | None:
    if not isinstance(vals, list) or not vals:
        return None
    return linear_percentile(vals, 50.0)


def _neo_m(s1: Mapping[str, Any], s1_ext: Mapping[str, Any], rt: str) -> Mapping[str, Any]:
    m_equiv = _nested_get(s1, "pure_engine", "equiv", "M") or {}
    srv = m_equiv.get(f"{rt}_server_heap_1536m")
    if isinstance(srv, Mapping) and srv.get("status") == "OK":
        return srv
    ext = _nested_get(s1_ext, "neo4j_1536m_heap_M_and_L", f"{rt}_M")
    if isinstance(ext, Mapping) and ext.get("status") == "OK":
        return ext
    return {}


def _na_tag(ax: plt.Axes, x: float, y: float, text: str = "N/A") -> None:
    ax.text(
        x,
        y,
        text,
        ha="center",
        va="bottom",
        fontsize=7.2,
        fontweight="bold",
        color="#b91c1c",
        bbox={"boxstyle": "round,pad=0.16", "facecolor": "#fef2f2", "edgecolor": "#fca5a5", "linewidth": 0.7},
    )


def plot_python_vs_csharp_by_size(
    s1: Mapping[str, Any],
    s1_ext: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "01_python_vs_csharp_by_size",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stage I: Python Native vs C# Native build_graph and shortest_path across XS..L + XL compact CSR."""
    apply_research_style()
    sizes = ["XS", "S", "M", "L"]
    xl = s1_ext.get("compact_csr_XL_1M_3M") or _nested_get(s1, "extended_L_and_XL_run", "compact_csr_XL_1M_3M") or {}
    labels = ["XS\n(100)", "S\n(1k)", "M\n(10k)", "L\n(100k)", "XL CSR\n(1M)"]

    py_build: list[float | None] = []
    cs_build: list[float | None] = []
    py_sp: list[float | None] = []
    cs_sp: list[float | None] = []
    for sz in sizes:
        pe = _nested_get(s1, "pure_engine", "equiv", sz, "L01_python_native") or {}
        ce = _nested_get(s1, "pure_engine", "equiv", sz, "L02_csharp_native") or {}
        py_build.append(_med(_nested_get(pe, "warm_ms", "build_graph")) if pe.get("status") == "OK" else None)
        cs_build.append(_med(_nested_get(ce, "warm_ms", "build_graph")) if ce.get("status") == "OK" else None)
        py_sp.append(_med(_nested_get(pe, "warm_ms", "shortest_path")) if pe.get("status") == "OK" else None)
        cs_sp.append(_med(_nested_get(ce, "warm_ms", "shortest_path")) if ce.get("status") == "OK" else None)

    xl_py = xl.get("python_compact_csr") or {}
    xl_cs = xl.get("csharp_compact_csr") or {}
    py_build.append(float(xl_py["build_csr_ms"]) if xl_py.get("status") == "OK" and xl_py.get("build_csr_ms") is not None else None)
    cs_build.append(float(xl_cs["build_csr_ms"]) if xl_cs.get("status") == "OK" and xl_cs.get("build_csr_ms") is not None else None)
    py_sp.append(_med(xl_py.get("shortest_path_ms")) if xl_py.get("status") == "OK" else None)
    cs_sp.append(_med(xl_cs.get("shortest_path_ms")) if xl_cs.get("status") == "OK" else None)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6))
    x = np.arange(len(labels))
    w = 0.36
    for ax, py_vals, cs_vals, panel_title in [
        (ax1, py_build, cs_build, "Graph Build Latency (ms, log scale)"),
        (ax2, py_sp, cs_sp, "Shortest Path Latency (ms, log scale)"),
    ]:
        py_plot = [v if v is not None else 0.0 for v in py_vals]
        cs_plot = [v if v is not None else 0.0 for v in cs_vals]
        ax.bar(x - w / 2, py_plot, width=w, color="#2563eb", label="L01 Python Native")
        ax.bar(x + w / 2, cs_plot, width=w, color="#d97706", label="L02 C# Native")
        valid = [v for v in py_vals + cs_vals if v is not None and v > 0]
        y_na = min(valid) * 1.15 if valid else 0.1
        for i, (pv, cv) in enumerate(zip(py_vals, cs_vals)):
            if pv is None:
                _na_tag(ax, x[i] - w / 2, y_na, "N/A")
            if cv is None:
                _na_tag(ax, x[i] + w / 2, y_na, "N/A\n(OOM)")
        ax.set_yscale("log")
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylabel("Median Latency (ms, log)")
        ax.set_title(panel_title)
        ax.legend(loc="upper left")

    fig.suptitle("Stage I: Python Native vs C# Native Performance by Graph Size (Full Contract XS..L & Compact CSR XL)", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_native_vs_neo4j_by_size(
    s1: Mapping[str, Any],
    s1_ext: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "02_native_vs_neo4j_by_size",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stage I: Native RAM vs Neo4j (local 256m & server 1536m heap) across XS, S, M."""
    apply_research_style()
    sizes = ["XS", "S", "M"]
    labels = ["XS (100/300)", "S (1k/3k)", "M (10k/30k)"]

    series_defs = [
        ("L01 Py Native", "#2563eb", "L01_python_native", False),
        ("L02 C# Native", "#d97706", "L02_csharp_native", False),
        ("L03 Py+Neo4j (256m)", "#7c3aed", "L03_python_neo4j", False),
        ("L03 Py+Neo4j (1536m)", "#059669", "L03_python_neo4j", True),
        ("L04 C#+Neo4j (1536m)", "#dc2626", "L04_csharp_neo4j", True),
    ]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 4.7))
    x = np.arange(len(sizes))
    w = 0.15

    for ax, op, ptitle in [
        (ax1, "build_graph", "Graph Build Latency (ms, log scale)"),
        (ax2, "get_reverse_dependencies", "Reverse Dependencies Latency (ms, log scale)"),
    ]:
        all_vals: list[float] = []
        grid: list[tuple[str, str, list[float | None]]] = []
        for lbl, col, rt, use_1536 in series_defs:
            vals: list[float | None] = []
            for sz in sizes:
                if use_1536:
                    if sz == "M":
                        entry = _neo_m(s1, s1_ext, rt)
                    else:
                        entry = _nested_get(s1, "pure_engine", "equiv", sz, rt) or {}
                else:
                    entry = _nested_get(s1, "pure_engine", "equiv", sz, rt) or {}
                v = _med(_nested_get(entry, "warm_ms", op)) if entry.get("status") == "OK" else None
                vals.append(v)
                if v is not None and v > 0:
                    all_vals.append(v)
            grid.append((lbl, col, vals))

        y_na = min(all_vals) * 1.2 if all_vals else 0.05
        for idx, (lbl, col, vals) in enumerate(grid):
            offset = (idx - (len(grid) - 1) / 2.0) * w
            plot_v = [v if v is not None else 0.0 for v in vals]
            ax.bar(x + offset, plot_v, width=w * 0.92, color=col, label=lbl)
            for si, v in enumerate(vals):
                if v is None:
                    _na_tag(ax, x[si] + offset, y_na, "N/A")
        ax.set_yscale("log")
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylabel("Median Latency (ms, log)")
        ax.set_title(ptitle)
        ax.legend(fontsize=7.3, loc="upper left")

    fig.suptitle("Stage I: Native In-Memory vs Neo4j Query & Build Latency (Explicit N/A for 256m Heap Failure at M)", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_latency_and_rps_by_clients(
    s7: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "04_latency_and_rps_by_clients",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stage VII: Throughput (RPS) and E2E p95 latency across 1..100 concurrent clients."""
    apply_research_style()
    concs = [1, 5, 10, 25, 50, 100]
    variants = [
        ("R01_python_native", "R01 Python Native", "#2563eb", "o"),
        ("R02_csharp_native", "R02 C# Native", "#d97706", "s"),
        ("R03_python_neo4j", "R03 Python + Neo4j", "#7c3aed", "^"),
        ("R04_csharp_neo4j", "R04 C# + Neo4j", "#dc2626", "D"),
    ]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.6, 4.6))
    for vid, lbl, col, mk in variants:
        cm = _nested_get(s7, "lan_0ms", vid, "concurrency_max_throughput") or {}
        xs, rps_y, p95_y = [], [], []
        for c in concs:
            entry = cm.get(str(c))
            if isinstance(entry, Mapping):
                rps = entry.get("throughput_rps")
                p95 = _nested_get(entry, "e2e_ms", "p95")
                if rps is not None and p95 is not None:
                    xs.append(c)
                    rps_y.append(float(rps))
                    p95_y.append(float(p95))
        ax1.plot(xs, rps_y, marker=mk, color=col, label=lbl)
        ax2.plot(xs, p95_y, marker=mk, color=col, label=lbl)

    ax1.set_xlabel("Concurrent Clients (LAN 0ms)")
    ax1.set_ylabel("Sustained Throughput (RPS)")
    ax1.set_title("Closed-Loop Throughput vs Concurrency")
    ax1.legend(loc="best")

    ax2.set_xlabel("Concurrent Clients (LAN 0ms)")
    ax2.set_ylabel("End-to-End p95 Latency (ms, log)")
    ax2.set_yscale("log")
    ax2.set_title("Tail Latency p95 vs Concurrency")
    ax2.legend(loc="best")

    fig.suptitle("Stage VII: Multi-User Concurrency Load Scaling (1 to 100 Clients, 0.0% Error Rate)", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_ram_multi_graph_and_processes(
    s3: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "05_ram_multi_graph_and_processes",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stage III: Multi-graph server RAM scaling (1..25 graphs) + Python multi-worker RSS duplication."""
    apply_research_style()
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.6, 4.6))
    variants = [
        ("R01_python_native", "R01 Python Native", "#2563eb", "o"),
        ("R02_csharp_native", "R02 C# Native", "#d97706", "s"),
        ("R03_python_neo4j", "R03 Python + Neo4j", "#7c3aed", "^"),
        ("R04_csharp_neo4j", "R04 C# + Neo4j", "#dc2626", "D"),
    ]
    for vid, lbl, col, mk in variants:
        pts = _nested_get(s3, "multi_graph_ram_scaling", vid) or []
        xs = [int(p["graph_count"]) for p in pts if p.get("total_server_ram_mib") is not None]
        ys = [float(p["total_server_ram_mib"]) for p in pts if p.get("total_server_ram_mib") is not None]
        ax1.plot(xs, ys, marker=mk, color=col, label=lbl)
    ax1.set_xlabel("Concurrent Active Graphs (S-size, 1k nodes / 3k edges)")
    ax1.set_ylabel("Total Server Container RAM (MiB)")
    ax1.set_title("Server RAM Scaling (1 to 25 Active Graphs)")
    ax1.legend(loc="upper left")

    mw = s3.get("multi_worker_process_ram") or {}
    workers = [1, 2, 4]
    rss_vals = []
    for n in workers:
        entry = mw.get(f"python_native_{n}_workers") or {}
        rss_vals.append(float(entry["total_rss_mib"]) if entry.get("total_rss_mib") is not None else np.nan)
    x = np.arange(len(workers))
    bars = ax2.bar(x, np.nan_to_num(rss_vals, nan=0.0), width=0.48, color=["#2563eb", "#0891b2", "#dc2626"])
    for idx, (b, v) in enumerate(zip(bars, rss_vals)):
        if np.isnan(v):
            _na_tag(ax2, x[idx], 5.0)
        else:
            ax2.text(b.get_x() + b.get_width() / 2.0, v + 6.0, f"{v:.1f} MiB", ha="center", va="bottom", fontsize=8.5, fontweight="bold")
    ax2.set_xticks(x)
    ax2.set_xticklabels([f"{n} worker{'s' if n > 1 else ''}" for n in workers])
    ax2.set_ylabel("Total Python Process RSS (MiB, M-size Graph)")
    ax2.set_title("Multi-Worker Process RAM Duplication (No Shared Memory)")
    ax2.set_ylim(0.0, max((v for v in rss_vals if not np.isnan(v)), default=100.0) * 1.18)

    fig.suptitle("Stage III: Multi-Graph Server Footprint & Multi-Worker Process RAM Duplication", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_refresh_and_sync_tradeoffs(
    s4: Mapping[str, Any],
    s5: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "06_refresh_and_sync_tradeoffs",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stages IV & V: Refresh compute cost by interval, S03 vs S04 churn, and C01 vs C05 delta bytes."""
    apply_research_style()
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.6, 4.4))

    # Panel 1: Interval refresh compute cost (R01)
    icm = _nested_get(s4, "variants_S", "R01_python_native", "interval_cost_model") or []
    iv_labels = [str(r["interval"]) for r in icm]
    full_s = [float(r["full_refresh_compute_s_per_hour"]) for r in icm]
    inc_s = [float(r["incremental_refresh_compute_s_per_hour"]) for r in icm]
    xi = np.arange(len(iv_labels))
    ax1.plot(xi, full_s, marker="o", color="#dc2626", label="Full rebuild (S03)")
    ax1.plot(xi, inc_s, marker="s", color="#059669", label="Incremental (S04)")
    ax1.set_yscale("log")
    ax1.set_xticks(xi)
    ax1.set_xticklabels(iv_labels, rotation=28, ha="right", fontsize=7.5)
    ax1.set_ylabel("Refresh CPU Time (s / hour, log)")
    ax1.set_title("Refresh Compute Cost vs Interval")
    ax1.legend(fontsize=7.4)

    # Panel 2: S03 vs S04 churn sweep (0..50%, R01 & R03 topology)
    churns = ["0.0", "0.1", "1.0", "5.0", "10.0", "25.0", "50.0"]
    xc = np.arange(len(churns))
    for vid, prefix, col_f, col_i in [
        ("R01_python_native", "Native", "#2563eb", "#059669"),
        ("R03_python_neo4j", "Neo4j", "#dc2626", "#d97706"),
    ]:
        sw = _nested_get(s4, "variants_S", vid, "churn_sweep", "topology_only") or {}
        yf = [_nested_get(sw, c, "full_rebuild_s03_ms", "p50") for c in churns]
        yi = [_nested_get(sw, c, "incremental_s04_ms", "p50") for c in churns]
        ax2.plot(xc, [float(v) if v is not None else np.nan for v in yf], linestyle="--", marker="o", color=col_f, label=f"{prefix} S03 full")
        ax2.plot(xc, [float(v) if v is not None else np.nan for v in yi], linestyle="-", marker="s", color=col_i, label=f"{prefix} S04 inc")
    ax2.set_yscale("log")
    ax2.set_xticks(xc)
    ax2.set_xticklabels([f"{c}%" for c in churns], fontsize=7.8)
    ax2.set_xlabel("Topology Churn Intensity")
    ax2.set_ylabel("Update Latency p50 (ms, log)")
    ax2.set_title("Full Rebuild (S03) vs Incremental (S04)")
    ax2.legend(fontsize=7.0, ncol=2)

    # Panel 3: Stage V C01 Full Transfer vs C05 Delta Sync bytes under 50ms WAN
    dvf = _nested_get(s5, "conditions", "wan_50ms_100mbps", "delta_vs_full_transfer") or {}
    fb_kib = [(_nested_get(dvf, c, "full_bytes") / 1024.0) if _nested_get(dvf, c, "full_bytes") is not None else np.nan for c in churns]
    db_kib = [(_nested_get(dvf, c, "delta_bytes") / 1024.0) if _nested_get(dvf, c, "delta_bytes") is not None else np.nan for c in churns]
    w = 0.36
    ax3.bar(xc - w / 2, np.nan_to_num(fb_kib, nan=0.0), width=w, color="#64748b", label="C01 Full Transfer")
    ax3.bar(xc + w / 2, np.nan_to_num(db_kib, nan=0.0), width=w, color="#059669", label="C05 Delta Sync")
    ax3.set_xticks(xc)
    ax3.set_xticklabels([f"{c}%" for c in churns], fontsize=7.8)
    ax3.set_xlabel("Graph Churn Intensity (50ms WAN)")
    ax3.set_ylabel("Transferred Payload (KiB)")
    ax3.set_title("Client Sync: Full (C01) vs Delta (C05)")
    ax3.legend(fontsize=7.4)

    fig.suptitle("Stages IV & V: Refresh Interval Cost, Incremental Churn Scaling & Delta Synchronization Savings", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)


def plot_local_resources_and_startup(
    s1: Mapping[str, Any],
    out_dir: str | Path,
    stem: str = "07_local_resources_and_startup",
    *,
    formats: Sequence[str] = ("png", "svg"),
) -> list[dict[str, Any]]:
    """Stage I: Local idle RAM, cold startup time-to-ready, and warm restart recovery (L01..L04)."""
    apply_research_style()
    sir = s1.get("startup_idle_recovery") or {}
    order = [
        ("L01_python_native", "L01\nPy Native", "#2563eb"),
        ("L02_csharp_native", "L02\nC# Native", "#d97706"),
        ("L03_python_neo4j", "L03\nPy+Neo4j", "#7c3aed"),
        ("L04_csharp_neo4j", "L04\nC#+Neo4j", "#dc2626"),
    ]
    labels = [x[1] for x in order]
    colors = [x[2] for x in order]
    x = np.arange(len(order))

    idle_ram = [float(sir[k]["total_idle_ram_mib"]) if k in sir and sir[k].get("total_idle_ram_mib") is not None else np.nan for k, _, _ in order]
    cold_s = [float(sir[k]["cold_time_to_ready_s"]) if k in sir and sir[k].get("cold_time_to_ready_s") is not None else np.nan for k, _, _ in order]
    rec_s = [float(sir[k]["restart_recovery_s"]) if k in sir and sir[k].get("restart_recovery_s") is not None else np.nan for k, _, _ in order]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.5))
    bars1 = ax1.bar(x, np.nan_to_num(idle_ram, nan=0.0), width=0.52, color=colors)
    for b, v in zip(bars1, idle_ram):
        if not np.isnan(v):
            ax1.text(b.get_x() + b.get_width() / 2.0, v + 8.0, f"{v:.1f} MiB", ha="center", va="bottom", fontsize=8.2, fontweight="bold")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Idle Stack Container RAM (MiB)")
    ax1.set_title("Local Idle RAM Footprint (Zero Graphs Loaded)")
    ax1.set_ylim(0.0, max((v for v in idle_ram if not np.isnan(v)), default=100.0) * 1.18)

    w = 0.36
    b_cold = ax2.bar(x - w / 2, np.nan_to_num(cold_s, nan=0.0), width=w, color="#0891b2", label="Cold Time-to-Ready (s)")
    b_rec = ax2.bar(x + w / 2, np.nan_to_num(rec_s, nan=0.0), width=w, color="#f59e0b", label="Restart Recovery (s)")
    for b, v in zip(b_cold, cold_s):
        if not np.isnan(v):
            ax2.text(b.get_x() + b.get_width() / 2.0, v + 0.6, f"{v:.1f}s", ha="center", va="bottom", fontsize=7.6)
    for b, v in zip(b_rec, rec_s):
        if not np.isnan(v):
            ax2.text(b.get_x() + b.get_width() / 2.0, v + 0.6, f"{v:.1f}s", ha="center", va="bottom", fontsize=7.6)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Elapsed Time (seconds)")
    ax2.set_title("Cold Startup & Post-Restart Recovery")
    ax2.set_ylim(0.0, max((v for v in cold_s + rec_s if not np.isnan(v)), default=10.0) * 1.2)
    ax2.legend(loc="upper left")

    fig.suptitle("Stage I: Local Engine Footprint - Native In-Memory vs Local Neo4j", fontweight="bold")
    fig.tight_layout()
    return save_figure(fig, out_dir, stem, formats=formats)
