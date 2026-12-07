"""Automated Matplotlib Chart Suite (25+ PNG + SVG charts) for GRAPH-BENCH-02.

Strictly reuses the shared `analysis.visualization` style (`research.mplstyle`), `save_figure`,
and `ChartRegistry`. Never hardcodes measurements; visually distinguishes MEASURED (solid lines /
filled bars) from EXTRAPOLATED (dashed lines / hatched bars) with units, legends, and scenario IDs.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from analysis.visualization.export import ChartRegistry, apply_research_style, save_figure

RAW_DIR = BENCH02_ROOT / "results" / "raw"
PROC_DIR = BENCH02_ROOT / "results" / "processed"
CHARTS_DIR = BENCH02_ROOT / "results" / "charts"

VARIANT_COLORS: dict[str, str] = {
    "P01": "#D95F02",
    "P02": "#7570B3",
    "P03": "#E7298A",
    "P04": "#66A61E",
    "P05": "#E6AB02",
    "P06": "#A6761D",
    "P07": "#1B9E77",
    "P08": "#0072B2",
    "P09": "#56B4E9",
    "P10": "#CC0000",
    "P11": "#8C564B",
    "P12": "#009E73",
}


def _load(p: Path) -> dict[str, Any]:
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def generate_all_charts(raw_dir: Path = RAW_DIR, proc_dir: Path = PROC_DIR, charts_dir: Path = CHARTS_DIR) -> dict[str, Any]:
    apply_research_style()
    charts_dir.mkdir(parents=True, exist_ok=True)

    s1 = _load(raw_dir / "stage1_storage_scalability.json")
    s2 = _load(raw_dir / "stage2_snapshot_strategy.json")
    s3 = _load(raw_dir / "stage3_historical_reconstruction.json")
    s4 = _load(raw_dir / "stage4_checkpoint_optimization.json")
    s5 = _load(raw_dir / "stage5_cache_scalability.json")
    s6 = _load(raw_dir / "stage6_concurrent_workload.json")
    s7 = _load(raw_dir / "stage7_database_maintenance.json")
    s8 = _load(raw_dir / "stage8_durability_recovery.json")
    s9 = _load(raw_dir / "stage9_cold_storage.json")
    s10 = _load(raw_dir / "stage10_local_vs_remote.json")
    s11 = _load(raw_dir / "stage11_integration_validation.json")
    cost = _load(proc_dir / "cost_analysis.json")
    mcg = _load(proc_dir / "monte_carlo_growth.json")
    dec = _load(proc_dir / "consolidated_decision_analysis.json")

    reg = ChartRegistry(
        experiment_id="EXP-05",
        config_version=dec.get("config_version", "GRAPH-BENCH-02-v1.0"),
        config_sha256=dec.get("config_sha256", ""),
    )
    prof_tag = s2.get("profile", "standard")

    def _emit(cid: str, stem: str, title: str, src: str, fig: plt.Figure, notes: str = "") -> None:
        files = save_figure(fig, charts_dir, stem, formats=("png", "svg"), dpi=150, close=True)
        reg.register(cid, title, src, files, notes=notes)

    # 1-3: Stage I Case A: Graph count vs Read, Write, DB Size (separating measured vs resource-limited)
    ca = s1.get("case_a_many_graphs", {})
    if ca:
        for cid, stem, metric_label, unit, getter in [
            ("C01", "01_graphs_vs_read_latency", f"Case A: Stored Graph Count vs Active Graph Read Latency (p50) [{prof_tag}]", "Latency (ms, p50)", lambda d: d.get("full_load_ms", {}).get("p50")),
            ("C02", "02_graphs_vs_write_latency", f"Case A: Stored Graph Count vs Active Graph Update Latency (p50) [{prof_tag}]", "Latency (ms, p50)", lambda d: d.get("update_ms", {}).get("p50")),
            ("C03", "03_graphs_vs_db_size", f"Case A: Stored Graph Count vs Combined Storage Size (PG + External) [{prof_tag}]", "Total Storage (MiB)", lambda d: (d.get("footprint", {}).get("combined_bytes", 0) / (1024 * 1024))),
        ]:
            fig, ax = plt.subplots(figsize=(9.5, 5.2))
            for vid, pts in ca.items():
                if not isinstance(pts, dict) or pts.get("status") == "NOT_TESTED":
                    continue
                xs, ys = [], []
                for k, v in sorted(pts.items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 0):
                    if isinstance(v, dict) and v.get("status") == "MEASURED":
                        val = getter(v)
                        if val is not None:
                            xs.append(int(k))
                            ys.append(float(val))
                if xs:
                    ax.plot(xs, ys, marker="o", linewidth=2.0, label=f"{vid} (MEASURED)", color=VARIANT_COLORS.get(vid))
            ax.set_xscale("log")
            ax.set_xlabel("Total Stored Independent Graphs (log scale, 10 active hot graphs)")
            ax.set_ylabel(unit)
            ax.set_title(metric_label)
            ax.grid(True, alpha=0.3)
            ax.legend(ncol=3, fontsize=8)
            fig.tight_layout()
            _emit(cid, stem, metric_label, "stage1_storage_scalability.json", fig)

    # 4: Case B: Single Large Graph Node Scaling vs Full Load & Storage
    cb = s1.get("case_b_large_single_graph", {})
    if cb:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 5.0))
        for vid, pts in cb.items():
            if not isinstance(pts, dict) or pts.get("status") == "NOT_TESTED":
                continue
            xs, ys_r, ys_sz = [], [], []
            for k, v in pts.items():
                if isinstance(v, dict) and v.get("status") == "MEASURED" and int(v.get("edge_factor", 0)) == 3:
                    xs.append(int(v["nodes"]))
                    ys_r.append(float(v["full_load_ms"]["p50"]))
                    ys_sz.append(float(v["footprint"]["combined_bytes"]) / (1024 * 1024))
            if xs:
                order = np.argsort(xs)
                xs_s = [xs[i] for i in order]
                ax1.plot(xs_s, [ys_r[i] for i in order], marker="s", linewidth=2.0, label=vid, color=VARIANT_COLORS.get(vid))
                ax2.plot(xs_s, [ys_sz[i] for i in order], marker="s", linewidth=2.0, label=vid, color=VARIANT_COLORS.get(vid))
        for ax, yl, ttl in [
            (ax1, "Full Load p50 Latency (ms)", "Case B: Single-Graph Nodes vs Load Time (3x edges)"),
            (ax2, "Combined Footprint (MiB)", "Case B: Single-Graph Nodes vs Storage Footprint (3x edges)"),
        ]:
            ax.set_xscale("log")
            ax.set_yscale("log")
            ax.set_xlabel("Nodes in Single Graph (log scale)")
            ax.set_ylabel(yl)
            ax.set_title(ttl)
            ax.grid(True, alpha=0.3)
            ax.legend(fontsize=8)
        fig.suptitle(f"GRAPH-BENCH-02 Stage I Case B: Single Large Graph Scalability (MEASURED, {prof_tag})")
        fig.tight_layout()
        _emit("C04", "04_case_b_single_graph_scaling", "Case B: Single Large Graph Scaling", "stage1_storage_scalability.json", fig)

    # 5: Revisions vs DB Size (Measured + Extrapolated dashed to 1M revisions)
    by_pct = s2.get("by_change_pct", {})
    ref_pct = "5.0%" if "5.0%" in by_pct else (list(by_pct.keys())[len(by_pct) // 2] if by_pct else "")
    s2_ref = by_pct.get(ref_pct, {})
    if s2_ref:
        fig, ax = plt.subplots(figsize=(10.0, 5.4))
        revs_meas_max = int(s2.get("revisions", 100))
        x_meas = np.array([10, max(20, revs_meas_max // 2), revs_meas_max], dtype=float)
        x_ext = np.array([revs_meas_max, 1000, 10000, 100000, 1_000_000], dtype=float)
        x_ext = x_ext[x_ext >= revs_meas_max]
        for vid in ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P10", "P11", "P12"):
            e = s2_ref.get(vid, {})
            if e.get("status") != "MEASURED":
                continue
            raw_bpr = float(e["bytes_per_rev"])
            if vid == "P10":
                pt = e.get("footprint", {}).get("per_table", {})
                revs_m = max(1, int(e.get("revisions_measured", 1)))
                hb = int(pt.get("p10_snapshots", {}).get("total_bytes", 0)) + int(pt.get("p10_outbox", {}).get("total_bytes", 0))
                if hb > 0:
                    raw_bpr = float(hb) / revs_m
            bpr_mb = raw_bpr / (1024 * 1024)
            col = VARIANT_COLORS.get(vid)
            ax.plot(x_meas, x_meas * bpr_mb, linewidth=2.2, label=f"{vid} (MEASURED)", color=col)
            ax.plot(x_ext, x_ext * bpr_mb, linewidth=1.6, linestyle="--", alpha=0.75, color=col)
        ax.axvline(revs_meas_max, color="#444444", linestyle=":", linewidth=1.2)
        ax.text(revs_meas_max * 1.1, ax.get_ylim()[1] * 0.15 if ax.get_ylim()[1] > 0 else 1, "Solid=MEASURED | Dashed=EXTRAPOLATED", fontsize=8)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel(f"Revision Count (log scale, {ref_pct} change rate, N={s2.get('n_nodes')} nodes)")
        ax.set_ylabel("Cumulative Storage Size (MiB, log scale)")
        ax.set_title(f"Stage II: Revision Count vs Storage Growth (Measured vs Extrapolated to 1M Revisions) [{prof_tag}]")
        ax.grid(True, alpha=0.3)
        ax.legend(ncol=2, fontsize=8)
        fig.tight_layout()
        _emit("C05", "05_revisions_vs_db_size", "Revisions vs DB Size (Measured & Extrapolated)", "stage2_snapshot_strategy.json", fig)

    # 6: Revisions vs Reconstruction Time (Stage III depth curve)
    s3_v = s3.get("variants", {})
    if s3_v:
        fig, ax = plt.subplots(figsize=(10.0, 5.2))
        for vid, e in s3_v.items():
            if e.get("status") != "MEASURED":
                continue
            dc = e.get("depth_curve_ms", {})
            if not dc:
                continue
            pts = sorted((int(k), float(v)) for k, v in dc.items())
            ax.plot([p[0] for p in pts], [p[1] for p in pts], marker="o", linewidth=1.9, label=vid, color=VARIANT_COLORS.get(vid))
        ax.set_xlabel(f"Target Historical Revision Number (N={s3.get('n_nodes')} nodes, {s3.get('change_pct')}% churn)")
        ax.set_ylabel("Reconstruction Latency (ms)")
        ax.set_title(f"Stage III: Revision Depth vs Historical Graph Reconstruction Latency (MEASURED) [{prof_tag}]")
        ax.grid(True, alpha=0.3)
        ax.legend(ncol=3, fontsize=8)
        fig.tight_layout()
        _emit("C06", "06_revisions_vs_reconstruction_time", "Revisions vs Reconstruction Latency", "stage3_historical_reconstruction.json", fig)

    # 7: Change % vs Stored Bytes per Commit / Delta Size
    if by_pct:
        fig, ax = plt.subplots(figsize=(10.0, 5.2))
        pct_keys = sorted(by_pct.keys(), key=lambda s: float(s.rstrip("%")))
        xs_pct = [float(k.rstrip("%")) for k in pct_keys]
        for vid in ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P11", "P12"):
            ys = []
            valid_x = []
            for x, k in zip(xs_pct, pct_keys):
                e = by_pct[k].get(vid, {})
                if e.get("status") == "MEASURED":
                    valid_x.append(x)
                    ys.append(float(e["bytes_per_rev"]) / 1024.0)
            if valid_x:
                ax.plot(valid_x, ys, marker="o", linewidth=2.0, label=vid, color=VARIANT_COLORS.get(vid))
        ax.set_xlabel("Percentage of Changed Elements per Revision (%)")
        ax.set_ylabel("Effective Footprint per Revision (KiB/rev)")
        ax.set_title(f"Stage II: Change Intensity (%) vs Storage Footprint per Revision (MEASURED) [{prof_tag}]")
        ax.grid(True, alpha=0.3)
        ax.legend(ncol=3, fontsize=8)
        fig.tight_layout()
        _emit("C07", "07_change_pct_vs_delta_size", "Change % vs Storage per Revision", "stage2_snapshot_strategy.json", fig)

    # 8 & 9: Checkpoint Interval vs Reconstruction Cost & Disk Usage (Stage IV)
    s4_sw = s4.get("sweep", {})
    s4_ref = s4.get("pareto_reference_change_pct", "5.0%")
    if s4_ref in s4_sw:
        d4 = s4_sw[s4_ref]
        statics = sorted((v["interval"], v) for k, v in d4.items() if v.get("mode") == "static")
        if statics:
            ks = [x[0] for x in statics]
            rec_p50 = [float(x[1]["reconstruct_ms"]["p50"]) for x in statics]
            disk_kib = [float(x[1]["bytes_per_rev"]) / 1024.0 for x in statics]

            fig, ax = plt.subplots(figsize=(9.0, 5.0))
            ax.plot(ks, rec_p50, marker="o", linewidth=2.2, color="#1B9E77", label="P07 Static Interval (MEASURED)")
            for alabel, col, ls in [("adaptive_low_read", "#0072B2", "--"), ("adaptive_high_read", "#D95F02", "-.")]:
                if alabel in d4:
                    ax.axhline(float(d4[alabel]["reconstruct_ms"]["p50"]), color=col, linestyle=ls, linewidth=1.8, label=f"P12 {alabel}")
            ax.set_xlabel("Static Checkpoint Interval k (revisions)")
            ax.set_ylabel("Random Historical Reconstruction Latency (ms, p50)")
            ax.set_title(f"Stage IV: Checkpoint Frequency vs Reconstruction Cost ({s4_ref} churn, {prof_tag})")
            ax.grid(True, alpha=0.3)
            ax.legend(fontsize=8)
            fig.tight_layout()
            _emit("C08", "08_checkpoint_freq_vs_reconstruct", "Checkpoint Frequency vs Reconstruction Time", "stage4_checkpoint_optimization.json", fig)

            fig, ax = plt.subplots(figsize=(9.0, 5.0))
            ax.plot(ks, disk_kib, marker="s", linewidth=2.2, color="#7570B3", label="P07 Static Interval (MEASURED)")
            for alabel, col, ls in [("adaptive_low_read", "#0072B2", "--"), ("adaptive_high_read", "#D95F02", "-.")]:
                if alabel in d4:
                    ax.axhline(float(d4[alabel]["bytes_per_rev"]) / 1024.0, color=col, linestyle=ls, linewidth=1.8, label=f"P12 {alabel}")
            ax.set_xlabel("Static Checkpoint Interval k (revisions)")
            ax.set_ylabel("Storage Footprint per Revision (KiB/rev)")
            ax.set_title(f"Stage IV: Checkpoint Frequency vs Disk Consumption ({s4_ref} churn, {prof_tag})")
            ax.grid(True, alpha=0.3)
            ax.legend(fontsize=8)
            fig.tight_layout()
            _emit("C09", "09_checkpoint_freq_vs_disk", "Checkpoint Frequency vs Disk Usage", "stage4_checkpoint_optimization.json", fig)

    # 10 & 11: Concurrent Clients vs p95 Latency & Throughput (Stage VI)
    s6_mat = s6.get("scaling_matrix", {})
    if s6_mat:
        fig1, ax1 = plt.subplots(figsize=(9.0, 5.0))
        fig2, ax2 = plt.subplots(figsize=(9.0, 5.0))
        for ratio_k, cdict in s6_mat.items():
            pts = sorted((int(c), v) for c, v in cdict.items() if v.get("status") == "MEASURED")
            xs = [p[0] for p in pts]
            ax1.plot(xs, [float(p[1]["latency_ms"]["p95"]) for p in pts], marker="o", linewidth=2.0, label=f"R/W {ratio_k}")
            ax2.plot(xs, [float(p[1]["rps"]) for p in pts], marker="s", linewidth=2.0, label=f"R/W {ratio_k}")
        ax1.set_xlabel("Concurrent Clients")
        ax1.set_ylabel("End-to-End Operation Latency p95 (ms)")
        ax1.set_title(f"Stage VI: Concurrent Clients vs p95 Latency (MEASURED, {prof_tag})")
        ax1.grid(True, alpha=0.3)
        ax1.legend()
        fig1.tight_layout()
        _emit("C10", "10_clients_vs_p95", "Concurrent Clients vs p95 Latency", "stage6_concurrent_workload.json", fig1)

        ax2.set_xlabel("Concurrent Clients")
        ax2.set_ylabel("Sustained Throughput (ops/s)")
        ax2.set_title(f"Stage VI: Concurrent Clients vs Throughput (MEASURED, {prof_tag})")
        ax2.grid(True, alpha=0.3)
        ax2.legend()
        fig2.tight_layout()
        _emit("C11", "11_clients_vs_throughput", "Concurrent Clients vs Throughput", "stage6_concurrent_workload.json", fig2)

    # 12 & 13: Cache Scalability: Active Graphs / Multi-Worker RAM & Cache Hit Ratio by Strategy (Stage V)
    s5_w = s5.get("multi_worker_rss", {})
    s5_d = s5.get("by_distribution", {})
    if s5_w:
        fig, ax = plt.subplots(figsize=(8.8, 4.8))
        pts = sorted((int(k), v) for k, v in s5_w.items())
        ws = [p[0] for p in pts]
        rss = [float(p[1]["total_rss_mib"]) for p in pts]
        ax.bar([str(w) for w in ws], rss, color="#0072B2", alpha=0.85)
        for i, v in enumerate(rss):
            ax.text(i, v + max(rss) * 0.02, f"{v:.1f} MiB", ha="center", fontsize=8.5)
        ax.set_xlabel("Backend Python Worker Processes (each holding active graph set)")
        ax.set_ylabel("Combined Multi-Process RSS RAM (MiB)")
        ax.set_title(f"Stage V: Multi-Worker Graph Duplication vs Total RAM Footprint (MEASURED, {prof_tag})")
        ax.grid(True, axis="y", alpha=0.3)
        fig.tight_layout()
        _emit("C12", "12_active_graphs_workers_vs_ram", "Workers / Active Graphs vs RAM", "stage5_cache_scalability.json", fig)

    if s5_d:
        fig, ax = plt.subplots(figsize=(11.0, 5.2))
        dists = list(s5_d.keys())
        strats = list(s5_d[dists[0]].keys())
        x = np.arange(len(strats))
        w = 0.8 / max(1, len(dists))
        for di, dist in enumerate(dists):
            vals = [float(s5_d[dist][st]["hit_ratio"]) * 100.0 for st in strats]
            ax.bar(x + di * w, vals, width=w, label=dist)
        ax.set_xticks(x + w * (len(dists) - 1) / 2)
        ax.set_xticklabels(strats, rotation=28, ha="right", fontsize=8)
        ax.set_ylabel("Cache Hit Ratio (%)")
        ax.set_title(f"Stage V: Cache Hit Ratio across 10 Strategies & Activity Distributions (MEASURED, {prof_tag})")
        ax.grid(True, axis="y", alpha=0.3)
        ax.legend(title="Distribution")
        fig.tight_layout()
        _emit("C13", "13_cache_hit_ratio_by_strategy", "Cache Hit Ratio across Strategies", "stage5_cache_scalability.json", fig)

    # 14: Index Size vs Data Size across Variants (Stage II)
    if s2_ref:
        fig, ax = plt.subplots(figsize=(10.5, 5.0))
        vids = [v for v in ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P08", "P09", "P10", "P11", "P12") if s2_ref.get(v, {}).get("status") == "MEASURED"]
        tbl_kb = [float(s2_ref[v]["footprint"]["pg_table_bytes"]) / 1024.0 for v in vids]
        toast_kb = [float(s2_ref[v]["footprint"]["pg_toast_bytes"]) / 1024.0 for v in vids]
        idx_kb = [float(s2_ref[v]["footprint"]["pg_index_bytes"]) / 1024.0 for v in vids]
        ext_kb = [float(s2_ref[v]["footprint"]["external_bytes"]) / 1024.0 for v in vids]
        x = np.arange(len(vids))
        ax.bar(x, tbl_kb, label="PG Heap Table (KiB)", color="#1B9E77")
        ax.bar(x, toast_kb, bottom=tbl_kb, label="PG TOAST (KiB)", color="#E6AB02")
        b2 = [a + b for a, b in zip(tbl_kb, toast_kb)]
        ax.bar(x, idx_kb, bottom=b2, label="PG Indexes (KiB)", color="#7570B3")
        b3 = [a + b for a, b in zip(b2, idx_kb)]
        ax.bar(x, ext_kb, bottom=b3, label="External (Neo4j / Cold) (KiB)", color="#CC0000")
        ax.set_xticks(x)
        ax.set_xticklabels(vids)
        ax.set_ylabel("Total Storage Breakdown (KiB)")
        ax.set_title(f"Stage II: Heap vs TOAST vs Index vs External Storage Size ({ref_pct} churn, {prof_tag})")
        ax.grid(True, axis="y", alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        _emit("C14", "14_index_vs_dataset_size", "Index vs Table/TOAST/External Size", "stage2_snapshot_strategy.json", fig)

    # 15-17: WAL Generation, Write Amplification, Read Amplification (Stage II)
    if s2_ref:
        vids = [v for v in ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P08", "P09", "P10", "P11", "P12") if s2_ref.get(v, {}).get("status") == "MEASURED"]
        for cid, stem, title, yl, fn in [
            ("C15", "15_wal_vs_snapshot_strategy", f"Stage II: PostgreSQL WAL Generated per Revision ({ref_pct} churn, {prof_tag})", "WAL Bytes / Revision (KiB)", lambda e: float(e["wal_bytes_per_rev"]) / 1024.0),
            ("C16", "16_write_amplification", f"Stage II: Storage Write Amplification Ratio (Disk/Logical Stored) ({ref_pct} churn, {prof_tag})", "Write Amplification (x)", lambda e: float(e["write_amplification"])),
            ("C17", "17_read_amplification", f"Stage II: Read Amplification Ratio (Read Bytes / Raw Graph) ({ref_pct} churn, {prof_tag})", "Read Amplification (x)", lambda e: float(e["read_amplification"])),
        ]:
            fig, ax = plt.subplots(figsize=(10.0, 4.8))
            vals = [fn(s2_ref[v]) for v in vids]
            cols = [VARIANT_COLORS.get(v, "#333333") for v in vids]
            ax.bar(vids, vals, color=cols, alpha=0.88)
            ax.set_ylabel(yl)
            ax.set_title(title)
            ax.grid(True, axis="y", alpha=0.3)
            fig.tight_layout()
            _emit(cid, stem, title, "stage2_snapshot_strategy.json", fig)

    # 18: Partitioning Impact (Stage VII)
    s7_p = s7.get("partitioning_comparison", {})
    if s7_p:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.8))
        labels = list(s7_p.keys())
        read_p50 = [float(s7_p[k]["read_ms"]["p50"]) for k in labels]
        vac_ms = [float(s7_p[k]["vacuum_analyze_ms"]) for k in labels]
        ax1.bar(labels, read_p50, color="#0072B2")
        ax1.set_ylabel("Point Read Latency p50 (ms)")
        ax1.set_title("Read Latency (Partition Pruning Verified)")
        ax1.tick_params(axis="x", rotation=18)
        ax2.bar(labels, vac_ms, color="#1B9E77")
        ax2.set_ylabel("VACUUM ANALYZE Duration (ms)")
        ax2.set_title("Maintenance Overhead by Partitioning")
        ax2.tick_params(axis="x", rotation=18)
        fig.suptitle(f"Stage VII: Impact of PostgreSQL Declarative Partitioning (MEASURED, {prof_tag})")
        fig.tight_layout()
        _emit("C18", "18_partitioning_impact", "Impact of Declarative Partitioning", "stage7_database_maintenance.json", fig)

    # 19: PostgreSQL vs PostgreSQL + Neo4j (Stage XI Production-like Integration)
    s11_m = s11.get("modes", {})
    if s11_m:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 5.0))
        modes = list(s11_m.keys())
        ops = ["get_graph", "save_model", "get_historical", "blast_radius"]
        x = np.arange(len(ops))
        w = 0.8 / max(1, len(modes))
        for mi, m in enumerate(modes):
            vals = [float(s11_m[m]["e2e_ms"].get(op, {}).get("p50") or 0.0) for op in ops]
            ax1.bar(x + mi * w, vals, width=w, label=m)
        ax1.set_xticks(x + w * (len(modes) - 1) / 2)
        ax1.set_xticklabels(ops, rotation=15)
        ax1.set_ylabel("End-to-End HTTP Latency p50 (ms)")
        ax1.set_title("Stage XI: E2E API Latency by Architecture")
        ax1.legend(fontsize=7.5)
        ax1.grid(True, axis="y", alpha=0.3)

        rams = [float(s11_m[m].get("combined_service_ram_mib", 0.0)) for m in modes]
        ax2.bar(modes, rams, color=["#CC0000", "#D95F02", "#0072B2", "#1B9E77"][: len(modes)])
        ax2.set_ylabel("Combined Live Container RAM (MiB)")
        ax2.set_title("Stage XI: Combined Service RAM Footprint")
        ax2.tick_params(axis="x", rotation=18)
        ax2.grid(True, axis="y", alpha=0.3)
        fig.suptitle(f"Stage XI: PostgreSQL+Neo4j vs PostgreSQL+Python Architectures (MEASURED, {prof_tag})")
        fig.tight_layout()
        _emit("C19", "19_postgres_vs_pg_neo4j_e2e", "PostgreSQL vs PostgreSQL+Neo4j Integration", "stage11_integration_validation.json", fig)

    # 20: Local vs Remote Reconstruction under Network RTT (Stage X)
    s10_p = s10.get("probes", [])
    if s10_p:
        fig, ax = plt.subplots(figsize=(9.5, 5.0))
        pts = sorted((float(p["rtt_ms"]), p) for p in s10_p if float(p.get("bw_mbps", 100.0)) == 100.0)
        if not pts:
            pts = sorted((float(p["rtt_ms"]), p) for p in s10_p)
        rtts = [p[0] for p in pts]
        ax.plot(rtts, [float(p[1]["server_reconstruct_full"]["total_ms"]["p50"]) for p in pts], marker="o", linewidth=2.0, label="Server Reconstruct + Full JSON Transfer", color="#D95F02")
        ax.plot(rtts, [float(p[1]["bundle_local_reconstruct"]["total_ms"]["p50"]) for p in pts], marker="s", linewidth=2.0, label="Compressed Bundle + Local Reconstruct", color="#1B9E77")
        ax.plot(rtts, [float(p[1]["remote_query_ms"]["p50"]) for p in pts], marker="^", linewidth=1.8, linestyle="--", label="Remote Blast-Radius Query", color="#CC0000")
        ax.plot(rtts, [float(p[1]["local_query_ms"]["p50"]) for p in pts], marker="d", linewidth=1.8, linestyle=":", label="Local RAM Blast-Radius Query", color="#0072B2")
        ax.set_xlabel("Kernel tc/netem Network RTT (ms) at 100 Mb/s")
        ax.set_ylabel("Latency p50 (ms)")
        ax.set_title(f"Stage X: Local vs Remote Reconstruction & Query Latency across RTT (MEASURED, {prof_tag})")
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        _emit("C20", "20_local_vs_remote_rtt", "Local vs Remote Reconstruction across Network RTT", "stage10_local_vs_remote.json", fig)

    # 21 & 22: Forecasted Data Growth Over Time & Projected 3-Year Infrastructure Cost (EXTRAPOLATED)
    std_cost = cost.get("scenarios", {}).get("standard_managed_cloud", {}).get("architectures", {})
    if std_cost:
        fig, ax = plt.subplots(figsize=(10.0, 5.2))
        months = [1, 12, 36, 60]
        for aid, col in [
            ("PG_P01_JSONB", "#D95F02"),
            ("PG_P02_BINARY", "#7570B3"),
            ("PG_P03_TEMPORAL", "#E7298A"),
            ("PG_P07_CKPT_DELTA", "#1B9E77"),
            ("PG_P09_OBJECT_STORE", "#56B4E9"),
            ("PG_P10_NEO4J_REF", "#CC0000"),
        ]:
            if aid not in std_cost:
                continue
            ys = [float(std_cost[aid]["projections"]["10000"][f"{m}m"]["peak_pg_gb"]) + float(std_cost[aid]["projections"]["10000"][f"{m}m"]["peak_cold_gb"]) for m in months]
            ax.plot(months, ys, marker="o", linestyle="--", linewidth=2.0, label=f"{std_cost[aid]['label']} (EXTRAPOLATED)", color=col)
        ax.set_xlabel("Time Horizon (Months, starting at 10,000 graphs, +35%/yr growth)")
        ax.set_ylabel("Projected Total Storage Footprint (GB)")
        ax.set_title("Economic Forecast: Projected Data Growth Over 1m-5y (EXTRAPOLATED from Measured Unit Footprints)")
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        _emit("C21", "21_projected_data_growth", "Projected Data Growth Over Time (Extrapolated)", "cost_analysis.json", fig)

        fig, ax = plt.subplots(figsize=(10.5, 5.2))
        scales = ["1000", "10000", "100000", "1000000"]
        x = np.arange(len(scales))
        archs_plot = ["PG_P01_JSONB", "PG_P07_CKPT_DELTA", "PG_P09_OBJECT_STORE", "PG_P10_NEO4J_REF"]
        archs_plot = [a for a in archs_plot if a in std_cost]
        w = 0.8 / max(1, len(archs_plot))
        for ai, aid in enumerate(archs_plot):
            vals = [float(std_cost[aid]["projections"][sc]["36m"]["total_usd"]) for sc in scales]
            ax.bar(x + ai * w, vals, width=w, hatch="//", alpha=0.85, label=f"{aid} (EXTRAPOLATED)")
        ax.set_yscale("log")
        ax.set_xticks(x + w * (len(archs_plot) - 1) / 2)
        ax.set_xticklabels(["1k graphs", "10k graphs", "100k graphs", "1M graphs"])
        ax.set_ylabel("Projected 3-Year Total Cost (USD, log scale)")
        ax.set_title("Economic Forecast: 3-Year Infrastructure TCO across Graph Scales (Standard Cloud Scenario, EXTRAPOLATED)")
        ax.grid(True, axis="y", alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        _emit("C22", "22_projected_infrastructure_costs", "Projected 3-Year Infrastructure Costs", "cost_analysis.json", fig)

    # 23: Decision Heatmap across Criteria & Variants
    norm_s = dec.get("baseline_evaluation", {}).get("normalized_scores", {})
    if norm_s:
        vids = sorted(norm_s.keys())
        crits = list(norm_s[vids[0]].keys())
        mat = np.array([[float(norm_s[v][c]["value"]) for c in crits] for v in vids], dtype=float)
        fig, ax = plt.subplots(figsize=(11.5, 6.0))
        im = ax.imshow(mat, cmap="YlGn", vmin=1.0, vmax=5.0, aspect="auto")
        ax.set_xticks(np.arange(len(crits)))
        ax.set_xticklabels(crits, rotation=32, ha="right", fontsize=8.5)
        ax.set_yticks(np.arange(len(vids)))
        ax.set_yticklabels(vids, fontsize=9)
        for i in range(len(vids)):
            for j in range(len(crits)):
                ax.text(j, i, f"{mat[i, j]:.2f}", ha="center", va="center", fontsize=7.5, color="#111111")
        plt.colorbar(im, ax=ax, label="Normalized Score (1 = worst, 5 = best)")
        ax.set_title("MCDA Heatmap: Normalized Criterion Scores across Qualified Variants P01-P12")
        fig.tight_layout()
        _emit("C23", "23_results_heatmap", "MCDA Normalized Scores Heatmap", "consolidated_decision_analysis.json", fig)

    # 24: Pareto Frontier (2D Projection: Performance vs Cost/Efficiency + 4D Pareto markers)
    p2d = dec.get("pareto", {}).get("projection_2d_perf_vs_eff", {})
    if p2d and p2d.get("points"):
        fig, ax = plt.subplots(figsize=(8.8, 5.4))
        for pt in p2d["points"]:
            if pt["x"] is None or pt["y"] is None:
                continue
            vid = pt["variant"]
            mk = "*" if pt.get("on_2d_frontier") else ("o" if pt.get("on_full_frontier") else "x")
            sz = 180 if pt.get("on_2d_frontier") else 75
            ax.scatter(pt["x"], pt["y"], s=sz, marker=mk, color=VARIANT_COLORS.get(vid, "#333333"), zorder=3)
            ax.annotate(vid, (pt["x"], pt["y"]), xytext=(5, 4), textcoords="offset points", fontsize=8.5)
        poly = p2d.get("frontier_polyline", [])
        if len(poly) >= 2:
            ax.plot([p["x"] for p in poly], [p["y"] for p in poly], linestyle="--", color="#111111", linewidth=1.4, label="2D Pareto Frontier")
        ax.set_xlabel("Macro Objective: Performance (Write + Reconstruction, 1..5)")
        ax.set_ylabel("Macro Objective: Efficiency & Cost (Storage + RAM + TCO, 1..5)")
        ax.set_title("Multi-Objective Pareto Frontier (* = 2D Pareto, o = 4D Pareto, x = Dominated)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        fig.tight_layout()
        _emit("C24", "24_pareto_frontier", "Multi-Objective Pareto Frontier", "consolidated_decision_analysis.json", fig)

    # 25: OAT Tornado Chart (Top Winner Margin Sensitivity to +/-50% Single-Weight Changes)
    oat = dec.get("oat_sensitivity", {})
    if oat and oat.get("per_criterion"):
        base_rk = dec["baseline_evaluation"]["ranking"]
        top_w = base_rk["winners"][0]
        base_margin = float(base_rk.get("margin_to_second") or 0.0)
        crits = sorted(oat["per_criterion"].keys())
        lows, highs = [], []
        for c in crits:
            checks = {ch["delta_label"]: ch for ch in oat["per_criterion"][c].get("discrete_checks", [])}
            m_neg = float(checks.get("-50%", {}).get("margin_to_second") or base_margin)
            m_pos = float(checks.get("+50%", {}).get("margin_to_second") or base_margin)
            if checks.get("-50%", {}).get("flipped"):
                m_neg = -abs(m_neg)
            if checks.get("+50%", {}).get("flipped"):
                m_pos = -abs(m_pos)
            lows.append(m_neg - base_margin)
            highs.append(m_pos - base_margin)
        order = np.argsort([abs(hi - lo) for lo, hi in zip(lows, highs)])
        fig, ax = plt.subplots(figsize=(9.5, 5.2))
        y = np.arange(len(crits))
        ax.barh(y, [lows[i] for i in order], color="#D95F02", alpha=0.85, label="-50% criterion weight")
        ax.barh(y, [highs[i] for i in order], color="#0072B2", alpha=0.85, label="+50% criterion weight")
        ax.axvline(0.0, color="#111111", linewidth=1.0)
        ax.set_yticks(y)
        ax.set_yticklabels([crits[i] for i in order], fontsize=8.5)
        ax.set_xlabel(f"Change in Winner ({top_w}) Margin vs #2 (score points)")
        ax.set_title(f"OAT Tornado Chart: Sensitivity of Winner ({top_w}) Margin to ±50% Weight Perturbations")
        ax.grid(True, axis="x", alpha=0.3)
        ax.legend()
        fig.tight_layout()
        _emit("C25", "25_oat_tornado_chart", "OAT Sensitivity Tornado Chart", "consolidated_decision_analysis.json", fig)

    # 26: Monte Carlo Distributions (Growth 3y Cost & MC-03 Score Distributions)
    mc3 = dec.get("monte_carlo", {}).get("MC-03_joint_uniform_25pct", {}).get("variants", {})
    if mc3 or mcg:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 5.0))
        if mc3:
            ordered_v = sorted(mc3.keys(), key=lambda v: mc3[v]["score_distribution"]["mean"], reverse=True)
            means = [mc3[v]["score_distribution"]["mean"] for v in ordered_v]
            p05 = [mc3[v]["score_distribution"]["p05"] for v in ordered_v]
            p95 = [mc3[v]["score_distribution"]["p95"] for v in ordered_v]
            y = np.arange(len(ordered_v))
            ax1.errorbar(
                means,
                y,
                xerr=[[m - lo for m, lo in zip(means, p05)], [hi - m for m, hi in zip(means, p95)]],
                fmt="o",
                color="#1B9E77",
                ecolor="#555555",
                capsize=3,
            )
            ax1.set_yticks(y)
            ax1.set_yticklabels(ordered_v)
            ax1.invert_yaxis()
            ax1.set_xlabel("MC-03 Composite Score (Mean ± [p05, p95], 10k draws)")
            ax1.set_title("Monte Carlo B: Decision Score Stability (MC-03 ±25%)")
            ax1.grid(True, axis="x", alpha=0.3)

        g_samples = mcg.get("plot_samples_3y", {}).get("cost_usd", {})
        if g_samples:
            keys_g = [k for k in ("P01", "P07", "P09", "P10") if k in g_samples]
            ax2.boxplot([g_samples[k] for k in keys_g], labels=keys_g, showfliers=False)
            ax2.set_yscale("log")
            ax2.set_ylabel("3-Year Cumulative TCO Distribution (USD, log scale)")
            ax2.set_title("Monte Carlo A: 3-Year Cost Uncertainty (10k Growth Draws, EXTRAPOLATED)")
            ax2.grid(True, axis="y", alpha=0.3)
        fig.suptitle("GRAPH-BENCH-02 Dual Monte Carlo Analysis (Growth Uncertainty + Architectural Stability)")
        fig.tight_layout()
        _emit("C26", "26_monte_carlo_distributions", "Monte Carlo Growth & Decision Distributions", "consolidated_decision_analysis.json + monte_carlo_growth.json", fig)

    # 27: Overall Architecture Ranking Bar Chart across Stakeholder Profiles
    if dec.get("baseline_evaluation"):
        scores = dec["baseline_evaluation"]["ranking"]["scores"]
        ordered = sorted(scores.items(), key=lambda kv: kv[1], reverse=True)
        fig, ax = plt.subplots(figsize=(10.0, 5.0))
        vids = [x[0] for x in ordered]
        vals = [float(x[1]) for x in ordered]
        cols = [VARIANT_COLORS.get(v, "#333333") for v in vids]
        ax.barh(vids, vals, color=cols, alpha=0.88)
        ax.invert_yaxis()
        for i, val in enumerate(vals):
            ax.text(val + 0.04, i, f"{val:.3f}", va="center", fontsize=8.5)
        ax.set_xlim(0, 5.4)
        ax.set_xlabel("Weighted Composite Score (1.0 .. 5.0)")
        ax.set_title("GRAPH-BENCH-02 Overall Architecture Ranking (Balanced Pre-Registered Weights)")
        ax.grid(True, axis="x", alpha=0.3)
        fig.tight_layout()
        _emit("C27", "27_architecture_ranking", "Overall Architecture Ranking", "consolidated_decision_analysis.json", fig)

    mpath = reg.write_manifest(charts_dir / "charts_manifest.json")
    return {"chart_count": len(reg.entries), "manifest": str(mpath)}


if __name__ == "__main__":
    out = generate_all_charts()
    print(f"GENERATED {out['chart_count']} PNG+SVG charts -> {out['manifest']}")
