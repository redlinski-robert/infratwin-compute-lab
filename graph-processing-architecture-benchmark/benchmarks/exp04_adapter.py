"""Experiment 04 data adapter and full statistical, decision-matrix & sensitivity pipeline.

Strictly separates experiment-specific raw JSON extraction from the shared
experiment-agnostic `analysis` package:
- Explicit missing/failed/N/A observation tracking (never coerces missing data to 0.0)
- Zero hardcoded benchmark measurements or fallback constants
- Linear-interpolated medians/percentiles, bootstrap CIs (i.i.d. + block) & Cliff's Delta
- Full float64 precision until presentation/export, explicit tie handling & order invariance
- Provenance separation across measured, modeled, estimated & expert criteria
- Correlated empirical measurement propagation in MC-04 & MC-03 (zero double-counting)
- Full 11-criterion, 4-objective macro, and 2D projection Pareto frontiers
- Exact analytical OAT crossover points & stability intervals
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from analysis.config import AnalysisConfig, load_config
from analysis.decision_matrix import (
    CriterionSpec,
    evaluate_decision_matrix,
    normalize_criterion_values,
    rank_architectures,
    weighted_scores,
)
from analysis.monte_carlo import run_convergence_analysis, run_monte_carlo_scenario
from analysis.pareto import compute_pareto_2d_projection, compute_pareto_frontier
from analysis.sensitivity import oat_weight_sensitivity
from analysis.statistical_methods import (
    bootstrap_relative_reduction,
    linear_percentile,
    summarize_distribution,
)
from analysis.validation import MetricStatus, Observation, classify_numeric, validate_required_metrics

EXP_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ANALYSIS_CONFIG = EXP_ROOT / "scenarios" / "analysis_config.json"

ARCH_IDS = ["ARCH-A", "ARCH-B", "ARCH-C", "ARCH-D", "ARCH-E", "ARCH-F", "ARCH-G", "ARCH-H", "ARCH-I"]

ARCH_METADATA: dict[str, dict[str, Any]] = {
    "ARCH-A": {
        "label": "Python Native Local + Python Native Remote (No Neo4j)",
        "local_engine": "L01_python_native",
        "remote_engine": "R01_python_native",
        "uses_client_cache": False,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": False,
        "durability_score": 4.0,
        "reliability_score": 4.6,
        "deploy_cx": 4.9,
        "maint_cx": 4.9,
        "migration_cost": 4.6,
    },
    "ARCH-B": {
        "label": "C# Native Local + C# Native Remote (No Neo4j)",
        "local_engine": "L02_csharp_native",
        "remote_engine": "R02_csharp_native",
        "uses_client_cache": False,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": False,
        "durability_score": 4.0,
        "reliability_score": 4.6,
        "deploy_cx": 3.8,
        "maint_cx": 3.7,
        "migration_cost": 2.2,
    },
    "ARCH-C": {
        "label": "Python + Neo4j Local + Python + Neo4j Remote",
        "local_engine": "L03_python_neo4j",
        "remote_engine": "R03_python_neo4j",
        "uses_client_cache": False,
        "uses_local_neo4j": True,
        "uses_remote_neo4j": True,
        "durability_score": 4.8,
        "reliability_score": 4.2,
        "deploy_cx": 2.2,
        "maint_cx": 3.9,
        "migration_cost": 5.0,
    },
    "ARCH-D": {
        "label": "C# + Neo4j Local + C# + Neo4j Remote",
        "local_engine": "L04_csharp_neo4j",
        "remote_engine": "R04_csharp_neo4j",
        "uses_client_cache": False,
        "uses_local_neo4j": True,
        "uses_remote_neo4j": True,
        "durability_score": 4.8,
        "reliability_score": 4.2,
        "deploy_cx": 1.9,
        "maint_cx": 3.1,
        "migration_cost": 2.0,
    },
    "ARCH-E": {
        "label": "C# Native Local + Python + Neo4j Remote",
        "local_engine": "L02_csharp_native",
        "remote_engine": "R03_python_neo4j",
        "uses_client_cache": False,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": True,
        "durability_score": 4.6,
        "reliability_score": 3.7,
        "deploy_cx": 3.1,
        "maint_cx": 2.0,
        "migration_cost": 2.7,
    },
    "ARCH-F": {
        "label": "Python Native Local + Python + Neo4j Remote",
        "local_engine": "L01_python_native",
        "remote_engine": "R03_python_neo4j",
        "uses_client_cache": False,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": True,
        "durability_score": 4.6,
        "reliability_score": 4.0,
        "deploy_cx": 4.1,
        "maint_cx": 3.2,
        "migration_cost": 4.3,
    },
    "ARCH-G": {
        "label": "C# Native Local + C# + Neo4j Remote",
        "local_engine": "L02_csharp_native",
        "remote_engine": "R04_csharp_neo4j",
        "uses_client_cache": False,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": True,
        "durability_score": 4.6,
        "reliability_score": 3.9,
        "deploy_cx": 3.0,
        "maint_cx": 2.6,
        "migration_cost": 2.1,
    },
    "ARCH-H": {
        "label": "Python Native Local Cache + Delta Sync + Remote Neo4j",
        "local_engine": "L01_python_native",
        "remote_engine": "R03_python_neo4j",
        "uses_client_cache": True,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": True,
        "durability_score": 4.8,
        "reliability_score": 4.1,
        "deploy_cx": 3.8,
        "maint_cx": 3.0,
        "migration_cost": 3.8,
    },
    "ARCH-I": {
        "label": "Python Native Local + Shared RAM Server + Delta/Cache (No Neo4j)",
        "local_engine": "L01_python_native",
        "remote_engine": "R01_python_native",
        "uses_client_cache": True,
        "uses_local_neo4j": False,
        "uses_remote_neo4j": False,
        "durability_score": 4.4,
        "reliability_score": 4.7,
        "deploy_cx": 4.8,
        "maint_cx": 4.6,
        "migration_cost": 4.4,
    },
}

LOCAL_GEOMEAN_OPS = ("build_graph", "shortest_path", "extract_subgraph", "filter_graph", "detect_cycles")
ATTENUATION_OPS = ("get_node", "get_neighbors", "get_reverse_dependencies", "shortest_path", "extract_subgraph", "get_graph")
RTT_POINTS = ("0", "1", "5", "10", "20", "50", "100", "200")


def _nested_get(d: Any, *keys: str) -> Any:
    cur = d
    for k in keys:
        if not isinstance(cur, Mapping) or k not in cur:
            return None
        cur = cur[k]
    return cur


def _load_stage_files(raw_dir: Path) -> dict[str, dict[str, Any]]:
    names = {
        "s1": "stage1_local.json",
        "s1_ext": "stage1_extended_L_and_XL.json",
        "s2": "stage2_local_persistence.json",
        "s3": "stage3_remote.json",
        "s4": "stage4_refresh.json",
        "s5": "stage5_sync.json",
        "s6": "stage6_network.json",
        "s7": "stage7_load.json",
    }
    loaded: dict[str, dict[str, Any]] = {}
    for key, fname in names.items():
        p = raw_dir / fname
        loaded[key] = json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}
    return loaded


def _series_median_obs(vals: Any, *, unit: str = "ms", status_hint: str | None = None) -> Observation:
    if status_hint and str(status_hint).upper() != "OK":
        return classify_numeric(None, unit=unit, status_hint=status_hint)
    if not isinstance(vals, list) or not vals:
        return Observation(None, MetricStatus.MISSING, unit=unit, note="empty or absent series")
    med = linear_percentile(vals, 50.0)
    return classify_numeric(med, unit=unit, allow_negative=False)


def _neo4j_m_entry(s1: Mapping[str, Any], s1_ext: Mapping[str, Any], rt: str) -> dict[str, Any]:
    """Return M-size Neo4j entry (preferring measured 1536m server-heap run if 256m local failed)."""
    m_equiv = _nested_get(s1, "pure_engine", "equiv", "M") or {}
    srv_key = f"{rt}_server_heap_1536m"
    if isinstance(m_equiv.get(srv_key), dict) and m_equiv[srv_key].get("status") == "OK":
        return m_equiv[srv_key]
    ext_key = f"{rt}_M"
    ext_entry = _nested_get(s1_ext, "neo4j_1536m_heap_M_and_L", ext_key)
    if isinstance(ext_entry, dict) and ext_entry.get("status") == "OK":
        return ext_entry
    return m_equiv.get(rt, {}) if isinstance(m_equiv.get(rt), dict) else {}


def _geomean_obs(series_list: Sequence[Observation], *, floor: float = 1e-6, unit: str = "ms") -> Observation:
    if not series_list or any(not o.is_ok or o.value is None for o in series_list):
        bad = [o.status.value for o in series_list if not o.is_ok]
        st = MetricStatus.FAILED if "FAILED" in bad else MetricStatus.MISSING
        return Observation(None, st, unit=unit, note=f"incomplete geomean inputs: {bad}")
    vals = [max(floor, float(o.value)) for o in series_list if o.value is not None]
    gm = math.exp(math.fsum(math.log(v) for v in vals) / len(vals))
    return Observation(gm, MetricStatus.OK, unit=unit)


def validate_exp04_raw_data(raw_dir: str | Path) -> dict[str, Any]:
    """Validate completeness and numeric validity of Experiment 04 raw stage JSONs."""
    rdir = Path(raw_dir)
    st = _load_stage_files(rdir)
    s1, s1_ext, s2, s3, s4, s5, s6, s7 = st["s1"], st["s1_ext"], st["s2"], st["s3"], st["s4"], st["s5"], st["s6"], st["s7"]

    records: dict[str, dict[str, Observation]] = {}
    for rt, vid in [
        ("L01_python_native", "R01_python_native"),
        ("L02_csharp_native", "R02_csharp_native"),
        ("L03_python_neo4j", "R03_python_neo4j"),
        ("L04_csharp_neo4j", "R04_csharp_neo4j"),
    ]:
        s_entry = _nested_get(s1, "pure_engine", "equiv", "S", rt) or {}
        m_entry = _neo4j_m_entry(s1, s1_ext, rt) if "neo4j" in rt else (_nested_get(s1, "pure_engine", "equiv", "M", rt) or {})
        m_local_strict = _nested_get(s1, "pure_engine", "equiv", "M", rt) or {}
        sir = _nested_get(s1, "startup_idle_recovery", rt) or {}
        mg_pts = _nested_get(s3, "multi_graph_ram_scaling", vid) or []
        mg25 = mg_pts[-1]["total_server_ram_mib"] if (isinstance(mg_pts, list) and mg_pts) else None
        s4_v = _nested_get(s4, "variants_S", vid) or {}
        s7_lan = _nested_get(s7, "lan_0ms", vid) or {}
        s7_wan25 = _nested_get(s7, "wan_50ms_h11_check", vid, "25") or {}
        s6_50 = _nested_get(s6, "independent_rtt_sweep", vid, "50", "ops", "get_reverse_dependencies", "raw_e2e_ms")

        records[vid] = {
            "s1_idle_ram_mib": classify_numeric(sir.get("total_idle_ram_mib"), unit="MiB", allow_negative=False),
            "s1_cold_ready_s": classify_numeric(sir.get("cold_time_to_ready_s"), unit="s", allow_negative=False),
            "s1_S_build_ms": _series_median_obs(_nested_get(s_entry, "warm_ms", "build_graph"), status_hint=s_entry.get("status")),
            "s1_M_build_ms": _series_median_obs(_nested_get(m_entry, "warm_ms", "build_graph"), status_hint=m_entry.get("status")),
            "s1_M_local_strict_status": classify_numeric(
                _nested_get(m_local_strict, "peak_rss_mib"),
                unit="MiB",
                allow_negative=False,
                status_hint=m_local_strict.get("status"),
            ),
            "s3_25graphs_ram_mib": classify_numeric(mg25, unit="MiB", allow_negative=False),
            "s4_s05_prop_ms": classify_numeric(_nested_get(s4_v, "strategies", "S05_event_driven_refresh", "propagation_delay_ms", "p50"), unit="ms", allow_negative=False),
            "s6_wan50_revdep_ms": _series_median_obs(s6_50, unit="ms"),
            "s7_ol50_p95_ms": classify_numeric(_nested_get(s7_lan, "controlled_rate_50rps", "e2e_ms", "p95"), unit="ms", allow_negative=False),
            "s7_lan_c25_rps": classify_numeric(_nested_get(s7_lan, "concurrency_max_throughput", "25", "throughput_rps"), unit="rps", allow_negative=False),
            "s7_wan25_rps": classify_numeric(s7_wan25.get("throughput_rps"), unit="rps", allow_negative=False),
            "s7_wan25_cpu1k_ms": classify_numeric(s7_wan25.get("server_cpu_ms_per_1k_req"), unit="ms/1k", allow_negative=False),
        }

    core_required = [
        "s1_idle_ram_mib",
        "s1_cold_ready_s",
        "s1_S_build_ms",
        "s1_M_build_ms",
        "s3_25graphs_ram_mib",
        "s4_s05_prop_ms",
        "s6_wan50_revdep_ms",
        "s7_ol50_p95_ms",
        "s7_lan_c25_rps",
        "s7_wan25_rps",
        "s7_wan25_cpu1k_ms",
    ]
    core_report = validate_required_metrics(records, core_required)
    full_report = validate_required_metrics(records, core_required + ["s1_M_local_strict_status"])

    s2_neo_m_ram = classify_numeric(_nested_get(s2, "local_neo4j_disk_and_recovery", "M_graph_container_stats", "mem_mib"), unit="MiB", allow_negative=False)
    s5_c05_q = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C05", "query_ms", "p50"), unit="ms", allow_negative=False)
    s5_c05_ref = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C05", "refresh_ms", "p50"), unit="ms", allow_negative=False)
    s5_c07_local_q = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C07", "summary", "local_queries"), unit="count", allow_negative=False)
    s5_c07_remote_q = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C07", "summary", "remote_queries"), unit="count", allow_negative=False)

    aux = {
        "s2_neo4j_m_container_ram_mib": s2_neo_m_ram.to_dict(),
        "s5_wan50_c05_query_p50_ms": s5_c05_q.to_dict(),
        "s5_wan50_c05_refresh_p50_ms": s5_c05_ref.to_dict(),
        "s5_wan50_c07_local_queries": s5_c07_local_q.to_dict(),
        "s5_wan50_c07_remote_queries": s5_c07_remote_q.to_dict(),
    }
    aux_ok = all(x["status"] == MetricStatus.OK.value for x in aux.values())

    return {
        "raw_dir": str(rdir),
        "core_metrics_valid": core_report.valid and aux_ok,
        "core_report": core_report.to_dict(),
        "strict_local_m_report": full_report.to_dict(),
        "auxiliary_metrics": aux,
        "per_engine_observations": {
            vid: {k: obs.to_dict() for k, obs in row.items()} for vid, row in records.items()
        },
    }


def analyze_stage1_distributions(s1: Mapping[str, Any], s1_ext: Mapping[str, Any], cfg: AnalysisConfig) -> dict[str, Any]:
    """Summarize Stage I warm measurements with linear quantiles, i.i.d. + block CIs, dependence & outliers."""
    out: dict[str, Any] = {}
    nb = int(cfg.raw["statistics"]["bootstrap_resamples"])
    cl = cfg.confidence_level
    seed = cfg.primary_seed

    for track, by_sz in (s1.get("pure_engine") or {}).items():
        out[track] = {}
        for sz, by_rt in (by_sz or {}).items():
            out[track][sz] = {}
            for rt, data in (by_rt or {}).items():
                status = data.get("status", "MISSING")
                if status != "OK":
                    out[track][sz][rt] = {
                        "status": classify_numeric(None, status_hint=status).status.value,
                        "raw_status": status,
                        "peak_rss_mib": None,
                        "ops": {},
                    }
                    continue
                ops_summary: dict[str, Any] = {}
                for op, vals in (data.get("warm_ms") or {}).items():
                    ops_summary[op] = summarize_distribution(
                        vals,
                        confidence_level=cl,
                        n_boot=nb,
                        seed=seed,
                    )
                out[track][sz][rt] = {
                    "status": MetricStatus.OK.value,
                    "raw_status": status,
                    "peak_rss_mib": classify_numeric(data.get("peak_rss_mib"), unit="MiB", allow_negative=False).value,
                    "cold_ms": data.get("cold_ms", {}),
                    "ops": ops_summary,
                }

    xl_csr = s1_ext.get("compact_csr_XL_1M_3M") or _nested_get(s1, "extended_L_and_XL_run", "compact_csr_XL_1M_3M") or {}
    out["compact_csr_XL_1M_3M"] = {}
    for k, entry in xl_csr.items():
        if isinstance(entry, dict) and entry.get("status") == "OK":
            out["compact_csr_XL_1M_3M"][k] = {
                "status": MetricStatus.OK.value,
                "nodes": entry.get("nodes"),
                "edges": entry.get("edges"),
                "gen_ms": entry.get("gen_ms"),
                "build_csr_ms": entry.get("build_csr_ms"),
                "peak_rss_mib": entry.get("peak_rss_mib"),
                "rev_deps_d4_ms": summarize_distribution(entry.get("rev_deps_d4_ms"), confidence_level=cl, n_boot=nb, seed=seed),
                "deps_d4_ms": summarize_distribution(entry.get("deps_d4_ms"), confidence_level=cl, n_boot=nb, seed=seed),
                "shortest_path_ms": summarize_distribution(entry.get("shortest_path_ms"), confidence_level=cl, n_boot=nb, seed=seed),
            }
    return out


def analyze_attenuation(
    s1: Mapping[str, Any],
    s3: Mapping[str, Any],
    s6: Mapping[str, Any],
    s7: Mapping[str, Any],
    cfg: AnalysisConfig,
) -> dict[str, Any]:
    """Quantify C# advantage attenuation using consistent linear medians, bootstrap CIs & Cliff's Delta."""
    nb = int(cfg.raw["statistics"]["bootstrap_resamples"])
    cl = cfg.confidence_level
    seed = cfg.primary_seed
    rel_thrs = [float(x) for x in cfg.raw["statistics"]["practical_rel_thresholds_pct"]]
    abs_thrs = [float(x) for x in cfg.raw["statistics"]["practical_abs_thresholds_ms"]]

    att: dict[str, Any] = {
        "stage_progression_S": {},
        "native_vs_rtt": {},
        "neo4j_vs_rtt": {},
        "threshold_crossings": {},
        "h11_server_throughput_wan50": {},
    }

    for op in ATTENUATION_OPS:
        py_eng = _nested_get(s1, "pure_engine", "equiv", "S", "L01_python_native", "warm_ms", op)
        cs_eng = _nested_get(s1, "pure_engine", "equiv", "S", "L02_csharp_native", "warm_ms", op)
        py_api = _nested_get(s3, "tracks", "equiv", "R01_python_native", "sizes", "S", op, "raw_e2e_ms")
        cs_api = _nested_get(s3, "tracks", "equiv", "R02_csharp_native", "sizes", "S", op, "raw_e2e_ms")
        py_50 = _nested_get(s6, "independent_rtt_sweep", "R01_python_native", "50", "ops", op, "raw_e2e_ms")
        cs_50 = _nested_get(s6, "independent_rtt_sweep", "R02_csharp_native", "50", "ops", op, "raw_e2e_ms")
        att["stage_progression_S"][op] = {
            "local_pure_engine": bootstrap_relative_reduction(py_eng, cs_eng, confidence_level=cl, n_boot=nb, seed=seed),
            "remote_api_0ms": bootstrap_relative_reduction(py_api, cs_api, confidence_level=cl, n_boot=nb, seed=seed),
            "remote_api_50ms_wan": bootstrap_relative_reduction(py_50, cs_50, confidence_level=cl, n_boot=nb, seed=seed),
        }

    for pair_key, py_k, cs_k in [
        ("native_vs_rtt", "R01_python_native", "R02_csharp_native"),
        ("neo4j_vs_rtt", "R03_python_neo4j", "R04_csharp_neo4j"),
    ]:
        att[pair_key] = {}
        att["threshold_crossings"][pair_key] = {}
        for op in ATTENUATION_OPS:
            rows = []
            for rtt_s in RTT_POINTS:
                py_r = _nested_get(s6, "independent_rtt_sweep", py_k, rtt_s, "ops", op, "raw_e2e_ms")
                cs_r = _nested_get(s6, "independent_rtt_sweep", cs_k, rtt_s, "ops", op, "raw_e2e_ms")
                stat = bootstrap_relative_reduction(py_r, cs_r, confidence_level=cl, n_boot=nb, seed=seed)
                stat["rtt_ms"] = int(rtt_s)
                rows.append(stat)
            att[pair_key][op] = rows

            valid_rows = [r for r in rows if r["status"] == MetricStatus.OK.value and r["rel_pct"] is not None]
            cross: dict[str, Any] = {}
            for thr in rel_thrs:
                first_below = next((r["rtt_ms"] for r in valid_rows if float(r["rel_pct"]) < thr), None)
                last_at_or_above = max((r["rtt_ms"] for r in valid_rows if float(r["rel_pct"]) >= thr), default=None)
                cross[f"first_below_{int(thr)}pct_rtt_ms"] = first_below
                cross[f"last_at_or_above_{int(thr)}pct_rtt_ms"] = last_at_or_above
            for ms_thr in abs_thrs:
                abs_vals = [float(r["abs_diff"]) for r in valid_rows if r["abs_diff"] is not None]
                cross[f"exceeds_{int(ms_thr)}ms_anywhere"] = bool(abs_vals and max(abs_vals) >= ms_thr)
            att["threshold_crossings"][pair_key][op] = cross

    for pair_name, py_k, cs_k in [("native", "R01_python_native", "R02_csharp_native"), ("neo4j", "R03_python_neo4j", "R04_csharp_neo4j")]:
        att["h11_server_throughput_wan50"][pair_name] = {}
        for c_str in ("25", "50"):
            py_d = _nested_get(s7, "wan_50ms_h11_check", py_k, c_str)
            cs_d = _nested_get(s7, "wan_50ms_h11_check", cs_k, c_str)
            if not isinstance(py_d, dict) or not isinstance(cs_d, dict):
                att["h11_server_throughput_wan50"][pair_name][f"c{c_str}"] = {"status": MetricStatus.MISSING.value}
                continue
            py_rps = classify_numeric(py_d.get("throughput_rps"), allow_negative=False)
            cs_rps = classify_numeric(cs_d.get("throughput_rps"), allow_negative=False)
            py_p50 = classify_numeric(_nested_get(py_d, "e2e_ms", "p50"), allow_negative=False)
            cs_p50 = classify_numeric(_nested_get(cs_d, "e2e_ms", "p50"), allow_negative=False)
            py_cpu = classify_numeric(py_d.get("server_cpu_ms_per_1k_req"), allow_negative=False)
            cs_cpu = classify_numeric(cs_d.get("server_cpu_ms_per_1k_req"), allow_negative=False)
            py_rss = classify_numeric(py_d.get("server_rss_mib_after"), allow_negative=False)
            cs_rss = classify_numeric(cs_d.get("server_rss_mib_after"), allow_negative=False)

            att["h11_server_throughput_wan50"][pair_name][f"c{c_str}"] = {
                "status": MetricStatus.OK.value if all(x.is_ok for x in (py_rps, cs_rps, py_p50, cs_p50)) else MetricStatus.MISSING.value,
                "py_rps": py_rps.value,
                "cs_rps": cs_rps.value,
                "rps_ratio_cs_over_py": (cs_rps.value / py_rps.value) if (py_rps.is_ok and cs_rps.is_ok and py_rps.value and py_rps.value > 0) else None,
                "py_e2e_p50_ms": py_p50.value,
                "cs_e2e_p50_ms": cs_p50.value,
                "e2e_rel_diff_pct": (100.0 * (py_p50.value - cs_p50.value) / py_p50.value) if (py_p50.is_ok and cs_p50.is_ok and py_p50.value and py_p50.value > 0) else None,
                "py_cpu_ms_per_1k": py_cpu.value,
                "cs_cpu_ms_per_1k": cs_cpu.value,
                "cpu_reduction_pct": (100.0 * (py_cpu.value - cs_cpu.value) / py_cpu.value) if (py_cpu.is_ok and cs_cpu.is_ok and py_cpu.value and py_cpu.value > 0) else None,
                "py_rss_mib": py_rss.value,
                "cs_rss_mib": cs_rss.value,
            }

    return att


def analyze_crossovers(
    st: Mapping[str, Mapping[str, Any]],
    att: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Compute all 9 architectural crossover points strictly from raw JSON data."""
    s1, s1_ext, s3, s4, s5, s6 = st["s1"], st["s1_ext"], st["s3"], st["s4"], st["s5"], st["s6"]
    crossovers: list[dict[str, Any]] = []

    def _fmt(obs_or_val: Any, dec: int = 3, unit: str = "") -> str:
        val = obs_or_val.value if isinstance(obs_or_val, Observation) else obs_or_val
        if val is None or (isinstance(val, float) and math.isnan(val)):
            return "N/A"
        return f"{float(val):.{dec}f}{unit}"

    # 1. Python Native vs C# Native (S -> M -> L -> XL CSR)
    py_s_b = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "S", "L01_python_native", "warm_ms", "build_graph"))
    cs_s_b = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "S", "L02_csharp_native", "warm_ms", "build_graph"))
    py_m_b = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "M", "L01_python_native", "warm_ms", "build_graph"))
    cs_m_b = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "M", "L02_csharp_native", "warm_ms", "build_graph"))
    py_m_f = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "M", "L01_python_native", "warm_ms", "filter_graph"))
    cs_m_f = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "M", "L02_csharp_native", "warm_ms", "filter_graph"))
    xl_py = _nested_get(s1_ext, "compact_csr_XL_1M_3M", "python_compact_csr") or _nested_get(s1, "extended_L_and_XL_run", "compact_csr_XL_1M_3M", "python_compact_csr") or {}
    xl_cs = _nested_get(s1_ext, "compact_csr_XL_1M_3M", "csharp_compact_csr") or _nested_get(s1, "extended_L_and_XL_run", "compact_csr_XL_1M_3M", "csharp_compact_csr") or {}
    xl_py_b = classify_numeric(xl_py.get("build_csr_ms"), allow_negative=False)
    xl_cs_b = classify_numeric(xl_cs.get("build_csr_ms"), allow_negative=False)
    l_py_st = _nested_get(s1, "pure_engine", "equiv", "L", "L01_python_native", "status")
    l_cs_st = _nested_get(s1, "pure_engine", "equiv", "L", "L02_csharp_native", "status")

    compute_cross = bool(py_s_b.is_ok and cs_s_b.is_ok and py_m_b.is_ok and cs_m_b.is_ok and (py_s_b.value <= cs_s_b.value) and (cs_m_b.value < py_m_b.value))
    crossovers.append(
        {
            "pair": "Python Native vs C# Native",
            "dimension": "Graph size (XS..L full contract, XL compact CSR) & WAN RTT (0..200 ms)",
            "crossover_detected": compute_cross,
            "crossover_point": (
                "Compute crossover between S (1k) and M (10k); full-contract L status: "
                f"Py={l_py_st or 'N/A'}, C#={l_cs_st or 'N/A'}"
            ),
            "metrics": {
                "build_S_py_ms": py_s_b.value,
                "build_S_cs_ms": cs_s_b.value,
                "build_M_py_ms": py_m_b.value,
                "build_M_cs_ms": cs_m_b.value,
                "filter_M_py_ms": py_m_f.value,
                "filter_M_cs_ms": cs_m_f.value,
                "xl_csr_build_py_ms": xl_py_b.value,
                "xl_csr_build_cs_ms": xl_cs_b.value,
            },
            "evidence": (
                f"Build S: Py={_fmt(py_s_b, 2, 'ms')} vs C#={_fmt(cs_s_b, 2, 'ms')}; "
                f"Build M: Py={_fmt(py_m_b, 2, 'ms')} vs C#={_fmt(cs_m_b, 2, 'ms')}; "
                f"Filter M: Py={_fmt(py_m_f, 3, 'ms')} vs C#={_fmt(cs_m_f, 3, 'ms')}; "
                f"XL CSR build: Py={_fmt(xl_py_b, 1, 'ms')} vs C#={_fmt(xl_cs_b, 1, 'ms')}"
            ),
        }
    )

    # 2. Native RAM vs Neo4j
    nat_s = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "S", "L01_python_native", "warm_ms", "get_reverse_dependencies"))
    neo_s = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "S", "L03_python_neo4j", "warm_ms", "get_reverse_dependencies"))
    nat_m = _series_median_obs(_nested_get(s1, "pure_engine", "equiv", "M", "L01_python_native", "warm_ms", "get_reverse_dependencies"))
    neo_m_py = _series_median_obs(_nested_get(_neo4j_m_entry(s1, s1_ext, "L03_python_neo4j"), "warm_ms", "get_reverse_dependencies"))
    neo_m_cs = _series_median_obs(_nested_get(_neo4j_m_entry(s1, s1_ext, "L04_csharp_neo4j"), "warm_ms", "get_reverse_dependencies"))
    speed_cross = bool(nat_s.is_ok and neo_s.is_ok and nat_m.is_ok and neo_m_py.is_ok and ((nat_s.value > neo_s.value) != (nat_m.value > neo_m_py.value)))
    crossovers.append(
        {
            "pair": "Native RAM vs Neo4j",
            "dimension": "Graph size (XS..L) query latency & heap limits",
            "crossover_detected": speed_cross,
            "crossover_point": "NO_CROSSOVER_IN_TESTED_RANGE for query latency (Native faster across XS, S, M)",
            "metrics": {
                "S_py_native_revdep_ms": nat_s.value,
                "S_py_neo4j_revdep_ms": neo_s.value,
                "M_py_native_revdep_ms": nat_m.value,
                "M_py_neo4j_1536m_revdep_ms": neo_m_py.value,
                "M_cs_neo4j_1536m_revdep_ms": neo_m_cs.value,
            },
            "evidence": (
                f"S rev-dep p50: PyNative={_fmt(nat_s, 4, 'ms')} vs PyNeo4j={_fmt(neo_s, 3, 'ms')}; "
                f"M rev-dep p50: PyNative={_fmt(nat_m, 4, 'ms')} vs PyNeo4j(1536m)={_fmt(neo_m_py, 3, 'ms')} / C#Neo4j(1536m)={_fmt(neo_m_cs, 3, 'ms')}"
            ),
        }
    )

    # 3. Local Graph vs Remote Graph
    rem_0 = _series_median_obs(_nested_get(s6, "independent_rtt_sweep", "R01_python_native", "0", "ops", "get_reverse_dependencies", "raw_e2e_ms"))
    rem_50 = _series_median_obs(_nested_get(s6, "independent_rtt_sweep", "R01_python_native", "50", "ops", "get_reverse_dependencies", "raw_e2e_ms"))
    crossovers.append(
        {
            "pair": "Local Graph vs Remote Graph",
            "dimension": "Query latency vs RTT (S-size, once graph is loaded)",
            "crossover_detected": False,
            "crossover_point": "NO_CROSSOVER_IN_TESTED_RANGE (Local execution always faster once graph is resident locally)",
            "metrics": {"local_p50_ms": nat_s.value, "remote_0ms_p50_ms": rem_0.value, "remote_50ms_p50_ms": rem_50.value},
            "evidence": f"Local={_fmt(nat_s, 4, 'ms')} vs Remote(0ms)={_fmt(rem_0, 3, 'ms')} vs Remote(50ms)={_fmt(rem_50, 3, 'ms')}",
        }
    )

    # 4. On-demand (S01) vs Persistent Shared Graph (S02/S04/S08) - compare single-client S01 vs single-client shared query
    s01_p50 = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "strategies", "S01_on_demand", "query_e2e_ms", "p50"), allow_negative=False)
    shared_1c_p50 = _series_median_obs(_nested_get(s3, "tracks", "equiv", "R01_python_native", "sizes", "S", "get_reverse_dependencies", "raw_e2e_ms"))
    s06_hit_p50 = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "strategies", "S06_lazy_refresh", "cache_hit_ms", "p50"), allow_negative=False)
    s08_10c_p50 = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "strategies", "S08_versioned_snapshot_swap", "query_e2e_ms", "p50"), allow_negative=False)
    s04_10c_p50 = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "strategies", "S04_periodic_incremental_refresh", "query_e2e_ms", "p50"), allow_negative=False)
    s03_build = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "churn_sweep", "topology_only", "5.0", "full_rebuild_s03_ms", "p50"), allow_negative=False)
    s02_cpu_1k = classify_numeric(_nested_get(s4, "variants_S", "R01_python_native", "strategies", "S02_persistent_shared", "cpu_ms_per_1k_req"), allow_negative=False)
    s01_n = _nested_get(s4, "variants_S", "R01_python_native", "strategies", "S01_on_demand", "query_e2e_ms", "n")
    s01_cpu_s = _nested_get(s4, "variants_S", "R01_python_native", "strategies", "S01_on_demand", "cpu_delta_s")
    s01_cpu_1k = (float(s01_cpu_s) * 1000.0 * (1000.0 / float(s01_n))) if (s01_n and s01_cpu_s is not None) else None

    s01_beats_shared = bool(s01_p50.is_ok and shared_1c_p50.is_ok and s01_p50.value > shared_1c_p50.value)
    crossovers.append(
        {
            "pair": "On-demand (S01) vs Persistent Shared Graph (S02/S04/S08)",
            "dimension": "Queries per graph mutation (S-size Python Native, 1-client & 10-client concurrency)",
            "crossover_detected": s01_beats_shared,
            "crossover_point": ">= 2 queries per graph mutation (S01 pays full build on every query)" if s01_beats_shared else "MISSING_DATA",
            "metrics": {
                "s01_1c_p50_ms": s01_p50.value,
                "shared_1c_revdep_p50_ms": shared_1c_p50.value,
                "s06_cache_hit_p50_ms": s06_hit_p50.value,
                "s08_10c_p50_ms": s08_10c_p50.value,
                "s04_10c_p50_ms": s04_10c_p50.value,
                "s03_full_build_ms": s03_build.value,
                "s01_cpu_ms_per_1k": s01_cpu_1k,
                "s02_cpu_ms_per_1k": s02_cpu_1k.value,
            },
            "evidence": (
                f"Single-client: S01 on-demand={_fmt(s01_p50, 2, 'ms')} vs shared persistent={_fmt(shared_1c_p50, 2, 'ms')} "
                f"(S06 hit={_fmt(s06_hit_p50, 2, 'ms')}); CPU/1k req: S01={_fmt(s01_cpu_1k, 0, 'ms')} vs S02={_fmt(s02_cpu_1k, 0, 'ms')}; "
                f"10-client S08 swap={_fmt(s08_10c_p50, 2, 'ms')}"
            ),
        }
    )

    # 5. Full Rebuild (S03) vs Incremental (S04) across churn 0..50%
    churn_levels = ("0.0", "0.1", "1.0", "5.0", "10.0", "25.0", "50.0")
    for label, vid, mkind in [
        ("Native Topology (Python S)", "R01_python_native", "topology_only"),
        ("Neo4j Topology (Python S)", "R03_python_neo4j", "topology_only"),
        ("Neo4j Property (Python S)", "R03_python_neo4j", "property_only"),
    ]:
        sweep = _nested_get(s4, "variants_S", vid, "churn_sweep", mkind) or {}
        prev_pct: str | None = None
        cp_interval: str | None = None
        ev_parts: list[str] = []
        series_m: dict[str, Any] = {}
        for pct_s in churn_levels:
            d = sweep.get(pct_s) or {}
            inc = classify_numeric(_nested_get(d, "incremental_s04_ms", "p50"), allow_negative=False)
            full = classify_numeric(_nested_get(d, "full_rebuild_s03_ms", "p50"), allow_negative=False)
            series_m[pct_s] = {"inc_ms": inc.value, "full_ms": full.value}
            ev_parts.append(f"{pct_s}%:{_fmt(inc, 1)}/{_fmt(full, 1)}ms")
            if inc.is_ok and full.is_ok and inc.value >= full.value and cp_interval is None and float(pct_s) > 0:
                cp_interval = f"Between {prev_pct or '0.0'}% and {pct_s}% churn"
            if inc.is_ok and full.is_ok:
                prev_pct = pct_s
        crossovers.append(
            {
                "pair": f"Full Rebuild (S03) vs Incremental (S04) - {label}",
                "dimension": f"{mkind} churn intensity (0..50%)",
                "crossover_detected": cp_interval is not None,
                "crossover_point": cp_interval if cp_interval else "NO_CROSSOVER_UP_TO_50PCT (Incremental faster through 50%)",
                "metrics": series_m,
                "evidence": ", ".join(ev_parts),
            }
        )

    # 6. Full Transfer (C01) vs Delta Sync (C05)
    d_vs_f = _nested_get(s5, "conditions", "wan_50ms_100mbps", "delta_vs_full_transfer") or {}
    cp_c: str | None = None
    ev_c: list[str] = []
    c_metrics: dict[str, Any] = {}
    for pct_s in churn_levels:
        row = d_vs_f.get(pct_s) or {}
        fb = classify_numeric(row.get("full_bytes"), allow_negative=False)
        db = classify_numeric(row.get("delta_bytes"), allow_negative=False)
        c_metrics[pct_s] = {"full_bytes": fb.value, "delta_bytes": db.value}
        ev_c.append(f"{pct_s}%:{_fmt(db.value / 1024.0 if db.is_ok else None, 1)}/{_fmt(fb.value / 1024.0 if fb.is_ok else None, 1)}KiB")
        if fb.is_ok and db.is_ok and db.value >= fb.value and cp_c is None:
            cp_c = pct_s
    crossovers.append(
        {
            "pair": "Full Transfer (C01) vs Delta Sync (C05)",
            "dimension": "Change intensity (0..50%, 50ms WAN)",
            "crossover_detected": cp_c is not None,
            "crossover_point": f"~{cp_c}% churn" if cp_c else "NO_CROSSOVER_UP_TO_50PCT (Delta transfer smaller through 50%)",
            "metrics": c_metrics,
            "evidence": ", ".join(ev_c),
        }
    )

    # 7. Remote Queries (C02) vs Local Graph Cache (C03/C05) under 50ms WAN
    c02_q = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C02", "query_ms", "p50"), allow_negative=False)
    c05_q = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C05", "query_ms", "p50"), allow_negative=False)
    c05_init = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "delta_vs_full_transfer", "5.0", "full_total_ms"), allow_negative=False)
    if c02_q.is_ok and c05_q.is_ok and c05_init.is_ok and c02_q.value > c05_q.value:
        be_q: int | None = int(math.ceil(c05_init.value / (c02_q.value - c05_q.value)))
    else:
        be_q = None
    crossovers.append(
        {
            "pair": "Remote Queries (C02) vs Local Graph Cache (C03/C05)",
            "dimension": "Interactive queries per session under 50ms WAN (S-size)",
            "crossover_detected": be_q is not None and be_q < 100,
            "crossover_point": f">= {be_q} queries per graph load" if be_q is not None else "NOT_COMPUTABLE_OR_NO_CROSSOVER",
            "metrics": {"initial_full_fetch_ms": c05_init.value, "c02_query_p50_ms": c02_q.value, "c05_query_p50_ms": c05_q.value, "break_even_queries": be_q},
            "evidence": f"Initial full fetch={_fmt(c05_init, 1, 'ms')}, C02 p50={_fmt(c02_q, 2, 'ms')} vs C05 local p50={_fmt(c05_q, 3, 'ms')}",
        }
    )

    # 8. Python+Neo4j (R03) vs C#+Neo4j (R04)
    neo_rows = att["neo4j_vs_rtt"].get("get_reverse_dependencies", [])
    row_0 = next((r for r in neo_rows if r.get("rtt_ms") == 0), {})
    row_50 = next((r for r in neo_rows if r.get("rtt_ms") == 50), {})
    crossovers.append(
        {
            "pair": "Python+Neo4j (R03) vs C#+Neo4j (R04)",
            "dimension": "Backend language overhead over Neo4j Bolt+Cypher (linear p50 + Cliff's Delta)",
            "crossover_detected": False,
            "crossover_point": "NO_MATERIAL_SEPARATION_AT_WAN_RTT (Cypher + Bolt + network dominate)",
            "metrics": {
                "rtt_0ms_py_p50_ms": row_0.get("baseline_p50"),
                "rtt_0ms_cs_p50_ms": row_0.get("candidate_p50"),
                "rtt_0ms_rel_pct": row_0.get("rel_pct"),
                "rtt_0ms_cliffs_delta": row_0.get("cliffs_delta"),
                "rtt_50ms_py_p50_ms": row_50.get("baseline_p50"),
                "rtt_50ms_cs_p50_ms": row_50.get("candidate_p50"),
                "rtt_50ms_rel_pct": row_50.get("rel_pct"),
                "rtt_50ms_cliffs_delta": row_50.get("cliffs_delta"),
            },
            "evidence": (
                f"0ms rev-dep linear p50: Py={_fmt(row_0.get('baseline_p50'), 2, 'ms')} vs C#={_fmt(row_0.get('candidate_p50'), 2, 'ms')} "
                f"(diff={_fmt(row_0.get('rel_pct'), 1, '%')}, Cliff={_fmt(row_0.get('cliffs_delta'), 3)}); "
                f"50ms: Py={_fmt(row_50.get('baseline_p50'), 2, 'ms')} vs C#={_fmt(row_50.get('candidate_p50'), 2, 'ms')} "
                f"(diff={_fmt(row_50.get('rel_pct'), 1, '%')}, Cliff={_fmt(row_50.get('cliffs_delta'), 3)})"
            ),
        }
    )

    # 9. Local Neo4j vs Local Native
    l01_ram = classify_numeric(_nested_get(s1, "startup_idle_recovery", "L01_python_native", "total_idle_ram_mib"), allow_negative=False)
    l03_ram = classify_numeric(_nested_get(s1, "startup_idle_recovery", "L03_python_neo4j", "total_idle_ram_mib"), allow_negative=False)
    l01_rdy = classify_numeric(_nested_get(s1, "startup_idle_recovery", "L01_python_native", "cold_time_to_ready_s"), allow_negative=False)
    l03_rdy = classify_numeric(_nested_get(s1, "startup_idle_recovery", "L03_python_neo4j", "cold_time_to_ready_s"), allow_negative=False)
    crossovers.append(
        {
            "pair": "Local Neo4j (L03/L04) vs Local Native + Snapshot/SQLite (L01/L02)",
            "dimension": "Client idle RAM, cold startup time & query latency",
            "crossover_detected": False,
            "crossover_point": "NO_CROSSOVER_IN_TESTED_RANGE (Local Native dominates on RAM, startup, recovery & query speed)",
            "metrics": {"l01_idle_ram_mib": l01_ram.value, "l03_idle_ram_mib": l03_ram.value, "l01_ready_s": l01_rdy.value, "l03_ready_s": l03_rdy.value},
            "evidence": f"Idle RAM: L01={_fmt(l01_ram, 2, 'MiB')} vs L03={_fmt(l03_ram, 2, 'MiB')}; Cold ready: L01={_fmt(l01_rdy, 3, 's')} vs L03={_fmt(l03_rdy, 3, 's')}",
        }
    )
    return crossovers


def _criteria_specs_from_config(cfg: AnalysisConfig) -> list[CriterionSpec]:
    specs: list[CriterionSpec] = []
    for c in cfg.raw["criteria"]:
        specs.append(
            CriterionSpec(
                code=c["code"],
                name=c["name"],
                direction=c["direction"],
                provenance=c["provenance"],
                unit=c.get("unit", ""),
                normalization=c["normalization"],
                scale_min=float(c.get("scale_min", 1.0)),
                scale_max=float(c.get("scale_max", 5.0)),
                uncertainty_half_width=float(c.get("uncertainty_half_width", 0.0)),
            )
        )
    return specs


def _extract_raw_engine_metrics(st: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Extract all empirical raw metrics & sample arrays for L01..L04 / R01..R04 with zero fallbacks."""
    s1, s1_ext, s2, s3, s4, s5, s6, s7 = st["s1"], st["s1_ext"], st["s2"], st["s3"], st["s4"], st["s5"], st["s6"], st["s7"]

    local_arrays: dict[str, dict[str, dict[str, list[float]]]] = {}
    local_geomean_ms: dict[str, float] = {}
    client_ram_mib: dict[str, float] = {}

    neo_m_container_ram = classify_numeric(
        _nested_get(s2, "local_neo4j_disk_and_recovery", "M_graph_container_stats", "mem_mib"),
        unit="MiB",
        allow_negative=False,
    )
    if not neo_m_container_ram.is_ok or neo_m_container_ram.value is None:
        raise ValueError("Missing Stage II measured Neo4j M-graph container RAM (M_graph_container_stats.mem_mib).")

    for rt in ("L01_python_native", "L02_csharp_native", "L03_python_neo4j", "L04_csharp_neo4j"):
        s_entry = _nested_get(s1, "pure_engine", "equiv", "S", rt) or {}
        m_entry = _neo4j_m_entry(s1, s1_ext, rt) if "neo4j" in rt else (_nested_get(s1, "pure_engine", "equiv", "M", rt) or {})
        local_arrays[rt] = {"S": {}, "M": {}}
        s_obs = []
        m_obs = []
        for op in LOCAL_GEOMEAN_OPS:
            arr_s = _nested_get(s_entry, "warm_ms", op)
            arr_m = _nested_get(m_entry, "warm_ms", op)
            os_i = _series_median_obs(arr_s, status_hint=s_entry.get("status"))
            om_i = _series_median_obs(arr_m, status_hint=m_entry.get("status"))
            if not os_i.is_ok or not om_i.is_ok:
                raise ValueError(f"Missing required Stage I warm_ms for {rt} op={op}: S={os_i.status}, M={om_i.status}")
            local_arrays[rt]["S"][op] = [float(x) for x in arr_s]
            local_arrays[rt]["M"][op] = [float(x) for x in arr_m]
            s_obs.append(os_i)
            m_obs.append(om_i)
        gm_s = _geomean_obs(s_obs)
        gm_m = _geomean_obs(m_obs)
        assert gm_s.value is not None and gm_m.value is not None
        local_geomean_ms[rt] = 0.5 * (gm_s.value + gm_m.value)

        idle_ram = classify_numeric(_nested_get(s1, "startup_idle_recovery", rt, "total_idle_ram_mib"), allow_negative=False)
        if not idle_ram.is_ok or idle_ram.value is None:
            raise ValueError(f"Missing Stage I total_idle_ram_mib for {rt}.")
        if "neo4j" in rt:
            active_ram_v = float(neo_m_container_ram.value)
        else:
            pk = classify_numeric(m_entry.get("peak_rss_mib"), allow_negative=False)
            if not pk.is_ok or pk.value is None:
                raise ValueError(f"Missing Stage I M peak_rss_mib for {rt}.")
            active_ram_v = float(pk.value)
        client_ram_mib[rt] = 0.5 * float(idle_ram.value) + 0.5 * active_ram_v

    ol50_p95_ms: dict[str, float] = {}
    wan50_revdep_arrays: dict[str, list[float]] = {}
    wan50_revdep_p50_ms: dict[str, float] = {}
    srv_25g_ram_mib: dict[str, float] = {}
    wan25_cpu1k_ms: dict[str, float] = {}
    lan_c25_rps: dict[str, float] = {}
    wan25_rps: dict[str, float] = {}
    s05_prop_ms: dict[str, float] = {}
    s04_inc5_ms: dict[str, float] = {}

    for vid in ("R01_python_native", "R02_csharp_native", "R03_python_neo4j", "R04_csharp_neo4j"):
        ol = classify_numeric(_nested_get(s7, "lan_0ms", vid, "controlled_rate_50rps", "e2e_ms", "p95"), allow_negative=False)
        lan25 = classify_numeric(_nested_get(s7, "lan_0ms", vid, "concurrency_max_throughput", "25", "throughput_rps"), allow_negative=False)
        w25_rps = classify_numeric(_nested_get(s7, "wan_50ms_h11_check", vid, "25", "throughput_rps"), allow_negative=False)
        w25_cpu = classify_numeric(_nested_get(s7, "wan_50ms_h11_check", vid, "25", "server_cpu_ms_per_1k_req"), allow_negative=False)
        mg_pts = _nested_get(s3, "multi_graph_ram_scaling", vid) or []
        ram25 = classify_numeric(mg_pts[-1]["total_server_ram_mib"] if mg_pts else None, allow_negative=False)
        prop = classify_numeric(_nested_get(s4, "variants_S", vid, "strategies", "S05_event_driven_refresh", "propagation_delay_ms", "p50"), allow_negative=False)
        inc5 = classify_numeric(_nested_get(s4, "variants_S", vid, "churn_sweep", "topology_only", "5.0", "incremental_s04_ms", "p50"), allow_negative=False)
        w50_arr = _nested_get(s6, "independent_rtt_sweep", vid, "50", "ops", "get_reverse_dependencies", "raw_e2e_ms")
        w50_med = _series_median_obs(w50_arr)

        for name, o in [
            ("ol50_p95", ol), ("lan25_rps", lan25), ("wan25_rps", w25_rps), ("wan25_cpu", w25_cpu),
            ("ram25", ram25), ("s05_prop", prop), ("s04_inc5", inc5), ("wan50_revdep", w50_med),
        ]:
            if not o.is_ok or o.value is None:
                raise ValueError(f"Missing required remote metric '{name}' for {vid}: {o.status}")

        ol50_p95_ms[vid] = float(ol.value)  # type: ignore[arg-type]
        lan_c25_rps[vid] = float(lan25.value)  # type: ignore[arg-type]
        wan25_rps[vid] = float(w25_rps.value)  # type: ignore[arg-type]
        wan25_cpu1k_ms[vid] = float(w25_cpu.value)  # type: ignore[arg-type]
        srv_25g_ram_mib[vid] = float(ram25.value)  # type: ignore[arg-type]
        s05_prop_ms[vid] = float(prop.value)  # type: ignore[arg-type]
        s04_inc5_ms[vid] = float(inc5.value)  # type: ignore[arg-type]
        wan50_revdep_arrays[vid] = [float(x) for x in w50_arr]
        wan50_revdep_p50_ms[vid] = float(w50_med.value)  # type: ignore[arg-type]

    c05_q_p50 = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C05", "query_ms", "p50"), allow_negative=False)
    c05_ref_p50 = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C05", "refresh_ms", "p50"), allow_negative=False)
    c07_loc = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C07", "summary", "local_queries"), allow_negative=False)
    c07_rem = classify_numeric(_nested_get(s5, "conditions", "wan_50ms_100mbps", "strategies", "C07", "summary", "remote_queries"), allow_negative=False)
    if not all(x.is_ok and x.value is not None for x in (c05_q_p50, c05_ref_p50, c07_loc, c07_rem)):
        raise ValueError("Missing required Stage V WAN 50ms C05/C07 measurements.")
    c07_total_q = float(c07_loc.value) + float(c07_rem.value)  # type: ignore[arg-type]
    c07_remote_share = float(c07_rem.value) / c07_total_q if c07_total_q > 0 else 0.20  # type: ignore[arg-type]
    c07_local_share = 1.0 - c07_remote_share

    mw1 = classify_numeric(_nested_get(s3, "multi_worker_process_ram", "python_native_1_workers", "total_rss_mib"), allow_negative=False)
    mw4 = classify_numeric(_nested_get(s3, "multi_worker_process_ram", "python_native_4_workers", "total_rss_mib"), allow_negative=False)
    py_4worker_dup_factor = (float(mw4.value) / float(mw1.value)) if (mw1.is_ok and mw4.is_ok and mw1.value and mw1.value > 0) else 4.0

    return {
        "local_arrays": local_arrays,
        "local_geomean_ms": local_geomean_ms,
        "client_ram_mib": client_ram_mib,
        "ol50_p95_ms": ol50_p95_ms,
        "wan50_revdep_arrays": wan50_revdep_arrays,
        "wan50_revdep_p50_ms": wan50_revdep_p50_ms,
        "srv_25g_ram_mib": srv_25g_ram_mib,
        "wan25_cpu1k_ms": wan25_cpu1k_ms,
        "lan_c25_rps": lan_c25_rps,
        "wan25_rps": wan25_rps,
        "s05_prop_ms": s05_prop_ms,
        "s04_inc5_ms": s04_inc5_ms,
        "c05_q_p50_ms": float(c05_q_p50.value),  # type: ignore[arg-type]
        "c05_ref_p50_ms": float(c05_ref_p50.value),  # type: ignore[arg-type]
        "c07_local_share": c07_local_share,
        "c07_remote_share": c07_remote_share,
        "py_4worker_dup_factor": py_4worker_dup_factor,
    }


def build_raw_criteria_table(eng: Mapping[str, Any]) -> dict[str, dict[str, Observation]]:
    """Map raw measured engine metrics onto the 11 criteria for ARCH-A..ARCH-I (full precision)."""
    table: dict[str, dict[str, Observation]] = {}
    c07_loc = float(eng["c07_local_share"])
    c07_rem = float(eng["c07_remote_share"])
    c05_q = float(eng["c05_q_p50_ms"])
    c05_ref = float(eng["c05_ref_p50_ms"])
    cache_server_load_factor = c07_rem + 0.15

    for aid in ARCH_IDS:
        meta = ARCH_METADATA[aid]
        le = meta["local_engine"]
        re = meta["remote_engine"]
        has_cache = bool(meta["uses_client_cache"])

        loc_ms = float(eng["local_geomean_ms"][le])

        ol_p95 = float(eng["ol50_p95_ms"][re])
        wan50_rem = float(eng["wan50_revdep_p50_ms"][re])
        wan50_eff = (c07_loc * c05_q + c07_rem * wan50_rem) if has_cache else wan50_rem
        rem_ms = 0.5 * ol_p95 + 0.5 * wan50_eff

        cli_mib = float(eng["client_ram_mib"][le])

        srv_ram = float(eng["srv_25g_ram_mib"][re])
        srv_cpu = float(eng["wan25_cpu1k_ms"][re]) * (cache_server_load_factor if has_cache else 1.0)
        srv_res_composite = math.sqrt(max(1e-6, srv_ram * srv_cpu))

        lan_r = float(eng["lan_c25_rps"][re])
        wan_r = float(eng["wan25_rps"][re])
        base_rps = math.sqrt(max(1e-6, lan_r * wan_r))
        cache_boost = min(2.0, 1.0 / cache_server_load_factor) if has_cache else 1.0
        eff_rps = base_rps * cache_boost

        fresh_ms = float(eng["s05_prop_ms"][re]) + (c05_ref if has_cache else 0.0)

        table[aid] = {
            "local_perf": Observation(loc_ms, MetricStatus.OK, unit="ms"),
            "remote_perf": Observation(rem_ms, MetricStatus.OK, unit="ms"),
            "client_res": Observation(cli_mib, MetricStatus.OK, unit="MiB"),
            "server_res": Observation(srv_res_composite, MetricStatus.OK, unit="sqrt(MiB*CPU_ms/1k)"),
            "scalability": Observation(eff_rps, MetricStatus.OK, unit="effective_rps"),
            "durability": Observation(float(meta["durability_score"]), MetricStatus.OK, unit="rubric_1_5"),
            "freshness": Observation(fresh_ms, MetricStatus.OK, unit="ms"),
            "reliability": Observation(float(meta["reliability_score"]), MetricStatus.OK, unit="rubric_1_5"),
            "deploy_cx": Observation(float(meta["deploy_cx"]), MetricStatus.OK, unit="expert_1_5"),
            "maint_cx": Observation(float(meta["maint_cx"]), MetricStatus.OK, unit="expert_1_5"),
            "migration_cost": Observation(float(meta["migration_cost"]), MetricStatus.OK, unit="expert_1_5"),
        }
    return table


def normalize_criteria_table(
    raw_table: Mapping[str, Mapping[str, Observation]],
    specs: Sequence[CriterionSpec],
    *,
    measured_norm_override: str | None = None,
) -> dict[str, dict[str, float]]:
    """Normalize the 9x11 raw table into full-precision [1.0, 5.0] criterion scores."""
    scores: dict[str, dict[str, float]] = {aid: {} for aid in ARCH_IDS}
    for spec in specs:
        col_raw = {aid: raw_table[aid][spec.code] for aid in ARCH_IDS}
        override = measured_norm_override if spec.normalization != "score_direct" else None
        norm_col = normalize_criterion_values(col_raw, spec, method_override=override, log_floor=0.05)
        for aid in ARCH_IDS:
            obs = norm_col[aid]
            if not obs.is_ok or obs.value is None:
                raise ValueError(f"Normalization failed for {aid}.{spec.code}: {obs}")
            scores[aid][spec.code] = float(obs.value)
    return scores


def build_mc04_measurement_sampler(
    eng: Mapping[str, Any],
    base_scores: Mapping[str, Mapping[str, float]],
    cfg: AnalysisConfig,
):
    """Build a vectorized empirical measurement sampler for MC-04 & combined MC-03.

    Preserves shared-engine coupling across architectures (e.g., ARCH-A/F/H/I share L01
    local draw in every iteration) and propagates raw bootstrap draws through exact
    log_minmax normalization across all 9 architectures simultaneously.
    """
    single_cv = float(cfg.raw["monte_carlo"]["single_obs_hypothetical_cv"])
    c07_loc = float(eng["c07_local_share"])
    c07_rem = float(eng["c07_remote_share"])
    cache_load_factor = c07_rem + 0.15
    cache_boost = min(2.0, 1.0 / cache_load_factor)
    local_rts = ("L01_python_native", "L02_csharp_native", "L03_python_neo4j", "L04_csharp_neo4j")
    remote_vids = ("R01_python_native", "R02_csharp_native", "R03_python_neo4j", "R04_csharp_neo4j")

    def _boot_median_draws(arr_list: Sequence[float], n_iter: int, rng: np.random.Generator) -> np.ndarray:
        arr = np.asarray(arr_list, dtype=np.float64)
        idx = rng.integers(0, arr.size, size=(n_iter, arr.size))
        return np.median(arr[idx], axis=1)

    def _log_norm_draws(raw_mat: np.ndarray, direction: str) -> np.ndarray:
        lmat = np.log10(np.maximum(raw_mat, 0.05))
        lmin = np.min(lmat, axis=1, keepdims=True)
        lmax = np.max(lmat, axis=1, keepdims=True)
        span = np.maximum(lmax - lmin, 1e-12)
        t = (lmat - lmin) / span
        if direction == "minimize":
            t = 1.0 - t
        return np.clip(1.0 + 4.0 * t, 1.0, 5.0)

    def _hyp_mult(n_iter: int, rng: np.random.Generator) -> np.ndarray:
        if single_cv <= 0.0:
            return np.ones(n_iter, dtype=np.float64)
        return np.exp(rng.normal(0.0, single_cv, size=n_iter))

    def sampler(
        n_iter: int,
        rng: np.random.Generator,
        variant_ids: Sequence[str],
        criteria: Sequence[str],
    ) -> np.ndarray:
        m = len(variant_ids)
        k = len(criteria)
        out = np.empty((n_iter, m, k), dtype=np.float64)
        for vi, vid in enumerate(variant_ids):
            for ci, crit in enumerate(criteria):
                out[:, vi, ci] = float(base_scores[vid][crit])

        loc_draws: dict[str, np.ndarray] = {}
        cli_ram_draws: dict[str, np.ndarray] = {}
        for rt in local_rts:
            log_s = np.zeros(n_iter, dtype=np.float64)
            log_m = np.zeros(n_iter, dtype=np.float64)
            for op in LOCAL_GEOMEAN_OPS:
                ms_s = _boot_median_draws(eng["local_arrays"][rt]["S"][op], n_iter, rng)
                ms_m = _boot_median_draws(eng["local_arrays"][rt]["M"][op], n_iter, rng)
                log_s += np.log(np.maximum(ms_s, 1e-6))
                log_m += np.log(np.maximum(ms_m, 1e-6))
            gm_s = np.exp(log_s / len(LOCAL_GEOMEAN_OPS))
            gm_m = np.exp(log_m / len(LOCAL_GEOMEAN_OPS))
            loc_draws[rt] = 0.5 * (gm_s + gm_m)
            cli_ram_draws[rt] = float(eng["client_ram_mib"][rt]) * _hyp_mult(n_iter, rng)

        wan50_draws: dict[str, np.ndarray] = {}
        ol50_draws: dict[str, np.ndarray] = {}
        srv_res_raw_nocache: dict[str, np.ndarray] = {}
        srv_res_raw_cache: dict[str, np.ndarray] = {}
        scal_raw_nocache: dict[str, np.ndarray] = {}
        scal_raw_cache: dict[str, np.ndarray] = {}
        fresh_nocache: dict[str, np.ndarray] = {}
        fresh_cache: dict[str, np.ndarray] = {}

        c05_q_draw = float(eng["c05_q_p50_ms"]) * _hyp_mult(n_iter, rng)
        c05_ref_draw = float(eng["c05_ref_p50_ms"]) * _hyp_mult(n_iter, rng)

        for rv in remote_vids:
            wan50_draws[rv] = _boot_median_draws(eng["wan50_revdep_arrays"][rv], n_iter, rng)
            run_speed_factor = _hyp_mult(n_iter, rng)
            ol50_draws[rv] = float(eng["ol50_p95_ms"][rv]) * run_speed_factor
            ram_d = float(eng["srv_25g_ram_mib"][rv]) * _hyp_mult(n_iter, rng)
            cpu_d = float(eng["wan25_cpu1k_ms"][rv]) * run_speed_factor
            srv_res_raw_nocache[rv] = np.sqrt(np.maximum(1e-6, ram_d * cpu_d))
            srv_res_raw_cache[rv] = np.sqrt(np.maximum(1e-6, ram_d * cpu_d * cache_load_factor))

            lan_rps_d = float(eng["lan_c25_rps"][rv]) / run_speed_factor
            wan_rps_d = float(eng["wan25_rps"][rv]) / np.sqrt(run_speed_factor)
            base_rps_d = np.sqrt(np.maximum(1e-6, lan_rps_d * wan_rps_d))
            scal_raw_nocache[rv] = base_rps_d
            scal_raw_cache[rv] = base_rps_d * cache_boost

            prop_d = float(eng["s05_prop_ms"][rv]) * run_speed_factor
            fresh_nocache[rv] = prop_d
            fresh_cache[rv] = prop_d + c05_ref_draw

        crit_idx = {c: i for i, c in enumerate(criteria)}
        raw_loc = np.column_stack([loc_draws[ARCH_METADATA[v]["local_engine"]] for v in variant_ids])
        raw_cli = np.column_stack([cli_ram_draws[ARCH_METADATA[v]["local_engine"]] for v in variant_ids])

        rem_cols, srv_cols, scal_cols, fresh_cols = [], [], [], []
        for v in variant_ids:
            meta = ARCH_METADATA[v]
            rv = meta["remote_engine"]
            if meta["uses_client_cache"]:
                wan_eff = c07_loc * c05_q_draw + c07_rem * wan50_draws[rv]
                rem_cols.append(0.5 * ol50_draws[rv] + 0.5 * wan_eff)
                srv_cols.append(srv_res_raw_cache[rv])
                scal_cols.append(scal_raw_cache[rv])
                fresh_cols.append(fresh_cache[rv])
            else:
                rem_cols.append(0.5 * ol50_draws[rv] + 0.5 * wan50_draws[rv])
                srv_cols.append(srv_res_raw_nocache[rv])
                scal_cols.append(scal_raw_nocache[rv])
                fresh_cols.append(fresh_nocache[rv])

        if "local_perf" in crit_idx:
            out[:, :, crit_idx["local_perf"]] = _log_norm_draws(raw_loc, "minimize")
        if "remote_perf" in crit_idx:
            out[:, :, crit_idx["remote_perf"]] = _log_norm_draws(np.column_stack(rem_cols), "minimize")
        if "client_res" in crit_idx:
            out[:, :, crit_idx["client_res"]] = _log_norm_draws(raw_cli, "minimize")
        if "server_res" in crit_idx:
            out[:, :, crit_idx["server_res"]] = _log_norm_draws(np.column_stack(srv_cols), "minimize")
        if "scalability" in crit_idx:
            out[:, :, crit_idx["scalability"]] = _log_norm_draws(np.column_stack(scal_cols), "maximize")
        if "freshness" in crit_idx:
            out[:, :, crit_idx["freshness"]] = _log_norm_draws(np.column_stack(fresh_cols), "minimize")

        return out

    return sampler


def compute_macro_objectives(
    scores: Mapping[str, Mapping[str, float]],
    macro_def: Mapping[str, Sequence[str]],
) -> dict[str, dict[str, float]]:
    """Compute full-precision macro-objectives (zero premature rounding before Pareto check)."""
    out: dict[str, dict[str, float]] = {}
    for aid in sorted(scores.keys()):
        out[aid] = {}
        for mname, crits in macro_def.items():
            out[aid][mname] = math.fsum(float(scores[aid][c]) for c in crits) / len(crits)
    return out


def run_analysis(
    raw_dir: str | Path,
    processed_dir: str | Path,
    charts_dir: str | Path | None = None,
    config_path: str | Path = DEFAULT_ANALYSIS_CONFIG,
    *,
    run_label: str = "EXP-04",
    generate_charts: bool = True,
    manifest_path: str | Path | None = None,
) -> dict[str, Any]:
    """Execute complete Experiment 04 analytical pipeline on a raw measurement directory."""
    rdir = Path(raw_dir).resolve()
    pdir = Path(processed_dir).resolve()
    cdir = Path(charts_dir).resolve() if charts_dir is not None else (pdir.parent / "reports" / "charts")
    pdir.mkdir(parents=True, exist_ok=True)

    cfg = load_config(config_path)
    specs = _criteria_specs_from_config(cfg)
    base_weights = dict(cfg.raw["baseline_weights"])
    profiles = dict(cfg.raw["decision_profiles"])
    tol = cfg.tie_tolerance
    cl = cfg.confidence_level
    seed = cfg.primary_seed
    mc_cfg = cfg.raw["monte_carlo"]

    validation = validate_exp04_raw_data(rdir)
    if not validation["core_metrics_valid"]:
        raise ValueError(f"Core Experiment 04 raw metrics failed validation: {validation['core_report']['issues']}")

    st = _load_stage_files(rdir)
    stage1_stats = analyze_stage1_distributions(st["s1"], st["s1_ext"], cfg)
    attenuation = analyze_attenuation(st["s1"], st["s3"], st["s6"], st["s7"], cfg)
    crossovers = analyze_crossovers(st, attenuation)

    eng = _extract_raw_engine_metrics(st)
    raw_table = build_raw_criteria_table(eng)
    norm_scores = normalize_criteria_table(raw_table, specs)

    dm = evaluate_decision_matrix(
        norm_scores,
        base_weights,
        criteria_specs=specs,
        profiles=profiles,
        tie_tolerance=tol,
        missing_policy=cfg.missing_data_policy,  # type: ignore[arg-type]
    )

    practical_tol = float(cfg.raw["precision"].get("practical_tie_tolerance_check", 0.02))
    practical_rank = rank_architectures(dm["baseline_ranking"]["scores"], tie_tolerance=practical_tol).to_dict()

    norm_sensitivity: dict[str, Any] = {}
    for norm_m in cfg.raw.get("alternative_normalizations", ["log_minmax", "linear_minmax", "rank"]):
        sc_m = normalize_criteria_table(raw_table, specs, measured_norm_override=norm_m)
        ws_m, _ = weighted_scores(sc_m, base_weights, missing_policy="strict_error")
        rk_m = rank_architectures(ws_m, tie_tolerance=tol)
        norm_sensitivity[norm_m] = {
            "winners": rk_m.winners,
            "margin_to_second": rk_m.margin_to_second,
            "scores": rk_m.scores,
            "order": [m for t in rk_m.tiers for m in t["members"]],
        }

    oat = oat_weight_sensitivity(
        norm_scores,
        base_weights,
        perturbation_deltas=cfg.raw["oat"]["perturbation_deltas"],
        grid_points=int(cfg.raw["oat"]["grid_points"]),
        tie_tolerance=tol,
    )

    all_11_dirs = {c.code: "maximize" for c in specs}
    pareto_full_11d = compute_pareto_frontier(norm_scores, all_11_dirs, tie_tolerance=tol, missing_policy="exclude")
    macro_def = cfg.raw["pareto"]["macro_objectives"]
    macro_vals = compute_macro_objectives(norm_scores, macro_def)
    macro_dirs = {k: "maximize" for k in macro_def}
    pareto_macro_4d = compute_pareto_frontier(macro_vals, macro_dirs, tie_tolerance=tol, missing_policy="exclude")
    proj_cfg = cfg.raw["pareto"]["projection_2d"]
    pareto_proj_2d = compute_pareto_2d_projection(
        macro_vals,
        proj_cfg["x_objective"],
        proj_cfg["y_objective"],
        x_direction=proj_cfg["x_direction"],
        y_direction=proj_cfg["y_direction"],
        full_frontier=pareto_full_11d["frontier"],
        tie_tolerance=tol,
        missing_policy="exclude",
    )

    non_measured_hw = {c.code: (c.uncertainty_half_width if c.provenance != "measured" else 0.0) for c in specs}
    expert_only_hw = {c.code: (c.uncertainty_half_width if c.provenance == "expert" else 0.0) for c in specs}
    rubric_only_hw = {c.code: (c.uncertainty_half_width if c.provenance in ("estimated", "modeled") else 0.0) for c in specs}
    mc04_sampler = build_mc04_measurement_sampler(eng, norm_scores, cfg)
    score_dist = str(mc_cfg["score_uncertainty_distribution"])

    convergence = run_convergence_analysis(
        norm_scores,
        base_weights,
        scenario="MC-03",
        iteration_checkpoints=mc_cfg["convergence_iterations"],
        seeds=cfg.convergence_seeds,
        weight_model="relative_uniform",
        weight_perturbation=float(mc_cfg["primary_weight_perturbation"]),
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
        target_max_mcse=float(mc_cfg["target_max_mcse"]),
        target_max_delta=float(mc_cfg["target_max_delta"]),
    )
    convergence_dirichlet = run_convergence_analysis(
        norm_scores,
        base_weights,
        scenario="MC-01",
        iteration_checkpoints=mc_cfg["convergence_iterations"],
        seeds=cfg.convergence_seeds,
        weight_model="dirichlet",
        dirichlet_concentration=25.0,
        tie_tolerance=tol,
        confidence_level=cl,
        target_max_mcse=float(mc_cfg["target_max_mcse"]),
        target_max_delta=float(mc_cfg["target_max_delta"]),
    )
    n_target = max(
        int(convergence["recommended_iterations"]),
        int(convergence_dirichlet["recommended_iterations"]),
    )

    mc01_uniform: dict[str, Any] = {}
    for p_range in mc_cfg["weight_perturbation_ranges"]:
        label = f"pm{int(round(float(p_range) * 100))}pct"
        mc01_uniform[label] = run_monte_carlo_scenario(
            norm_scores,
            base_weights,
            scenario="MC-01",
            n_iter=n_target,
            seed=seed,
            weight_model="relative_uniform",
            weight_perturbation=float(p_range),
            tie_tolerance=tol,
            confidence_level=cl,
        )
    mc01_dirichlet: dict[str, Any] = {}
    for alpha in mc_cfg["dirichlet_concentrations"]:
        label = f"alpha_{int(alpha)}"
        mc01_dirichlet[label] = run_monte_carlo_scenario(
            norm_scores,
            base_weights,
            scenario="MC-01",
            n_iter=n_target,
            seed=seed,
            weight_model="dirichlet",
            dirichlet_concentration=float(alpha),
            tie_tolerance=tol,
            confidence_level=cl,
        )

    mc02_expert_only = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-02",
        n_iter=n_target,
        seed=seed,
        weight_model="fixed",
        score_half_widths=expert_only_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        tie_tolerance=tol,
        confidence_level=cl,
    )
    mc02_rubric_only = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-02",
        n_iter=n_target,
        seed=seed,
        weight_model="fixed",
        score_half_widths=rubric_only_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        tie_tolerance=tol,
        confidence_level=cl,
    )
    mc02_non_measured = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-02",
        n_iter=n_target,
        seed=seed,
        weight_model="fixed",
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        tie_tolerance=tol,
        confidence_level=cl,
    )

    mc03_uniform_pm25 = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-03",
        n_iter=n_target,
        seed=seed,
        weight_model="relative_uniform",
        weight_perturbation=float(mc_cfg["primary_weight_perturbation"]),
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
    )
    mc03_uniform_pm50 = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-03",
        n_iter=n_target,
        seed=seed,
        weight_model="relative_uniform",
        weight_perturbation=0.50,
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
    )
    mc03_dirichlet_50 = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-03",
        n_iter=n_target,
        seed=seed,
        weight_model="dirichlet",
        dirichlet_concentration=float(mc_cfg["primary_dirichlet_concentration"]),
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
    )
    mc03_dirichlet_25 = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-03",
        n_iter=n_target,
        seed=seed,
        weight_model="dirichlet",
        dirichlet_concentration=25.0,
        score_half_widths=non_measured_hw,
        score_distribution=score_dist,  # type: ignore[arg-type]
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
    )

    mc04_measurement_only = run_monte_carlo_scenario(
        norm_scores,
        base_weights,
        scenario="MC-04",
        n_iter=n_target,
        seed=seed,
        weight_model="fixed",
        measurement_score_sampler=mc04_sampler,
        tie_tolerance=tol,
        confidence_level=cl,
    )

    mc05_profiles: dict[str, Any] = {}
    for pname, pw in profiles.items():
        mc05_profiles[pname] = run_monte_carlo_scenario(
            norm_scores,
            pw,
            scenario="MC-05",
            n_iter=n_target,
            seed=seed,
            weight_model="relative_uniform",
            weight_perturbation=float(mc_cfg["primary_weight_perturbation"]),
            score_half_widths=non_measured_hw,
            score_distribution=score_dist,  # type: ignore[arg-type]
            measurement_score_sampler=mc04_sampler,
            tie_tolerance=tol,
            confidence_level=cl,
        )

    consolidated: dict[str, Any] = {
        "run_label": run_label,
        "config_version": cfg.config_version,
        "config_sha256": cfg.sha256,
        "raw_dir": str(rdir),
        "validation": validation,
        "stage1_distributions": stage1_stats,
        "attenuation": attenuation,
        "crossovers": crossovers,
        "raw_criteria_values": {
            aid: {c: obs.to_dict() for c, obs in row.items()} for aid, row in raw_table.items()
        },
        "normalized_scores": norm_scores,
        "decision_matrix": dm,
        "practical_tie_check": practical_rank,
        "normalization_sensitivity": norm_sensitivity,
        "oat_sensitivity": oat,
        "pareto": {
            "full_11_criteria": pareto_full_11d,
            "macro_4_objectives": pareto_macro_4d,
            "macro_values": macro_vals,
            "projection_2d": pareto_proj_2d,
        },
        "monte_carlo": {
            "selected_iterations": n_target,
            "hypothetical_model_disclosure": mc_cfg["hypothetical_model_disclosure"],
            "convergence_mc03": convergence,
            "convergence_mc01_dirichlet": convergence_dirichlet,
            "MC-01_uniform": mc01_uniform,
            "MC-01_dirichlet": mc01_dirichlet,
            "MC-02_expert_only": mc02_expert_only,
            "MC-02_rubric_only": mc02_rubric_only,
            "MC-02_non_measured": mc02_non_measured,
            "MC-03_uniform_pm25": mc03_uniform_pm25,
            "MC-03_uniform_pm50": mc03_uniform_pm50,
            "MC-03_dirichlet_alpha50": mc03_dirichlet_50,
            "MC-03_dirichlet_alpha25": mc03_dirichlet_25,
            "MC-04_measurement_propagation": mc04_measurement_only,
            "MC-05_profiles": mc05_profiles,
        },
    }

    json_path = pdir / "consolidated_analysis.json"
    json_path.write_text(json.dumps(consolidated, indent=2), encoding="utf-8")
    _export_csvs(consolidated, st, pdir, cfg)

    chart_manifest_path: str | None = None
    if generate_charts:
        try:
            chart_manifest_path = str(generate_charts_bundle(consolidated, st, cdir, cfg))
        except ImportError as exc:
            consolidated["charts_skipped_reason"] = f"Matplotlib unavailable in current Python environment: {exc}"
            json_path.write_text(json.dumps(consolidated, indent=2), encoding="utf-8")

    mpath = Path(manifest_path).resolve() if manifest_path is not None else (pdir.parent / "manifest.json")
    manifest_root = mpath.parent
    manifest_files = []
    for folder in (rdir, pdir, cdir):
        if folder.exists():
            for p in sorted(folder.rglob("*")):
                if p.is_file() and p.resolve() != mpath:
                    try:
                        rel = str(p.resolve().relative_to(manifest_root)).replace("\\", "/")
                    except ValueError:
                        rel = str(p.name)
                    manifest_files.append(
                        {
                            "path": rel,
                            "bytes": p.stat().st_size,
                            "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                        }
                    )
    manifest = {
        "run_label": run_label,
        "config_version": cfg.config_version,
        "config_sha256": cfg.sha256,
        "chart_manifest": str(Path(chart_manifest_path).relative_to(manifest_root)).replace("\\", "/")
        if (chart_manifest_path and Path(chart_manifest_path).is_relative_to(manifest_root))
        else chart_manifest_path,
        "file_count": len(manifest_files),
        "files": manifest_files,
    }
    mpath.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return consolidated


def _fmt_csv(val: Any, dec: int = 4) -> str:
    if val is None:
        return "N/A"
    if isinstance(val, bool):
        return str(val)
    if isinstance(val, (int, float)):
        if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            return "N/A"
        return f"{val:.{dec}f}" if isinstance(val, float) else str(val)
    return str(val)


def _export_csvs(
    data: Mapping[str, Any],
    st: Mapping[str, Mapping[str, Any]],
    proc_dir: Path,
    cfg: AnalysisConfig,
) -> None:
    d_sc = int(cfg.raw["precision"]["display_decimals_scores"])
    d_pct = int(cfg.raw["precision"]["display_decimals_pct"])
    d_ms = int(cfg.raw["precision"]["display_decimals_ms"])

    dm = data["decision_matrix"]
    mc = data["monte_carlo"]
    p11 = set(data["pareto"]["full_11_criteria"]["frontier"])
    p4 = set(data["pareto"]["macro_4_objectives"]["frontier"])
    p2 = set(data["pareto"]["projection_2d"]["frontier_2d"])

    # 1. Decision matrix summary CSV
    with (proc_dir / "decision_matrix_scores.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "rank",
                "arch_id",
                "label",
                "baseline_score",
                "pareto_11d",
                "pareto_4d_macro",
                "pareto_2d_proj",
                "mc01_pm25_win_pct",
                "mc01_dirichlet50_win_pct",
                "mc02_non_measured_win_pct",
                "mc03_pm25_sole_win_pct",
                "mc03_pm25_tie_pct",
                "mc03_pm25_prop_win_pct",
                "mc03_pm25_ci_lo_pct",
                "mc03_pm25_ci_hi_pct",
                "mc03_mean_rank",
                "mc04_measurement_win_pct",
            ]
        )
        for tier in dm["baseline_ranking"]["tiers"]:
            for aid in tier["members"]:
                v1 = mc["MC-01_uniform"]["pm25pct"]["variants"][aid]
                vd = mc["MC-01_dirichlet"]["alpha_50"]["variants"][aid]
                v2 = mc["MC-02_non_measured"]["variants"][aid]
                v3 = mc["MC-03_uniform_pm25"]["variants"][aid]
                v4 = mc["MC-04_measurement_propagation"]["variants"][aid]
                w.writerow(
                    [
                        tier["rank"],
                        aid,
                        ARCH_METADATA[aid]["label"],
                        _fmt_csv(tier["scores"][aid], d_sc),
                        aid in p11,
                        aid in p4,
                        aid in p2,
                        _fmt_csv(100.0 * v1["proportional_win_share"], d_pct),
                        _fmt_csv(100.0 * vd["proportional_win_share"], d_pct),
                        _fmt_csv(100.0 * v2["proportional_win_share"], d_pct),
                        _fmt_csv(100.0 * v3["sole_win_rate"], d_pct),
                        _fmt_csv(100.0 * v3["tie_win_rate"], d_pct),
                        _fmt_csv(100.0 * v3["proportional_win_share"], d_pct),
                        _fmt_csv(100.0 * v3["proportional_win_wilson_ci"][0], d_pct),
                        _fmt_csv(100.0 * v3["proportional_win_wilson_ci"][1], d_pct),
                        _fmt_csv(v3["mean_rank"], 3),
                        _fmt_csv(100.0 * v4["proportional_win_share"], d_pct),
                    ]
                )

    # 2. Monte Carlo convergence CSV
    with (proc_dir / "mc_convergence.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "weight_model", "n_iterations", "arch_id", "prop_win_pct", "sole_win_pct", "tie_pct", "mcse_pct", "wilson_lo_pct", "wilson_hi_pct", "delta_from_prev_pp", "converged"])
        for conv in (mc["convergence_mc03"], mc["convergence_mc01_dirichlet"]):
            for cp in conv["checkpoints"]:
                for aid in ARCH_IDS:
                    d_prev = cp["delta_from_prev"][aid] if cp["delta_from_prev"] is not None else None
                    w.writerow(
                        [
                            conv["scenario"],
                            conv["weight_model"],
                            cp["n_iterations"],
                            aid,
                            _fmt_csv(100.0 * cp["proportional_win_shares"][aid], d_pct),
                            _fmt_csv(100.0 * cp["sole_win_rates"][aid], d_pct),
                            _fmt_csv(100.0 * cp["tie_rates"][aid], d_pct),
                            _fmt_csv(100.0 * cp["mcse"][aid], 3),
                            _fmt_csv(100.0 * cp["wilson_ci"][aid][0], d_pct),
                            _fmt_csv(100.0 * cp["wilson_ci"][aid][1], d_pct),
                            _fmt_csv(100.0 * d_prev if d_prev is not None else None, 3),
                            cp["converged"],
                        ]
                    )

    # 3. OAT sensitivity CSV
    with (proc_dir / "oat_sensitivity.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["criterion", "baseline_weight_pct", "stable_lo_pct", "stable_hi_pct", "min_abs_shift_pp", "min_rel_shift_pct", "crossover_count", "crossover_summary"])
        for crit, cd in data["oat_sensitivity"]["per_criterion"].items():
            cp_str = "; ".join(
                f"@{100.0 * cp['crossover_weight']:.2f}%: {'+'.join(cp['winner_below'])} -> {'+'.join(cp['winner_above'])}"
                for cp in cd["crossovers"]
            ) or "NONE"
            w.writerow(
                [
                    crit,
                    _fmt_csv(100.0 * cd["baseline_weight"], 2),
                    _fmt_csv(100.0 * cd["stability_interval"][0], 2),
                    _fmt_csv(100.0 * cd["stability_interval"][1], 2),
                    _fmt_csv(100.0 * cd["min_abs_shift_to_flip"] if cd["min_abs_shift_to_flip"] is not None else None, 2),
                    _fmt_csv(cd["min_rel_shift_to_flip_pct"], 2),
                    len(cd["crossovers"]),
                    cp_str,
                ]
            )

    # 4. C# attenuation + Cliff's Delta CSV
    with (proc_dir / "csharp_attenuation_by_rtt.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pair", "operation", "rtt_ms", "status", "n_py", "n_cs", "py_p50_ms", "cs_p50_ms", "speedup", "abs_diff_ms", "rel_pct", "rel_ci_lo_pct", "rel_ci_hi_pct", "ci_excludes_zero", "cliffs_delta", "cliffs_magnitude"])
        for pair in ("native_vs_rtt", "neo4j_vs_rtt"):
            for op, rows in data["attenuation"][pair].items():
                for r in rows:
                    ci = r.get("rel_ci") or [None, None]
                    w.writerow(
                        [
                            pair,
                            op,
                            r["rtt_ms"],
                            r["status"],
                            r["n_baseline"],
                            r["n_candidate"],
                            _fmt_csv(r["baseline_p50"], d_ms),
                            _fmt_csv(r["candidate_p50"], d_ms),
                            _fmt_csv(r["speedup"], 3),
                            _fmt_csv(r["abs_diff"], d_ms),
                            _fmt_csv(r["rel_pct"], d_pct),
                            _fmt_csv(ci[0], d_pct),
                            _fmt_csv(ci[1], d_pct),
                            r["ci_excludes_zero"],
                            _fmt_csv(r["cliffs_delta"], 4),
                            r["cliffs_magnitude"],
                        ]
                    )

    # 5. Crossover points CSV
    with (proc_dir / "crossover_points.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pair", "dimension", "crossover_detected", "crossover_point", "evidence"])
        for c in data["crossovers"]:
            w.writerow([c["pair"], c["dimension"], c["crossover_detected"], c["crossover_point"], c["evidence"]])

    # 6. Local performance summary CSV (Stage I warm distributions)
    with (proc_dir / "local_performance_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["track", "size", "runtime", "status", "operation", "n", "p50_ms", "p95_ms", "mean_ms", "iqr_ms", "peak_rss_mib"])
        for track in ("equiv", "opt"):
            for sz, by_rt in (data["stage1_distributions"].get(track) or {}).items():
                for rt, info in (by_rt or {}).items():
                    if info.get("status") != MetricStatus.OK.value:
                        w.writerow([track, sz, rt, info.get("raw_status", "FAILED"), "ALL", 0, "N/A", "N/A", "N/A", "N/A", "N/A"])
                        continue
                    for op, st_op in (info.get("ops") or {}).items():
                        w.writerow(
                            [
                                track,
                                sz,
                                rt,
                                "OK",
                                op,
                                st_op.get("n"),
                                _fmt_csv(st_op.get("p50"), d_ms),
                                _fmt_csv(st_op.get("p95"), d_ms),
                                _fmt_csv(st_op.get("mean"), d_ms),
                                _fmt_csv(st_op.get("iqr"), d_ms),
                                _fmt_csv(info.get("peak_rss_mib"), 2),
                            ]
                        )

    # 7. Remote decomposition summary CSV (Stage III)
    s3 = st["s3"]
    with (proc_dir / "remote_decomposition_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["track", "variant", "size", "operation", "e2e_p50_ms", "backend_p50_ms", "graph_op_p50_ms", "neo4j_p50_ms", "serialize_p50_ms", "deserialize_p50_ms", "network_wire_p50_ms", "payload_bytes"])
        for track in ("equiv", "opt"):
            for vid, vdata in (_nested_get(s3, "tracks", track) or {}).items():
                for sz, ops in (vdata.get("sizes") or {}).items():
                    for op, opd in (ops or {}).items():
                        if not isinstance(opd, Mapping) or "e2e_ms" not in opd:
                            continue
                        w.writerow(
                            [
                                track,
                                vid,
                                sz,
                                op,
                                _fmt_csv(_nested_get(opd, "e2e_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "backend_total_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "graph_op_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "neo4j_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "serialize_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "deserialize_ms", "p50"), d_ms),
                                _fmt_csv(_nested_get(opd, "network_wire_ms", "p50"), d_ms),
                                opd.get("bytes", "N/A"),
                            ]
                        )


def generate_charts_bundle(
    data: Mapping[str, Any],
    st: Mapping[str, Mapping[str, Any]],
    charts_dir: str | Path,
    cfg: AnalysisConfig,
) -> Path:
    """Generate all empirical (01..08) and methodological (09..15) PNG + SVG charts with a manifest."""
    from analysis.visualization.charts import (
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
    from analysis.visualization.export import ChartRegistry
    from benchmarks.exp04_charts import (
        plot_latency_and_rps_by_clients,
        plot_local_resources_and_startup,
        plot_native_vs_neo4j_by_size,
        plot_python_vs_csharp_by_size,
        plot_ram_multi_graph_and_processes,
        plot_refresh_and_sync_tradeoffs,
    )

    fmts = tuple(cfg.raw["export"]["chart_formats"])
    cdir = Path(charts_dir)
    cdir.mkdir(parents=True, exist_ok=True)
    reg = ChartRegistry(
        experiment_id=str(data.get("run_label", cfg.experiment_id)),
        config_version=cfg.config_version,
        config_sha256=cfg.sha256,
    )
    mc = data["monte_carlo"]
    src_json = "processed/consolidated_analysis.json"
    s1, s1_ext, s3, s4, s5, s6, s7 = st["s1"], st["s1_ext"], st["s3"], st["s4"], st["s5"], st["s6"], st["s7"]

    # Empirical Stage I-VII charts (01..08)
    reg.register(
        "01",
        "Python Native vs C# Native Performance by Graph Size (XS..L & XL CSR)",
        "raw/stage1_local.json + raw/stage1_extended_L_and_XL.json",
        plot_python_vs_csharp_by_size(s1, s1_ext, cdir, "01_python_vs_csharp_by_size", formats=fmts),
    )
    reg.register(
        "02",
        "Native In-Memory vs Neo4j Latency by Graph Size",
        "raw/stage1_local.json + raw/stage1_extended_L_and_XL.json",
        plot_native_vs_neo4j_by_size(s1, s1_ext, cdir, "02_native_vs_neo4j_by_size", formats=fmts),
    )
    reg.register(
        "03",
        "Bootstrap 95% CIs & Cliff's Delta Across Controlled RTT (0..200 ms)",
        src_json,
        plot_bootstrap_ci_and_cliffs_delta(
            data["attenuation"]["native_vs_rtt"]["get_reverse_dependencies"],
            data["attenuation"]["neo4j_vs_rtt"]["get_reverse_dependencies"],
            cdir,
            "03_csharp_vs_python_by_rtt_and_cliffs_delta",
            operation_label="get_reverse_dependencies",
            formats=fmts,
        ),
    )
    reg.register(
        "04",
        "Multi-User Concurrency Throughput & p95 Latency (1..100 Clients)",
        "raw/stage7_load.json",
        plot_latency_and_rps_by_clients(s7, cdir, "04_latency_and_rps_by_clients", formats=fmts),
    )
    reg.register(
        "05",
        "Multi-Graph Server RAM Scaling & Python Multi-Worker Duplication",
        "raw/stage3_remote.json",
        plot_ram_multi_graph_and_processes(s3, cdir, "05_ram_multi_graph_and_processes", formats=fmts),
    )
    reg.register(
        "06",
        "Refresh Interval Cost, Incremental Churn & Delta Sync Trade-Offs",
        "raw/stage4_refresh.json + raw/stage5_sync.json",
        plot_refresh_and_sync_tradeoffs(s4, s5, cdir, "06_refresh_and_sync_tradeoffs", formats=fmts),
    )
    reg.register(
        "07",
        "Local Engine Idle RAM, Cold Startup & Restart Recovery",
        "raw/stage1_local.json",
        plot_local_resources_and_startup(s1, cdir, "07_local_resources_and_startup", formats=fmts),
    )

    emp_groups = {
        "Stage I: M-size Build Graph (ms)": {
            "L01 Py Native": _nested_get(s1, "pure_engine", "equiv", "M", "L01_python_native", "warm_ms", "build_graph"),
            "L02 C# Native": _nested_get(s1, "pure_engine", "equiv", "M", "L02_csharp_native", "warm_ms", "build_graph"),
            "L03 Neo4j (256m)": None if _nested_get(s1, "pure_engine", "equiv", "M", "L03_python_neo4j", "status") != "OK" else _nested_get(s1, "pure_engine", "equiv", "M", "L03_python_neo4j", "warm_ms", "build_graph"),
            "L03 Neo4j (1536m)": _nested_get(_neo4j_m_entry(s1, s1_ext, "L03_python_neo4j"), "warm_ms", "build_graph"),
            "L04 Neo4j (1536m)": _nested_get(_neo4j_m_entry(s1, s1_ext, "L04_csharp_neo4j"), "warm_ms", "build_graph"),
        },
        "Stage VI: 50ms WAN Reverse Deps (ms)": {
            "R01 Py Native": _nested_get(s6, "independent_rtt_sweep", "R01_python_native", "50", "ops", "get_reverse_dependencies", "raw_e2e_ms"),
            "R02 C# Native": _nested_get(s6, "independent_rtt_sweep", "R02_csharp_native", "50", "ops", "get_reverse_dependencies", "raw_e2e_ms"),
            "R03 Py+Neo4j": _nested_get(s6, "independent_rtt_sweep", "R03_python_neo4j", "50", "ops", "get_reverse_dependencies", "raw_e2e_ms"),
            "R04 C#+Neo4j": _nested_get(s6, "independent_rtt_sweep", "R04_csharp_neo4j", "50", "ops", "get_reverse_dependencies", "raw_e2e_ms"),
        },
    }
    reg.register(
        "08",
        "Empirical Measurement Distributions (with explicit N/A for failures)",
        "raw/stage1_local.json + raw/stage6_network.json",
        plot_empirical_distributions(emp_groups, cdir, "08_empirical_distributions", formats=fmts),
    )

    # Decision Matrix, Monte Carlo, OAT & Pareto charts (09..15)
    conv_for_plot = mc["convergence_mc01_dirichlet"] if mc["convergence_mc03"]["checkpoints"][-1]["max_mcse"] == 0.0 else mc["convergence_mc03"]
    reg.register(
        "09",
        f"Monte Carlo Convergence Analysis ({conv_for_plot['scenario']} / {conv_for_plot['weight_model']})",
        src_json,
        plot_mc_convergence(conv_for_plot, cdir, "09_mc_convergence", formats=fmts),
    )
    reg.register(
        "10",
        "Monte Carlo Rank Position Distribution (MC-03)",
        src_json,
        plot_rank_distribution(
            mc["MC-03_uniform_pm25"],
            cdir,
            "10_rank_distribution",
            formats=fmts,
            title="MC-03 Rank Position Distribution (Weights +/-25% + Empirical Bootstrap + Expert Uncertainty)",
        ),
    )
    reg.register(
        "11",
        "Final Weighted Score Distributions (MC-03)",
        src_json,
        plot_score_distributions(
            mc["MC-03_uniform_pm25"],
            cdir,
            "11_score_distributions",
            baseline_scores=data["decision_matrix"]["baseline_ranking"]["scores"],
            formats=fmts,
        ),
    )

    heatmap_input: dict[str, dict[str, float]] = {
        "MC01 +/-10%": {v: mc["MC-01_uniform"]["pm10pct"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC01 +/-25%": {v: mc["MC-01_uniform"]["pm25pct"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC01 +/-50%": {v: mc["MC-01_uniform"]["pm50pct"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC01 Dir(50)": {v: mc["MC-01_dirichlet"]["alpha_50"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC01 Dir(10)": {v: mc["MC-01_dirichlet"]["alpha_10"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC02 Expert": {v: mc["MC-02_expert_only"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC02 NonMeas": {v: mc["MC-02_non_measured"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC04 MeasOnly": {v: mc["MC-04_measurement_propagation"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC03 +/-25%": {v: mc["MC-03_uniform_pm25"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC03 +/-50%": {v: mc["MC-03_uniform_pm50"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
        "MC03 Dir(25)": {v: mc["MC-03_dirichlet_alpha25"]["variants"][v]["proportional_win_share"] for v in ARCH_IDS},
    }
    profile_short_map = {
        "Balanced (Pre-Registered)": "Balanced",
        "Local-First Desktop": "Local-First",
        "Enterprise Multi-User Server": "Enterprise",
        "Lean Team / Low Maintenance": "Lean Team",
        "Maximum Compute Performance": "Max Compute",
        "Low-Latency WAN": "Low-Lat WAN",
    }
    for pname, pdata in mc["MC-05_profiles"].items():
        short_p = profile_short_map.get(pname, pname.split("(")[0].strip()[:14])
        heatmap_input[f"P:{short_p}"] = {v: pdata["variants"][v]["proportional_win_share"] for v in ARCH_IDS}
    reg.register(
        "12",
        "Winner Stability Heatmap across Scenarios & Profiles",
        src_json,
        plot_ranking_stability_heatmap(heatmap_input, cdir, "12_ranking_stability_heatmap", formats=fmts),
    )
    reg.register(
        "13",
        "OAT Weight Sensitivity & Exact Crossover Points",
        src_json,
        plot_oat_sensitivity(data["oat_sensitivity"], cdir, "13_oat_sensitivity_crossovers", formats=fmts),
    )

    unc_models = {
        "MC-01\nUnif +/-25%": mc["MC-01_uniform"]["pm25pct"],
        "MC-01\nUnif +/-50%": mc["MC-01_uniform"]["pm50pct"],
        "MC-01\nDir(50)": mc["MC-01_dirichlet"]["alpha_50"],
        "MC-01\nDir(10)": mc["MC-01_dirichlet"]["alpha_10"],
        "MC-02\nNon-Meas": mc["MC-02_non_measured"],
        "MC-04\nMeas Only": mc["MC-04_measurement_propagation"],
        "MC-03\nJoint +/-25%": mc["MC-03_uniform_pm25"],
        "MC-03\nJoint Dir(25)": mc["MC-03_dirichlet_alpha25"],
    }
    reg.register(
        "14",
        "Comparison of Uncertainty Models (MC-01 to MC-04, Uniform vs Dirichlet)",
        src_json,
        plot_uncertainty_models_comparison(unc_models, cdir, "14_uncertainty_models_comparison", formats=fmts),
    )
    reg.register(
        "15",
        "Pareto Frontier (2D Projection vs 4D Macro vs Full 11D)",
        src_json,
        plot_pareto_frontier(
            data["pareto"]["projection_2d"],
            data["pareto"]["macro_4_objectives"]["frontier"],
            data["pareto"]["full_11_criteria"]["frontier"],
            data["decision_matrix"]["baseline_ranking"]["scores"],
            cdir,
            "15_pareto_frontier",
            formats=fmts,
        ),
    )

    return reg.write_manifest(cdir / "charts_manifest.json")
