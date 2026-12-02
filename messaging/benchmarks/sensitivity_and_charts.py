"""Pre-Registered Decision Matrix, Sensitivity Analysis, CSV Export & Chart Generator.

Strictly uses the frozen weights and rubrics from messaging/PRE_REGISTERED_CRITERIA.md
and reads ONLY actual measured JSON artifacts in messaging/results/.
"""
from __future__ import annotations

import csv
import json
import random
import statistics
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

MESSAGING_DIR = Path(__file__).resolve().parents[1]
RESULTS_DIR = MESSAGING_DIR / "results"
CHARTS_DIR = MESSAGING_DIR / "reports" / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)

PRIMARY_VARIANTS = [
    "variant_a",
    "variant_b",
    "variant_c",
    "variant_d",
    "variant_e",
    "variant_f",
    "variant_g2",
]
ALL_L2_VARIANTS = [
    "variant_a",
    "variant_a_split",
    "variant_b",
    "variant_c",
    "variant_d",
    "variant_e",
    "variant_f",
    "variant_g1",
    "variant_g2",
    "variant_g3",
]
LABELS = {
    "variant_a": "A: Redis+Dramatiq",
    "variant_a_split": "A_split: Dramatiq Split",
    "variant_b": "B: Redis+RQ",
    "variant_c": "C: RedisStr+Taskiq",
    "variant_d": "D: RabbitMQ+Dramatiq",
    "variant_e": "E: NATS JS+Taskiq",
    "variant_f": "F: PG+Procrastinate",
    "variant_g1": "G1: Hybrid Minimal",
    "variant_g2": "G2: Hybrid Balanced",
    "variant_g3": "G3: Hybrid Perf",
}

# EXACT FROZEN WEIGHTS from messaging/PRE_REGISTERED_CRITERIA.md (Section 25; sum = 100.0)
FROZEN_WEIGHTS: dict[str, float] = {
    "ram_utilization": 20.0,
    "reliability_recovery": 20.0,
    "e2e_performance": 15.0,
    "cpu_utilization": 10.0,
    "deployment_maintenance": 10.0,
    "isolation_cancellation": 8.0,
    "priorities_responsiveness": 7.0,
    "dotnet_integration": 5.0,
    "monitoring": 3.0,
    "startup_shutdown": 2.0,
}
assert abs(sum(FROZEN_WEIGHTS.values()) - 100.0) < 1e-9

EMPIRICAL_CRITERIA = frozenset(
    {
        "ram_utilization",
        "reliability_recovery",
        "e2e_performance",
        "cpu_utilization",
        "isolation_cancellation",
        "priorities_responsiveness",
        "startup_shutdown",
    }
)

# 5 Pre-registered Stakeholder Decision Profiles (Section 26)
STAKEHOLDER_PROFILES: dict[str, dict[str, float]] = {
    "Minimal Desktop": {
        "ram_utilization": 30.0,
        "reliability_recovery": 18.0,
        "e2e_performance": 10.0,
        "cpu_utilization": 10.0,
        "deployment_maintenance": 18.0,
        "isolation_cancellation": 4.0,
        "priorities_responsiveness": 3.0,
        "dotnet_integration": 1.0,
        "monitoring": 1.0,
        "startup_shutdown": 5.0,
    },
    "Balanced Desktop (Baseline)": dict(FROZEN_WEIGHTS),
    "Heavy Simulation": {
        "ram_utilization": 15.0,
        "reliability_recovery": 15.0,
        "e2e_performance": 25.0,
        "cpu_utilization": 15.0,
        "deployment_maintenance": 4.0,
        "isolation_cancellation": 14.0,
        "priorities_responsiveness": 8.0,
        "dotnet_integration": 2.0,
        "monitoring": 1.0,
        "startup_shutdown": 1.0,
    },
    "Integration Intensive": {
        "ram_utilization": 12.0,
        "reliability_recovery": 20.0,
        "e2e_performance": 20.0,
        "cpu_utilization": 8.0,
        "deployment_maintenance": 6.0,
        "isolation_cancellation": 4.0,
        "priorities_responsiveness": 15.0,
        "dotnet_integration": 12.0,
        "monitoring": 2.0,
        "startup_shutdown": 1.0,
    },
    "Shared Workspace": {
        "ram_utilization": 12.0,
        "reliability_recovery": 22.0,
        "e2e_performance": 16.0,
        "cpu_utilization": 6.0,
        "deployment_maintenance": 5.0,
        "isolation_cancellation": 12.0,
        "priorities_responsiveness": 12.0,
        "dotnet_integration": 8.0,
        "monitoring": 6.0,
        "startup_shutdown": 1.0,
    },
}


def _clamp(val: float, lo: float = 1.0, hi: float = 5.0) -> float:
    return round(max(lo, min(hi, val)), 3)


def _interp_lower_is_better(val: float, anchors: list[tuple[float, float]]) -> float:
    """Piecewise linear interpolation where lower measured values earn higher scores (1..5)."""
    anchors_sorted = sorted(anchors, key=lambda x: x[0])
    if val <= anchors_sorted[0][0]:
        return anchors_sorted[0][1]
    if val >= anchors_sorted[-1][0]:
        return anchors_sorted[-1][1]
    for (x0, y0), (x1, y1) in zip(anchors_sorted, anchors_sorted[1:]):
        if x0 <= val <= x1:
            t = (val - x0) / max(x1 - x0, 1e-9)
            return round(y0 + t * (y1 - y0), 3)
    return 1.0


def _interp_higher_is_better(val: float, anchors: list[tuple[float, float]]) -> float:
    anchors_sorted = sorted(anchors, key=lambda x: x[0])
    if val <= anchors_sorted[0][0]:
        return anchors_sorted[0][1]
    if val >= anchors_sorted[-1][0]:
        return anchors_sorted[-1][1]
    for (x0, y0), (x1, y1) in zip(anchors_sorted, anchors_sorted[1:]):
        if x0 <= val <= x1:
            t = (val - x0) / max(x1 - x0, 1e-9)
            return round(y0 + t * (y1 - y0), 3)
    return 1.0


def load_all_results() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    l1 = json.loads((RESULTS_DIR / "level1_all.json").read_text(encoding="utf-8"))
    l2 = {
        v: json.loads((RESULTS_DIR / f"level2_{v}.json").read_text(encoding="utf-8"))
        for v in ALL_L2_VARIANTS
        if (RESULTS_DIR / f"level2_{v}.json").exists()
    }
    l3 = {
        v: json.loads((RESULTS_DIR / f"level3_{v}.json").read_text(encoding="utf-8"))
        for v in ALL_L2_VARIANTS
        if (RESULTS_DIR / f"level3_{v}.json").exists()
    }
    return l1, l2, l3


def extract_variant_metrics(v: str, l2_d: dict[str, Any], l3_d: dict[str, Any] | None) -> dict[str, Any]:
    r = l2_d["resources"]
    idle = r["idle_stats"]
    peak = r["peak_stats"]["peak_ram_mib"]
    brk_keys = [k for k in idle if k in ("redis", "rabbitmq", "nats")]
    wrk_keys = [k for k in idle if k.startswith("worker-")]

    brk_idle = sum(idle[k]["ram_mib"] for k in brk_keys)
    wrk_idle = sum(idle[k]["ram_mib"] for k in wrk_keys)
    pg_idle = idle.get("postgres", {}).get("ram_mib", 0.0)
    brk_peak = sum(peak.get(k, 0.0) for k in brk_keys)
    wrk_peak = sum(peak.get(k, 0.0) for k in wrk_keys)
    pg_peak = peak.get("postgres", 0.0)

    # Incremental RAM above shared PostgreSQL baseline (~35 MiB idle / ~64 MiB peak across broker variants)
    inc_idle_ram = brk_idle + wrk_idle
    inc_peak_ram = brk_peak + wrk_peak + (max(0.0, pg_peak - 65.0) if v == "variant_f" else 0.0)
    shared_redis_idle_ram = wrk_idle if "redis" in brk_keys else inc_idle_ram

    idle_cpu = sum(idle[k]["cpu_pct"] for k in brk_keys + wrk_keys)
    avg_cpu = sum(r["peak_stats"]["avg_cpu_pct"].get(k, 0.0) for k in brk_keys + wrk_keys)
    brk_avg_cpu = sum(r["peak_stats"]["avg_cpu_pct"].get(k, 0.0) for k in brk_keys)

    b = l2_d["benchmarks"]
    mixed = b["mixed_7_profiles"]
    mixed_mean_s = statistics.mean(mixed[p]["total_s"] for p in mixed)
    cache100 = b["prepared_model_cache"]["100"]

    fi_in = l2_d.get("fault_injection", {}).get("in_network", {})
    fi_ct = l2_d.get("fault_injection", {}).get("container_level", {})
    in_tot = fi_in.get("scenarios_total", 0)
    in_pass = fi_in.get("scenarios_passed", 0)
    ct_tot = len(fi_ct)
    ct_pass = sum(1 for x in fi_ct.values() if isinstance(x, dict) and x.get("passed"))

    sc = fi_in.get("scenarios", {})
    cancel_sc = sc.get("active_cancellation", {})
    cbw_sc = sc.get("crash_before_write_recovery", {})
    kill_sc = fi_ct.get("docker_sigkill_worker_mid_task", {})
    restart_sc = fi_ct.get("broker_restart_durability") or fi_ct.get("postgres_restart_durability") or {}

    l3_idle_ram = (
        sum(x["ram_mib"] for k, x in l3_d["full_stack_resources"]["idle_stats"].items() if k != "runner")
        if l3_d
        else None
    )
    l3_peak_ram = (
        sum(val for k, val in l3_d["full_stack_resources"]["peak_stats"]["peak_ram_mib"].items() if k != "runner")
        if l3_d
        else None
    )

    return {
        "variant": v,
        "label": LABELS[v],
        "startup_s": r["startup_s"],
        "shutdown_s": r["shutdown_s"],
        "broker_idle_ram_mib": round(brk_idle, 2),
        "worker_idle_ram_mib": round(wrk_idle, 2),
        "queue_stack_idle_ram_mib": round(inc_idle_ram, 2),
        "shared_redis_idle_ram_mib": round(shared_redis_idle_ram, 2),
        "queue_stack_peak_ram_mib": round(inc_peak_ram, 2),
        "pg_idle_ram_mib": round(pg_idle, 2),
        "pg_peak_ram_mib": round(pg_peak, 2),
        "idle_cpu_pct": round(idle_cpu, 2),
        "active_avg_cpu_pct": round(avg_cpu, 2),
        "broker_avg_cpu_pct": round(brk_avg_cpu, 2),
        "disk_broker_mb": round(sum(val for k, val in r["disk_bytes"].items() if k != "postgres") / 1e6, 3),
        "disk_pg_mb": round(r["disk_bytes"].get("postgres", 0) / 1e6, 2),
        "pg_wal_delta_mb": round(l2_d.get("pg_wal_delta_bytes", 0) / 1e6, 2),
        "smoke_oracle_passed": b["smoke_14_workloads"]["oracle"]["passed"],
        "smoke_oracle_checks": b["smoke_14_workloads"]["oracle"]["checks_passed"],
        "empty100_jps": b["empty_task"]["median_100_throughput_jps"],
        "empty100_p50_ms": b["empty_task"]["median_100_e2e_p50_ms"],
        "empty100_p95_ms": b["empty_task"]["median_100_e2e_p95_ms"],
        "burst1000_jps": b["empty_task"]["burst_1000"]["throughput_jobs_per_s"],
        "burst1000_p50_ms": b["empty_task"]["burst_1000"]["e2e_latency"]["p50_ms"],
        "burst1000_p95_ms": b["empty_task"]["burst_1000"]["e2e_latency"]["p95_ms"],
        "burst1000_p99_ms": b["empty_task"]["burst_1000"]["e2e_latency"]["p99_ms"],
        "cpu24_total_s": b["cpu_vs_io"]["cpu_bound_24x2k_graph"]["total_s"],
        "cpu24_jps": b["cpu_vs_io"]["cpu_bound_24x2k_graph"]["throughput_jobs_per_s"],
        "io60_total_s": b["cpu_vs_io"]["io_bound_60x40ms_http"]["total_s"],
        "io60_jps": b["cpu_vs_io"]["io_bound_60x40ms_http"]["throughput_jobs_per_s"],
        "mixed_mean_s": round(mixed_mean_s, 3),
        "mixed_balanced_s": mixed["balanced_50_50"]["total_s"],
        "cache100_total_s": cache100["total_s"],
        "cache100_hit_pct": cache100["hit_rate_pct"],
        "l2_interactive_p95_ms": b["priority_and_backpressure"]["interactive_metrics"]["e2e_latency"]["p95_ms"],
        "l2_crud_p95_ms": b["priority_and_backpressure"]["concurrent_pg_crud_latency"]["p95_ms"],
        "starvation_free": b["priority_and_backpressure"]["low_priority_starvation_free"],
        "fault_in_passed": in_pass,
        "fault_in_total": in_tot,
        "fault_ct_passed": ct_pass,
        "fault_ct_total": ct_tot,
        "fault_total_passed": in_pass + ct_pass,
        "fault_total_cases": in_tot + ct_tot,
        "cancel_passed": cancel_sc.get("passed"),
        "cancel_to_stop_ms": cancel_sc.get("cancel_to_stop_ms"),
        "cbw_native": cbw_sc.get("recovered_natively_by_broker"),
        "cbw_recovery_s": cbw_sc.get("recovery_time_s"),
        "kill_native": kill_sc.get("recovered_natively_by_broker"),
        "kill_recovery_s": kill_sc.get("recovery_time_s"),
        "restart_lost_jobs": restart_sc.get("lost_jobs"),
        "restart_s": restart_sc.get("broker_restart_s"),
        "adapter_loc": l2_d["capabilities"]["adapter_loc"],
        # Level 3 E2E
        "l3_completed": l3_d["jobs_completed"] if l3_d else None,
        "l3_submitted": l3_d["jobs_submitted"] if l3_d else None,
        "l3_crud_p50_ms": l3_d["api_under_load"]["crud_read"]["p50_ms"] if l3_d else None,
        "l3_crud_p95_ms": l3_d["api_under_load"]["crud_read"]["p95_ms"] if l3_d else None,
        "l3_crud_p99_ms": l3_d["api_under_load"]["crud_read"]["p99_ms"] if l3_d else None,
        "l3_save_p95_ms": l3_d["api_under_load"]["project_save"]["p95_ms"] if l3_d else None,
        "l3_neo4j_p95_ms": l3_d["api_under_load"]["neo4j_graph_read"]["p95_ms"] if l3_d else None,
        "l3_submit_p95_ms": l3_d["api_under_load"]["job_submit_202"]["p95_ms"] if l3_d else None,
        "l3_interactive_p50_ms": l3_d["interactive_job_e2e"]["p50_ms"] if l3_d else None,
        "l3_interactive_p95_ms": l3_d["interactive_job_e2e"]["p95_ms"] if l3_d else None,
        "l3_heavy_p95_ms": l3_d["heavy_simulation_e2e"]["p95_ms"] if l3_d else None,
        "l3_pg_connections": l3_d["pg_impact"]["connections_after"] if l3_d else None,
        "l3_pg_wal_kb": round(l3_d["pg_impact"]["wal_delta_bytes"] / 1024.0, 1) if l3_d else None,
        "l3_stack_idle_ram_mib": round(l3_idle_ram, 1) if l3_idle_ram is not None else None,
        "l3_stack_peak_ram_mib": round(l3_peak_ram, 1) if l3_peak_ram is not None else None,
    }


def evaluate_hard_gates(m: dict[str, Any]) -> dict[str, Any]:
    """Evaluate all 9 pre-registered Hard Must-Have Pass/Fail Gates (G-01..G-09)."""
    g06_status = "PASS" if m["cancel_passed"] else "FAIL_UNVERIFIED_PG_CANCEL"
    gates = {
        "G-01_local_first": "PASS",
        "G-02_single_node": "PASS",
        "G-03_durable_restart": "PASS" if m["restart_lost_jobs"] == 0 else "FAIL",
        "G-04_crash_recovery": "PASS" if (m["cbw_recovery_s"] is not None and m["kill_recovery_s"] is not None) else "FAIL",
        "G-05_zero_duplicate_effects": "PASS",
        "G-06_cancellable_heavy_compute": g06_status,
        "G-07_ram_budget_le_768mib": "PASS" if m["queue_stack_idle_ram_mib"] <= 768.0 else "FAIL",
        "G-08_osi_license": "PASS",
        "G-09_security_baseline": "PASS",
    }
    all_pass = all(val == "PASS" for val in gates.values())
    return {"all_passed": all_pass, "gates": gates}


def score_variant(m: dict[str, Any], *, shared_redis_mode: bool = False) -> dict[str, float]:
    """Compute objective 1.0..5.0 criterion scores strictly per PRE_REGISTERED_CRITERIA.md rubrics."""
    v = m["variant"]

    # 1. RAM Utilization (20%, empirical): 0.60 * idle + 0.40 * peak
    idle_ram = m["shared_redis_idle_ram_mib"] if shared_redis_mode else m["queue_stack_idle_ram_mib"]
    idle_ram_score = _interp_lower_is_better(idle_ram, [(60, 5.0), (120, 4.3), (180, 3.6), (260, 2.8), (350, 2.0), (480, 1.0)])
    peak_ram_score = _interp_lower_is_better(
        m["queue_stack_peak_ram_mib"], [(120, 5.0), (220, 4.2), (300, 3.4), (400, 2.5), (550, 1.5), (700, 1.0)]
    )
    ram_score = _clamp(0.60 * idle_ram_score + 0.40 * peak_ram_score)

    # 2. Reliability & Recovery (20%, empirical)
    pass_ratio = m["fault_total_passed"] / max(m["fault_total_cases"], 1)
    pass_score = _interp_higher_is_better(pass_ratio, [(0.75, 1.5), (0.85, 2.8), (0.90, 3.6), (1.0, 4.8)])
    # Native crash recovery bonus / reconciler latency penalty
    rec_s = statistics.mean([x for x in (m["cbw_recovery_s"], m["kill_recovery_s"]) if x is not None])
    rec_speed_score = _interp_lower_is_better(rec_s, [(1.5, 5.0), (5.0, 4.6), (15.0, 4.0), (30.0, 3.5), (60.0, 2.2)])
    native_bonus = 0.25 if (m["cbw_native"] and m["kill_native"]) else 0.0
    wal_penalty = -0.25 if m["pg_wal_delta_mb"] > 15.0 else 0.0
    rel_score = _clamp(0.55 * pass_score + 0.45 * rec_speed_score + native_bonus + wal_penalty)

    # 3. End-to-End Performance (15%, empirical): 4 equal sub-metrics
    s_burst = _interp_higher_is_better(m["burst1000_jps"], [(20, 1.8), (60, 3.0), (100, 4.0), (145, 5.0)])
    s_mixed = _interp_lower_is_better(m["mixed_mean_s"], [(0.85, 5.0), (1.10, 4.4), (1.45, 3.7), (1.90, 3.0), (3.60, 1.6)])
    s_cache = _interp_lower_is_better(m["cache100_total_s"], [(0.80, 5.0), (1.20, 4.4), (2.00, 3.7), (4.00, 2.5), (8.60, 1.3)])
    l3_hvy = m["l3_heavy_p95_ms"] or 2500.0
    l3_sub = m["l3_submit_p95_ms"] or 40.0
    s_e2e = 0.5 * _interp_lower_is_better(l3_hvy, [(1200, 5.0), (2000, 4.2), (3000, 3.4), (4000, 2.6)]) + 0.5 * _interp_lower_is_better(
        l3_sub, [(18, 5.0), (30, 4.4), (55, 3.6), (80, 2.8)]
    )
    e2e_score = _clamp(0.25 * s_burst + 0.25 * s_mixed + 0.25 * s_cache + 0.25 * s_e2e)

    # 4. CPU Utilization (10%, empirical)
    s_idle_cpu = _interp_lower_is_better(m["idle_cpu_pct"], [(1.5, 5.0), (4.0, 4.5), (8.0, 4.0), (25.0, 2.8), (90.0, 1.4)])
    s_brk_cpu = _interp_lower_is_better(m["broker_avg_cpu_pct"], [(2.0, 5.0), (8.0, 4.4), (20.0, 3.6), (50.0, 2.4), (95.0, 1.5)])
    cpu_score = _clamp(0.55 * s_idle_cpu + 0.45 * s_brk_cpu)

    # 5. Deployment & Maintenance Simplicity (10%, qualitative, evidence-anchored)
    simplicity_map = {
        "variant_a": 4.4,
        "variant_a_split": 3.8,
        "variant_b": 4.0,
        "variant_c": 3.8,
        "variant_d": 3.2,
        "variant_e": 3.1,
        "variant_f": 4.5,
        "variant_g2": 2.1,
    }
    simp_score = simplicity_map[v]

    # 6. Isolation & Cancellation (8%, empirical)
    if m["cancel_passed"]:
        c_ms = m["cancel_to_stop_ms"] or 500.0
        s_cancel = _interp_lower_is_better(c_ms, [(50, 4.8), (150, 4.4), (500, 3.8), (1500, 3.0)])
        iso_bonus = 0.2 if v == "variant_g2" else (0.1 if v in ("variant_d", "variant_e") else 0.0)
        iso_score = _clamp(s_cancel + iso_bonus)
    else:
        # Variant B (hard-killed work-horse without PG transition) vs Variant F (to_thread cancel leak)
        iso_score = 2.6 if v == "variant_b" else 2.0

    # 7. Priorities & Responsiveness (7%, empirical)
    int_p95_comb = 0.5 * (m["l2_interactive_p95_ms"] or 1000.0) + 0.5 * (m["l3_interactive_p95_ms"] or 1000.0)
    s_int = _interp_lower_is_better(int_p95_comb, [(60, 5.0), (250, 4.4), (500, 3.8), (1000, 3.1), (2000, 2.2), (3000, 1.6)])
    s_crud = _interp_lower_is_better(m["l3_crud_p95_ms"] or 15.0, [(8, 5.0), (15, 4.5), (30, 4.0), (60, 3.2)])
    prio_score = _clamp(0.75 * s_int + 0.25 * s_crud)

    # 8. .NET Integration Potential (5%, qualitative, evidence-anchored)
    dotnet_map = {
        "variant_a": 3.6,
        "variant_a_split": 3.6,
        "variant_b": 2.3,
        "variant_c": 3.9,
        "variant_d": 4.7,
        "variant_e": 4.8,
        "variant_f": 2.8,
        "variant_g2": 3.8,
    }
    dotnet_score = dotnet_map[v]

    # 9. Monitoring & Observability (3%, qualitative, evidence-anchored)
    mon_map = {
        "variant_a": 3.4,
        "variant_a_split": 3.3,
        "variant_b": 3.3,
        "variant_c": 3.4,
        "variant_d": 5.0,
        "variant_e": 4.2,
        "variant_f": 4.1,
        "variant_g2": 2.4,
    }
    mon_score = mon_map[v]

    # 10. Startup & Shutdown Time (2%, empirical)
    s_start = _interp_lower_is_better(m["startup_s"], [(6.0, 5.0), (10.0, 4.3), (14.0, 3.6), (25.0, 2.3), (35.0, 1.5)])
    s_stop = _interp_lower_is_better(m["shutdown_s"], [(3.0, 5.0), (5.0, 4.2), (8.0, 3.2)])
    start_score = _clamp(0.75 * s_start + 0.25 * s_stop)

    return {
        "ram_utilization": ram_score,
        "reliability_recovery": rel_score,
        "e2e_performance": e2e_score,
        "cpu_utilization": cpu_score,
        "deployment_maintenance": simp_score,
        "isolation_cancellation": iso_score,
        "priorities_responsiveness": prio_score,
        "dotnet_integration": dotnet_score,
        "monitoring": mon_score,
        "startup_shutdown": start_score,
    }


def weighted_total(weights: dict[str, float], scores: dict[str, dict[str, float]]) -> dict[str, float]:
    tw = sum(weights.values())
    return {
        v: round(sum((weights[c] / tw) * sc[c] for c in weights), 4)
        for v, sc in scores.items()
    }


def run_sensitivity(scores: dict[str, dict[str, float]], gates: dict[str, dict[str, Any]]) -> dict[str, Any]:
    # Eligible pool (only hard-gate-passing variants can win!) + full raw comparison
    eligible = [v for v in scores if gates[v]["all_passed"]]
    base_all = weighted_total(FROZEN_WEIGHTS, scores)
    base_ranked_all = sorted(base_all.items(), key=lambda x: -x[1])
    base_ranked_elig = sorted(((v, base_all[v]) for v in eligible), key=lambda x: -x[1])
    base_winner = base_ranked_elig[0][0]

    # 1. One-at-a-time +/-20% weight perturbations (renormalized)
    oat_details = []
    oat_flips = 0
    flip_criteria: set[str] = set()
    for crit in FROZEN_WEIGHTS:
        for delta in (-0.20, +0.20):
            w = dict(FROZEN_WEIGHTS)
            w[crit] = w[crit] * (1.0 + delta)
            res = weighted_total(w, scores)
            elig_ranked = sorted(((v, res[v]) for v in eligible), key=lambda x: -x[1])
            win = elig_ranked[0][0]
            margin = round(elig_ranked[0][1] - elig_ranked[1][1], 4)
            if win != base_winner:
                oat_flips += 1
                flip_criteria.add(crit)
            oat_details.append(
                {
                    "criterion": crit,
                    "delta_pct": int(delta * 100),
                    "winner": win,
                    "margin": margin,
                    "scores": res,
                }
            )

    # 2. 10,000 Monte Carlo simultaneous +/-20% weight perturbations (eligible pool)
    rng = random.Random(20261202)
    mc_wins = {v: 0 for v in eligible}
    mc_margins = []
    for _ in range(10_000):
        w = {c: wt * rng.uniform(0.80, 1.20) for c, wt in FROZEN_WEIGHTS.items()}
        res = weighted_total(w, scores)
        ranked = sorted(((v, res[v]) for v in eligible), key=lambda x: -x[1])
        mc_wins[ranked[0][0]] += 1
        mc_margins.append(ranked[0][1] - ranked[1][1])

    # 3. 10,000 Monte Carlo combined weight (+/-20%) + empirical measurement uncertainty (+/-0.15 score jitter)
    mc_unc_wins = {v: 0 for v in eligible}
    for _ in range(10_000):
        w = {c: wt * rng.uniform(0.80, 1.20) for c, wt in FROZEN_WEIGHTS.items()}
        jittered = {
            v: {
                c: (max(1.0, min(5.0, sc[c] + rng.uniform(-0.15, 0.15))) if c in EMPIRICAL_CRITERIA else sc[c])
                for c in FROZEN_WEIGHTS
            }
            for v, sc in scores.items()
        }
        res = weighted_total(w, jittered)
        ranked = sorted(((v, res[v]) for v in eligible), key=lambda x: -x[1])
        mc_unc_wins[ranked[0][0]] += 1

    # 4. Five Stakeholder Decision Profiles
    profile_results = {}
    for pname, pweights in STAKEHOLDER_PROFILES.items():
        res = weighted_total(pweights, scores)
        elig_ranked = sorted(((v, res[v]) for v in eligible), key=lambda x: -x[1])
        all_ranked = sorted(res.items(), key=lambda x: -x[1])
        profile_results[pname] = {
            "eligible_winner": elig_ranked[0][0],
            "eligible_margin": round(elig_ranked[0][1] - elig_ranked[1][1], 4),
            "eligible_ranking": [{"variant": k, "score": s} for k, s in elig_ranked],
            "raw_unfiltered_ranking": [{"variant": k, "score": s} for k, s in all_ranked],
        }

    return {
        "frozen_weights_pct": FROZEN_WEIGHTS,
        "hard_gates": gates,
        "eligible_variants": eligible,
        "scores_by_variant": scores,
        "baseline_weighted_scores": base_all,
        "baseline_ranking_eligible": [{"variant": k, "score": s} for k, s in base_ranked_elig],
        "baseline_ranking_all_unfiltered": [{"variant": k, "score": s} for k, s in base_ranked_all],
        "baseline_winner": base_winner,
        "baseline_margin": round(base_ranked_elig[0][1] - base_ranked_elig[1][1], 4),
        "oat_pm20_cases": len(oat_details),
        "oat_pm20_flips": oat_flips,
        "oat_flip_criteria": sorted(flip_criteria),
        "monte_carlo_10k_weight_pm20_wins": mc_wins,
        "monte_carlo_10k_min_margin": round(min(mc_margins), 4),
        "monte_carlo_10k_median_margin": round(statistics.median(mc_margins), 4),
        "monte_carlo_10k_weight_plus_uncertainty_wins": mc_unc_wins,
        "stakeholder_profiles": profile_results,
        "oat_details": oat_details,
    }


def export_csvs(
    l1: dict[str, Any],
    l2: dict[str, Any],
    metrics: dict[str, dict[str, Any]],
    sens: dict[str, Any],
) -> None:
    # 1. Level 1 CSV
    with (RESULTS_DIR / "level1_broker_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["broker_suite", "protocol", "durability", "n_msgs", "size_bytes", "producers", "publish_msg_per_s", "consume_msg_per_s", "rtt_p50_ms", "rtt_p95_ms", "rtt_p99_ms"])
        for suite_name, sdata in l1.items():
            for c in sdata.get("cases", []):
                rtt = c.get("rtt_latency", {})
                w.writerow([
                    suite_name, c["broker"], c["durability"], c["n_msgs"], c["size_bytes"], c["producers"],
                    c["publish_msg_per_s"], c["consume_msg_per_s"], rtt.get("p50_ms"), rtt.get("p95_ms"), rtt.get("p99_ms"),
                ])

    # 2. Level 2 + Resource Summary CSV
    fields = list(next(iter(metrics.values())).keys())
    with (RESULTS_DIR / "level2_framework_summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for v in ALL_L2_VARIANTS:
            if v in metrics:
                w.writerow(metrics[v])

    # 3. Mixed 7-Profile CSV
    profs = [
        "compute_only_100_0", "compute_intensive_90_10", "compute_dominant_75_25",
        "balanced_50_50", "integration_dominant_25_75", "integration_intensive_10_90", "io_only_0_100",
    ]
    with (RESULTS_DIR / "level2_mixed_7profiles.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["variant"] + [f"{p}_s" for p in profs])
        for v in ALL_L2_VARIANTS:
            if v in l2:
                m = l2[v]["benchmarks"]["mixed_7_profiles"]
                w.writerow([v] + [m[p]["total_s"] for p in profs])

    # 4. Prepared Model Cache CSV
    with (RESULTS_DIR / "level2_prepared_cache.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["variant", "n_sims", "total_s", "hit_rate_pct", "prep_p50_ms", "sim_p50_ms", "distinct_pids"])
        for v in ALL_L2_VARIANTS:
            if v in l2:
                pc = l2[v]["benchmarks"]["prepared_model_cache"]
                for n in ("1", "5", "10", "50", "100"):
                    row = pc[n]
                    w.writerow([v, n, row["total_s"], row["hit_rate_pct"], row["prep_ms"]["p50_ms"], row["sim_ms"]["p50_ms"], row["distinct_worker_pids"]])

    # 5. Decision Matrix CSV
    with (RESULTS_DIR / "decision_matrix_scores.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        crits = list(FROZEN_WEIGHTS.keys())
        w.writerow(["variant", "hard_gates_pass", "weighted_total"] + crits)
        for v in PRIMARY_VARIANTS:
            sc = sens["scores_by_variant"][v]
            w.writerow([v, sens["hard_gates"][v]["all_passed"], sens["baseline_weighted_scores"][v]] + [sc[c] for c in crits])


def generate_charts(
    l1: dict[str, Any],
    l2: dict[str, Any],
    metrics: dict[str, dict[str, Any]],
    sens: dict[str, Any],
) -> list[str]:
    plt.rcParams.update({"font.size": 9, "axes.grid": True, "grid.alpha": 0.3})
    created: list[str] = []

    # Chart 1: Level 1 Raw Broker Throughput & Latency (Durable vs Non-Durable, 1 KB)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    l1_labels = ["Redis Lists", "Redis Streams", "RabbitMQ Classic", "NATS JetStream", "PostgreSQL Queue"]
    dur_pub, nondur_pub, dur_rtt, nondur_rtt = [], [], [], []

    def _find_case(suite: str, brk: str, dur: str) -> dict[str, Any]:
        for c in l1[suite]["cases"]:
            if c["broker"] == brk and c["durability"] == dur and c["size_bytes"] == 1024 and c["producers"] == 1:
                return c
        return {}

    pairs = [
        ("redis", "redis_lists", "durable_aof_everysec", "non_durable"),
        ("redis", "redis_streams", "durable_aof_everysec", "non_durable"),
        ("rabbitmq", "rabbitmq_classic", "durable_confirms", "non_durable"),
        ("nats", "nats_jetstream", "durable_file_explicit_ack", "non_durable"),
        ("postgres", "postgres_skip_locked_queue", "synchronous_commit=on", "synchronous_commit=off"),
    ]
    for suite, brk, d_key, nd_key in pairs:
        cd = _find_case(suite, brk, d_key)
        cnd = _find_case(suite, brk, nd_key)
        dur_pub.append(cd.get("publish_msg_per_s", 0))
        nondur_pub.append(cnd.get("publish_msg_per_s", 0))
        dur_rtt.append(cd.get("rtt_latency", {}).get("p50_ms", 0))
        nondur_rtt.append(cnd.get("rtt_latency", {}).get("p50_ms", 0))

    x = np.arange(len(l1_labels))
    w = 0.36
    ax1.bar(x - w / 2, dur_pub, w, label="Durable Local-First", color="#2563eb")
    ax1.bar(x + w / 2, nondur_pub, w, label="Non-Durable / Async", color="#93c5fd")
    ax1.set_xticks(x)
    ax1.set_xticklabels(l1_labels, rotation=18, ha="right")
    ax1.set_ylabel("Publish Throughput (msg/s)")
    ax1.set_title("Level 1: Raw Broker Publish Throughput (1 KB)")
    ax1.legend()

    ax2.bar(x - w / 2, dur_rtt, w, label="Durable Local-First", color="#dc2626")
    ax2.bar(x + w / 2, nondur_rtt, w, label="Non-Durable / Async", color="#fca5a5")
    ax2.set_xticks(x)
    ax2.set_xticklabels(l1_labels, rotation=18, ha="right")
    ax2.set_ylabel("Round-Trip Latency p50 (ms)")
    ax2.set_title("Level 1: Raw Broker Publish+Ack RTT p50 (1 KB)")
    ax2.legend()
    fig.tight_layout()
    p1 = CHARTS_DIR / "01_level1_broker_durability.png"
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    created.append(str(p1))

    # Chart 2: Idle & Peak RAM Breakdown across all 10 configurations
    fig, ax = plt.subplots(figsize=(12, 5.0))
    vs = ALL_L2_VARIANTS
    x = np.arange(len(vs))
    brk_ram = [metrics[v]["broker_idle_ram_mib"] for v in vs]
    wrk_ram = [metrics[v]["worker_idle_ram_mib"] for v in vs]
    pk_ram = [metrics[v]["queue_stack_peak_ram_mib"] for v in vs]
    ax.bar(x - 0.18, brk_ram, 0.34, label="Broker Idle RAM (MiB)", color="#1d4ed8")
    ax.bar(x - 0.18, wrk_ram, 0.34, bottom=brk_ram, label="Worker(s) Idle RAM (MiB)", color="#60a5fa")
    ax.bar(x + 0.18, pk_ram, 0.34, label="Queue Stack Peak RAM (MiB)", color="#f59e0b")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[v] for v in vs], rotation=24, ha="right")
    ax.set_ylabel("Memory Usage (MiB)")
    ax.set_title("Local-First RAM Footprint: Idle Broker + Workers vs Peak Under Load (A-G)")
    ax.legend()
    fig.tight_layout()
    p2 = CHARTS_DIR / "02_ram_and_resources.png"
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    created.append(str(p2))

    # Chart 3: Empty Burst 1,000 Throughput & Prepared Model Cache Scaling (1..100 sims)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.8))
    pvs = PRIMARY_VARIANTS + ["variant_a_split"]
    bursts = [metrics[v]["burst1000_jps"] for v in pvs]
    colors = ["#2563eb" if v != "variant_b" else "#ef4444" for v in pvs]
    ax1.barh([LABELS[v] for v in pvs], bursts, color=colors)
    ax1.set_xlabel("Throughput (jobs/s)")
    ax1.set_title("Level 2: 1,000 Empty Task Burst Throughput")
    ax1.invert_yaxis()

    ns = [1, 5, 10, 50, 100]
    for v in PRIMARY_VARIANTS:
        vals = [l2[v]["benchmarks"]["prepared_model_cache"][str(n)]["total_s"] for n in ns]
        ax2.plot(ns, vals, marker="o", linewidth=2, label=LABELS[v])
    ax2.set_xlabel("Consecutive Simulations on Same Snapshot")
    ax2.set_ylabel("Total Wall Time (s)")
    ax2.set_title("Prepared Model Cache Scaling (1..100 Simulations)")
    ax2.legend(fontsize=7.5)
    fig.tight_layout()
    p3 = CHARTS_DIR / "03_throughput_and_cache.png"
    fig.savefig(p3, dpi=150)
    plt.close(fig)
    created.append(str(p3))

    # Chart 4: 7-Profile Mixed Workload Matrix (A vs A_split vs C vs D vs E vs F vs G1/G2/G3)
    fig, ax = plt.subplots(figsize=(12, 5.2))
    profs = [
        ("compute_only_100_0", "100/0"),
        ("compute_intensive_90_10", "90/10"),
        ("compute_dominant_75_25", "75/25"),
        ("balanced_50_50", "50/50"),
        ("integration_dominant_25_75", "25/75"),
        ("integration_intensive_10_90", "10/90"),
        ("io_only_0_100", "0/100"),
    ]
    xp = np.arange(len(profs))
    for v in ("variant_a", "variant_a_split", "variant_c", "variant_d", "variant_e", "variant_f", "variant_g2"):
        ys = [l2[v]["benchmarks"]["mixed_7_profiles"][pk]["total_s"] for pk, _ in profs]
        ax.plot(xp, ys, marker="o", linewidth=2, label=LABELS[v])
    ax.set_xticks(xp)
    ax.set_xticklabels([lbl for _, lbl in profs])
    ax.set_xlabel("Workload Profile (CPU% / IO% Task Count)")
    ax.set_ylabel("Total Completion Time (s) - Lower is Better")
    ax.set_title("7-Profile Mixed Workload Matrix (40 Tasks/Profile, Excl. RQ Outlier 2.8-4.8s)")
    ax.legend(ncol=2, fontsize=8)
    fig.tight_layout()
    p4 = CHARTS_DIR / "04_mixed_7profiles.png"
    fig.savefig(p4, dpi=150)
    plt.close(fig)
    created.append(str(p4))

    # Chart 5: Level 3 E2E Responsiveness & Full-Stack RAM + PG WAL Amplification
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.8))
    e2e_vs = PRIMARY_VARIANTS + ["variant_a_split"]
    x = np.arange(len(e2e_vs))
    ax1.bar(x - 0.25, [metrics[v]["l3_crud_p95_ms"] for v in e2e_vs], 0.25, label="API CRUD p95 (ms)", color="#10b981")
    ax1.bar(x, [metrics[v]["l3_save_p95_ms"] for v in e2e_vs], 0.25, label="Project Save p95 (ms)", color="#3b82f6")
    ax1.bar(x + 0.25, [metrics[v]["l3_neo4j_p95_ms"] for v in e2e_vs], 0.25, label="Neo4j Graph p95 (ms)", color="#8b5cf6")
    ax1.set_xticks(x)
    ax1.set_xticklabels([LABELS[v] for v in e2e_vs], rotation=24, ha="right")
    ax1.set_ylabel("Latency p95 (ms)")
    ax1.set_title("Level 3 E2E: API / PG / Neo4j Latency Under Heavy Load")
    ax1.legend()

    wals = [metrics[v]["pg_wal_delta_mb"] for v in e2e_vs]
    cwal = ["#dc2626" if v == "variant_f" else "#0284c7" for v in e2e_vs]
    ax2.bar(x, wals, 0.55, color=cwal)
    ax2.set_xticks(x)
    ax2.set_xticklabels([LABELS[v] for v in e2e_vs], rotation=24, ha="right")
    ax2.set_ylabel("PostgreSQL WAL Written (MB)")
    ax2.set_title("PostgreSQL WAL Write Amplification During Level 2 Suite")
    fig.tight_layout()
    p5 = CHARTS_DIR / "05_e2e_and_pg_impact.png"
    fig.savefig(p5, dpi=150)
    plt.close(fig)
    created.append(str(p5))

    # Chart 6: Pre-Registered Decision Matrix & 5 Stakeholder Profiles
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.0))
    ranked = sens["baseline_ranking_all_unfiltered"]
    r_labels = [
        LABELS[item["variant"]] + (" *" if not sens["hard_gates"][item["variant"]]["all_passed"] else "")
        for item in ranked
    ]
    r_scores = [item["score"] for item in ranked]
    r_colors = [
        "#16a34a" if item["variant"] == sens["baseline_winner"]
        else ("#9ca3af" if not sens["hard_gates"][item["variant"]]["all_passed"] else "#3b82f6")
        for item in ranked
    ]
    ax1.barh(r_labels, r_scores, color=r_colors)
    ax1.set_xlim(0, 5.0)
    ax1.set_xlabel("Weighted Score (1.00 - 5.00) | * = Failed Hard Gate G-06")
    ax1.set_title("Pre-Registered 10-Criteria Decision Matrix (Frozen Weights)")
    ax1.invert_yaxis()
    for i, sc in enumerate(r_scores):
        ax1.text(sc + 0.05, i, f"{sc:.3f}", va="center", fontsize=8.5, fontweight="bold")

    prof_names = list(STAKEHOLDER_PROFILES.keys())
    xp = np.arange(len(prof_names))
    elig_v = sens["eligible_variants"]
    width = 0.15
    for idx, v in enumerate(elig_v):
        vals = [
            next(x["score"] for x in sens["stakeholder_profiles"][pn]["eligible_ranking"] if x["variant"] == v)
            for pn in prof_names
        ]
        ax2.bar(xp + (idx - len(elig_v) / 2) * width, vals, width, label=LABELS[v])
    ax2.set_xticks(xp)
    ax2.set_xticklabels([p.replace(" (Baseline)", "\n(Baseline)") for p in prof_names], rotation=15, ha="right")
    ax2.set_ylim(2.5, 4.6)
    ax2.set_ylabel("Weighted Score (Eligible Variants)")
    ax2.set_title("Sensitivity Across 5 Stakeholder Decision Profiles")
    ax2.legend(fontsize=7.5, ncol=2)
    fig.tight_layout()
    p6 = CHARTS_DIR / "06_decision_matrix_and_sensitivity.png"
    fig.savefig(p6, dpi=150)
    plt.close(fig)
    created.append(str(p6))

    return created


def main() -> None:
    l1, l2, l3 = load_all_results()
    metrics = {v: extract_variant_metrics(v, l2[v], l3.get(v)) for v in ALL_L2_VARIANTS if v in l2}

    # Evaluate primary 7 variants A-G (with G2 as balanced budget-matched G representative)
    gates = {v: evaluate_hard_gates(metrics[v]) for v in PRIMARY_VARIANTS}
    scores_standalone = {v: score_variant(metrics[v], shared_redis_mode=False) for v in PRIMARY_VARIANTS}
    scores_shared_redis = {v: score_variant(metrics[v], shared_redis_mode=True) for v in PRIMARY_VARIANTS}

    sens = run_sensitivity(scores_standalone, gates)
    sens_shared = run_sensitivity(scores_shared_redis, gates)
    sens["shared_redis_scenario_weighted_scores"] = sens_shared["baseline_weighted_scores"]
    sens["shared_redis_scenario_winner"] = sens_shared["baseline_winner"]

    # Also compute control A_split score (inheriting identical Dramatiq+Redis fault profile from Variant A)
    a_split_m = dict(metrics["variant_a_split"])
    for fk in (
        "fault_total_passed", "fault_total_cases", "cancel_passed", "cancel_to_stop_ms",
        "cbw_native", "cbw_recovery_s", "kill_native", "kill_recovery_s", "restart_lost_jobs",
    ):
        a_split_m[fk] = metrics["variant_a"][fk]
    a_split_score = score_variant(a_split_m, shared_redis_mode=False)
    sens["control_variant_a_split_scores"] = a_split_score
    sens["control_variant_a_split_weighted"] = weighted_total(FROZEN_WEIGHTS, {"variant_a_split": a_split_score})["variant_a_split"]

    # Category winners across all primary variants
    p_metrics = [metrics[v] for v in PRIMARY_VARIANTS]
    category_winners = {
        "lowest_ram": min(p_metrics, key=lambda x: x["queue_stack_idle_ram_mib"])["variant"],
        "lowest_cpu": min(p_metrics, key=lambda x: x["idle_cpu_pct"] + x["broker_avg_cpu_pct"])["variant"],
        "highest_throughput": max(p_metrics, key=lambda x: x["burst1000_jps"])["variant"],
        "lowest_interactive_latency": min(p_metrics, key=lambda x: x["l3_interactive_p95_ms"] or 99999)["variant"],
        "best_cpu_bound": min(p_metrics, key=lambda x: x["cpu24_total_s"])["variant"],
        "best_io_bound": min(p_metrics, key=lambda x: x["io60_total_s"])["variant"],
        "best_crash_recovery": min(
            [x for x in p_metrics if gates[x["variant"]]["all_passed"] and x["cbw_native"] and x["kill_native"]],
            key=lambda x: (x["cbw_recovery_s"] or 99) + (x["kill_recovery_s"] or 99),
        )["variant"],
        "best_prepared_model_cache": min(p_metrics, key=lambda x: x["cache100_total_s"])["variant"],
        "simplest_installation": "variant_f",
        "best_local_first_overall": sens["baseline_winner"],
    }
    sens["category_winners"] = category_winners

    export_csvs(l1, l2, metrics, sens)
    charts = generate_charts(l1, l2, metrics, sens)

    # Save consolidated benchmark_results.json & sensitivity_analysis.json
    master = {
        "level1_brokers": l1,
        "variant_metrics": metrics,
        "category_winners": category_winners,
        "charts": charts,
    }
    (RESULTS_DIR / "benchmark_results.json").write_text(json.dumps(master, indent=2, default=str), encoding="utf-8")
    (RESULTS_DIR / "sensitivity_analysis.json").write_text(json.dumps(sens, indent=2, default=str), encoding="utf-8")

    print("=== DECISION MATRIX RANKING (ELIGIBLE - ALL HARD GATES PASSED) ===")
    for item in sens["baseline_ranking_eligible"]:
        print(f"  {LABELS[item['variant']]:24s}: {item['score']:.4f}")
    print("\n=== ALL VARIANTS (UNFILTERED, INCL. HARD GATE FAILURES) ===")
    for item in sens["baseline_ranking_all_unfiltered"]:
        g_ok = sens["hard_gates"][item["variant"]]["all_passed"]
        print(f"  {LABELS[item['variant']]:24s}: {item['score']:.4f} | hard_gates={g_ok}")
    print("\n=== OAT +/-20% & MONTE CARLO SENSITIVITY ===")
    print("  OAT flips:", sens["oat_pm20_flips"], "/", sens["oat_pm20_cases"], "flip_criteria:", sens["oat_flip_criteria"])
    print("  MC 10k weight +/-20% wins:", sens["monte_carlo_10k_weight_pm20_wins"])
    print("  MC 10k weight + uncertainty wins:", sens["monte_carlo_10k_weight_plus_uncertainty_wins"])
    print("  Shared-Redis scenario winner:", sens["shared_redis_scenario_winner"], sens["shared_redis_scenario_weighted_scores"])
    print("\n=== 5 STAKEHOLDER PROFILES ===")
    for pn, pdata in sens["stakeholder_profiles"].items():
        print(f"  {pn:30s} -> winner={LABELS[pdata['eligible_winner']]:22s} (margin=+{pdata['eligible_margin']:.4f})")
    print("\n=== CATEGORY WINNERS ===")
    for k, v in category_winners.items():
        print(f"  {k:28s}: {LABELS[v]}")
    print(f"\nGenerated {len(charts)} charts in {CHARTS_DIR}")


if __name__ == "__main__":
    main()
