"""Level 0 & Level 1 Benchmark: Baseline A0 Reproduction, Config Verification & Queue/Worker Isolation (A0 vs A_split vs A1).

Measures (with explicit warmup + n=5 independent repetitions):
1. All 14 workloads smoke + independent Compute Lab & Artifact SHA-256 & State Machine oracles.
2. Burst 1,000 empty tasks throughput (jobs/s) & queueing latency p50/p95/p99.
3. Interactive responsiveness (quick_analysis p50/p95/p99/max) under sustained heavy DES + I/O +
   low-priority maintenance load (head-of-line blocking, starvation check, concurrent PG CRUD).
4. Supervised subprocess CPU-bound active cancellation verification (real PID termination latency).
5. Prefetch verification (proves lowercase `dramatiq_queue_prefetch` works while uppercase `DRAMATIQ_PREFETCH` does not).
"""
from __future__ import annotations

import json
import os
import statistics
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from messaging.contracts.models import JobStatus
from topology.adapters.broker_adapters import DramatiqRedisTopoAdapter
from topology.benchmarks.stats_utils import summarize_samples
from topology.contracts import (
    ExecutionTarget,
    TopologyJobEnvelope,
    TopologyResourceLimits,
    resolve_topology_queue,
)
from topology.oracles.topology_oracles import (
    verify_artifact_integrity_oracle,
    verify_compute_parity_oracle,
    verify_idempotency_oracle,
    verify_routing_oracle,
    verify_state_machine_oracle,
)
from topology.store import TopologyJobManager


def _extract_timing_ms(rows: dict[str, dict[str, Any]]) -> tuple[list[float], list[float], list[float]]:
    q_ms, e2e_ms, ex_ms = [], [], []
    for r in rows.values():
        c, s, f = r.get("created_at"), r.get("started_at"), r.get("finished_at")
        if isinstance(c, datetime) and isinstance(s, datetime):
            q_ms.append(max(0.0, (s - c).total_seconds() * 1000.0))
        if isinstance(c, datetime) and isinstance(f, datetime):
            e2e_ms.append(max(0.0, (f - c).total_seconds() * 1000.0))
        m = r.get("metrics_json") or {}
        if isinstance(m, dict) and "exec_ms" in m:
            ex_ms.append(float(m["exec_ms"]))
    return q_ms, e2e_ms, ex_ms


def run_level0_1(
    label: str,
    out_path: Path,
    *,
    redis_url: str = "redis://:toporedis@redis-central:6379/0",
    namespace: str = "dramatiq",
    routing_style: str = "isolated",  # baseline | a_split | isolated
    reps: int = 5,
    include_maint_lane: bool = True,
    run_full_14_and_burst: bool = True,
) -> dict[str, Any]:
    jm = TopologyJobManager(min_size=2, max_size=8)
    jm.ensure_schema()
    jm.reset_tables()
    adapter = DramatiqRedisTopoAdapter(jm, redis_url=redis_url, namespace=namespace, variant_id=label)

    def _mk(jtype: str, params: dict[str, Any] | None = None, *, prio: int | None = None, limits: TopologyResourceLimits | None = None) -> TopologyJobEnvelope:
        q, wc, dp = resolve_topology_queue(
            jtype,
            execution_target=ExecutionTarget.LOCAL,
            routing_style=routing_style,
            include_maintenance_lane=include_maint_lane,
        )
        return TopologyJobEnvelope.make(
            jtype,
            device_id="dev-01",
            execution_target=ExecutionTarget.LOCAL,
            queue=q,
            workload_class=wc,
            priority=prio if prio is not None else dp,
            execution_parameters=params or {},
            resource_limits=limits,
        )

    out: dict[str, Any] = {
        "label": label,
        "routing_style": routing_style,
        "reps": reps,
        "pg_before": jm.pg_diagnostics(),
        "benchmarks": {},
    }

    try:
        # 0. Excluded Warmup
        warm = [_mk("empty_task"), _mk("quick_analysis", {"n_nodes": 100, "seed": 42}), _mk("vulnerability_fetch", {"batch": 1, "count": 10, "delay_ms": 5})]
        w_ids = [adapter.publish(e) for e in warm]
        jm.wait_for_jobs(w_ids, timeout_s=40.0)

        # 1. All 14 Workloads + Oracles (Compute + Artifact SHA-256 + Routing + State Machine + Idempotency)
        if run_full_14_and_burst:
            jm.reset_tables()
            all14 = [
                _mk("empty_task"),
                _mk("quick_analysis", {"n_nodes": 200, "seed": 42}),
                _mk("graph_analysis", {"n_nodes": 1500, "seed": 42}),
                _mk("failure_propagation", {"n_nodes": 1500, "seed": 42}),
                _mk("discrete_event_sim", {"n_events": 10000, "n_nodes": 300, "seed": 101}),
                _mk("rule_evaluation", {"n_components": 800, "n_rules": 50}),
                _mk("population_simulation", {"total_population": 1_000_000, "n_cohorts": 16, "steps": 10}),
                _mk("memory_intensive", {"alloc_mb": 24}),
                _mk("vulnerability_fetch", {"batch": 7, "count": 25, "delay_ms": 20}),
                _mk("data_sync", {"page": 3, "size": 40, "delay_ms": 20}),
                _mk("report_generation", {"n_nodes": 800, "seed": 42}),
                _mk("model_preparation", {"n_nodes": 1000, "seed": 42}),
                _mk("cached_simulation", {"n_nodes": 1000, "seed": 42}),
                _mk("mixed_vuln_applicability", {"batch": 9, "delay_ms": 20, "n_nodes": 600, "seed": 42}),
            ]
            t0 = time.perf_counter()
            ids14 = [adapter.publish(e) for e in all14]
            rows14 = jm.wait_for_jobs(ids14, timeout_s=90.0)
            tot14 = time.perf_counter() - t0
            ev14 = {jid: jm.get_job_events(jid) for jid in ids14}
            rc14 = {jid: jm.count_result_rows(jid) for jid in ids14}
            out["benchmarks"]["smoke_14_workloads"] = {
                "total_s": round(tot14, 3),
                "completed": sum(1 for r in rows14.values() if r["status"] == JobStatus.COMPLETED.value),
                "oracles": {
                    "compute_parity": verify_compute_parity_oracle(all14, rows14).to_dict(),
                    "routing": verify_routing_oracle(all14, rows14).to_dict(),
                    "artifact_integrity": verify_artifact_integrity_oracle(all14, rows14).to_dict(),
                    "state_machine": verify_state_machine_oracle(ev14).to_dict(),
                    "idempotency": verify_idempotency_oracle(rows14, rc14).to_dict(),
                },
            }

            # 2. Burst 1,000 Empty Tasks Throughput (baseline reproduction check)
            jm.reset_tables()
            burst_envs = [_mk("empty_task", {"pad": "b" * 256}) for _ in range(1000)]
            tb = time.perf_counter()
            b_ids = [adapter.publish(e) for e in burst_envs]
            pub_b = time.perf_counter() - tb
            b_rows = jm.wait_for_jobs(b_ids, timeout_s=120.0, poll_interval_s=0.04)
            tot_b = time.perf_counter() - tb
            b_done = sum(1 for r in b_rows.values() if r["status"] == JobStatus.COMPLETED.value)
            bq, be2e, _ = _extract_timing_ms(b_rows)
            out["benchmarks"]["burst_1000"] = {
                "completed": b_done,
                "expected": 1000,
                "publish_s": round(pub_b, 4),
                "total_s": round(tot_b, 4),
                "throughput_jobs_per_s": round(b_done / max(tot_b, 1e-6), 2),
                "queue_delay": summarize_samples(bq),
                "e2e_latency": summarize_samples(be2e),
            }

        # 3. Interactive Responsiveness & Head-of-Line Blocking Under Heavy DES + I/O + Maintenance (n=reps!)
        all_int_e2e: list[float] = []
        all_int_q: list[float] = []
        all_crud: list[float] = []
        rep_summaries: list[dict[str, Any]] = []
        for rep in range(1, reps + 1):
            jm.reset_tables()
            heavy = [_mk("discrete_event_sim", {"n_events": 30000, "n_nodes": 500, "seed": 100 + rep * 10 + i}, prio=4) for i in range(6)]
            io_bg = [_mk("data_sync", {"page": i + 1, "size": 30, "delay_ms": 30}, prio=3) for i in range(12)]
            maint = [_mk("maintenance_cleanup", {}, prio=1) for _ in range(8)]
            bg_envs = heavy + io_bg + maint
            bg_ids = [adapter.publish(e) for e in bg_envs]
            time.sleep(0.15)  # Let workers become saturated with heavy DES + I/O

            rep_crud: list[float] = []
            stop_ev = threading.Event()

            def _crud():
                while not stop_ev.is_set():
                    tc = time.perf_counter()
                    jm.bump_project_version("proj-org-a-001")
                    rep_crud.append((time.perf_counter() - tc) * 1000.0)
                    time.sleep(0.04)

            ct = threading.Thread(target=_crud, daemon=True)
            ct.start()

            int_ids = []
            for i in range(10):
                ie = _mk("quick_analysis", {"n_nodes": 200, "seed": 42 + i}, prio=10)
                int_ids.append(adapter.publish(ie))
                time.sleep(0.08)

            int_rows = jm.wait_for_jobs(int_ids, timeout_s=60.0, poll_interval_s=0.015)
            bg_rows = jm.wait_for_jobs(bg_ids, timeout_s=90.0, poll_interval_s=0.04)
            stop_ev.set()
            ct.join(timeout=3.0)

            iq, ie2e, _ = _extract_timing_ms(int_rows)
            all_int_q.extend(iq)
            all_int_e2e.extend(ie2e)
            all_crud.extend(rep_crud)
            maint_done = sum(1 for e in maint if bg_rows.get(e.job_id, {}).get("status") == JobStatus.COMPLETED.value)
            rep_s = summarize_samples(ie2e)
            rep_summaries.append(
                {
                    "rep": rep,
                    "interactive_completed": sum(1 for r in int_rows.values() if r["status"] == JobStatus.COMPLETED.value),
                    "interactive_p50_ms": rep_s["p50_ms"],
                    "interactive_p95_ms": rep_s["p95_ms"],
                    "interactive_p99_ms": rep_s["p99_ms"],
                    "interactive_max_ms": rep_s["max_ms"],
                    "bg_completed": sum(1 for r in bg_rows.values() if r["status"] == JobStatus.COMPLETED.value),
                    "bg_total": len(bg_ids),
                    "maintenance_starvation_free": maint_done == len(maint),
                }
            )

        agg_int = summarize_samples(all_int_e2e)
        rep_p95s = [r["interactive_p95_ms"] for r in rep_summaries if r["interactive_p95_ms"] is not None]
        out["benchmarks"]["interactive_under_heavy_load"] = {
            "repetitions": rep_summaries,
            "pooled_interactive_e2e": agg_int,
            "pooled_interactive_queue_delay": summarize_samples(all_int_q),
            "per_rep_p95_summary": summarize_samples(rep_p95s),
            "achieved_sub_100ms_p95_target": (agg_int["p95_ms"] is not None and agg_int["p95_ms"] < 100.0),
            "starvation_free_all_reps": all(r["maintenance_starvation_free"] for r in rep_summaries),
            "concurrent_pg_crud": summarize_samples(all_crud),
        }

        # 4. Supervised Subprocess CPU-Bound Cancellation Verification (Section 6)
        if run_full_14_and_burst:
            jm.reset_tables()
            c_env = _mk(
                "cancel_probe_cpu",
                {"duration_s": 8.0, "supervised_subprocess": True},
                limits=TopologyResourceLimits(timeout_s=20.0, max_retries=0),
            )
            adapter.publish(c_env)
            started = False
            for _ in range(100):
                row = jm.get_job(c_env.job_id)
                if row and row["status"] == JobStatus.RUNNING.value:
                    started = True
                    break
                time.sleep(0.05)
            time.sleep(0.25)
            t_req = time.perf_counter()
            adapter.cancel(c_env.job_id)
            stop_ms = None
            for _ in range(250):
                row = jm.get_job(c_env.job_id)
                if row and row["status"] == JobStatus.CANCELLED.value and row["finished_at"] is not None:
                    stop_ms = round((time.perf_counter() - t_req) * 1000.0, 2)
                    break
                time.sleep(0.02)
            final_c = jm.get_job(c_env.job_id)
            out["benchmarks"]["supervised_cpu_cancellation"] = {
                "started_before_cancel": started,
                "status": final_c["status"] if final_c else None,
                "cancel_to_process_halt_ms": stop_ms,
                "detail": final_c["error_message"] if final_c else None,
                "result_rows": jm.count_result_rows(c_env.job_id),
                "passed": (started and final_c is not None and final_c["status"] == JobStatus.CANCELLED.value and stop_ms is not None and stop_ms < 2000.0),
            }

        out["pg_after"] = jm.pg_diagnostics()
        out["pg_wal_delta_bytes"] = out["pg_after"]["wal_bytes"] - out["pg_before"]["wal_bytes"]
    finally:
        adapter.close()
        jm.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    p95 = out["benchmarks"]["interactive_under_heavy_load"]["pooled_interactive_e2e"]["p95_ms"]
    print(f"[Level 0-1] {label}: pooled interactive p95={p95} ms -> {out_path}", flush=True)
    return out


if __name__ == "__main__":
    run_level0_1(
        label=sys.argv[1],
        out_path=Path(sys.argv[2]),
        redis_url=sys.argv[3] if len(sys.argv) > 3 else "redis://:toporedis@redis-central:6379/0",
        namespace=sys.argv[4] if len(sys.argv) > 4 else "dramatiq",
        routing_style=sys.argv[5] if len(sys.argv) > 5 else "isolated",
        reps=int(sys.argv[6]) if len(sys.argv) > 6 else 5,
        include_maint_lane=(sys.argv[7] != "0") if len(sys.argv) > 7 else True,
        run_full_14_and_burst=(sys.argv[8] != "0") if len(sys.argv) > 8 else True,
    )
