"""Level 2 - Comprehensive Task Framework Benchmark Suite for Variants A-G + A_split.

Executes identically across every variant inside the isolated Docker network:
1. Smoke + Independent Oracle Verification across all 14 representative workloads
2. Empty Task throughput, queueing latency & spread (3 repetitions + burst 1,000)
3. CPU-bound vs I/O-bound separate comparison
4. Prepared Model Cache scaling (1, 5, 10, 50, 100 simulations on shared snapshot_id)
5. 7-Profile Mixed Workload Matrix (100/0, 90/10, 75/25, 50/50, 25/75, 10/90, 0/100)
6. Multi-Stage Mixed Task Comparison (Monolithic vs Split Stage1->Stage2 handoff)
7. Priority Queue, Responsiveness & Backpressure under heavy simulation + backlog + CRUD
8. PostgreSQL overhead & WAL / connection delta diagnostics
"""
from __future__ import annotations

import json
import statistics
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from messaging.adapters.base import BrokerAdapter
from messaging.adapters.factory import create_adapter
from messaging.contracts.models import JobEnvelope, JobStatus, ResourceLimits
from messaging.job_manager.router import JobRouter
from messaging.job_manager.store import JobManager
from messaging.oracles.reference_oracles import verify_batch_oracle


def _pct_stats(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "iqr_ms": None, "mean_ms": None}
    s = sorted(vals)
    n = len(s)

    def _p(p: float) -> float:
        return round(s[min(n - 1, max(0, int(round((p / 100.0) * (n - 1)))))], 3)

    return {
        "n": n,
        "p50_ms": _p(50),
        "p95_ms": _p(95),
        "p99_ms": _p(99),
        "iqr_ms": round(_p(75) - _p(25), 3),
        "mean_ms": round(statistics.mean(s), 3),
    }


def _extract_latencies(rows: dict[str, dict[str, Any]]) -> dict[str, Any]:
    queue_ms: list[float] = []
    e2e_ms: list[float] = []
    exec_ms: list[float] = []
    for r in rows.values():
        c = r.get("created_at")
        s = r.get("started_at")
        f = r.get("finished_at")
        if isinstance(c, datetime) and isinstance(s, datetime):
            queue_ms.append(max(0.0, (s - c).total_seconds() * 1000.0))
        if isinstance(c, datetime) and isinstance(f, datetime):
            e2e_ms.append(max(0.0, (f - c).total_seconds() * 1000.0))
        m = r.get("metrics_json") or {}
        if isinstance(m, dict) and "exec_ms" in m:
            exec_ms.append(float(m["exec_ms"]))
    return {
        "queue_delay": _pct_stats(queue_ms),
        "e2e_latency": _pct_stats(e2e_ms),
        "exec_time": _pct_stats(exec_ms),
    }


def _dispatch_batch(
    adapter: BrokerAdapter,
    router: JobRouter,
    envelopes: list[JobEnvelope],
    jm: JobManager,
    *,
    timeout_s: float = 120.0,
) -> tuple[float, float, dict[str, dict[str, Any]]]:
    routed_envs = [router.apply(e)[0] for e in envelopes]
    t0 = time.perf_counter()
    ids = [adapter.publish(e) for e in routed_envs]
    pub_s = time.perf_counter() - t0
    rows = jm.wait_for_jobs(ids, timeout_s=timeout_s, poll_interval_s=0.03)
    total_s = time.perf_counter() - t0
    return pub_s, total_s, rows


def run_suite(variant: str, out_path: Path) -> dict[str, Any]:
    jm = JobManager(min_size=2, max_size=8)
    jm.ensure_schema()
    jm.reset_tables()

    router_mode = "variant_g" if variant.startswith("variant_g") else "basic"
    router = JobRouter(mode=router_mode)
    adapter = create_adapter(variant, jm)

    out: dict[str, Any] = {
        "variant": variant,
        "capabilities": adapter.capabilities().to_dict(),
        "healthcheck_initial": adapter.healthcheck(),
        "pg_before": jm.pg_diagnostics(),
        "benchmarks": {},
    }

    try:
        # 0. Warmup (excluded from measured stats)
        warm_envs = [
            JobEnvelope.make("empty_task", execution_parameters={"pad": "warm"}),
            JobEnvelope.make("empty_io_task", execution_parameters={"pad": "warm"}),
            JobEnvelope.make("quick_analysis", execution_parameters={"n_nodes": 100, "seed": 42}),
            JobEnvelope.make("vulnerability_fetch", execution_parameters={"batch": 1, "count": 10, "delay_ms": 5}),
        ]
        _, warm_s, _ = _dispatch_batch(adapter, router, warm_envs, jm, timeout_s=45.0)
        out["warmup_s"] = round(warm_s, 3)

        # 1. Smoke + 14 Representative Workloads + Independent Oracle Verification
        jm.reset_tables()
        all14 = [
            JobEnvelope.make("empty_task"),
            JobEnvelope.make("quick_analysis", execution_parameters={"n_nodes": 200, "seed": 42}),
            JobEnvelope.make("graph_analysis", execution_parameters={"n_nodes": 1500, "seed": 42}),
            JobEnvelope.make("failure_propagation", execution_parameters={"n_nodes": 1500, "seed": 42}),
            JobEnvelope.make("discrete_event_sim", execution_parameters={"n_events": 10000, "n_nodes": 300, "seed": 101}),
            JobEnvelope.make("rule_evaluation", execution_parameters={"n_components": 800, "n_rules": 50}),
            JobEnvelope.make("population_simulation", execution_parameters={"total_population": 1_000_000, "n_cohorts": 16, "steps": 10}),
            JobEnvelope.make("memory_intensive", execution_parameters={"alloc_mb": 24}),
            JobEnvelope.make("vulnerability_fetch", execution_parameters={"batch": 7, "count": 25, "delay_ms": 20}),
            JobEnvelope.make("data_sync", execution_parameters={"page": 3, "size": 40, "delay_ms": 20}),
            JobEnvelope.make("report_generation", execution_parameters={"n_nodes": 800, "seed": 42}),
            JobEnvelope.make("model_preparation", snapshot_id="snap-smoke-1", execution_parameters={"n_nodes": 1000, "seed": 42}),
            JobEnvelope.make("cached_simulation", snapshot_id="snap-smoke-1", execution_parameters={"n_nodes": 1000, "seed": 42}),
            JobEnvelope.make("mixed_vuln_applicability", execution_parameters={"batch": 9, "delay_ms": 20, "n_nodes": 600, "seed": 42}),
        ]
        pub14, tot14, rows14 = _dispatch_batch(adapter, router, all14, jm, timeout_s=90.0)
        sum14 = jm.get_jobs_summary([e.job_id for e in all14])
        exp_fw = (
            {"failure_propagation": "dramatiq", "vulnerability_fetch": "taskiq", "data_sync": "taskiq"}
            if variant.startswith("variant_g")
            else None
        )
        oracle14 = verify_batch_oracle(
            all14,
            rows14,
            result_row_count=sum14["result_rows"],
            check_digests=True,
            expected_framework_map=exp_fw,
        )
        per_workload = {}
        for e in all14:
            r = rows14.get(e.job_id, {})
            per_workload[e.job_type] = {
                "status": r.get("status"),
                "framework": r.get("execution_framework"),
                "queue": r.get("queue"),
                "exec_ms": (r.get("metrics_json") or {}).get("exec_ms"),
                "worker_total_ms": (r.get("metrics_json") or {}).get("worker_total_ms"),
                "digest": r.get("result_digest"),
            }
        out["benchmarks"]["smoke_14_workloads"] = {
            "publish_s": round(pub14, 4),
            "total_s": round(tot14, 4),
            "oracle": oracle14.to_dict(),
            "per_workload": per_workload,
        }

        # 2. Empty Task Throughput & Latency (3 repetitions x 100 + 1,000 burst)
        empty_reps = []
        for rep in range(3):
            jm.reset_tables()
            envs = [JobEnvelope.make("empty_task", execution_parameters={"pad": "a" * 200}) for _ in range(100)]
            pub_s, tot_s, rows = _dispatch_batch(adapter, router, envs, jm, timeout_s=60.0)
            done = sum(1 for r in rows.values() if r["status"] == JobStatus.COMPLETED.value)
            empty_reps.append(
                {
                    "rep": rep + 1,
                    "completed": done,
                    "publish_s": round(pub_s, 4),
                    "total_s": round(tot_s, 4),
                    "throughput_jobs_per_s": round(done / max(tot_s, 1e-6), 2),
                    **_extract_latencies(rows),
                }
            )
        # 1,000-task burst stress test
        jm.reset_tables()
        burst_envs = [JobEnvelope.make("empty_task", execution_parameters={"pad": "b" * 256}) for _ in range(1000)]
        b_pub, b_tot, b_rows = _dispatch_batch(adapter, router, burst_envs, jm, timeout_s=120.0)
        b_done = sum(1 for r in b_rows.values() if r["status"] == JobStatus.COMPLETED.value)
        b_sum = jm.get_jobs_summary([e.job_id for e in burst_envs])
        out["benchmarks"]["empty_task"] = {
            "repetitions_100": empty_reps,
            "median_100_throughput_jps": round(statistics.median(r["throughput_jobs_per_s"] for r in empty_reps), 2),
            "median_100_e2e_p50_ms": round(statistics.median(r["e2e_latency"]["p50_ms"] or 0 for r in empty_reps), 3),
            "median_100_e2e_p95_ms": round(statistics.median(r["e2e_latency"]["p95_ms"] or 0 for r in empty_reps), 3),
            "burst_1000": {
                "completed": b_done,
                "expected": 1000,
                "result_rows": b_sum["result_rows"],
                "publish_s": round(b_pub, 4),
                "total_s": round(b_tot, 4),
                "throughput_jobs_per_s": round(b_done / max(b_tot, 1e-6), 2),
                **_extract_latencies(b_rows),
            },
        }

        # 3. CPU-bound vs I/O-bound Separate Benchmarks
        jm.reset_tables()
        cpu_envs = [
            JobEnvelope.make("failure_propagation", execution_parameters={"n_nodes": 2000, "seed": 42 + i})
            for i in range(24)
        ]
        c_pub, c_tot, c_rows = _dispatch_batch(adapter, router, cpu_envs, jm, timeout_s=90.0)
        c_done = sum(1 for r in c_rows.values() if r["status"] == JobStatus.COMPLETED.value)

        jm.reset_tables()
        io_envs = [
            JobEnvelope.make("vulnerability_fetch", execution_parameters={"batch": i + 1, "count": 25, "delay_ms": 40})
            for i in range(60)
        ]
        i_pub, i_tot, i_rows = _dispatch_batch(adapter, router, io_envs, jm, timeout_s=90.0)
        i_done = sum(1 for r in i_rows.values() if r["status"] == JobStatus.COMPLETED.value)

        out["benchmarks"]["cpu_vs_io"] = {
            "cpu_bound_24x2k_graph": {
                "completed": c_done,
                "total_s": round(c_tot, 4),
                "throughput_jobs_per_s": round(c_done / max(c_tot, 1e-6), 2),
                **_extract_latencies(c_rows),
            },
            "io_bound_60x40ms_http": {
                "completed": i_done,
                "total_s": round(i_tot, 4),
                "throughput_jobs_per_s": round(i_done / max(i_tot, 1e-6), 2),
                **_extract_latencies(i_rows),
            },
        }

        # 4. Prepared Model Cache Benchmark (1, 5, 10, 50, 100 simulations on same snapshot_id)
        cache_results = {}
        snap_id = f"snap-cache-{variant}"
        for n_sims in (1, 5, 10, 50, 100):
            jm.reset_tables()
            envs = [
                JobEnvelope.make(
                    "cached_simulation",
                    snapshot_id=snap_id,
                    execution_parameters={"n_nodes": 2500, "seed": 77},
                )
                for _ in range(n_sims)
            ]
            pub_s, tot_s, rows = _dispatch_batch(adapter, router, envs, jm, timeout_s=120.0)
            hits = sum(1 for r in rows.values() if (r.get("metrics_json") or {}).get("cache_hit") is True)
            misses = sum(1 for r in rows.values() if (r.get("metrics_json") or {}).get("cache_hit") is False)
            prep_ms = [float((r.get("metrics_json") or {}).get("prep_ms", 0.0)) for r in rows.values()]
            sim_ms = [float((r.get("metrics_json") or {}).get("sim_ms", 0.0)) for r in rows.values()]
            pids = sorted({int((r.get("metrics_json") or {}).get("worker_pid", 0)) for r in rows.values()})
            cache_results[str(n_sims)] = {
                "completed": sum(1 for r in rows.values() if r["status"] == JobStatus.COMPLETED.value),
                "total_s": round(tot_s, 4),
                "cache_hits": hits,
                "cache_misses": misses,
                "hit_rate_pct": round(100.0 * hits / max(hits + misses, 1), 1),
                "distinct_worker_pids": len(pids),
                "prep_ms": _pct_stats(prep_ms),
                "sim_ms": _pct_stats(sim_ms),
                **_extract_latencies(rows),
            }
        out["benchmarks"]["prepared_model_cache"] = cache_results

        # 5. 7-Profile Mixed Workload Matrix (Variant G Section 11: 40 total tasks per profile)
        profiles = [
            ("compute_only_100_0", 40, 0),
            ("compute_intensive_90_10", 36, 4),
            ("compute_dominant_75_25", 30, 10),
            ("balanced_50_50", 20, 20),
            ("integration_dominant_25_75", 10, 30),
            ("integration_intensive_10_90", 4, 36),
            ("io_only_0_100", 0, 40),
        ]
        mixed_matrix = {}
        for pname, n_cpu, n_io in profiles:
            jm.reset_tables()
            envs: list[JobEnvelope] = []
            # Interleave CPU and I/O submissions realistically
            max_k = max(n_cpu, n_io)
            ci = ii = 0
            for _ in range(max_k):
                if ci < n_cpu:
                    envs.append(
                        JobEnvelope.make(
                            "failure_propagation",
                            execution_parameters={"n_nodes": 1500, "seed": 42 + ci},
                        )
                    )
                    ci += 1
                if ii < n_io:
                    envs.append(
                        JobEnvelope.make(
                            "vulnerability_fetch",
                            execution_parameters={"batch": ii + 1, "count": 25, "delay_ms": 40},
                        )
                    )
                    ii += 1
            pub_s, tot_s, rows = _dispatch_batch(adapter, router, envs, jm, timeout_s=120.0)
            cpu_rows = {k: v for k, v in rows.items() if v["job_type"] == "failure_propagation"}
            io_rows = {k: v for k, v in rows.items() if v["job_type"] == "vulnerability_fetch"}
            cpu_exec_sum = sum(float((v.get("metrics_json") or {}).get("exec_ms", 0.0)) for v in cpu_rows.values())
            io_exec_sum = sum(float((v.get("metrics_json") or {}).get("exec_ms", 0.0)) for v in io_rows.values())
            tot_exec = max(cpu_exec_sum + io_exec_sum, 1e-6)
            mixed_matrix[pname] = {
                "n_cpu": n_cpu,
                "n_io": n_io,
                "completed": sum(1 for r in rows.values() if r["status"] == JobStatus.COMPLETED.value),
                "total_s": round(tot_s, 4),
                "throughput_jobs_per_s": round(len(rows) / max(tot_s, 1e-6), 2),
                "cpu_exec_share_pct": round(100.0 * cpu_exec_sum / tot_exec, 1),
                "io_exec_share_pct": round(100.0 * io_exec_sum / tot_exec, 1),
                "cpu_metrics": _extract_latencies(cpu_rows),
                "io_metrics": _extract_latencies(io_rows),
            }
        out["benchmarks"]["mixed_7_profiles"] = mixed_matrix

        # 6. Multi-Stage Mixed Workflow Comparison (Variant G Section 7)
        jm.reset_tables()
        mono_envs = [
            JobEnvelope.make(
                "mixed_vuln_applicability",
                execution_parameters={"batch": i + 1, "delay_ms": 35, "n_nodes": 1200, "seed": 42 + i, "split_stage2": False},
            )
            for i in range(12)
        ]
        _, mono_s, mono_rows = _dispatch_batch(adapter, router, mono_envs, jm, timeout_s=90.0)
        mixed_stage_res: dict[str, Any] = {
            "monolithic_12_tasks": {
                "completed": sum(1 for r in mono_rows.values() if r["status"] == JobStatus.COMPLETED.value),
                "total_s": round(mono_s, 4),
                **_extract_latencies(mono_rows),
            }
        }
        if variant.startswith("variant_g"):
            jm.reset_tables()
            split_envs = [
                JobEnvelope.make(
                    "mixed_vuln_applicability",
                    job_id=f"mixsplit-{i:03d}",
                    execution_parameters={
                        "batch": i + 1,
                        "delay_ms": 35,
                        "n_nodes": 1200,
                        "seed": 42 + i,
                        "split_stage2": True,
                        "stage2_job_id": f"mixsplit-{i:03d}-s2",
                    },
                )
                for i in range(12)
            ]
            t0 = time.perf_counter()
            s1_ids = [adapter.publish(router.apply(e)[0]) for e in split_envs]
            s2_ids = [f"mixsplit-{i:03d}-s2" for i in range(12)]
            # Wait for both stage 1 and stage 2 jobs to complete
            jm.wait_for_jobs(s1_ids, timeout_s=90.0, poll_interval_s=0.03)
            s2_rows = jm.wait_for_jobs(s2_ids, timeout_s=90.0, poll_interval_s=0.03)
            split_s = time.perf_counter() - t0
            mixed_stage_res["split_taskiq_to_dramatiq_12_tasks"] = {
                "stage2_completed": sum(1 for r in s2_rows.values() if r["status"] == JobStatus.COMPLETED.value),
                "total_s": round(split_s, 4),
                "stage2_metrics": _extract_latencies(s2_rows),
            }
            # Also compare forcing monolithic onto Dramatiq vs Taskiq inside Variant G
            jm.reset_tables()
            mono_dr = [
                JobEnvelope.make(
                    "mixed_vuln_applicability",
                    execution_parameters={"batch": i + 1, "delay_ms": 35, "n_nodes": 1200, "seed": 42 + i, "split_stage2": False, "_force_framework": "dramatiq"},
                )
                for i in range(12)
            ]
            _, mdr_s, mdr_rows = _dispatch_batch(adapter, router, mono_dr, jm, timeout_s=90.0)
            mixed_stage_res["all_dramatiq_12_tasks"] = {
                "completed": sum(1 for r in mdr_rows.values() if r["status"] == JobStatus.COMPLETED.value),
                "total_s": round(mdr_s, 4),
                **_extract_latencies(mdr_rows),
            }
        out["benchmarks"]["mixed_multistage"] = mixed_stage_res

        # 7. Priority, Responsiveness & Backpressure under Heavy Load (Section 21 & Variant G Section 12)
        jm.reset_tables()
        heavy_envs = [
            JobEnvelope.make(
                "discrete_event_sim",
                priority=4,
                execution_parameters={"n_events": 30000, "n_nodes": 500, "seed": 101 + i},
            )
            for i in range(6)
        ]
        bg_sync_envs = [
            JobEnvelope.make("data_sync", priority=3, execution_parameters={"page": i + 1, "size": 30, "delay_ms": 30})
            for i in range(12)
        ]
        low_maint_envs = [
            JobEnvelope.make("maintenance_cleanup", priority=1)
            for _ in range(10)
        ]
        # Enqueue heavy + background backlog first
        bg_ids = [adapter.publish(router.apply(e)[0]) for e in (heavy_envs + bg_sync_envs + low_maint_envs)]
        time.sleep(0.15)  # Let workers pick up heavy simulations

        # Concurrently run interactive quick_analysis tasks + synchronous PG CRUD ops
        crud_latencies_ms: list[float] = []
        stop_crud = threading.Event()

        def _crud_loop() -> None:
            while not stop_crud.is_set():
                tc = time.perf_counter()
                jm.project_crud_op("proj-bench-001")
                crud_latencies_ms.append((time.perf_counter() - tc) * 1000.0)
                time.sleep(0.03)

        crud_t = threading.Thread(target=_crud_loop, daemon=True)
        crud_t.start()

        interactive_ids: list[str] = []
        for i in range(8):
            ie = JobEnvelope.make("quick_analysis", priority=10, execution_parameters={"n_nodes": 200, "seed": 42 + i})
            interactive_ids.append(adapter.publish(router.apply(ie)[0]))
            time.sleep(0.1)

        int_rows = jm.wait_for_jobs(interactive_ids, timeout_s=60.0, poll_interval_s=0.02)
        bg_rows = jm.wait_for_jobs(bg_ids, timeout_s=90.0, poll_interval_s=0.05)
        stop_crud.set()
        crud_t.join(timeout=3.0)

        maint_ids = {e.job_id for e in low_maint_envs}
        maint_done = sum(1 for jid in maint_ids if bg_rows.get(jid, {}).get("status") == JobStatus.COMPLETED.value)
        out["benchmarks"]["priority_and_backpressure"] = {
            "interactive_completed": sum(1 for r in int_rows.values() if r["status"] == JobStatus.COMPLETED.value),
            "interactive_metrics": _extract_latencies(int_rows),
            "background_completed": sum(1 for r in bg_rows.values() if r["status"] == JobStatus.COMPLETED.value),
            "background_total": len(bg_ids),
            "low_priority_maintenance_completed": maint_done,
            "low_priority_starvation_free": maint_done == len(low_maint_envs),
            "concurrent_pg_crud_latency": _pct_stats(crud_latencies_ms),
        }

        if hasattr(adapter, "routing_latencies_ms"):
            out["benchmarks"]["routing_overhead_ms"] = _pct_stats(adapter.routing_latencies_ms)
        if hasattr(adapter, "check_namespace_isolation"):
            out["benchmarks"]["namespace_isolation"] = adapter.check_namespace_isolation()

        out["pg_after"] = jm.pg_diagnostics()
        out["pg_wal_delta_bytes"] = out["pg_after"]["wal_bytes"] - out["pg_before"]["wal_bytes"]
        out["healthcheck_final"] = adapter.healthcheck()

    finally:
        adapter.close()
        jm.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    print(f"[Level 2] {variant}: benchmark complete -> {out_path}")
    return out


if __name__ == "__main__":
    run_suite(sys.argv[1], Path(sys.argv[2]))
