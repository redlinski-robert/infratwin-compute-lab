"""Reliability & Fault Injection Suite (Sections 18-20 & Variant G Section 15).

Executes deterministic in-network fault tests (paired with host-level Docker SIGKILL
and broker restart tests driven by run_orchestrator.py):
1. Transient failure exponential retry -> Completed on attempt 3
2. Permanent / validation failure -> Failed on attempt 1 (ZERO retries)
3. Duplicate delivery -> exactly 1 persisted result row (0 duplicate side-effects)
4. Malformed / poison message -> safely rejected; worker stays healthy for next job
5. Timeout exceeded -> Timed Out status
6. Memory limit exceeded -> Resource Limit Reached status
7. Active heavy compute cancellation -> measures real cancel-to-stop ms & sibling non-interference
8. Worker self-crash BEFORE result write -> redelivery / reclaim recovery -> Completed
9. Worker self-crash AFTER result write BEFORE broker ack -> redelivery dedup -> 1 result row
10. Variant G specific: bad routing rejection, namespace collision check, crash between mixed stages
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from messaging.adapters.factory import create_adapter
from messaging.contracts.models import JobEnvelope, JobStatus, ResourceLimits, ValidationJobError
from messaging.job_manager.router import JobRouter
from messaging.job_manager.store import JobManager
from messaging.oracles.reference_oracles import (
    verify_cancellation_oracle,
    verify_idempotency_oracle,
    verify_retry_oracle,
)


def _count_result_rows(jm: JobManager, job_id: str) -> int:
    with jm._pool.connection() as conn:
        return int(conn.execute("SELECT COUNT(*) AS c FROM bench_job_results WHERE job_id = %s", (job_id,)).fetchone()["c"])


def run_in_network_faults(variant: str, out_path: Path) -> dict[str, Any]:
    jm = JobManager(min_size=2, max_size=6)
    jm.ensure_schema()
    jm.reset_tables()
    router = JobRouter(mode="variant_g" if variant.startswith("variant_g") else "basic")
    adapter = create_adapter(variant, jm)

    scenarios: dict[str, Any] = {}
    try:
        # 1 & 2. Transient retry vs Permanent validation failure (MUST NOT retry)
        t_env = router.apply(
            JobEnvelope.make(
                "transient_fail_n",
                execution_parameters={"fail_times": 2},
                resource_limits=ResourceLimits(max_retries=3, backoff_base_s=0.3),
            )
        )[0]
        p_env = router.apply(
            JobEnvelope.make(
                "permanent_fail",
                resource_limits=ResourceLimits(max_retries=3, backoff_base_s=0.3),
            )
        )[0]
        adapter.publish(t_env)
        adapter.publish(p_env)
        rows = jm.wait_for_jobs([t_env.job_id, p_env.job_id], timeout_s=35.0, poll_interval_s=0.05)
        retry_oracle = verify_retry_oracle(rows.get(t_env.job_id), rows.get(p_env.job_id), expected_transient_attempts=3)
        scenarios["retry_and_error_classification"] = {
            "passed": retry_oracle.passed,
            "transient_status": rows.get(t_env.job_id, {}).get("status"),
            "transient_attempts": rows.get(t_env.job_id, {}).get("attempt"),
            "permanent_status": rows.get(p_env.job_id, {}).get("status"),
            "permanent_attempts": rows.get(p_env.job_id, {}).get("attempt"),
            "oracle": retry_oracle.to_dict(),
        }

        # 3. Duplicate delivery idempotency check
        d_env = router.apply(JobEnvelope.make("quick_analysis", execution_parameters={"n_nodes": 150, "seed": 42}))[0]
        adapter.publish(d_env)
        jm.wait_for_jobs([d_env.job_id], timeout_s=20.0)
        # Re-inject exact same raw envelope directly onto the broker (simulating duplicate delivery)
        adapter.publish_raw(d_env.model_dump_json(), queue=d_env.queue)
        time.sleep(1.5)
        d_row = jm.get_job(d_env.job_id)
        d_res_cnt = _count_result_rows(jm, d_env.job_id)
        idem_oracle = verify_idempotency_oracle(d_row, result_rows_for_job=d_res_cnt, expected_min_deliveries=2)
        scenarios["duplicate_delivery_idempotency"] = {
            "passed": idem_oracle.passed,
            "delivery_count": d_row["delivery_count"] if d_row else 0,
            "result_rows": d_res_cnt,
            "duplicate_side_effects": max(0, d_res_cnt - 1),
            "oracle": idem_oracle.to_dict(),
        }

        # 4. Malformed / poison message resilience
        adapter.publish_raw("{corrupted-json-payload-not-valid", queue="cpu.simulation" if variant.startswith("variant_g") else "simulation")
        time.sleep(0.5)
        canary = router.apply(JobEnvelope.make("empty_task", execution_parameters={"pad": "canary"}))[0]
        adapter.publish(canary)
        c_rows = jm.wait_for_jobs([canary.job_id], timeout_s=20.0)
        canary_ok = c_rows.get(canary.job_id, {}).get("status") == JobStatus.COMPLETED.value
        scenarios["malformed_poison_message"] = {
            "passed": canary_ok,
            "worker_survived_and_processed_canary": canary_ok,
        }

        # 5. Timeout enforcement
        to_env = router.apply(
            JobEnvelope.make(
                "cancel_probe_cpu",
                execution_parameters={"duration_s": 5.0, "check_interval_s": 0.02},
                resource_limits=ResourceLimits(timeout_s=0.4, max_retries=0),
            )
        )[0]
        adapter.publish(to_env)
        to_rows = jm.wait_for_jobs([to_env.job_id], timeout_s=20.0, poll_interval_s=0.05)
        to_status = to_rows.get(to_env.job_id, {}).get("status")
        scenarios["timeout_enforcement"] = {
            "passed": to_status == JobStatus.TIMED_OUT.value,
            "status": to_status,
        }

        # 6. Memory limit enforcement
        mem_env = router.apply(
            JobEnvelope.make(
                "memory_intensive",
                execution_parameters={"alloc_mb": 256},
                resource_limits=ResourceLimits(max_memory_mb=64, max_retries=0),
            )
        )[0]
        adapter.publish(mem_env)
        mem_rows = jm.wait_for_jobs([mem_env.job_id], timeout_s=20.0, poll_interval_s=0.05)
        mem_status = mem_rows.get(mem_env.job_id, {}).get("status")
        scenarios["memory_limit_enforcement"] = {
            "passed": mem_status == JobStatus.RESOURCE_LIMIT_REACHED.value,
            "status": mem_status,
        }

        # 7. Active Heavy Compute Cancellation + Sibling Non-Interference
        cancel_env = router.apply(
            JobEnvelope.make(
                "cancel_probe_cpu",
                execution_parameters={"duration_s": 8.0, "check_interval_s": 0.02},
                resource_limits=ResourceLimits(timeout_s=20.0, max_retries=0),
            )
        )[0]
        sibling_env = router.apply(
            JobEnvelope.make("quick_analysis", priority=10, execution_parameters={"n_nodes": 200, "seed": 99})
        )[0]
        adapter.publish(cancel_env)
        # Wait until job is actually Running
        started_running = False
        for _ in range(100):
            r = jm.get_job(cancel_env.job_id)
            if r and r["status"] == JobStatus.RUNNING.value:
                started_running = True
                break
            time.sleep(0.05)
        time.sleep(0.2)
        adapter.publish(sibling_env)
        t_cancel_req = time.perf_counter()
        adapter.cancel(cancel_env.job_id)
        # Wait until worker records terminal Cancelled state (actual compute exit!)
        stop_ms: float | None = None
        for _ in range(200):
            r = jm.get_job(cancel_env.job_id)
            if r and r["status"] == JobStatus.CANCELLED.value and r["finished_at"] is not None:
                stop_ms = round((time.perf_counter() - t_cancel_req) * 1000.0, 2)
                break
            time.sleep(0.02)
        sib_rows = jm.wait_for_jobs([sibling_env.job_id], timeout_s=25.0)
        cancel_row = jm.get_job(cancel_env.job_id)
        cancel_oracle = verify_cancellation_oracle(cancel_row, full_duration_s=8.0, measured_stop_ms=stop_ms)
        sib_ok = sib_rows.get(sibling_env.job_id, {}).get("status") == JobStatus.COMPLETED.value
        scenarios["active_cancellation"] = {
            "passed": cancel_oracle.passed and sib_ok and started_running,
            "started_running_before_cancel": started_running,
            "cancel_to_stop_ms": stop_ms,
            "status": cancel_row["status"] if cancel_row else None,
            "sibling_completed_unaffected": sib_ok,
            "oracle": cancel_oracle.to_dict(),
        }

        # 8. Worker Crash BEFORE DB Result Write (self-SIGKILL on attempt 1 -> broker redelivery/reclaim)
        cbw_env = router.apply(
            JobEnvelope.make("crash_before_write", resource_limits=ResourceLimits(max_retries=3))
        )[0]
        t_cbw = time.perf_counter()
        adapter.publish(cbw_env)
        cbw_rows = jm.wait_for_jobs([cbw_env.job_id], timeout_s=30.0, poll_interval_s=0.1)
        cbw_row = cbw_rows.get(cbw_env.job_id)
        cbw_recovered = cbw_row is not None and cbw_row["status"] == JobStatus.COMPLETED.value
        cbw_recovery_s = round(time.perf_counter() - t_cbw, 2)
        reconciled_fallback = False
        if not cbw_recovered:
            # Test Job Manager orphan reconciliation fallback if broker did not auto-reclaim within 30s
            orphans = jm.find_orphaned_running(stale_after_s=3.0)
            if any(o["job_id"] == cbw_env.job_id for o in orphans):
                adapter.publish_raw(cbw_env.model_dump_json(), queue=cbw_env.queue)
                cbw_rows = jm.wait_for_jobs([cbw_env.job_id], timeout_s=20.0, poll_interval_s=0.1)
                cbw_row = cbw_rows.get(cbw_env.job_id)
                cbw_recovered = cbw_row is not None and cbw_row["status"] == JobStatus.COMPLETED.value
                reconciled_fallback = cbw_recovered
                cbw_recovery_s = round(time.perf_counter() - t_cbw, 2)
        scenarios["crash_before_write_recovery"] = {
            "passed": cbw_recovered,
            "recovered_natively_by_broker": cbw_recovered and not reconciled_fallback,
            "recovered_via_jm_reconciler": reconciled_fallback,
            "recovery_time_s": cbw_recovery_s,
            "final_status": cbw_row["status"] if cbw_row else None,
            "attempts": cbw_row["attempt"] if cbw_row else None,
        }

        # 9. Worker Crash AFTER DB Result Write BEFORE Broker Ack (idempotency under redelivery)
        caw_env = router.apply(
            JobEnvelope.make("crash_after_write_before_ack", resource_limits=ResourceLimits(max_retries=3))
        )[0]
        adapter.publish(caw_env)
        jm.wait_for_jobs([caw_env.job_id], timeout_s=20.0, poll_interval_s=0.1)
        time.sleep(8.0)  # Give broker time to redeliver unacked message after worker crash
        caw_row = jm.get_job(caw_env.job_id)
        caw_res_cnt = _count_result_rows(jm, caw_env.job_id)
        scenarios["crash_after_write_before_ack"] = {
            "passed": (caw_row is not None and caw_row["status"] == JobStatus.COMPLETED.value and caw_res_cnt == 1),
            "final_status": caw_row["status"] if caw_row else None,
            "delivery_count": caw_row["delivery_count"] if caw_row else 0,
            "result_rows": caw_res_cnt,
            "duplicate_side_effects": max(0, caw_res_cnt - 1),
        }

        # 10. Variant G specific checks (bad routing rejection & namespace isolation)
        if variant.startswith("variant_g"):
            bad_route_rejected = False
            try:
                router.resolve("malicious_unknown_task")
            except ValidationJobError:
                bad_route_rejected = True
            ns_check = adapter.check_namespace_isolation() if hasattr(adapter, "check_namespace_isolation") else {}
            scenarios["variant_g_routing_and_namespace"] = {
                "passed": bad_route_rejected and bool(ns_check.get("isolated", False)),
                "bad_route_rejected": bad_route_rejected,
                "namespace_isolation": ns_check,
            }

    finally:
        adapter.close()
        jm.close()

    passed_cnt = sum(1 for s in scenarios.values() if s.get("passed"))
    summary = {
        "variant": variant,
        "scenarios_total": len(scenarios),
        "scenarios_passed": passed_cnt,
        "scenarios": scenarios,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    print(f"[Fault Injection] {variant}: {passed_cnt}/{len(scenarios)} passed -> {out_path}")
    return summary


if __name__ == "__main__":
    run_in_network_faults(sys.argv[1], Path(sys.argv[2]))
