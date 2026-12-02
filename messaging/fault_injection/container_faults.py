"""Helper commands invoked inside `runner` during host-driven Docker fault injection."""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from messaging.adapters.factory import create_adapter
from messaging.contracts.models import JobEnvelope, JobStatus, ResourceLimits
from messaging.job_manager.router import JobRouter
from messaging.job_manager.store import JobManager


def cmd_enqueue_durable_batch(variant: str, count: int, state_file: Path) -> None:
    jm = JobManager(min_size=1, max_size=4)
    jm.ensure_schema()
    jm.reset_tables()
    router = JobRouter(mode="variant_g" if variant.startswith("variant_g") else "basic")
    adapter = create_adapter(variant, jm)
    try:
        envs = [
            router.apply(JobEnvelope.make("empty_task", execution_parameters={"pad": f"dur-{i}"}))[0]
            for i in range(count)
        ]
        ids = [adapter.publish(e) for e in envs]
        state_file.write_text(json.dumps({"job_ids": ids, "variant": variant}), encoding="utf-8")
        print(json.dumps({"enqueued": len(ids)}))
    finally:
        adapter.close()
        jm.close()


def cmd_verify_durable_batch(state_file: Path, timeout_s: float = 45.0) -> None:
    meta = json.loads(state_file.read_text(encoding="utf-8"))
    ids = meta["job_ids"]
    jm = JobManager(min_size=1, max_size=4)
    try:
        t0 = time.perf_counter()
        rows = jm.wait_for_jobs(ids, timeout_s=timeout_s, poll_interval_s=0.1)
        elapsed = round(time.perf_counter() - t0, 3)
        completed = sum(1 for r in rows.values() if r["status"] == JobStatus.COMPLETED.value)
        summary = jm.get_jobs_summary(ids)
        out = {
            "expected": len(ids),
            "completed": completed,
            "lost_jobs": len(ids) - completed,
            "result_rows": summary["result_rows"],
            "duplicate_side_effects": max(0, summary["result_rows"] - completed),
            "recovery_drain_s": elapsed,
            "passed": completed == len(ids) and summary["result_rows"] == len(ids),
        }
        print(json.dumps(out))
    finally:
        jm.close()


def cmd_submit_probe(variant: str, job_type: str, duration_s: float, state_file: Path) -> None:
    jm = JobManager(min_size=1, max_size=4)
    jm.ensure_schema()
    router = JobRouter(mode="variant_g" if variant.startswith("variant_g") else "basic")
    adapter = create_adapter(variant, jm)
    try:
        env = router.apply(
            JobEnvelope.make(
                job_type,
                execution_parameters={"duration_s": duration_s, "check_interval_s": 0.05},
                resource_limits=ResourceLimits(timeout_s=30.0, max_retries=3),
            )
        )[0]
        adapter.publish(env)
        # Wait until running
        started = False
        for _ in range(100):
            row = jm.get_job(env.job_id)
            if row and row["status"] == JobStatus.RUNNING.value:
                started = True
                break
            time.sleep(0.05)
        state_file.write_text(json.dumps({"job_id": env.job_id, "started": started}), encoding="utf-8")
        print(json.dumps({"job_id": env.job_id, "started": started}))
    finally:
        adapter.close()
        jm.close()


def cmd_check_recovery(variant: str, state_file: Path, timeout_s: float = 30.0) -> None:
    meta = json.loads(state_file.read_text(encoding="utf-8"))
    jid = meta["job_id"]
    jm = JobManager(min_size=1, max_size=4)
    adapter = create_adapter(variant, jm)
    try:
        t0 = time.perf_counter()
        rows = jm.wait_for_jobs([jid], timeout_s=timeout_s, poll_interval_s=0.1)
        row = rows.get(jid)
        recovered_native = row is not None and row["status"] == JobStatus.COMPLETED.value
        reconciled = False
        if not recovered_native:
            # Check Job Manager orphan reconciliation fallback
            row_cur = jm.get_job(jid)
            if row_cur and row_cur["status"] == JobStatus.RUNNING.value:
                raw_env = json.dumps(row_cur["envelope_json"])
                adapter.publish_raw(raw_env, queue=row_cur["queue"])
                rows = jm.wait_for_jobs([jid], timeout_s=20.0, poll_interval_s=0.1)
                row = rows.get(jid)
                reconciled = row is not None and row["status"] == JobStatus.COMPLETED.value
        elapsed = round(time.perf_counter() - t0, 3)
        res_cnt = jm.get_jobs_summary([jid])["result_rows"]
        print(
            json.dumps(
                {
                    "job_id": jid,
                    "passed": recovered_native or reconciled,
                    "recovered_natively_by_broker": recovered_native,
                    "recovered_via_jm_reconciler": reconciled,
                    "recovery_time_s": elapsed,
                    "final_status": row["status"] if row else None,
                    "result_rows": res_cnt,
                }
            )
        )
    finally:
        adapter.close()
        jm.close()


def cmd_variant_g_isolation_probe(job_type: str, count: int) -> None:
    """Verify surviving Variant G framework executes jobs while the sibling framework is down."""
    jm = JobManager(min_size=1, max_size=4)
    jm.ensure_schema()
    router = JobRouter(mode="variant_g")
    adapter = create_adapter("variant_g2", jm)
    try:
        envs = []
        for i in range(count):
            params = (
                {"batch": i + 1, "count": 10, "delay_ms": 15}
                if job_type == "vulnerability_fetch"
                else {"n_nodes": 200, "seed": 42 + i}
            )
            envs.append(router.apply(JobEnvelope.make(job_type, execution_parameters=params))[0])
        t0 = time.perf_counter()
        ids = [adapter.publish(e) for e in envs]
        rows = jm.wait_for_jobs(ids, timeout_s=25.0, poll_interval_s=0.05)
        elapsed = round(time.perf_counter() - t0, 3)
        completed = sum(1 for r in rows.values() if r["status"] == JobStatus.COMPLETED.value)
        print(json.dumps({"job_type": job_type, "expected": count, "completed": completed, "elapsed_s": elapsed, "passed": completed == count}))
    finally:
        adapter.close()
        jm.close()


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "enqueue_durable":
        cmd_enqueue_durable_batch(sys.argv[2], int(sys.argv[3]), Path(sys.argv[4]))
    elif action == "verify_durable":
        cmd_verify_durable_batch(Path(sys.argv[2]), float(sys.argv[3]) if len(sys.argv) > 3 else 45.0)
    elif action == "submit_probe":
        cmd_submit_probe(sys.argv[2], sys.argv[3], float(sys.argv[4]), Path(sys.argv[5]))
    elif action == "check_recovery":
        cmd_check_recovery(sys.argv[2], Path(sys.argv[3]), float(sys.argv[4]) if len(sys.argv) > 4 else 30.0)
    elif action == "g_isolation":
        cmd_variant_g_isolation_probe(sys.argv[2], int(sys.argv[3]))
    else:
        raise SystemExit(f"Unknown action: {action}")
