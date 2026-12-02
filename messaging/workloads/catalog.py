"""14 Representative InfraTwin Workloads + Controlled Fault/Cancellation Probes.

All CPU workloads reuse Compute Lab's optimized Python engine (poc.engine_variant_b)
and deterministic generators (poc.generators) so results are 100% verifiable against
Compute Lab's independent oracles. All I/O workloads use the local offline synthetic
API (synth-api) and PostgreSQL JobManager.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from typing import Any, Callable

import httpx
import numpy as np

from messaging.contracts.models import (
    CancelledJobError,
    JobEnvelope,
    ResourceLimitJobError,
    TimedOutJobError,
    TransientJobError,
    ValidationJobError,
)
from messaging.job_manager.store import JobManager
from messaging.workloads.cache import MODEL_CACHE, PreparedModelEntry
from poc import engine_variant_b, generators

SYNTH_API_URL = os.environ.get("MSGBENCH_SYNTH_API_URL", "http://synth-api:8090")


def _run_cached_failure_propagation(
    entry: PreparedModelEntry,
    *,
    cancel_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Run failure propagation directly on pre-indexed CSR graph (zero rebuild, zero mutation)."""
    _, uids, uid_to_idx, base_avail, base_sec, _, rev_deps, and_targets, dep_groups, _ = entry.indexed_graph
    avail = list(base_avail)
    sec = base_sec
    n = len(uids)
    payload = entry.payload
    max_steps = payload["config"]["limits"]["max_steps"]

    frontier: set[int] = set()
    for ev in sorted(payload.get("initial_events", []), key=lambda e: (e["occurred_at_ms"], e["event_id"])):
        if ev.get("cancelled"):
            continue
        idx = uid_to_idx.get(ev["target_uid"])
        if idx is not None and ev["event_type"] == "availability_loss":
            avail[idx] = 2
            frontier.add(idx)

    mix64 = engine_variant_b._mix64
    zobrist = 0
    for i in range(n):
        zobrist ^= mix64((i << 3) | avail[i])
    seen_hashes: dict[int, list[tuple[int, ...]]] = {zobrist: [tuple(avail)]}

    steps = 0
    events_processed = len(frontier)
    termination = "FIXED_POINT"

    while frontier:
        if cancel_check and cancel_check():
            raise CancelledJobError("Cancelled during cached failure propagation")
        if steps >= max_steps:
            termination = "STEP_LIMIT_REACHED"
            break
        steps += 1
        candidates: set[int] = set()
        for src in frontier:
            for dep in rev_deps[src]:
                candidates.add(dep)
        next_frontier: set[int] = set()
        for u in sorted(candidates):
            old_val = avail[u]
            if old_val == 2:
                continue
            new_val = old_val
            for t in and_targets[u]:
                tv = avail[t]
                if tv == 2:
                    new_val = 2
                    break
                if tv == 1 and new_val < 1:
                    new_val = 1
            if new_val < 2 and dep_groups[u]:
                for op, k_req, tgts in dep_groups[u]:
                    total = len(tgts)
                    op_cnt = 0
                    deg_cnt = 0
                    for t in tgts:
                        tv = avail[t]
                        if tv == 0:
                            op_cnt += 1
                        elif tv == 1:
                            deg_cnt += 1
                    alive = op_cnt + deg_cnt
                    if op == "OR":
                        if alive == 0:
                            new_val = 2
                            break
                        if op_cnt == 0 and deg_cnt > 0 and new_val < 1:
                            new_val = 1
                    elif op == "QUORUM":
                        need = (total // 2) + 1
                        if alive < need:
                            new_val = 2
                            break
                        if op_cnt < need and new_val < 1:
                            new_val = 1
                    elif op == "K_OF_N":
                        if alive < k_req:
                            new_val = 2
                            break
                        if op_cnt < k_req and new_val < 1:
                            new_val = 1
                    else:
                        if alive < total:
                            new_val = 2
                            break
                        if op_cnt < total and new_val < 1:
                            new_val = 1
            if new_val != old_val:
                zobrist ^= mix64((u << 3) | old_val)
                zobrist ^= mix64((u << 3) | new_val)
                avail[u] = new_val
                next_frontier.add(u)
                events_processed += 1
        if not next_frontier:
            termination = "FIXED_POINT"
            break
        bucket = seen_hashes.get(zobrist)
        if bucket is not None:
            vec = tuple(avail)
            if vec in bucket:
                termination = "OSCILLATION_DETECTED"
                break
            bucket.append(vec)
        else:
            seen_hashes[zobrist] = [tuple(avail)]
        frontier = next_frontier

    unavail_cnt = sum(1 for v in avail if v == 2)
    deg_cnt = sum(1 for v in avail if v == 1)
    digest = engine_variant_b._state_digest(uids, avail, sec)
    return {
        "state_digest": digest,
        "summary": {
            "nodes": n,
            "unavailable_count": unavail_cnt,
            "degraded_count": deg_cnt,
            "operational_count": n - unavail_cnt - deg_cnt,
            "steps_executed": steps,
            "events_processed": events_processed,
            "termination_status": termination,
        },
    }


def _check_cancel_and_timeout(
    start_t: float,
    timeout_s: float,
    cancel_check: Callable[[], bool] | None,
) -> None:
    if cancel_check and cancel_check():
        raise CancelledJobError("Job cancelled cooperatively")
    if (time.perf_counter() - start_t) > timeout_s:
        raise TimedOutJobError(f"Execution exceeded timeout_s={timeout_s}")


def run_workload_sync(
    envelope: JobEnvelope,
    *,
    attempt: int,
    jm: JobManager,
    cancel_check: Callable[[], bool] | None = None,
    stage2_dispatcher: Callable[[JobEnvelope], None] | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Execute any of the 14+ workloads synchronously.

    Returns (result_digest, metrics, summary).
    """
    params = envelope.execution_parameters
    jtype = envelope.job_type
    timeout_s = envelope.resource_limits.timeout_s
    start_t = time.perf_counter()

    if jtype in ("empty_task", "empty_io_task"):
        pad_echo = len(str(params.get("pad", "")))
        digest = hashlib.sha256(f"empty:{envelope.job_id}:{pad_echo}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"ok": True, "pad_len": pad_echo}

    if jtype == "quick_analysis":
        n_nodes = int(params.get("n_nodes", 200))
        seed = int(params.get("seed", 42))
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="failure_propagation")
        res = engine_variant_b.execute(payload)
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "graph_analysis":
        n_nodes = int(params.get("n_nodes", 2000))
        seed = int(params.get("seed", 42))
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="graph_build_and_traverse")
        res = engine_variant_b.execute(payload)
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "failure_propagation":
        n_nodes = int(params.get("n_nodes", 2000))
        seed = int(params.get("seed", 42))
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="failure_propagation")
        res = engine_variant_b.execute(payload)
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "discrete_event_sim":
        n_events = int(params.get("n_events", 15000))
        n_nodes = int(params.get("n_nodes", 500))
        seed = int(params.get("seed", 101))
        payload = generators.generate_des_workload(n_events, n_nodes=n_nodes, seed=seed)
        res = engine_variant_b.execute(payload, cancel_check=cancel_check)
        if res.get("completeness_status") == "incomplete" and cancel_check and cancel_check():
            raise CancelledJobError("DES simulation cancelled cooperatively")
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "rule_evaluation":
        n_comp = int(params.get("n_components", 1000))
        n_rules = int(params.get("n_rules", 50))
        payload = generators.generate_rule_ast_workload(n_components=n_comp, n_rules=n_rules)
        res = engine_variant_b.execute(payload)
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "population_simulation":
        total_pop = int(params.get("total_population", 1_000_000))
        initial_cohorts = int(params.get("initial_cohorts", params.get("n_cohorts", 16)))
        steps = int(params.get("steps", 10))
        payload = generators.generate_population_workload(total_pop, initial_cohorts=initial_cohorts, steps=steps)
        res = engine_variant_b.execute(payload)
        return (
            res["state_digest"],
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            res["summary"],
        )

    if jtype == "memory_intensive":
        alloc_mb = int(params.get("alloc_mb", 32))
        if alloc_mb > envelope.resource_limits.max_memory_mb:
            raise ResourceLimitJobError(
                f"Requested allocation {alloc_mb} MB exceeds resource_limits.max_memory_mb={envelope.resource_limits.max_memory_mb}"
            )
        n_floats = (alloc_mb * 1024 * 1024) // 8
        arr = np.arange(n_floats, dtype=np.float64)
        arr *= 1.0001
        checksum = float(arr[::4096].sum())
        del arr
        digest = hashlib.sha256(f"mem:{alloc_mb}:{checksum:.4f}".encode()).hexdigest()[:16]
        return (
            digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "alloc_mb": alloc_mb},
            {"alloc_mb": alloc_mb, "checksum": round(checksum, 4)},
        )

    if jtype == "vulnerability_fetch":
        batch = int(params.get("batch", 1))
        count = int(params.get("count", 25))
        delay_ms = int(params.get("delay_ms", 25))
        with httpx.Client(timeout=max(5.0, timeout_s)) as client:
            resp = client.get(
                f"{SYNTH_API_URL}/api/v1/vulns",
                params={"batch": batch, "count": count, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            data = resp.json()
        return (
            str(data["digest"]),
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "http_delay_ms": delay_ms},
            {"batch": batch, "fetched_count": data["count"]},
        )

    if jtype == "data_sync":
        page = int(params.get("page", 1))
        size = int(params.get("size", 40))
        delay_ms = int(params.get("delay_ms", 25))
        with httpx.Client(timeout=max(5.0, timeout_s)) as client:
            resp = client.get(
                f"{SYNTH_API_URL}/api/v1/catalog/sync",
                params={"page": page, "size": size, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            data = resp.json()
        upserted = jm.upsert_sync_items(data["records"])
        digest = hashlib.sha256(f"sync:{page}:{upserted}".encode()).hexdigest()[:16]
        return (
            digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            {"page": page, "upserted": upserted},
        )

    if jtype == "report_generation":
        n_nodes = int(params.get("n_nodes", 1000))
        seed = int(params.get("seed", 42))
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="failure_propagation")
        res = engine_variant_b.execute(payload)
        report_blob = json.dumps(
            {"project_id": envelope.project_id, "snapshot_id": envelope.snapshot_id, "summary": res["summary"]},
            sort_keys=True,
        )
        digest = hashlib.sha256(report_blob.encode()).hexdigest()[:16]
        return (
            digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "report_bytes": len(report_blob)},
            {"state_digest": res["state_digest"], "report_bytes": len(report_blob)},
        )

    if jtype == "model_preparation":
        n_nodes = int(params.get("n_nodes", 2000))
        seed = int(params.get("seed", 42))
        force = bool(params.get("force_rebuild", False))
        entry, hit = MODEL_CACHE.get_or_prepare(envelope.snapshot_id, n_nodes=n_nodes, seed=seed, force_rebuild=force)
        return (
            entry.digest,
            {
                "exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3),
                "prep_ms": entry.prep_time_ms,
                "cache_hit": hit,
                "worker_pid": os.getpid(),
            },
            {"snapshot_id": envelope.snapshot_id, "n_nodes": n_nodes, "cache_hit": hit, "cache_stats": MODEL_CACHE.stats()},
        )

    if jtype == "cached_simulation":
        n_nodes = int(params.get("n_nodes", 2000))
        seed = int(params.get("seed", 42))
        t_prep = time.perf_counter()
        entry, hit = MODEL_CACHE.get_or_prepare(envelope.snapshot_id, n_nodes=n_nodes, seed=seed)
        prep_ms = (time.perf_counter() - t_prep) * 1000.0
        t_sim = time.perf_counter()
        res = _run_cached_failure_propagation(entry, cancel_check=cancel_check)
        sim_ms = (time.perf_counter() - t_sim) * 1000.0
        return (
            res["state_digest"],
            {
                "exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3),
                "prep_ms": round(prep_ms, 3),
                "sim_ms": round(sim_ms, 3),
                "cache_hit": hit,
                "worker_pid": os.getpid(),
            },
            res["summary"],
        )

    if jtype == "mixed_vuln_applicability":
        # Stage 1: I/O fetch vulnerabilities + persist validated items
        batch = int(params.get("batch", 1))
        delay_ms = int(params.get("delay_ms", 30))
        n_nodes = int(params.get("n_nodes", 1000))
        seed = int(params.get("seed", 42))
        split_mode = bool(params.get("split_stage2", False))
        with httpx.Client(timeout=max(5.0, timeout_s)) as client:
            resp = client.get(
                f"{SYNTH_API_URL}/api/v1/vulns",
                params={"batch": batch, "count": 30, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            vdata = resp.json()
        sync_rows = [
            {
                "item_key": f"{envelope.job_id}:{it['cve_id']}",
                "source": "mixed-stage1",
                "severity": it["severity"],
                "checksum": vdata["digest"],
            }
            for it in vdata["items"][:10]
        ]
        jm.upsert_sync_items(sync_rows)

        if split_mode and stage2_dispatcher is not None:
            stage2_job_id = str(params.get("stage2_job_id", f"{envelope.job_id}-s2"))
            s2_env = JobEnvelope.make(
                "mixed_stage2_cpu",
                job_id=stage2_job_id,
                project_id=envelope.project_id,
                snapshot_id=envelope.snapshot_id,
                priority=envelope.priority,
                execution_parameters={
                    "n_nodes": n_nodes,
                    "seed": seed,
                    "vuln_digest": vdata["digest"],
                    "parent_job_id": envelope.job_id,
                },
                idempotency_key=f"idem-{stage2_job_id}",
                correlation_id=envelope.correlation_id,
            )
            stage2_dispatcher(s2_env)
            return (
                str(vdata["digest"]),
                {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "split_handoff": True},
                {"stage": 1, "stage2_job_id": stage2_job_id, "vuln_digest": vdata["digest"]},
            )

        # Single-stage (monolithic) execution: immediately run CPU applicability analysis
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="failure_propagation")
        res = engine_variant_b.execute(payload)
        combined_digest = hashlib.sha256(f"{vdata['digest']}:{res['state_digest']}".encode()).hexdigest()[:16]
        return (
            combined_digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "split_handoff": False},
            {"vuln_digest": vdata["digest"], "sim_digest": res["state_digest"], "nodes": n_nodes},
        )

    if jtype == "mixed_stage2_cpu":
        n_nodes = int(params.get("n_nodes", 1000))
        seed = int(params.get("seed", 42))
        vuln_digest = str(params.get("vuln_digest", ""))
        payload = generators.generate_graph_workload(n_nodes, topology="mixed", seed=seed, operation="failure_propagation")
        res = engine_variant_b.execute(payload)
        combined_digest = hashlib.sha256(f"{vuln_digest}:{res['state_digest']}".encode()).hexdigest()[:16]
        return (
            combined_digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)},
            {"stage": 2, "vuln_digest": vuln_digest, "sim_digest": res["state_digest"], "nodes": n_nodes},
        )

    if jtype == "maintenance_cleanup":
        digest = hashlib.sha256(f"maint:{envelope.job_id}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"cleaned": True}

    if jtype == "cancel_probe_cpu":
        duration_s = float(params.get("duration_s", 8.0))
        check_interval_s = float(params.get("check_interval_s", 0.02))
        acc = 0
        while (time.perf_counter() - start_t) < duration_s:
            _check_cancel_and_timeout(start_t, timeout_s, cancel_check)
            # Active CPU work burst (~10-20 ms)
            step_end = time.perf_counter() + check_interval_s
            while time.perf_counter() < step_end:
                acc = (acc * 1664525 + 1013904223) & 0xFFFFFFFF
        digest = hashlib.sha256(f"probe:{acc}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"acc": acc}

    if jtype == "cancel_probe_io":
        duration_s = float(params.get("duration_s", 5.0))
        while (time.perf_counter() - start_t) < duration_s:
            _check_cancel_and_timeout(start_t, timeout_s, cancel_check)
            time.sleep(0.02)
        digest = hashlib.sha256(f"probe_io:{envelope.job_id}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"done": True}

    if jtype == "transient_fail_n":
        fail_times = int(params.get("fail_times", 2))
        if attempt <= fail_times:
            raise TransientJobError(f"Simulated transient failure on attempt {attempt}/{fail_times}")
        digest = hashlib.sha256(f"recovered:{envelope.job_id}:{attempt}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"recovered_on_attempt": attempt}

    if jtype == "permanent_fail":
        raise ValidationJobError("Simulated permanent validation failure (must NOT retry)")

    if jtype == "crash_before_write":
        if attempt == 1:
            os._exit(137)
        digest = hashlib.sha256(f"post_crash:{envelope.job_id}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"recovered_after_crash": True}

    if jtype == "crash_after_write_before_ack":
        # Handled specially in worker_exec after PG result commit when attempt == 1
        digest = hashlib.sha256(f"idem_crash:{envelope.job_id}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3)}, {"idempotent_write_test": True}

    raise ValidationJobError(f"Unknown workload job_type: {jtype!r}")


async def run_workload_async(
    envelope: JobEnvelope,
    *,
    attempt: int,
    jm: JobManager,
    cancel_check: Callable[[], bool] | None = None,
    stage2_dispatcher: Callable[[JobEnvelope], None] | None = None,
    offload_cpu_to_thread: bool = False,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Async execution entry point for asyncio-native frameworks (Taskiq, Procrastinate).

    Truly async I/O tasks use httpx.AsyncClient without blocking the event loop.
    CPU-bound tasks run either directly (measuring event-loop impact honestly!) or
    via asyncio.to_thread when offload_cpu_to_thread=True.
    """
    params = envelope.execution_parameters
    jtype = envelope.job_type
    timeout_s = envelope.resource_limits.timeout_s
    start_t = time.perf_counter()

    if jtype == "vulnerability_fetch":
        batch = int(params.get("batch", 1))
        count = int(params.get("count", 25))
        delay_ms = int(params.get("delay_ms", 25))
        async with httpx.AsyncClient(timeout=max(5.0, timeout_s)) as client:
            resp = await client.get(
                f"{SYNTH_API_URL}/api/v1/vulns",
                params={"batch": batch, "count": count, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            data = resp.json()
        return (
            str(data["digest"]),
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "http_delay_ms": delay_ms, "async_io": True},
            {"batch": batch, "fetched_count": data["count"]},
        )

    if jtype == "data_sync":
        page = int(params.get("page", 1))
        size = int(params.get("size", 40))
        delay_ms = int(params.get("delay_ms", 25))
        async with httpx.AsyncClient(timeout=max(5.0, timeout_s)) as client:
            resp = await client.get(
                f"{SYNTH_API_URL}/api/v1/catalog/sync",
                params={"page": page, "size": size, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            data = resp.json()
        upserted = await asyncio.to_thread(jm.upsert_sync_items, data["records"])
        digest = hashlib.sha256(f"sync:{page}:{upserted}".encode()).hexdigest()[:16]
        return (
            digest,
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "async_io": True},
            {"page": page, "upserted": upserted},
        )

    if jtype == "cancel_probe_io":
        duration_s = float(params.get("duration_s", 5.0))
        while (time.perf_counter() - start_t) < duration_s:
            if cancel_check and cancel_check():
                raise CancelledJobError("Async I/O job cancelled cooperatively")
            if (time.perf_counter() - start_t) > timeout_s:
                raise TimedOutJobError(f"Execution exceeded timeout_s={timeout_s}")
            await asyncio.sleep(0.02)
        digest = hashlib.sha256(f"probe_io:{envelope.job_id}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "async_io": True}, {"done": True}

    if jtype == "mixed_vuln_applicability" and bool(params.get("split_stage2", False)) and stage2_dispatcher is not None:
        batch = int(params.get("batch", 1))
        delay_ms = int(params.get("delay_ms", 30))
        n_nodes = int(params.get("n_nodes", 1000))
        seed = int(params.get("seed", 42))
        async with httpx.AsyncClient(timeout=max(5.0, timeout_s)) as client:
            resp = await client.get(
                f"{SYNTH_API_URL}/api/v1/vulns",
                params={"batch": batch, "count": 30, "delay_ms": delay_ms},
            )
            resp.raise_for_status()
            vdata = resp.json()
        sync_rows = [
            {
                "item_key": f"{envelope.job_id}:{it['cve_id']}",
                "source": "mixed-stage1",
                "severity": it["severity"],
                "checksum": vdata["digest"],
            }
            for it in vdata["items"][:10]
        ]
        await asyncio.to_thread(jm.upsert_sync_items, sync_rows)
        stage2_job_id = str(params.get("stage2_job_id", f"{envelope.job_id}-s2"))
        s2_env = JobEnvelope.make(
            "mixed_stage2_cpu",
            job_id=stage2_job_id,
            project_id=envelope.project_id,
            snapshot_id=envelope.snapshot_id,
            priority=envelope.priority,
            execution_parameters={
                "n_nodes": n_nodes,
                "seed": seed,
                "vuln_digest": vdata["digest"],
                "parent_job_id": envelope.job_id,
            },
            idempotency_key=f"idem-{stage2_job_id}",
            correlation_id=envelope.correlation_id,
        )
        await asyncio.to_thread(stage2_dispatcher, s2_env)
        return (
            str(vdata["digest"]),
            {"exec_ms": round((time.perf_counter() - start_t) * 1000.0, 3), "split_handoff": True, "async_io": True},
            {"stage": 1, "stage2_job_id": stage2_job_id, "vuln_digest": vdata["digest"]},
        )

    if offload_cpu_to_thread:
        return await asyncio.to_thread(
            run_workload_sync,
            envelope,
            attempt=attempt,
            jm=jm,
            cancel_check=cancel_check,
            stage2_dispatcher=stage2_dispatcher,
        )
    return run_workload_sync(
        envelope,
        attempt=attempt,
        jm=jm,
        cancel_check=cancel_check,
        stage2_dispatcher=stage2_dispatcher,
    )
