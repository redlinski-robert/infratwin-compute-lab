"""Unified Multi-Tenant Local/Remote Execution Kernel for MSG-BENCH-02.

Reuses `messaging.workloads.catalog` directly (zero workload duplication) while adding:
- Strict target (`local` vs `remote`) and device binding enforcement (G-02, G-13)
- Tenant-scoped cache keying (preventing cross-tenant PreparedModelCache leakage)
- Real supervised subprocess execution mode for CPU-bound cancellation verification
  (`SIGTERM` -> `SIGKILL` proving actual OS compute halt & memory reclamation)
- SHA-256 output artifact integrity manifest generation
- Dual storage mode: Central PostgreSQL (`TopologyJobManager`) OR Autonomous Client
  SQLite (`LocalRuntimeStore`, zero central server dependency!)
"""
from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
import signal
import socket
import time
from typing import Any, Callable

from messaging.contracts.models import (
    CancelledJobError,
    ErrorClass,
    JobStatus,
    RETRYABLE_ERROR_CLASSES,
    ResourceLimitJobError,
    TimedOutJobError,
    classify_exception,
)
from messaging.workloads.catalog import run_workload_async, run_workload_sync
from topology.contracts import (
    ExecutionTarget,
    SyncState,
    TopologyJobEnvelope,
    TopologyJobResult,
    compute_artifact_hash,
    deserialize_topo_envelope,
)
from topology.store import LocalRuntimeStore, TopologyJobManager

_CENTRAL_JM: TopologyJobManager | None = None
_LOCAL_STORES: dict[str, LocalRuntimeStore] = {}


def get_central_jm() -> TopologyJobManager:
    global _CENTRAL_JM
    if _CENTRAL_JM is None:
        _CENTRAL_JM = TopologyJobManager(min_size=1, max_size=4)
    return _CENTRAL_JM


def get_local_store(db_path: str) -> LocalRuntimeStore:
    if db_path not in _LOCAL_STORES:
        _LOCAL_STORES[db_path] = LocalRuntimeStore(db_path)
    return _LOCAL_STORES[db_path]


def worker_identity(framework: str, role: str, device_id: str | None = None) -> str:
    dev = f":{device_id}" if device_id else ""
    return f"{framework}:{role}{dev}:{socket.gethostname()}:{os.getpid()}"


class TopoRetrySignal(Exception):
    def __init__(self, delay_s: float, reason: str, attempt: int) -> None:
        super().__init__(reason)
        self.delay_s = delay_s
        self.reason = reason
        self.attempt = attempt


def _subprocess_cpu_target(duration_s: float, result_q: Any) -> None:
    """Pure CPU-burning loop inside a supervised child process to prove real OS kill on cancel."""
    t0 = time.perf_counter()
    acc = 0
    while (time.perf_counter() - t0) < duration_s:
        for i in range(100_000):
            acc = (acc + (i * 31)) & 0xFFFFFFFF
    result_q.put({"acc": acc, "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2)})


def run_supervised_cpu_cancel_probe(
    duration_s: float,
    timeout_s: float,
    cancel_check: Callable[[], bool],
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Run CPU-bound work in an isolated child process and truly terminate PID on cancel/timeout."""
    ctx = multiprocessing.get_context("spawn")
    q = ctx.Queue()
    proc = ctx.Process(target=_subprocess_cpu_target, args=(duration_s, q), daemon=True)
    t0 = time.perf_counter()
    proc.start()
    child_pid = proc.pid
    try:
        while proc.is_alive():
            if cancel_check():
                t_kill = time.perf_counter()
                proc.terminate()
                proc.join(timeout=0.4)
                if proc.is_alive():
                    os.kill(proc.pid, signal.SIGKILL)
                    proc.join(timeout=0.5)
                halt_ms = round((time.perf_counter() - t_kill) * 1000.0, 2)
                raise CancelledJobError(f"Supervised subprocess PID={child_pid} killed in {halt_ms} ms")
            if (time.perf_counter() - t0) > timeout_s:
                proc.terminate()
                proc.join(timeout=0.4)
                if proc.is_alive():
                    os.kill(proc.pid, signal.SIGKILL)
                    proc.join(timeout=0.5)
                raise TimedOutJobError(f"Supervised subprocess PID={child_pid} timed out after {timeout_s}s")
            time.sleep(0.015)
        out = q.get_nowait() if not q.empty() else {"acc": 0, "elapsed_ms": 0.0}
        digest = hashlib.sha256(f"supervised:{out['acc']}".encode()).hexdigest()[:16]
        return digest, {"exec_ms": out["elapsed_ms"], "child_pid": child_pid, "supervised_subprocess": True}, out
    finally:
        if proc.is_alive():
            try:
                proc.kill()
                proc.join(timeout=0.5)
            except Exception:
                pass


def _make_cancel_checker(check_fn: Callable[[], bool], min_poll_s: float = 0.02) -> Callable[[], bool]:
    last = 0.0
    cached = False

    def _check() -> bool:
        nonlocal last, cached
        if cached:
            return True
        now = time.perf_counter()
        if (now - last) < min_poll_s:
            return False
        last = now
        cached = check_fn()
        return cached

    return _check


def _build_artifact_payload(envelope: TopologyJobEnvelope, digest: str, summary: dict[str, Any]) -> tuple[str, str, int]:
    """Compute canonical output artifact ID, SHA-256 digest, and optional synthetic artifact size."""
    art_size = int(envelope.execution_parameters.get("artifact_bytes", 0))
    canonical = json.dumps(
        {
            "job_id": envelope.job_id,
            "tenant_id": envelope.tenant_id,
            "project_id": envelope.project_id,
            "snapshot_id": envelope.snapshot_id,
            "model_version": envelope.model_version,
            "digest": digest,
            "summary": summary,
        },
        sort_keys=True,
    ).encode("utf-8")
    if art_size > len(canonical):
        # Deterministic padding for artifact sync size benchmarks (e.g. 16 KB .. 1 MB)
        pad = (b"A" * (art_size - len(canonical)))
        raw = canonical + pad
    else:
        raw = canonical
    return f"art-out-{envelope.job_id}", compute_artifact_hash(raw), len(raw)


def _scope_snapshot_for_cache(envelope: TopologyJobEnvelope) -> TopologyJobEnvelope:
    """Enforce tenant+project scoped snapshot key for PreparedModelCache isolation."""
    if envelope.job_type in ("model_preparation", "cached_simulation"):
        scoped = f"{envelope.tenant_id}:{envelope.project_id}:{envelope.snapshot_id}"
        return envelope.model_copy(update={"snapshot_id": scoped})
    return envelope


def execute_topology_job_central_sync(
    raw_envelope: str | dict[str, Any],
    *,
    framework: str,
    actual_target: ExecutionTarget,
    actual_device_id: str | None = None,
    jm: TopologyJobManager | None = None,
) -> dict[str, Any]:
    """Execute a topology job against the authoritative Central PostgreSQL Job Manager."""
    jm = jm or get_central_jm()
    wid = worker_identity(framework, actual_target.value, actual_device_id)
    t_recv = time.perf_counter()

    try:
        envelope = (
            deserialize_topo_envelope(raw_envelope)
            if isinstance(raw_envelope, (str, bytes))
            else TopologyJobEnvelope.model_validate(raw_envelope)
        )
    except Exception as exc:
        return {"action": "reject_malformed", "error": str(exc)}

    if envelope.is_past_deadline():
        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.TIMED_OUT,
            attempt=envelope.attempt,
            error_class=ErrorClass.LIMIT_EXCEEDED,
            error_message="Job deadline expired before execution",
            worker_id=wid,
        )
        return {"action": "expired", "job_id": envelope.job_id}

    decision, attempt = jm.claim_running(
        envelope.job_id,
        worker_id=wid,
        framework=framework,
        actual_target=actual_target,
        actual_device_id=actual_device_id,
    )
    if decision != "RUN":
        return {"action": decision.lower(), "job_id": envelope.job_id, "attempt": attempt}

    cancel_check = _make_cancel_checker(lambda: jm.is_cancelled(envelope.job_id))
    scoped = _scope_snapshot_for_cache(envelope)
    msg_env = scoped.to_messaging_envelope()

    try:
        if envelope.job_type == "cancel_probe_cpu" and envelope.execution_parameters.get("supervised_subprocess"):
            digest, metrics, summary = run_supervised_cpu_cancel_probe(
                duration_s=float(envelope.execution_parameters.get("duration_s", 5.0)),
                timeout_s=envelope.resource_limits.timeout_s,
                cancel_check=cancel_check,
            )
        elif envelope.job_type == "artifact_sync_probe":
            size_b = int(envelope.execution_parameters.get("artifact_bytes", 65536))
            digest = hashlib.sha256(f"art:{envelope.job_id}:{size_b}".encode()).hexdigest()[:16]
            metrics = {"exec_ms": round((time.perf_counter() - t_recv) * 1000.0, 3), "artifact_bytes": size_b}
            summary = {"artifact_bytes": size_b}
        else:
            digest, metrics, summary = run_workload_sync(
                msg_env,
                attempt=attempt,
                jm=_SyncProgressAdapter(jm),  # type: ignore[arg-type]
                cancel_check=cancel_check,
            )

        if cancel_check():
            raise CancelledJobError("Job cancelled before result commit")

        # Simulate controlled fault FI-19 (status write failure) if requested on attempt 1
        if envelope.execution_parameters.get("inject_status_write_fail_once") and attempt == 1:
            raise ConnectionError("Injected transient DB status write failure (FI-19)")

        art_id, art_hash, art_bytes = _build_artifact_payload(envelope, digest, summary)
        metrics["worker_total_ms"] = round((time.perf_counter() - t_recv) * 1000.0, 3)
        metrics["execution_target_actual"] = actual_target.value
        metrics["device_id"] = actual_device_id or envelope.device_id

        res = TopologyJobResult(
            job_id=envelope.job_id,
            idempotency_key=envelope.idempotency_key,
            tenant_id=envelope.tenant_id,
            workspace_id=envelope.workspace_id,
            project_id=envelope.project_id,
            user_id=envelope.user_id,
            device_id=envelope.device_id,
            job_type=envelope.job_type,
            status=JobStatus.COMPLETED,
            execution_target_requested=envelope.execution_target_requested,
            execution_target_actual=actual_target,
            attempt=attempt,
            worker_id=wid,
            execution_framework=framework,
            queue=envelope.queue,
            model_version=envelope.model_version,
            engine_version=envelope.engine_version,
            snapshot_id=envelope.snapshot_id,
            result_digest=digest,
            output_artifact_id=art_id,
            output_hash=art_hash,
            artifact_bytes=art_bytes,
            metrics=metrics,
            summary=summary,
            sync_state=SyncState.NOT_APPLICABLE if actual_target == ExecutionTarget.REMOTE else SyncState.SYNCED,
        )
        inserted = jm.record_result_idempotent(res)

        if envelope.job_type == "crash_after_write_before_ack" and attempt == 1:
            os._exit(137)

        return {"action": "completed", "job_id": envelope.job_id, "inserted": inserted, "digest": digest}

    except CancelledJobError as exc:
        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.CANCELLED,
            attempt=attempt,
            error_class=ErrorClass.CANCELLED,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "cancelled", "job_id": envelope.job_id}
    except TimedOutJobError as exc:
        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.TIMED_OUT,
            attempt=attempt,
            error_class=ErrorClass.LIMIT_EXCEEDED,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "timed_out", "job_id": envelope.job_id}
    except ResourceLimitJobError as exc:
        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.RESOURCE_LIMIT_REACHED,
            attempt=attempt,
            error_class=ErrorClass.LIMIT_EXCEEDED,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "resource_limit_reached", "job_id": envelope.job_id}
    except Exception as exc:
        err_cls = classify_exception(exc)
        max_retries = envelope.resource_limits.max_retries
        if err_cls in RETRYABLE_ERROR_CLASSES and attempt <= max_retries and not jm.is_cancelled(envelope.job_id):
            delay_s = min(15.0, envelope.resource_limits.backoff_base_s * (2 ** (attempt - 1)))
            jm.mark_retry_scheduled(
                envelope.job_id,
                attempt=attempt,
                error_class=err_cls,
                error_message=str(exc),
                worker_id=wid,
            )
            raise TopoRetrySignal(delay_s=delay_s, reason=str(exc), attempt=attempt) from exc
        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.FAILED,
            attempt=attempt,
            error_class=err_cls,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "failed_terminal", "job_id": envelope.job_id, "error_class": err_cls.value}


async def execute_topology_job_central_async(
    raw_envelope: str | dict[str, Any],
    *,
    framework: str,
    actual_target: ExecutionTarget,
    actual_device_id: str | None = None,
    jm: TopologyJobManager | None = None,
) -> dict[str, Any]:
    """Async execution wrapper for Taskiq/NATS (D0/D1)."""
    jm = jm or get_central_jm()
    wid = worker_identity(framework, actual_target.value, actual_device_id)
    t_recv = time.perf_counter()

    try:
        envelope = (
            deserialize_topo_envelope(raw_envelope)
            if isinstance(raw_envelope, (str, bytes))
            else TopologyJobEnvelope.model_validate(raw_envelope)
        )
    except Exception as exc:
        return {"action": "reject_malformed", "error": str(exc)}

    decision, attempt = jm.claim_running(
        envelope.job_id,
        worker_id=wid,
        framework=framework,
        actual_target=actual_target,
        actual_device_id=actual_device_id,
    )
    if decision != "RUN":
        return {"action": decision.lower(), "job_id": envelope.job_id, "attempt": attempt}

    cancel_check = _make_cancel_checker(lambda: jm.is_cancelled(envelope.job_id))
    scoped = _scope_snapshot_for_cache(envelope)
    msg_env = scoped.to_messaging_envelope()

    try:
        digest, metrics, summary = await run_workload_async(
            msg_env,
            attempt=attempt,
            jm=_SyncProgressAdapter(jm),  # type: ignore[arg-type]
            cancel_check=cancel_check,
            offload_cpu_to_thread=False,
        )
        if cancel_check():
            raise CancelledJobError("Job cancelled before result commit")
        art_id, art_hash, art_bytes = _build_artifact_payload(envelope, digest, summary)
        metrics["worker_total_ms"] = round((time.perf_counter() - t_recv) * 1000.0, 3)
        res = TopologyJobResult(
            job_id=envelope.job_id,
            idempotency_key=envelope.idempotency_key,
            tenant_id=envelope.tenant_id,
            workspace_id=envelope.workspace_id,
            project_id=envelope.project_id,
            user_id=envelope.user_id,
            device_id=envelope.device_id,
            job_type=envelope.job_type,
            status=JobStatus.COMPLETED,
            execution_target_requested=envelope.execution_target_requested,
            execution_target_actual=actual_target,
            attempt=attempt,
            worker_id=wid,
            execution_framework=framework,
            queue=envelope.queue,
            model_version=envelope.model_version,
            engine_version=envelope.engine_version,
            snapshot_id=envelope.snapshot_id,
            result_digest=digest,
            output_artifact_id=art_id,
            output_hash=art_hash,
            artifact_bytes=art_bytes,
            metrics=metrics,
            summary=summary,
            sync_state=SyncState.NOT_APPLICABLE if actual_target == ExecutionTarget.REMOTE else SyncState.SYNCED,
        )
        inserted = jm.record_result_idempotent(res)
        if envelope.job_type == "crash_after_write_before_ack" and attempt == 1:
            os._exit(137)
        return {"action": "completed", "job_id": envelope.job_id, "inserted": inserted, "digest": digest}
    except CancelledJobError as exc:
        jm.mark_terminal_failure(
            envelope.job_id, status=JobStatus.CANCELLED, attempt=attempt,
            error_class=ErrorClass.CANCELLED, error_message=str(exc), worker_id=wid,
        )
        return {"action": "cancelled", "job_id": envelope.job_id}
    except Exception as exc:
        err_cls = classify_exception(exc)
        if err_cls in RETRYABLE_ERROR_CLASSES and attempt <= envelope.resource_limits.max_retries:
            jm.mark_retry_scheduled(
                envelope.job_id, attempt=attempt, error_class=err_cls, error_message=str(exc), worker_id=wid,
            )
            raise TopoRetrySignal(delay_s=0.3, reason=str(exc), attempt=attempt) from exc
        jm.mark_terminal_failure(
            envelope.job_id, status=JobStatus.FAILED, attempt=attempt,
            error_class=err_cls, error_message=str(exc), worker_id=wid,
        )
        return {"action": "failed_terminal", "job_id": envelope.job_id}


def execute_topology_job_local_autonomous_sync(
    raw_envelope: str | dict[str, Any],
    *,
    framework: str,
    local_db_path: str,
    device_id: str,
) -> dict[str, Any]:
    """Execute a local job strictly against the client-side SQLite store (100% offline capable!).

    ZERO calls to Central PostgreSQL, Central Broker, or Gateway during execution!
    """
    store = get_local_store(local_db_path)
    wid = worker_identity(framework, "local_autonomous", device_id)
    t_recv = time.perf_counter()

    try:
        envelope = (
            deserialize_topo_envelope(raw_envelope)
            if isinstance(raw_envelope, (str, bytes))
            else TopologyJobEnvelope.model_validate(raw_envelope)
        )
    except Exception as exc:
        return {"action": "reject_malformed", "error": str(exc)}

    # Enforce G-13 & G-02 locally too!
    if envelope.execution_target_requested != ExecutionTarget.LOCAL:
        return {"action": "target_mismatch", "job_id": envelope.job_id}
    if envelope.device_id != device_id:
        return {"action": "device_mismatch", "job_id": envelope.job_id}

    store.create_local_job(envelope)
    decision, attempt = store.claim_local_running(envelope.job_id, worker_id=wid)
    if decision != "RUN":
        return {"action": decision.lower(), "job_id": envelope.job_id, "attempt": attempt}

    cancel_check = _make_cancel_checker(lambda: store.is_cancelled(envelope.job_id))
    scoped = _scope_snapshot_for_cache(envelope)
    msg_env = scoped.to_messaging_envelope()

    try:
        if envelope.job_type == "cancel_probe_cpu" and envelope.execution_parameters.get("supervised_subprocess"):
            digest, metrics, summary = run_supervised_cpu_cancel_probe(
                duration_s=float(envelope.execution_parameters.get("duration_s", 5.0)),
                timeout_s=envelope.resource_limits.timeout_s,
                cancel_check=cancel_check,
            )
        elif envelope.job_type == "artifact_sync_probe":
            size_b = int(envelope.execution_parameters.get("artifact_bytes", 65536))
            digest = hashlib.sha256(f"art:{envelope.job_id}:{size_b}".encode()).hexdigest()[:16]
            metrics = {"exec_ms": round((time.perf_counter() - t_recv) * 1000.0, 3), "artifact_bytes": size_b}
            summary = {"artifact_bytes": size_b}
        else:
            digest, metrics, summary = run_workload_sync(
                msg_env,
                attempt=attempt,
                jm=_NoopLocalJm(),  # type: ignore[arg-type]
                cancel_check=cancel_check,
            )
        if cancel_check():
            raise CancelledJobError("Local job cancelled before local commit")

        art_id, art_hash, art_bytes = _build_artifact_payload(envelope, digest, summary)
        metrics["worker_total_ms"] = round((time.perf_counter() - t_recv) * 1000.0, 3)
        metrics["offline_local_exec"] = True
        res = TopologyJobResult(
            job_id=envelope.job_id,
            idempotency_key=envelope.idempotency_key,
            tenant_id=envelope.tenant_id,
            workspace_id=envelope.workspace_id,
            project_id=envelope.project_id,
            user_id=envelope.user_id,
            device_id=device_id,
            job_type=envelope.job_type,
            status=JobStatus.COMPLETED,
            execution_target_requested=ExecutionTarget.LOCAL,
            execution_target_actual=ExecutionTarget.LOCAL,
            attempt=attempt,
            worker_id=wid,
            execution_framework=framework,
            queue=envelope.queue,
            model_version=envelope.model_version,
            engine_version=envelope.engine_version,
            snapshot_id=envelope.snapshot_id,
            result_digest=digest,
            output_artifact_id=art_id,
            output_hash=art_hash,
            artifact_bytes=art_bytes,
            metrics=metrics,
            summary=summary,
            sync_state=SyncState.PENDING_SYNC,
        )
        store.record_local_completion(envelope, res)
        if envelope.job_type == "crash_after_write_before_ack" and attempt == 1:
            os._exit(137)
        return {"action": "completed_local", "job_id": envelope.job_id, "digest": digest}

    except CancelledJobError as exc:
        store.record_local_failure(envelope, JobStatus.CANCELLED, str(exc))
        return {"action": "cancelled_local", "job_id": envelope.job_id}
    except TimedOutJobError as exc:
        store.record_local_failure(envelope, JobStatus.TIMED_OUT, str(exc))
        return {"action": "timed_out_local", "job_id": envelope.job_id}
    except ResourceLimitJobError as exc:
        store.record_local_failure(envelope, JobStatus.RESOURCE_LIMIT_REACHED, str(exc))
        return {"action": "resource_limit_local", "job_id": envelope.job_id}
    except Exception as exc:
        err_cls = classify_exception(exc)
        if err_cls in RETRYABLE_ERROR_CLASSES and attempt <= envelope.resource_limits.max_retries:
            raise TopoRetrySignal(delay_s=0.25, reason=str(exc), attempt=attempt) from exc
        store.record_local_failure(envelope, JobStatus.FAILED, str(exc))
        return {"action": "failed_local", "job_id": envelope.job_id}


class _SyncProgressAdapter:
    """Thin shim so messaging.workloads.catalog callbacks talk cleanly to TopologyJobManager."""

    def __init__(self, jm: TopologyJobManager) -> None:
        self._jm = jm

    def update_progress(self, job_id: str, pct: float) -> None:
        self._jm.update_progress(job_id, pct)

    def upsert_sync_items(self, items: list[dict[str, str]]) -> int:
        return len(items)


class _NoopLocalJm:
    def update_progress(self, job_id: str, pct: float) -> None:
        return None

    def upsert_sync_items(self, items: list[dict[str, str]]) -> int:
        return len(items)
