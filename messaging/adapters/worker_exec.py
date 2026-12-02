"""Shared deterministic job execution kernel invoked by all 7 framework workers.

Ensures identical contract validation, idempotent claim, cooperative cancellation,
timeout/memory limit enforcement, error classification, retry policy, and
idempotent PostgreSQL result recording across Variants A-G.
"""
from __future__ import annotations

import os
import socket
import time
from typing import Any, Callable

from messaging.contracts.models import (
    CancelledJobError,
    ErrorClass,
    JobEnvelope,
    JobResult,
    JobStatus,
    RETRYABLE_ERROR_CLASSES,
    ResourceLimitJobError,
    TimedOutJobError,
    ValidationJobError,
    classify_exception,
    deserialize_envelope,
)
from messaging.job_manager.store import JobManager
from messaging.workloads.catalog import run_workload_async, run_workload_sync

_WORKER_JM: JobManager | None = None


def get_worker_jm() -> JobManager:
    global _WORKER_JM
    if _WORKER_JM is None:
        _WORKER_JM = JobManager(min_size=1, max_size=4)
    return _WORKER_JM


def worker_identity(framework: str) -> str:
    return f"{framework}:{socket.gethostname()}:{os.getpid()}"


class RetrySignal(Exception):
    """Raised back to the framework adapter to trigger a scheduled retry with backoff."""

    def __init__(self, delay_s: float, reason: str, attempt: int) -> None:
        super().__init__(reason)
        self.delay_s = delay_s
        self.reason = reason
        self.attempt = attempt


def _make_cancel_checker(jm: JobManager, job_id: str, min_poll_s: float = 0.025) -> Callable[[], bool]:
    last_check = 0.0
    cached = False

    def _check() -> bool:
        nonlocal last_check, cached
        if cached:
            return True
        now = time.perf_counter()
        if (now - last_check) < min_poll_s:
            return False
        last_check = now
        cached = jm.is_cancelled(job_id)
        return cached

    return _check


def execute_envelope_sync(
    raw_envelope: str | dict[str, Any],
    *,
    framework: str,
    stage2_dispatcher: Callable[[JobEnvelope], None] | None = None,
) -> dict[str, Any]:
    """Execute one message payload synchronously (Dramatiq, RQ)."""
    jm = get_worker_jm()
    wid = worker_identity(framework)
    t_recv = time.perf_counter()

    # 1. Strict schema & security validation (reject malformed/poison messages without retry)
    try:
        envelope = (
            deserialize_envelope(raw_envelope)
            if isinstance(raw_envelope, (str, bytes))
            else deserialize_envelope(JobEnvelope.model_validate(raw_envelope).model_dump_json())
        )
    except Exception as exc:
        return {"action": "reject_malformed", "error": str(exc)}

    # 2. Deadline guard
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

    # 3. Authoritative idempotent claim in PostgreSQL
    decision, attempt = jm.claim_running(envelope.job_id, worker_id=wid, framework=framework)
    if decision in ("ALREADY_COMPLETED", "CANCELLED", "NOT_FOUND"):
        return {"action": decision.lower(), "job_id": envelope.job_id, "attempt": attempt}

    cancel_check = _make_cancel_checker(jm, envelope.job_id)
    try:
        digest, metrics, summary = run_workload_sync(
            envelope,
            attempt=attempt,
            jm=jm,
            cancel_check=cancel_check,
            stage2_dispatcher=stage2_dispatcher,
        )
        if cancel_check():
            raise CancelledJobError("Job cancelled before result commit")

        metrics["worker_total_ms"] = round((time.perf_counter() - t_recv) * 1000.0, 3)
        res = JobResult(
            job_id=envelope.job_id,
            idempotency_key=envelope.idempotency_key,
            job_type=envelope.job_type,
            status=JobStatus.COMPLETED,
            attempt=attempt,
            worker_id=wid,
            execution_framework=framework,
            queue=envelope.queue,
            result_digest=digest,
            metrics=metrics,
            summary=summary,
        )
        inserted = jm.record_result_idempotent(res)

        # Controlled fault injection: crash AFTER DB result commit, BEFORE broker ack!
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
        # Never retry cancelled, validation, config, permanent, or exhausted jobs!
        if err_cls in RETRYABLE_ERROR_CLASSES and attempt <= max_retries and not jm.is_cancelled(envelope.job_id):
            delay_s = min(30.0, envelope.resource_limits.backoff_base_s * (2 ** (attempt - 1)))
            jm.mark_retry_scheduled(
                envelope.job_id,
                attempt=attempt,
                error_class=err_cls,
                error_message=str(exc),
                worker_id=wid,
            )
            raise RetrySignal(delay_s=delay_s, reason=str(exc), attempt=attempt) from exc

        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.FAILED,
            attempt=attempt,
            error_class=err_cls,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "failed_terminal", "job_id": envelope.job_id, "error_class": err_cls.value}


async def execute_envelope_async(
    raw_envelope: str | dict[str, Any],
    *,
    framework: str,
    stage2_dispatcher: Callable[[JobEnvelope], None] | None = None,
    offload_cpu_to_thread: bool = False,
) -> dict[str, Any]:
    """Execute one message payload asynchronously (Taskiq, Procrastinate)."""
    jm = get_worker_jm()
    wid = worker_identity(framework)
    t_recv = time.perf_counter()

    try:
        envelope = (
            deserialize_envelope(raw_envelope)
            if isinstance(raw_envelope, (str, bytes))
            else deserialize_envelope(JobEnvelope.model_validate(raw_envelope).model_dump_json())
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

    decision, attempt = jm.claim_running(envelope.job_id, worker_id=wid, framework=framework)
    if decision in ("ALREADY_COMPLETED", "CANCELLED", "NOT_FOUND"):
        return {"action": decision.lower(), "job_id": envelope.job_id, "attempt": attempt}

    cancel_check = _make_cancel_checker(jm, envelope.job_id)
    try:
        digest, metrics, summary = await run_workload_async(
            envelope,
            attempt=attempt,
            jm=jm,
            cancel_check=cancel_check,
            stage2_dispatcher=stage2_dispatcher,
            offload_cpu_to_thread=offload_cpu_to_thread,
        )
        if cancel_check():
            raise CancelledJobError("Job cancelled before result commit")

        metrics["worker_total_ms"] = round((time.perf_counter() - t_recv) * 1000.0, 3)
        res = JobResult(
            job_id=envelope.job_id,
            idempotency_key=envelope.idempotency_key,
            job_type=envelope.job_type,
            status=JobStatus.COMPLETED,
            attempt=attempt,
            worker_id=wid,
            execution_framework=framework,
            queue=envelope.queue,
            result_digest=digest,
            metrics=metrics,
            summary=summary,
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
            delay_s = min(30.0, envelope.resource_limits.backoff_base_s * (2 ** (attempt - 1)))
            jm.mark_retry_scheduled(
                envelope.job_id,
                attempt=attempt,
                error_class=err_cls,
                error_message=str(exc),
                worker_id=wid,
            )
            raise RetrySignal(delay_s=delay_s, reason=str(exc), attempt=attempt) from exc

        jm.mark_terminal_failure(
            envelope.job_id,
            status=JobStatus.FAILED,
            attempt=attempt,
            error_class=err_cls,
            error_message=str(exc),
            worker_id=wid,
        )
        return {"action": "failed_terminal", "job_id": envelope.job_id, "error_class": err_cls.value}
