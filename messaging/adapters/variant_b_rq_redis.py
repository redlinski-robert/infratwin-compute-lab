"""Variant B - Redis + RQ Adapter & Worker Entrypoint.

Security hardening (Section 29):
RQ defaults to Python `pickle`, which permits arbitrary code execution (CWE-502)
if an attacker can write to Redis. This adapter explicitly enforces
`rq.serializers.JSONSerializer` on BOTH Queue enqueueing and Worker consumption,
eliminating pickle RCE while keeping RQ's native fork-per-job process isolation.
"""
from __future__ import annotations

import os
from typing import Any

import redis
from rq import Queue, Retry, Worker
from rq.command import send_stop_job_command
from rq.serializers import JSONSerializer

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_sync
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.router import BASIC_QUEUES, EXTENDED_QUEUES
from messaging.job_manager.store import JobManager

REDIS_URL = os.environ.get("MSGBENCH_REDIS_URL", "redis://:benchredis@redis:6379/0")
ALL_RQ_QUEUES = tuple(dict.fromkeys(BASIC_QUEUES + EXTENDED_QUEUES))


def rq_execute_job(raw_envelope: str) -> dict[str, Any]:
    """Top-level RQ task function (JSON-serializable string argument only)."""
    return execute_envelope_sync(raw_envelope, framework="rq-redis")


class RqRedisAdapter(BrokerAdapter):
    variant_id = "variant_b"

    def __init__(self, jm: JobManager, *, redis_url: str = REDIS_URL) -> None:
        super().__init__(jm)
        self.redis_url = redis_url
        self._redis = redis.Redis.from_url(redis_url)
        self._queues = {
            q: Queue(name=q, connection=self._redis, serializer=JSONSerializer)
            for q in ALL_RQ_QUEUES
        }

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant B - Redis + RQ (JSONSerializer)",
            broker="Redis 7.2 (Lists + Hashes + AOF)",
            framework="RQ 3.0.1",
            publish_durable="native",
            consume_ack="partial_native",
            retry_backoff="native",
            dead_letter="native",
            cancellation="partial_native",
            priority_queues="native",
            delayed_jobs="native",
            crash_recovery="partial_native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="adapter_code",
            adapter_loc=120,
            notes=(
                "Enforces JSONSerializer instead of default pickle (CWE-502 mitigation). "
                "Default Worker forks a fresh work-horse process per job: strong memory/kill isolation, "
                "but destroys process-local Prepared Model Cache between jobs! Native ordered queue polling "
                "provides strict priority queues; FailedJobRegistry acts as DLQ; send_stop_job_command sends SIGKILL/SIGTERM."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        env = envelope.model_copy(update={"execution_framework": "rq-redis"})
        created = self.jm.create_job(env)
        if not created:
            return env.job_id
        raw = serialize_envelope(env)
        q = self._queues.get(env.queue, self._queues["simulation"])
        retry_cfg = Retry(max=max(1, env.resource_limits.max_retries), interval=[1, 2, 4])
        if delay_ms > 0:
            from datetime import timedelta

            q.enqueue_in(
                timedelta(milliseconds=delay_ms),
                rq_execute_job,
                raw,
                job_id=env.job_id,
                job_timeout=int(max(5, env.resource_limits.timeout_s)),
                retry=retry_cfg,
                failure_ttl=3600,
                result_ttl=60,
            )
        else:
            q.enqueue(
                rq_execute_job,
                raw,
                job_id=env.job_id,
                job_timeout=int(max(5, env.resource_limits.timeout_s)),
                retry=retry_cfg,
                failure_ttl=3600,
                result_ttl=60,
            )
        self.jm.mark_queued(env.job_id, framework="rq-redis")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        q = self._queues.get(queue, self._queues["simulation"])
        q.enqueue(rq_execute_job, raw_payload, failure_ttl=600, result_ttl=60)

    def cancel(self, job_id: str) -> bool:
        ok = self.jm.request_cancel(job_id)
        try:
            send_stop_job_command(self._redis, job_id)
        except Exception:
            pass
        return ok

    def get_queue_depth(self) -> dict[str, int]:
        return {q: len(queue) for q, queue in self._queues.items() if len(queue) > 0}

    def healthcheck(self) -> dict[str, Any]:
        pong = self._redis.ping()
        info = self._redis.info("memory")
        return {"ok": bool(pong), "used_memory_bytes": int(info.get("used_memory", 0))}

    def close(self) -> None:
        self._redis.close()


def _on_work_horse_killed(job, retpid, ret_val, rusage) -> None:
    """Called by RQ parent worker immediately after work-horse process exits abnormally (e.g., SIGKILL cancel)."""
    try:
        from messaging.adapters.worker_exec import get_worker_jm, worker_identity
        from messaging.contracts.models import ErrorClass, JobStatus

        jm = get_worker_jm()
        if jm.is_cancelled(job.id):
            jm.mark_terminal_failure(
                job.id,
                status=JobStatus.CANCELLED,
                attempt=1,
                error_class=ErrorClass.CANCELLED,
                error_message=f"RQ work-horse terminated on cancel (ret_val={ret_val})",
                worker_id=worker_identity("rq-redis"),
            )
    except Exception:
        pass


def run_worker_main() -> None:
    """Launch hardened RQ worker polling queues in strict priority order."""
    conn = redis.Redis.from_url(REDIS_URL)
    queue_names = os.environ.get("MSGBENCH_RQ_QUEUES", "interactive,simulation,io,maintenance").split(",")
    queues = [Queue(name=q.strip(), connection=conn, serializer=JSONSerializer) for q in queue_names if q.strip()]
    worker = Worker(
        queues,
        connection=conn,
        serializer=JSONSerializer,
        maintenance_interval=10,
        work_horse_killed_handler=_on_work_horse_killed,
    )
    worker.work(with_scheduler=True)


if __name__ == "__main__":
    run_worker_main()
