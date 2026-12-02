"""Variant C - Redis Streams + Taskiq Adapter & Tasks (also reused by Variant G I/O pool).

Uses Taskiq 0.13.0 with durable taskiq-redis 1.2.4 RedisStreamBroker (XADD /
XREADGROUP / XACK / XAUTOCLAIM), NEVER ephemeral Pub/Sub.
"""
from __future__ import annotations

import asyncio
import os
from typing import Any

import redis
from taskiq.middlewares import SmartRetryMiddleware
from taskiq_redis import RedisStreamBroker

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_async
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.router import BASIC_QUEUES, EXTENDED_QUEUES, VARIANT_G_IO_QUEUES
from messaging.job_manager.store import JobManager

REDIS_URL = os.environ.get("MSGBENCH_REDIS_URL", "redis://:benchredis@redis:6379/0")
STREAM_PREFIX = os.environ.get("MSGBENCH_TASKIQ_PREFIX", "taskiq:stream")
CONSUMER_GROUP = os.environ.get("MSGBENCH_TASKIQ_GROUP", "msgbench_taskiq_cg")
OFFLOAD_CPU = os.environ.get("MSGBENCH_TASKIQ_OFFLOAD_CPU", "0") == "1"
STAGE2_ENABLED = os.environ.get("MSGBENCH_VARIANT_G_STAGE2", "0") == "1"

# Determine which streams this worker/broker binds to
_MODE = os.environ.get("MSGBENCH_TASKIQ_MODE", "standard")
if _MODE == "variant_g":
    _STREAMS = tuple(f"{STREAM_PREFIX}:{q}" for q in VARIANT_G_IO_QUEUES)
else:
    _STREAMS = tuple(f"{STREAM_PREFIX}:{q}" for q in dict.fromkeys(BASIC_QUEUES + EXTENDED_QUEUES))


def build_taskiq_redis_broker(
    *,
    redis_url: str = REDIS_URL,
    streams: tuple[str, ...] = _STREAMS,
    consumer_group: str = CONSUMER_GROUP,
) -> RedisStreamBroker:
    primary = streams[0]
    additional = {s: ">" for s in streams[1:]}
    brk = RedisStreamBroker(
        url=redis_url,
        queue_name=primary,
        additional_streams=additional,
        consumer_group_name=consumer_group,
        mkstream=True,
        xread_block=500,
        idle_timeout=5_000,  # 5s PEL idle threshold for XAUTOCLAIM crash recovery
        unacknowledged_batch_size=50,
        xread_count=16,
    ).with_middlewares(
        SmartRetryMiddleware(
            default_retry_count=3,
            default_retry_label=True,
            default_delay=0.4,
            use_delay_exponent=True,
            use_jitter=False,
            types_of_exceptions=(RetrySignal,),
        )
    )
    return brk


broker = build_taskiq_redis_broker()


def _stage2_to_dramatiq(s2_env: JobEnvelope) -> None:
    """Variant G handoff: enqueue Stage 2 CPU job onto Dramatiq RedisBroker."""
    from messaging.adapters.variant_a_dramatiq_redis import DramatiqRedisAdapter
    from messaging.adapters.worker_exec import get_worker_jm
    from messaging.job_manager.router import JobRouter

    jm = get_worker_jm()
    router = JobRouter(mode="variant_g")
    routed, _ = router.apply(s2_env)
    ns = os.environ.get("MSGBENCH_DRAMATIQ_NAMESPACE", "msgbench:dramatiq")
    adapter = DramatiqRedisAdapter(jm, redis_url=REDIS_URL, namespace=ns)
    try:
        adapter.publish(routed)
    finally:
        adapter.close()


@broker.task(task_name="msgbench_taskiq_exec")
async def taskiq_redis_exec(raw_envelope: str) -> dict[str, Any]:
    dispatcher = _stage2_to_dramatiq if STAGE2_ENABLED else None
    fw = "taskiq-redis-g" if _MODE == "variant_g" else "taskiq-redis"
    return await execute_envelope_async(
        raw_envelope,
        framework=fw,
        stage2_dispatcher=dispatcher,
        offload_cpu_to_thread=OFFLOAD_CPU,
    )


class TaskiqRedisStreamAdapter(BrokerAdapter):
    variant_id = "variant_c"

    def __init__(
        self,
        jm: JobManager,
        *,
        redis_url: str = REDIS_URL,
        stream_prefix: str = STREAM_PREFIX,
        consumer_group: str = CONSUMER_GROUP,
        streams: tuple[str, ...] | None = None,
        variant_id: str = "variant_c",
    ) -> None:
        super().__init__(jm)
        self.variant_id = variant_id
        self.redis_url = redis_url
        self.stream_prefix = stream_prefix
        self.consumer_group = consumer_group
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self._streams = streams or tuple(
            f"{stream_prefix}:{q}" for q in dict.fromkeys(BASIC_QUEUES + EXTENDED_QUEUES)
        )
        self._broker = build_taskiq_redis_broker(
            redis_url=redis_url,
            streams=self._streams,
            consumer_group=consumer_group,
        )
        self._started = False
        self._loop = asyncio.new_event_loop()

        @self._broker.task(task_name="msgbench_taskiq_exec")
        async def _client_stub(raw_envelope: str) -> dict[str, Any]:  # pragma: no cover
            return {}

        self._task = _client_stub

    def _ensure_started(self) -> None:
        if not self._started:
            self._loop.run_until_complete(self._broker.startup())
            self._started = True

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant C - Redis Streams + Taskiq",
            broker="Redis 7.2 (Streams + Consumer Groups + AOF)",
            framework="Taskiq 0.13.0 + taskiq-redis 1.2.4",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="adapter_code",
            cancellation="adapter_code",
            priority_queues="partial_native",
            delayed_jobs="adapter_code",
            crash_recovery="native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=160,
            notes=(
                "Uses durable RedisStreamBroker (XADD/XREADGROUP/XACK/XAUTOCLAIM). Native FastAPI DI via taskiq-fastapi. "
                "Single-process asyncio loop excels at high-concurrency async I/O, but synchronous CPU compute blocks "
                "the event loop unless offloaded via thread/process pool. No native DLQ (terminal failures recorded in PG)."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        self._ensure_started()
        env = envelope.model_copy(update={"execution_framework": "taskiq-redis"})
        created = self.jm.create_job(env)
        if not created:
            return env.job_id
        raw = serialize_envelope(env)
        stream_name = f"{self.stream_prefix}:{env.queue}"
        if stream_name not in self._streams:
            stream_name = self._streams[0]

        async def _kick() -> None:
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
            await self._task.kicker().with_labels(queue_name=stream_name).kiq(raw)

        self._loop.run_until_complete(_kick())
        self.jm.mark_queued(env.job_id, framework="taskiq-redis")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        self._ensure_started()
        stream_name = f"{self.stream_prefix}:{queue}"
        if stream_name not in self._streams:
            stream_name = self._streams[0]
        self._loop.run_until_complete(
            self._task.kicker().with_labels(queue_name=stream_name).kiq(raw_payload)
        )

    def get_queue_depth(self) -> dict[str, int]:
        depths: dict[str, int] = {}
        for s in self._streams:
            try:
                info = self._redis.xpending(s, self.consumer_group)
                pending = int(info.get("pending", 0)) if isinstance(info, dict) else 0
                xlen = int(self._redis.xlen(s))
                if pending > 0 or xlen > 0:
                    depths[s] = pending
            except Exception:
                pass
        return depths

    def healthcheck(self) -> dict[str, Any]:
        pong = self._redis.ping()
        info = self._redis.info("memory")
        return {"ok": bool(pong), "used_memory_bytes": int(info.get("used_memory", 0))}

    def close(self) -> None:
        if self._started:
            try:
                self._loop.run_until_complete(self._broker.shutdown())
            except Exception:
                pass
            self._started = False
        self._loop.close()
        self._redis.close()
