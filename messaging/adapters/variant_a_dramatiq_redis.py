"""Variant A - Redis + Dramatiq Adapter & Actors (also serves A_split control).

Uses Dramatiq 2.2.1 with RedisBroker, password-authenticated Redis 7.2,
JSON-only default encoder (no pickle), explicit error-class retry filter,
and logical queue routing across interactive / simulation / io / maintenance
(plus extended queues when enabled).
"""
from __future__ import annotations

import os
from typing import Any

import dramatiq
import redis
from dramatiq.brokers.redis import RedisBroker
from dramatiq.middleware import AgeLimit, CurrentMessage, Retries, ShutdownNotifications, TimeLimit

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_sync
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.router import BASIC_QUEUES, EXTENDED_QUEUES, VARIANT_G_CPU_QUEUES
from messaging.job_manager.store import JobManager

REDIS_URL = os.environ.get("MSGBENCH_REDIS_URL", "redis://:benchredis@redis:6379/0")
DRAMATIQ_NAMESPACE = os.environ.get("MSGBENCH_DRAMATIQ_NAMESPACE", "dramatiq")


def _should_retry(retries_so_far: int, exc: BaseException) -> bool:
    return isinstance(exc, RetrySignal)


def build_dramatiq_redis_broker(
    *,
    redis_url: str = REDIS_URL,
    namespace: str = DRAMATIQ_NAMESPACE,
) -> RedisBroker:
    broker = RedisBroker(
        url=redis_url,
        namespace=namespace,
        maintenance_chance=10,  # Tuned from default 1000 so low-traffic local-first workers reclaim dead heartbeats promptly
        heartbeat_timeout=8_000,
        dead_message_ttl=3_600_000,
        middleware=[
            AgeLimit(),
            TimeLimit(time_limit=120_000),
            ShutdownNotifications(),
            Retries(
                max_retries=5,
                min_backoff=250,
                max_backoff=10_000,
                retry_when=_should_retry,
            ),
            CurrentMessage(),
        ],
    )
    return broker


broker = build_dramatiq_redis_broker()
dramatiq.set_broker(broker)

ALL_DRAMATIQ_QUEUES = tuple(dict.fromkeys(BASIC_QUEUES + EXTENDED_QUEUES + VARIANT_G_CPU_QUEUES))
ACTORS_BY_QUEUE: dict[str, Any] = {}


def _make_actor(qname: str):
    actor_name = f"exec_{qname.replace('.', '_')}"

    @dramatiq.actor(broker=broker, queue_name=qname, actor_name=actor_name, max_retries=5)
    def _run(raw_envelope: str) -> None:
        execute_envelope_sync(raw_envelope, framework="dramatiq-redis")

    return _run


for _q in ALL_DRAMATIQ_QUEUES:
    ACTORS_BY_QUEUE[_q] = _make_actor(_q)


class DramatiqRedisAdapter(BrokerAdapter):
    variant_id = "variant_a"

    def __init__(
        self,
        jm: JobManager,
        *,
        redis_url: str = REDIS_URL,
        namespace: str = DRAMATIQ_NAMESPACE,
        variant_id: str = "variant_a",
    ) -> None:
        super().__init__(jm)
        self.variant_id = variant_id
        self.redis_url = redis_url
        self.namespace = namespace
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True)
        # Ensure broker uses requested namespace if custom (e.g. Variant G)
        if namespace == DRAMATIQ_NAMESPACE and redis_url == REDIS_URL:
            self._broker = broker
            self._actors = ACTORS_BY_QUEUE
        else:
            self._broker = build_dramatiq_redis_broker(redis_url=redis_url, namespace=namespace)
            self._actors = {}
            for q in ALL_DRAMATIQ_QUEUES:
                aname = f"exec_{q.replace('.', '_')}"

                @dramatiq.actor(broker=self._broker, queue_name=q, actor_name=aname, max_retries=5)
                def _a(raw_envelope: str) -> None:
                    execute_envelope_sync(raw_envelope, framework=f"dramatiq-redis:{namespace}")

                self._actors[q] = _a

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant A - Redis + Dramatiq" if self.variant_id == "variant_a" else "Variant A_split - Redis + Dramatiq (Split CPU/IO Pools)",
            broker="Redis 7.2 (Lists + Hashes + AOF)",
            framework="Dramatiq 2.2.1",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="native",
            cancellation="adapter_code",
            priority_queues="partial_native",
            delayed_jobs="native",
            crash_recovery="native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=135,
            notes=(
                "JSON-only default serialization; native RedisBroker heartbeat reclaim & dead-message TTL; "
                "priorities use multiple logical queues + priority actor param; cooperative cancel via PG flag."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        env = envelope.model_copy(update={"execution_framework": "dramatiq-redis"})
        created = self.jm.create_job(env)
        if not created:
            return env.job_id
        raw = serialize_envelope(env)
        q = env.queue if env.queue in self._actors else "simulation"
        actor = self._actors[q]
        if delay_ms > 0:
            actor.send_with_options(args=(raw,), delay=delay_ms)
        else:
            actor.send(raw)
        self.jm.mark_queued(env.job_id, framework="dramatiq-redis")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        q = queue if queue in self._actors else "simulation"
        self._actors[q].send(raw_payload)

    def get_queue_depth(self) -> dict[str, int]:
        depths: dict[str, int] = {}
        for q in ALL_DRAMATIQ_QUEUES:
            llen = int(self._redis.llen(f"{self.namespace}:{q}"))
            if llen > 0:
                depths[q] = llen
        return depths

    def healthcheck(self) -> dict[str, Any]:
        pong = self._redis.ping()
        info = self._redis.info("memory")
        return {
            "ok": bool(pong),
            "used_memory_bytes": int(info.get("used_memory", 0)),
            "maxmemory_policy": self._redis.config_get("maxmemory-policy").get("maxmemory-policy"),
        }

    def close(self) -> None:
        self._redis.close()
