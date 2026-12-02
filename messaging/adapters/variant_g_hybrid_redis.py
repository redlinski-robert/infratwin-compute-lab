"""Variant G - Single Redis + Dramatiq (CPU-bound) + Taskiq (I/O-bound) Hybrid Adapter.

Shares ONE single Redis 7.2 instance with strict keyspace & queue separation:
- Dramatiq namespace:  `msgbench:dramatiq:*` (queues: cpu.interactive, cpu.simulation, cpu.heavy, cpu.precompute)
- Taskiq streams:      `msgbench:taskiq:*`   (streams: io.interactive, io.data_sync, io.integrations, io.maintenance)
  with consumer group: `msgbench_taskiq_g_cg`

All tasks flow through one authoritative PostgreSQL JobManager and static JobRouter,
preventing double-publishing and persisting `execution_framework` in job metadata.
"""
from __future__ import annotations

import os
import time
from typing import Any

import redis

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.variant_a_dramatiq_redis import DramatiqRedisAdapter
from messaging.adapters.variant_c_taskiq_redis import TaskiqRedisStreamAdapter
from messaging.contracts.models import JobEnvelope
from messaging.job_manager.router import JobRouter, VARIANT_G_IO_QUEUES
from messaging.job_manager.store import JobManager

REDIS_URL = os.environ.get("MSGBENCH_REDIS_URL", "redis://:benchredis@redis:6379/0")
G_DRAMATIQ_NAMESPACE = "msgbench:dramatiq"
G_TASKIQ_PREFIX = "msgbench:taskiq"
G_TASKIQ_GROUP = "msgbench_taskiq_g_cg"


class HybridRedisDramatiqTaskiqAdapter(BrokerAdapter):
    variant_id = "variant_g"

    def __init__(
        self,
        jm: JobManager,
        *,
        redis_url: str = REDIS_URL,
        tier: str = "g2",
    ) -> None:
        super().__init__(jm)
        self.tier = tier
        self.variant_id = f"variant_{tier}" if tier in ("g1", "g2", "g3") else "variant_g"
        self.redis_url = redis_url
        self.router = JobRouter(mode="variant_g")
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self._dramatiq = DramatiqRedisAdapter(
            jm,
            redis_url=redis_url,
            namespace=G_DRAMATIQ_NAMESPACE,
            variant_id=f"{self.variant_id}_dramatiq",
        )
        self._taskiq = TaskiqRedisStreamAdapter(
            jm,
            redis_url=redis_url,
            stream_prefix=G_TASKIQ_PREFIX,
            consumer_group=G_TASKIQ_GROUP,
            streams=tuple(f"{G_TASKIQ_PREFIX}:{q}" for q in VARIANT_G_IO_QUEUES),
            variant_id=f"{self.variant_id}_taskiq",
        )
        self.routing_latencies_ms: list[float] = []

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name=f"Variant G ({self.tier.upper()}) - Redis + Dramatiq (CPU) + Taskiq (I/O)",
            broker="Redis 7.2 (Single Shared Instance: Lists/Hashes + Streams + AOF)",
            framework="Dramatiq 2.2.1 (CPU) + Taskiq 0.13.0 / taskiq-redis 1.2.4 (I/O)",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="partial_native",
            cancellation="adapter_code",
            priority_queues="partial_native",
            delayed_jobs="partial_native",
            crash_recovery="native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=340,
            notes=(
                "Specializes CPU workers (Dramatiq processes preserving Prepared Model Cache) and I/O workers "
                "(Taskiq async RedisStreamBroker) on ONE Redis instance with disjoint namespaces. "
                "Requires maintaining 2 task frameworks, 2 retry/DLQ/monitoring models, static router, and "
                "multi-stage handoff orchestration; single Redis remains a shared failure domain."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        t0 = time.perf_counter()
        routed, decision = self.router.apply(envelope)
        # Allow explicit override ONLY for mixed-workload mode benchmarks (all-dramatiq vs all-taskiq vs split)
        override_fw = envelope.execution_parameters.get("_force_framework")
        target_fw = override_fw if override_fw in ("dramatiq", "taskiq") else decision.variant_g_framework

        if target_fw == "dramatiq":
            q = routed.queue if routed.queue.startswith("cpu.") else "cpu.simulation"
            env = routed.model_copy(update={"queue": q, "execution_framework": "dramatiq-redis"})
            self.routing_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            return self._dramatiq.publish(env, delay_ms=delay_ms)

        q = routed.queue if routed.queue.startswith("io.") else "io.integrations"
        env = routed.model_copy(update={"queue": q, "execution_framework": "taskiq-redis-g"})
        self.routing_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        return self._taskiq.publish(env, delay_ms=delay_ms)

    def publish_raw(self, raw_payload: str, queue: str = "cpu.simulation") -> None:
        if queue.startswith("io."):
            self._taskiq.publish_raw(raw_payload, queue=queue)
        else:
            self._dramatiq.publish_raw(raw_payload, queue=queue)

    def check_namespace_isolation(self) -> dict[str, Any]:
        """Inspect live Redis keys to verify zero overlap between Dramatiq and Taskiq namespaces."""
        keys = list(self._redis.scan_iter("*"))
        dramatiq_keys = [k for k in keys if k.startswith(f"{G_DRAMATIQ_NAMESPACE}:")]
        taskiq_keys = [k for k in keys if k.startswith(f"{G_TASKIQ_PREFIX}:")]
        overlap = set(dramatiq_keys).intersection(taskiq_keys)
        other_keys = [k for k in keys if k not in dramatiq_keys and k not in taskiq_keys]
        return {
            "total_keys": len(keys),
            "dramatiq_keys": len(dramatiq_keys),
            "taskiq_keys": len(taskiq_keys),
            "overlapping_keys": len(overlap),
            "other_keys": other_keys[:20],
            "isolated": len(overlap) == 0,
        }

    def get_queue_depth(self) -> dict[str, int]:
        depths = {}
        depths.update(self._dramatiq.get_queue_depth())
        depths.update(self._taskiq.get_queue_depth())
        return depths

    def healthcheck(self) -> dict[str, Any]:
        info_mem = self._redis.info("memory")
        info_clients = self._redis.info("clients")
        info_stats = self._redis.info("stats")
        return {
            "ok": bool(self._redis.ping()),
            "used_memory_bytes": int(info_mem.get("used_memory", 0)),
            "connected_clients": int(info_clients.get("connected_clients", 0)),
            "total_commands_processed": int(info_stats.get("total_commands_processed", 0)),
            "namespace_isolation": self.check_namespace_isolation(),
        }

    def close(self) -> None:
        self._dramatiq.close()
        self._taskiq.close()
        self._redis.close()
