"""Parameterized Dramatiq 2.2.1 Worker Entrypoint for ALL Dramatiq Topologies.

Serves A0, A_split, A1, B1, B2, B3, C0, C1, C2, E1, and V1 (Valkey) via env configuration:
- TOPO_BROKER_TYPE: "redis" | "rabbitmq"
- TOPO_BROKER_URL: Redis/Valkey or AMQP URL (including ACL credentials or vhost)
- TOPO_DRAMATIQ_NAMESPACE: Redis/Valkey key namespace (e.g. "dramatiq", "infratwin.local", "infratwin.remote")
- TOPO_MAINTENANCE_CHANCE: integer out of 1_000_000 (verified in dramatiq/brokers/redis.py:36!)
- TOPO_HEARTBEAT_TIMEOUT_MS: dead-worker reclaim threshold in ms
- TOPO_EXEC_ROLE: "central_local" | "central_remote" | "local_autonomous"
- TOPO_DEVICE_ID: bound client device_id (for local roles)
- TOPO_LOCAL_DB_PATH: SQLite path for local_autonomous mode (B2, C2, E1)
- TOPO_QUEUES: comma-separated queue names registered on this broker
- dramatiq_queue_prefetch: LOWERCASE native Dramatiq env var (verified in dramatiq/worker.py:50!)
"""
from __future__ import annotations

import os
from typing import Any

import dramatiq
from dramatiq.brokers.rabbitmq import RabbitmqBroker
from dramatiq.brokers.redis import RedisBroker
from dramatiq.middleware import AgeLimit, CurrentMessage, Retries, ShutdownNotifications, TimeLimit

from topology.adapters.exec_kernel import (
    TopoRetrySignal,
    execute_topology_job_central_sync,
    execute_topology_job_local_autonomous_sync,
)
from topology.contracts import ExecutionTarget

BROKER_TYPE = os.environ.get("TOPO_BROKER_TYPE", "redis").lower()
BROKER_URL = os.environ.get("TOPO_BROKER_URL", "redis://:toporedis@redis-central:6379/0")
NAMESPACE = os.environ.get("TOPO_DRAMATIQ_NAMESPACE", "dramatiq")
MAINTENANCE_CHANCE = int(os.environ.get("TOPO_MAINTENANCE_CHANCE", "100000"))  # 10% out of 1,000,000
HEARTBEAT_TIMEOUT_MS = int(os.environ.get("TOPO_HEARTBEAT_TIMEOUT_MS", "5000"))
EXEC_ROLE = os.environ.get("TOPO_EXEC_ROLE", "central_remote")
DEVICE_ID = os.environ.get("TOPO_DEVICE_ID", "dev-01")
LOCAL_DB_PATH = os.environ.get("TOPO_LOCAL_DB_PATH", "/tmp/local_runtime.sqlite")
FRAMEWORK_LABEL = os.environ.get("TOPO_FRAMEWORK_LABEL", f"dramatiq-{BROKER_TYPE}")

DEFAULT_QUEUES = (
    "interactive,simulation,cpu.heavy,io,maintenance,"
    "local.interactive,local.cpu.heavy,local.io,local.maintenance,"
    "remote.interactive,remote.cpu.heavy,remote.io,remote.maintenance"
)
RAW_QUEUES = os.environ.get("TOPO_QUEUES", DEFAULT_QUEUES)
REGISTERED_QUEUES = tuple(dict.fromkeys(q.strip() for q in RAW_QUEUES.split(",") if q.strip()))


def _should_retry(retries_so_far: int, exc: BaseException) -> bool:
    return isinstance(exc, TopoRetrySignal)


class TunablePollRedisBroker(RedisBroker):
    """RedisBroker allowing explicit cap on `_RedisConsumer` empty-queue polling backoff (ms).

    When `TOPO_REDIS_MAX_POLL_MS` is 0/unset, behaves identically to stock Dramatiq 2.2.1
    (`max_backoff=worker_timeout=1000ms`). When set (e.g. 25 ms on dedicated `interactive`
    workers), caps idle poll sleep without affecting `cpu.heavy` or `io` pools.
    """

    def consume(self, queue_name: str, prefetch: int = 1, timeout: int = 5000):  # type: ignore[override]
        cap_ms = int(os.environ.get("TOPO_REDIS_MAX_POLL_MS", "0"))
        if cap_ms > 0:
            timeout = min(timeout, cap_ms)
        return super().consume(queue_name, prefetch=prefetch, timeout=timeout)


def build_topo_dramatiq_broker(
    *,
    broker_type: str = BROKER_TYPE,
    broker_url: str = BROKER_URL,
    namespace: str = NAMESPACE,
    maintenance_chance: int = MAINTENANCE_CHANCE,
    heartbeat_timeout_ms: int = HEARTBEAT_TIMEOUT_MS,
) -> Any:
    mw = [
        AgeLimit(),
        TimeLimit(time_limit=120_000),
        ShutdownNotifications(),
        Retries(
            max_retries=5,
            min_backoff=200,
            max_backoff=8_000,
            retry_when=_should_retry,
        ),
        CurrentMessage(),
    ]
    if broker_type == "rabbitmq":
        return RabbitmqBroker(
            url=broker_url,
            confirm_delivery=True,
            max_priority=10,
            middleware=mw,
        )
    return TunablePollRedisBroker(
        url=broker_url,
        namespace=namespace,
        maintenance_chance=maintenance_chance,
        heartbeat_timeout=heartbeat_timeout_ms,
        dead_message_ttl=3_600_000,
        middleware=mw,
    )


broker = build_topo_dramatiq_broker()
dramatiq.set_broker(broker)

ACTORS_BY_QUEUE: dict[str, Any] = {}


def _make_actor(qname: str):
    actor_name = f"topo_exec_{qname.replace('.', '_').replace('-', '_')}"

    @dramatiq.actor(broker=broker, queue_name=qname, actor_name=actor_name, max_retries=5)
    def _run(raw_envelope: str) -> None:
        if EXEC_ROLE == "local_autonomous":
            execute_topology_job_local_autonomous_sync(
                raw_envelope,
                framework=FRAMEWORK_LABEL,
                local_db_path=LOCAL_DB_PATH,
                device_id=DEVICE_ID,
            )
        elif EXEC_ROLE == "central_local":
            execute_topology_job_central_sync(
                raw_envelope,
                framework=FRAMEWORK_LABEL,
                actual_target=ExecutionTarget.LOCAL,
                actual_device_id=DEVICE_ID,
            )
        else:
            execute_topology_job_central_sync(
                raw_envelope,
                framework=FRAMEWORK_LABEL,
                actual_target=ExecutionTarget.REMOTE,
            )

    return _run


for _q in REGISTERED_QUEUES:
    ACTORS_BY_QUEUE[_q] = _make_actor(_q)
