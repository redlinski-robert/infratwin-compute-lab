"""Pluggable Topology Broker Adapters for MSG-BENCH-02.

Supports all 11 topology variants + controls behind one common broker-independent interface:
- `DramatiqRedisTopoAdapter`: A0, A_split, A1, B1, B3 (namespace + ACL), B3_db, V1 (Valkey)
- `DramatiqRabbitmqTopoAdapter`: C0 (single vhost), C1 (per-env/tenant vhosts), C2 remote, E1 remote
- `TaskiqNatsTopoAdapter`: D0 (single account), D1 (LOCAL/REMOTE/ORG_A NATS Accounts)
- `LocalAutonomousAdapter`: client-side local Redis/Valkey/RabbitMQ + LocalRuntimeStore (offline-capable!)
- `HybridTopologyAdapter`: composes independent Local and Remote adapters (B2, C2, E1) with strict
  ZERO-silent-fallback enforcement (G-13).
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from abc import ABC, abstractmethod
from typing import Any

import dramatiq
import httpx
import redis

from topology.adapters.dramatiq_worker_app import build_topo_dramatiq_broker
from topology.adapters.nats_worker_app import build_topo_nats_broker
from topology.contracts import (
    ExecutionTarget,
    SyncState,
    TopologyJobEnvelope,
    serialize_topo_envelope,
)
from topology.store import LocalRuntimeStore, TopologyJobManager


class TopologyBrokerAdapter(ABC):
    variant_id: str

    def __init__(self, jm: TopologyJobManager | None = None) -> None:
        self.jm = jm

    @abstractmethod
    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        """Persist job (outbox) and enqueue onto the configured broker."""

    def publish_raw(self, raw_payload: str, queue: str) -> None:
        raise NotImplementedError

    def cancel(self, job_id: str) -> bool:
        if self.jm is not None:
            return self.jm.request_cancel(job_id)
        return False

    def healthcheck(self) -> dict[str, Any]:
        return {"ok": True}

    def close(self) -> None:
        return None


class DramatiqRedisTopoAdapter(TopologyBrokerAdapter):
    """Dramatiq 2.2.1 over Redis 7.2 / Valkey 7.2.11 with configurable namespace, ACL URL, and maintenance."""

    def __init__(
        self,
        jm: TopologyJobManager | None,
        *,
        redis_url: str,
        namespace: str = "dramatiq",
        maintenance_chance: int = 100_000,
        heartbeat_timeout_ms: int = 5_000,
        variant_id: str = "A1",
        framework_label: str = "dramatiq-redis",
    ) -> None:
        super().__init__(jm)
        self.variant_id = variant_id
        self.redis_url = redis_url
        self.namespace = namespace
        self.framework_label = framework_label
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=5.0)
        self._broker = build_topo_dramatiq_broker(
            broker_type="redis",
            broker_url=redis_url,
            namespace=namespace,
            maintenance_chance=maintenance_chance,
            heartbeat_timeout_ms=heartbeat_timeout_ms,
        )
        self._actors: dict[str, Any] = {}

    def _actor_for_queue(self, qname: str) -> Any:
        if qname not in self._actors:
            aname = f"topo_exec_{qname.replace('.', '_').replace('-', '_')}"

            @dramatiq.actor(broker=self._broker, queue_name=qname, actor_name=aname, max_retries=5)
            def _stub(raw_envelope: str) -> None:  # pragma: no cover
                return None

            self._actors[qname] = _stub
        return self._actors[qname]

    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        env = envelope.model_copy(update={"execution_framework": self.framework_label})
        if self.jm is not None:
            created, _ = self.jm.create_job_with_outbox(
                env,
                target_broker=self.framework_label,
                create_lease=create_lease,
                fail_after_db_before_publish=fail_after_db_before_publish,
            )
            if not created:
                return env.job_id
            if fail_after_db_before_publish:
                return env.job_id
        raw = serialize_topo_envelope(env)
        if create_lease:
            # Gateway-mediated central broker queue (B1/B3): persist thin dispatch token on central Redis per-device queue
            # so central broker health, memory policy (noeviction), and queue-count overhead genuinely apply!
            dev_q_key = f"{self.namespace}:local.dev.{env.device_id}.{env.queue}"
            self._redis.rpush(dev_q_key, env.job_id)
            if self._redis.llen(dev_q_key) > 500:
                self._redis.lpop(dev_q_key)
        else:
            self._actor_for_queue(env.queue).send(raw)
        if self.jm is not None:
            self.jm.mark_outbox_published(env.job_id, framework=self.framework_label)
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str) -> None:
        self._actor_for_queue(queue).send(raw_payload)

    def republish_from_outbox(self, envelope: TopologyJobEnvelope) -> None:
        raw = serialize_topo_envelope(envelope)
        self._actor_for_queue(envelope.queue).send(raw)
        if self.jm is not None:
            self.jm.mark_outbox_published(envelope.job_id, framework=self.framework_label)

    def healthcheck(self) -> dict[str, Any]:
        try:
            pong = self._redis.ping()
            return {"ok": bool(pong), "namespace": self.namespace}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def close(self) -> None:
        try:
            self._redis.close()
        except Exception:
            pass
        try:
            self._broker.close()
        except Exception:
            pass


class DramatiqRabbitmqTopoAdapter(TopologyBrokerAdapter):
    """Dramatiq 2.2.1 over RabbitMQ 3.13 with publisher confirms, durable queues & scoped vhost."""

    def __init__(
        self,
        jm: TopologyJobManager | None,
        *,
        amqp_url: str,
        mgmt_url: str = "http://rabbitmq-central:15672/api",
        mgmt_auth: tuple[str, str] = ("bench", "topoamqp"),
        variant_id: str = "C1",
        framework_label: str = "dramatiq-rabbitmq",
    ) -> None:
        super().__init__(jm)
        self.variant_id = variant_id
        self.amqp_url = amqp_url
        self.mgmt_url = mgmt_url
        self.mgmt_auth = mgmt_auth
        self.framework_label = framework_label
        self._broker = build_topo_dramatiq_broker(broker_type="rabbitmq", broker_url=amqp_url)
        self._actors: dict[str, Any] = {}

    def _actor_for_queue(self, qname: str) -> Any:
        if qname not in self._actors:
            aname = f"topo_exec_{qname.replace('.', '_').replace('-', '_')}"

            @dramatiq.actor(broker=self._broker, queue_name=qname, actor_name=aname, max_retries=5)
            def _stub(raw_envelope: str) -> None:  # pragma: no cover
                return None

            self._actors[qname] = _stub
        return self._actors[qname]

    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        env = envelope.model_copy(update={"execution_framework": self.framework_label})
        if self.jm is not None:
            created, _ = self.jm.create_job_with_outbox(
                env,
                target_broker=self.framework_label,
                create_lease=create_lease,
                fail_after_db_before_publish=fail_after_db_before_publish,
            )
            if not created or fail_after_db_before_publish:
                return env.job_id
        raw = serialize_topo_envelope(env)
        if create_lease:
            # Gateway-mediated central RabbitMQ queue check/publish so AMQP confirms & memory/disk alarms apply
            self._actor_for_queue(f"lease.{env.queue}").send_with_options(
                args=(env.job_id,),
                broker_priority=min(10, max(0, env.priority)),
            )
        else:
            self._actor_for_queue(env.queue).send_with_options(
                args=(raw,),
                broker_priority=min(10, max(0, env.priority)),
            )
        if self.jm is not None:
            self.jm.mark_outbox_published(env.job_id, framework=self.framework_label)
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str) -> None:
        self._actor_for_queue(queue).send(raw_payload)

    def republish_from_outbox(self, envelope: TopologyJobEnvelope) -> None:
        raw = serialize_topo_envelope(envelope)
        self._actor_for_queue(envelope.queue).send(raw)
        if self.jm is not None:
            self.jm.mark_outbox_published(envelope.job_id, framework=self.framework_label)

    def healthcheck(self) -> dict[str, Any]:
        try:
            with httpx.Client(timeout=3.0, auth=self.mgmt_auth) as client:
                r = client.get(f"{self.mgmt_url}/overview")
                return {"ok": r.status_code == 200, "version": r.json().get("rabbitmq_version")}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def close(self) -> None:
        try:
            self._broker.close()
        except Exception:
            pass


class TaskiqNatsTopoAdapter(TopologyBrokerAdapter):
    """NATS 2.11 JetStream + Taskiq 0.13 adapter supporting isolated NATS Accounts (D1) & D0."""

    def __init__(
        self,
        jm: TopologyJobManager | None,
        *,
        nats_url: str,
        user: str = "",
        password: str = "",
        stream_name: str = "TOPO_REMOTE_JS",
        subject_prefix: str = "topo.remote",
        variant_id: str = "D1",
    ) -> None:
        super().__init__(jm)
        self.variant_id = variant_id
        self.nats_url = nats_url
        self.stream_name = stream_name
        self.subject_prefix = subject_prefix
        self.framework_label = f"taskiq-nats-{stream_name.lower()}"
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._loop_thread.start()
        self._init_lock = threading.Lock()
        self._brokers = {
            lane: build_topo_nats_broker(
                nats_url=nats_url,
                user=user,
                password=password,
                stream_name=stream_name,
                subject_prefix=subject_prefix,
                lane=lane,
            )
            for lane in ("interactive", "cpu_heavy", "io")
        }
        self._tasks: dict[str, Any] = {}
        for lane, br in self._brokers.items():
            @br.task(task_name=f"topo_nats_{lane}")
            async def _stub(raw_envelope: str) -> dict[str, Any]:  # pragma: no cover
                return {}

            self._tasks[lane] = _stub
        self._started = False

    def _submit(self, coro: Any, timeout: float = 20.0) -> Any:
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return fut.result(timeout=timeout)

    def _ensure_started(self) -> None:
        if self._started:
            return
        with self._init_lock:
            if self._started:
                return

            async def _up() -> None:
                for b in self._brokers.values():
                    await b.client.connect(b.servers, **b.connection_kwargs)
                    b.js = b.client.jetstream()
                    if b.stream_config.name is None:
                        b.stream_config.name = b.stream_name
                    if not b.stream_config.subjects:
                        b.stream_config.subjects = [b.subject]
                    await b._add_or_reuse_stream()

            self._submit(_up(), timeout=20.0)
            self._started = True

    def _lane_for_queue(self, qname: str) -> str:
        if "interactive" in qname:
            return "interactive"
        if "io" in qname or "maintenance" in qname:
            return "io"
        return "cpu_heavy"

    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        self._ensure_started()
        env = envelope.model_copy(update={"execution_framework": self.framework_label})
        if self.jm is not None:
            created, _ = self.jm.create_job_with_outbox(
                env,
                target_broker=self.framework_label,
                create_lease=create_lease,
                fail_after_db_before_publish=fail_after_db_before_publish,
            )
            if not created or fail_after_db_before_publish:
                return env.job_id
        raw = serialize_topo_envelope(env)
        if not create_lease:
            lane = self._lane_for_queue(env.queue)
            self._submit(self._tasks[lane].kiq(raw), timeout=20.0)
        if self.jm is not None:
            self.jm.mark_outbox_published(env.job_id, framework=self.framework_label)
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str) -> None:
        self._ensure_started()
        lane = self._lane_for_queue(queue)
        self._submit(self._tasks[lane].kiq(raw_payload), timeout=20.0)

    def close(self) -> None:
        if self._started:
            async def _down() -> None:
                for b in self._brokers.values():
                    try:
                        await b.client.drain()
                    except Exception:
                        try:
                            await b.client.close()
                        except Exception:
                            pass
                await asyncio.sleep(0.05)

            try:
                self._submit(_down(), timeout=10.0)
            except Exception:
                pass
            self._started = False
        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=2.0)
            self._loop.close()
        except Exception:
            pass


class LocalAutonomousAdapter(TopologyBrokerAdapter):
    """Client-side Autonomous Local Broker Adapter (B2, C2, E1) - 100% offline capable!"""

    def __init__(
        self,
        local_store: LocalRuntimeStore,
        local_broker_adapter: TopologyBrokerAdapter,
        *,
        variant_id: str,
    ) -> None:
        super().__init__(jm=None)
        self.variant_id = variant_id
        self.local_store = local_store
        self.local_broker = local_broker_adapter

    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        if envelope.execution_target_requested != ExecutionTarget.LOCAL:
            raise PermissionError("LocalAutonomousAdapter refuses non-local execution_target")
        env = envelope.model_copy(update={"sync_state": SyncState.PENDING_SYNC})
        created = self.local_store.create_local_job(env)
        if not created:
            return env.job_id
        if fail_after_db_before_publish:
            return env.job_id
        self.local_broker.publish(env)
        return env.job_id

    def cancel(self, job_id: str) -> bool:
        return self.local_store.request_cancel(job_id)

    def healthcheck(self) -> dict[str, Any]:
        return self.local_broker.healthcheck()

    def close(self) -> None:
        self.local_broker.close()


class HybridTopologyAdapter(TopologyBrokerAdapter):
    """Dispatches LOCAL jobs to LocalAutonomousAdapter and REMOTE jobs to RemoteBrokerAdapter.

    Strictly enforces G-13 (ZERO unauthorized silent fallback between Local and Remote!).
    """

    def __init__(
        self,
        *,
        local_adapter: TopologyBrokerAdapter | None,
        remote_adapter: TopologyBrokerAdapter | None,
        variant_id: str,
    ) -> None:
        super().__init__(jm=remote_adapter.jm if remote_adapter else None)
        self.variant_id = variant_id
        self.local_adapter = local_adapter
        self.remote_adapter = remote_adapter

    def publish(
        self,
        envelope: TopologyJobEnvelope,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        if envelope.execution_target_requested == ExecutionTarget.LOCAL:
            if self.local_adapter is None:
                raise RuntimeError("Local adapter unavailable; silent fallback to Remote is forbidden (G-13)")
            return self.local_adapter.publish(
                envelope,
                create_lease=create_lease,
                fail_after_db_before_publish=fail_after_db_before_publish,
            )
        if self.remote_adapter is None:
            raise RuntimeError("Remote Computing unavailable; silent fallback to Local is forbidden (G-13)")
        return self.remote_adapter.publish(
            envelope,
            create_lease=False,
            fail_after_db_before_publish=fail_after_db_before_publish,
        )

    def close(self) -> None:
        if self.local_adapter:
            self.local_adapter.close()
        if self.remote_adapter:
            self.remote_adapter.close()
