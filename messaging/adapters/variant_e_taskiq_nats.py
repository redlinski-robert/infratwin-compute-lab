"""Variant E - NATS JetStream (Single Node, File Storage) + Taskiq Adapter & Tasks.

Uses NATS 2.11 JetStream with durable file-backed stream (RetentionPolicy.WORK_QUEUE),
explicit ACK durable pull consumers (AckPolicy.EXPLICIT, ack_wait=5s), and
taskiq-nats 0.7.0 PullBasedJetStreamBroker.

Honest framework gap documented (Section 5 & 8):
taskiq-nats 0.7.0 PullBasedJetStreamBroker binds each broker instance to a single
subject. To provide priority queue isolation (interactive vs standard), this adapter
uses two filtered pull consumers on the same JetStream stream (msgbench.tasks.interactive
and msgbench.tasks.default), accounted transparently in adapter LOC.
"""
from __future__ import annotations

import asyncio
import os
from typing import Any

import httpx
from nats.js.api import AckPolicy, ConsumerConfig, RetentionPolicy, StorageType, StreamConfig
from taskiq.middlewares import SmartRetryMiddleware
from taskiq_nats import PullBasedJetStreamBroker

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_async
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.store import JobManager

NATS_URL = os.environ.get("MSGBENCH_NATS_URL", "nats://nats:4222")
NATS_MON_URL = os.environ.get("MSGBENCH_NATS_MON_URL", "http://nats:8222")
STREAM_NAME = "MSGBENCH_JS"
OFFLOAD_CPU = os.environ.get("MSGBENCH_TASKIQ_OFFLOAD_CPU", "0") == "1"


def build_nats_broker(
    *,
    nats_url: str = NATS_URL,
    subject: str = "msgbench.tasks.default",
    durable: str = "msgbench_default_pull",
) -> PullBasedJetStreamBroker:
    stream_cfg = StreamConfig(
        name=STREAM_NAME,
        subjects=["msgbench.tasks.>"],
        storage=StorageType.FILE,
        retention=RetentionPolicy.WORK_QUEUE,
        max_msgs=200_000,
        max_bytes=256 * 1024 * 1024,
    )
    consumer_cfg = ConsumerConfig(
        durable_name=durable,
        filter_subject=subject,
        ack_policy=AckPolicy.EXPLICIT,
        ack_wait=6.0,  # 6s explicit ack wait for timely crash redelivery
        max_deliver=5,
        max_ack_pending=64,
    )
    return PullBasedJetStreamBroker(
        servers=[nats_url],
        subject=subject,
        stream_name=STREAM_NAME,
        durable=durable,
        stream_config=stream_cfg,
        consumer_config=consumer_cfg,
        pull_consume_batch=4,
        pull_consume_timeout=1.0,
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


# Default worker broker & interactive worker broker sharing MSGBENCH_JS stream
broker = build_nats_broker(subject="msgbench.tasks.default", durable="msgbench_default_pull")
interactive_broker = build_nats_broker(subject="msgbench.tasks.interactive", durable="msgbench_interactive_pull")


@broker.task(task_name="msgbench_nats_exec")
async def nats_exec_default(raw_envelope: str) -> dict[str, Any]:
    return await execute_envelope_async(
        raw_envelope, framework="taskiq-nats", offload_cpu_to_thread=OFFLOAD_CPU
    )


@interactive_broker.task(task_name="msgbench_nats_exec_interactive")
async def nats_exec_interactive(raw_envelope: str) -> dict[str, Any]:
    return await execute_envelope_async(
        raw_envelope, framework="taskiq-nats", offload_cpu_to_thread=OFFLOAD_CPU
    )


class TaskiqNatsJetStreamAdapter(BrokerAdapter):
    variant_id = "variant_e"

    def __init__(self, jm: JobManager, *, nats_url: str = NATS_URL) -> None:
        super().__init__(jm)
        self.nats_url = nats_url
        self._loop = asyncio.new_event_loop()
        self._default_broker = build_nats_broker(
            nats_url=nats_url, subject="msgbench.tasks.default", durable="msgbench_default_pull"
        )
        self._interactive_broker = build_nats_broker(
            nats_url=nats_url, subject="msgbench.tasks.interactive", durable="msgbench_interactive_pull"
        )

        @self._default_broker.task(task_name="msgbench_nats_exec")
        async def _stub_def(raw_envelope: str) -> dict[str, Any]:  # pragma: no cover
            return {}

        @self._interactive_broker.task(task_name="msgbench_nats_exec_interactive")
        async def _stub_int(raw_envelope: str) -> dict[str, Any]:  # pragma: no cover
            return {}

        self._task_default = _stub_def
        self._task_interactive = _stub_int
        self._started = False

    def _ensure_started(self) -> None:
        if not self._started:
            async def _start() -> None:
                await self._default_broker.startup()
                await self._interactive_broker.startup()

            self._loop.run_until_complete(_start())
            self._started = True

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant E - NATS JetStream + Taskiq",
            broker="NATS 2.11 JetStream (Single Node, File Storage, WorkQueue, Explicit ACK)",
            framework="Taskiq 0.13.0 + taskiq-nats 0.7.0",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="adapter_code",
            cancellation="adapter_code",
            priority_queues="adapter_code",
            delayed_jobs="adapter_code",
            crash_recovery="native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=185,
            notes=(
                "Very low Go binary RAM footprint, Apache-2.0 license, native JetStream file durability + explicit ACK "
                "redelivery + strong official NATS.Net client. However, taskiq-nats 0.7.0 only binds one subject per "
                "broker instance, requiring adapter-level dual broker setup for priority separation; no native DLQ."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        self._ensure_started()
        env = envelope.model_copy(update={"execution_framework": "taskiq-nats"})
        created = self.jm.create_job(env)
        if not created:
            return env.job_id
        raw = serialize_envelope(env)
        task = self._task_interactive if env.queue == "interactive" else self._task_default

        async def _kick() -> None:
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
            await task.kiq(raw)

        self._loop.run_until_complete(_kick())
        self.jm.mark_queued(env.job_id, framework="taskiq-nats")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        self._ensure_started()
        task = self._task_interactive if queue == "interactive" else self._task_default
        self._loop.run_until_complete(task.kiq(raw_payload))

    def get_queue_depth(self) -> dict[str, int]:
        try:
            with httpx.Client(timeout=2.0) as client:
                resp = client.get(f"{NATS_MON_URL}/jsz?streams=true")
                if resp.status_code == 200:
                    data = resp.json()
                    return {
                        "jetstream_messages": int(data.get("messages", 0)),
                        "jetstream_bytes": int(data.get("bytes", 0)),
                    }
        except Exception:
            pass
        return {}

    def healthcheck(self) -> dict[str, Any]:
        try:
            with httpx.Client(timeout=2.0) as client:
                varz = client.get(f"{NATS_MON_URL}/varz").json()
                return {
                    "ok": True,
                    "nats_version": varz.get("version"),
                    "mem_bytes": varz.get("mem"),
                    "connections": varz.get("connections"),
                }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def close(self) -> None:
        if self._started:
            async def _stop() -> None:
                for b in (self._default_broker, self._interactive_broker):
                    try:
                        await b.shutdown()
                    except Exception:
                        pass

            self._loop.run_until_complete(_stop())
            self._started = False
        self._loop.close()
