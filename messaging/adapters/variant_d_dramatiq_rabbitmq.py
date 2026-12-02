"""Variant D - RabbitMQ (Single Node) + Dramatiq Adapter & Actors.

Uses the EXACT same Dramatiq 2.2.1 framework & middleware as Variant A so broker
differences (RabbitMQ AMQP 0-9-1 classic durable queues + publisher confirms +
explicit consumer ACK/redelivery vs Redis Lists) are isolated cleanly.
"""
from __future__ import annotations

import os
from typing import Any

import dramatiq
import httpx
from dramatiq.brokers.rabbitmq import RabbitmqBroker
from dramatiq.middleware import AgeLimit, CurrentMessage, Retries, ShutdownNotifications, TimeLimit

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_sync
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.router import BASIC_QUEUES, EXTENDED_QUEUES
from messaging.job_manager.store import JobManager

RABBITMQ_URL = os.environ.get("MSGBENCH_RABBITMQ_URL", "amqp://bench:benchamqp@rabbitmq:5672/%2F")
RABBITMQ_MGMT_URL = os.environ.get("MSGBENCH_RABBITMQ_MGMT_URL", "http://rabbitmq:15672/api")


def _should_retry(retries_so_far: int, exc: BaseException) -> bool:
    return isinstance(exc, RetrySignal)


def build_dramatiq_rabbitmq_broker(url: str = RABBITMQ_URL) -> RabbitmqBroker:
    return RabbitmqBroker(
        url=url,
        confirm_delivery=True,  # Publisher confirms enabled for durable parity!
        max_priority=10,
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


broker = build_dramatiq_rabbitmq_broker()
dramatiq.set_broker(broker)

ALL_RMQ_QUEUES = tuple(dict.fromkeys(BASIC_QUEUES + EXTENDED_QUEUES))
ACTORS_BY_QUEUE: dict[str, Any] = {}


def _make_actor(qname: str):
    actor_name = f"rmq_exec_{qname.replace('.', '_')}"

    @dramatiq.actor(broker=broker, queue_name=qname, actor_name=actor_name, max_retries=5)
    def _run(raw_envelope: str) -> None:
        execute_envelope_sync(raw_envelope, framework="dramatiq-rabbitmq")

    return _run


for _q in ALL_RMQ_QUEUES:
    ACTORS_BY_QUEUE[_q] = _make_actor(_q)


class DramatiqRabbitmqAdapter(BrokerAdapter):
    variant_id = "variant_d"

    def __init__(self, jm: JobManager, *, url: str = RABBITMQ_URL) -> None:
        super().__init__(jm)
        self.url = url
        self._broker = broker
        self._actors = ACTORS_BY_QUEUE

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant D - RabbitMQ + Dramatiq",
            broker="RabbitMQ 3.13.6 (Single Node, Classic Durable Queues, Publisher Confirms)",
            framework="Dramatiq 2.2.1",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="native",
            cancellation="adapter_code",
            priority_queues="native",
            delayed_jobs="native",
            crash_recovery="native",
            idempotency="adapter_code",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=115,
            notes=(
                "Strongest native AMQP broker semantics: publisher confirms, durable queues, persistent delivery, "
                "immediate TCP-close redelivery on worker SIGKILL, native queue max_priority=10, built-in Management UI. "
                "Higher baseline Erlang VM RAM & startup time compared to Redis/NATS."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        env = envelope.model_copy(update={"execution_framework": "dramatiq-rabbitmq"})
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
        self.jm.mark_queued(env.job_id, framework="dramatiq-rabbitmq")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        q = queue if queue in self._actors else "simulation"
        self._actors[q].send(raw_payload)

    def get_queue_depth(self) -> dict[str, int]:
        try:
            with httpx.Client(timeout=3.0, auth=("bench", "benchamqp")) as client:
                resp = client.get(f"{RABBITMQ_MGMT_URL}/queues")
                if resp.status_code == 200:
                    return {
                        q["name"]: int(q.get("messages", 0))
                        for q in resp.json()
                        if int(q.get("messages", 0)) > 0
                    }
        except Exception:
            pass
        return {}

    def healthcheck(self) -> dict[str, Any]:
        try:
            with httpx.Client(timeout=3.0, auth=("bench", "benchamqp")) as client:
                resp = client.get(f"{RABBITMQ_MGMT_URL}/overview")
                return {"ok": resp.status_code == 200, "rabbitmq_version": resp.json().get("rabbitmq_version")}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}
