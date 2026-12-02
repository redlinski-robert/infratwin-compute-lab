"""NATS JetStream + Taskiq Worker supporting NATS Accounts (D1) and Single-Account Control (D0).

Runs isolated pull consumers for `interactive` and `cpu.heavy`/`io` within a NATS Account
(`LOCAL`, `REMOTE`, or unisolated default in D0) with explicit ACK, `ack_wait=5s`,
and max_deliver=5.
"""
from __future__ import annotations

import asyncio
import os
import signal
from typing import Any

from nats.js.api import AckPolicy, ConsumerConfig, RetentionPolicy, StorageType, StreamConfig
from taskiq.middlewares import SmartRetryMiddleware
from taskiq_nats import PullBasedJetStreamBroker

from topology.adapters.exec_kernel import TopoRetrySignal, execute_topology_job_central_async
from topology.contracts import ExecutionTarget

NATS_URL = os.environ.get("TOPO_NATS_URL", "nats://nats-central:4222")
NATS_USER = os.environ.get("TOPO_NATS_USER", "")
NATS_PASS = os.environ.get("TOPO_NATS_PASS", "")
STREAM_NAME = os.environ.get("TOPO_NATS_STREAM", "TOPO_REMOTE_JS")
SUBJECT_PREFIX = os.environ.get("TOPO_NATS_PREFIX", "topo.remote")
EXEC_TARGET = ExecutionTarget(os.environ.get("TOPO_EXEC_TARGET", "remote"))
DEVICE_ID = os.environ.get("TOPO_DEVICE_ID", "dev-01")


def build_topo_nats_broker(
    *,
    nats_url: str = NATS_URL,
    user: str = NATS_USER,
    password: str = NATS_PASS,
    stream_name: str = STREAM_NAME,
    subject_prefix: str = SUBJECT_PREFIX,
    lane: str = "cpu_heavy",
    pull_batch: int = 2,
) -> PullBasedJetStreamBroker:
    subj = f"{subject_prefix}.{lane}"
    durable = f"{stream_name.lower()}_{lane}_pull"
    stream_cfg = StreamConfig(
        name=stream_name,
        subjects=[f"{subject_prefix}.>"],
        storage=StorageType.FILE,
        retention=RetentionPolicy.WORK_QUEUE,
        max_msgs=100_000,
        max_bytes=64 * 1024 * 1024,
    )
    consumer_cfg = ConsumerConfig(
        durable_name=durable,
        filter_subject=subj,
        ack_policy=AckPolicy.EXPLICIT,
        ack_wait=5.0,
        max_deliver=5,
        max_ack_pending=32,
    )
    conn_kwargs: dict[str, Any] = {}
    if user:
        conn_kwargs["user"] = user
    if password:
        conn_kwargs["password"] = password

    return PullBasedJetStreamBroker(
        servers=[nats_url],
        subject=subj,
        stream_name=stream_name,
        durable=durable,
        stream_config=stream_cfg,
        consumer_config=consumer_cfg,
        pull_consume_batch=pull_batch,
        pull_consume_timeout=0.5,
        **conn_kwargs,
    ).with_middlewares(
        SmartRetryMiddleware(
            default_retry_count=3,
            default_retry_label=True,
            default_delay=0.3,
            use_delay_exponent=True,
            use_jitter=False,
            types_of_exceptions=(TopoRetrySignal,),
        )
    )


async def _run_lane_loop(
    broker: PullBasedJetStreamBroker,
    *,
    framework: str,
    target: ExecutionTarget,
    device_id: str | None,
    stop_event: asyncio.Event,
) -> None:
    await broker.startup()
    try:
        async for msg in broker.listen():
            if stop_event.is_set():
                break
            try:
                # Decode Taskiq message envelope JSON -> args[0] is raw topology envelope
                import json

                payload = json.loads(msg.data.decode("utf-8"))
                args = payload.get("args", [])
                raw_env = args[0] if args else msg.data.decode("utf-8")
                await execute_topology_job_central_async(
                    raw_env,
                    framework=framework,
                    actual_target=target,
                    actual_device_id=device_id,
                )
                await msg.ack()
            except TopoRetrySignal:
                # taskiq-nats 0.7.0 AckableMessage omits .nak(); leave un-ACKed so JetStream redelivers after ack_wait (5s)
                if hasattr(msg, "nak"):
                    try:
                        await msg.nak(delay=0.3)  # type: ignore[attr-defined]
                    except Exception:
                        pass
            except Exception:
                await msg.ack()
    finally:
        await broker.shutdown()


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    fw = f"taskiq-nats-{STREAM_NAME.lower()}"
    dev = DEVICE_ID if EXEC_TARGET == ExecutionTarget.LOCAL else None
    b_int = build_topo_nats_broker(lane="interactive", pull_batch=1)
    b_cpu = build_topo_nats_broker(lane="cpu_heavy", pull_batch=1)
    b_io = build_topo_nats_broker(lane="io", pull_batch=4)

    await asyncio.gather(
        _run_lane_loop(b_int, framework=fw, target=EXEC_TARGET, device_id=dev, stop_event=stop),
        _run_lane_loop(b_cpu, framework=fw, target=EXEC_TARGET, device_id=dev, stop_event=stop),
        _run_lane_loop(b_io, framework=fw, target=EXEC_TARGET, device_id=dev, stop_event=stop),
    )


if __name__ == "__main__":
    asyncio.run(main())
