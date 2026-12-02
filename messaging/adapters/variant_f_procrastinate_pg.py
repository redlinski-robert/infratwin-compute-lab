"""Variant F - PostgreSQL 17 + Procrastinate 3.12 Adapter & Worker.

Uses the EXISTING application PostgreSQL database as the task queue via
Procrastinate PsycopgConnector (FOR UPDATE SKIP LOCKED + LISTEN/NOTIFY),
requiring ZERO extra message broker containers while allowing empirical
measurement of DB lock contention, WAL growth, connection pool usage,
queue table bloat, and API query latency impact.
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import procrastinate
from procrastinate import RetryStrategy

from messaging.adapters.base import AdapterCapabilities, BrokerAdapter
from messaging.adapters.worker_exec import RetrySignal, execute_envelope_async
from messaging.contracts.models import JobEnvelope, serialize_envelope
from messaging.job_manager.store import DEFAULT_PG_DSN, JobManager

PG_DSN = os.environ.get("MSGBENCH_PG_DSN", DEFAULT_PG_DSN)
OFFLOAD_CPU = os.environ.get("MSGBENCH_PROCRASTINATE_OFFLOAD_CPU", "0") == "1"


def build_procrastinate_app(dsn: str = PG_DSN, *, max_pool_size: int = 8) -> procrastinate.App:
    connector = procrastinate.PsycopgConnector(
        conninfo=dsn,
        max_size=max_pool_size,
        min_size=1,
    )
    return procrastinate.App(connector=connector)


app = build_procrastinate_app()


@app.task(
    name="msgbench_procrastinate_exec",
    queue="simulation",
    retry=RetryStrategy(max_attempts=4, exponential_wait=1, retry_exceptions=[RetrySignal]),
    pass_context=True,
)
async def procrastinate_exec_job(context: procrastinate.JobContext, raw_envelope: str) -> dict[str, Any]:
    return await execute_envelope_async(
        raw_envelope,
        framework="procrastinate-pg",
        offload_cpu_to_thread=OFFLOAD_CPU,
    )


class ProcrastinatePgAdapter(BrokerAdapter):
    variant_id = "variant_f"

    def __init__(self, jm: JobManager, *, dsn: str = PG_DSN) -> None:
        super().__init__(jm)
        self.dsn = dsn
        self._loop = asyncio.new_event_loop()
        self._app = build_procrastinate_app(dsn=dsn, max_pool_size=6)

        @self._app.task(
            name="msgbench_procrastinate_exec",
            queue="simulation",
            retry=RetryStrategy(max_attempts=4, exponential_wait=1, retry_exceptions=[RetrySignal]),
            pass_context=True,
        )
        async def _stub(context: procrastinate.JobContext, raw_envelope: str) -> dict[str, Any]:  # pragma: no cover
            return {}

        self._task = _stub
        self._opened = False
        self._job_id_map: dict[str, int] = {}

    def _ensure_open(self) -> None:
        if not self._opened:
            async def _open() -> None:
                await self._app.open_async()
                try:
                    await self._app.schema_manager.apply_schema_async()
                except Exception:
                    pass

            self._loop.run_until_complete(_open())
            self._opened = True

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            variant_id=self.variant_id,
            display_name="Variant F - PostgreSQL + Procrastinate",
            broker="PostgreSQL 17.11 (Shared DB: SKIP LOCKED + LISTEN/NOTIFY)",
            framework="Procrastinate 3.12.0 + psycopg 3.3.9",
            publish_durable="native",
            consume_ack="native",
            retry_backoff="native",
            dead_letter="native",
            cancellation="native",
            priority_queues="native",
            delayed_jobs="native",
            crash_recovery="partial_native",
            idempotency="native",
            progress_updates="adapter_code",
            prepared_model_cache_retention="native",
            adapter_loc=130,
            notes=(
                "Zero extra broker container (0 MB extra broker RAM). Native ACID durability with app DB, "
                "integer job priority, queueing_lock idempotency, delayed scheduled_at, and native abort_job API. "
                "Trade-off: adds WAL write amplification, DB connections, table bloat/autovacuum churn, and "
                "competes with application queries on shared PostgreSQL; orphaned 'doing' jobs need stall-check."
            ),
        )

    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        self._ensure_open()
        env = envelope.model_copy(update={"execution_framework": "procrastinate-pg"})
        created = self.jm.create_job(env)
        if not created:
            return env.job_id
        raw = serialize_envelope(env)
        scheduled_at = (
            datetime.now(timezone.utc) + timedelta(milliseconds=delay_ms) if delay_ms > 0 else None
        )

        async def _defer() -> int:
            return await self._task.configure(
                queue=env.queue,
                priority=env.priority,
                schedule_at=scheduled_at,
                queueing_lock=env.idempotency_key,
            ).defer_async(raw_envelope=raw)

        pg_job_id = self._loop.run_until_complete(_defer())
        self._job_id_map[env.job_id] = pg_job_id
        self.jm.mark_queued(env.job_id, framework="procrastinate-pg")
        return env.job_id

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        self._ensure_open()
        self._loop.run_until_complete(
            self._task.configure(queue=queue, priority=5).defer_async(raw_envelope=raw_payload)
        )

    def cancel(self, job_id: str) -> bool:
        ok = self.jm.request_cancel(job_id)
        pg_id = self._job_id_map.get(job_id)
        if pg_id is not None and self._opened:
            try:
                self._loop.run_until_complete(
                    self._app.job_manager.cancel_job_by_id_async(pg_id, abort=True)
                )
            except Exception:
                pass
        return ok

    def get_queue_depth(self) -> dict[str, int]:
        try:
            with self.jm._pool.connection() as conn:
                rows = conn.execute(
                    "SELECT queue_name, COUNT(*) AS cnt FROM procrastinate_jobs WHERE status = 'todo' GROUP BY queue_name"
                ).fetchall()
                return {r["queue_name"]: int(r["cnt"]) for r in rows}
        except Exception:
            return {}

    def healthcheck(self) -> dict[str, Any]:
        diag = self.jm.pg_diagnostics()
        return {"ok": True, "pg_connections": diag["total_connections"], "wal_bytes": diag["wal_bytes"]}

    def close(self) -> None:
        if self._opened:
            try:
                self._loop.run_until_complete(self._app.close_async())
            except Exception:
                pass
            self._opened = False
        self._loop.close()


async def run_worker_main() -> None:
    queues_raw = os.environ.get("MSGBENCH_PROCRASTINATE_QUEUES", "interactive,simulation,io,maintenance")
    queues = [q.strip() for q in queues_raw.split(",") if q.strip()]
    concurrency = int(os.environ.get("MSGBENCH_PROCRASTINATE_CONCURRENCY", "4"))
    async with app.open_async():
        try:
            await app.schema_manager.apply_schema_async()
        except Exception:
            pass
        await app.run_worker_async(
            queues=queues,
            concurrency=concurrency,
            listen_notify=True,
            fetch_job_polling_interval=0.25,
            install_signal_handlers=True,
        )


if __name__ == "__main__":
    asyncio.run(run_worker_main())
