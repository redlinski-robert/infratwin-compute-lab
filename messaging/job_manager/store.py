"""Minimal authoritative PostgreSQL-backed Job Manager for cross-variant benchmarks.

PostgreSQL serves as the single durable source of truth for job lifecycle state,
idempotent result storage (UNIQUE on idempotency_key), cancellation flags, audit
events, and orphan reconciliation across Variants A-G.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from messaging.contracts.models import (
    ErrorClass,
    JobEnvelope,
    JobResult,
    JobStatus,
    TERMINAL_STATUSES,
)

DEFAULT_PG_DSN = os.environ.get(
    "MSGBENCH_PG_DSN",
    "postgresql://bench:benchpass@postgres:5432/msgbench",
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS bench_jobs (
    job_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    job_type TEXT NOT NULL,
    workload_class TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 5,
    attempt INTEGER NOT NULL DEFAULT 1,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT NOT NULL UNIQUE,
    contract_version TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    execution_framework TEXT,
    status TEXT NOT NULL,
    progress_pct REAL NOT NULL DEFAULT 0.0,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_requested_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    worker_id TEXT,
    deadline TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    queued_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    error_class TEXT,
    error_message TEXT,
    envelope_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bench_jobs_status ON bench_jobs (status);
CREATE INDEX IF NOT EXISTS idx_bench_jobs_project ON bench_jobs (project_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_bench_jobs_queue ON bench_jobs (queue, status);

CREATE TABLE IF NOT EXISTS bench_job_results (
    result_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES bench_jobs(job_id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL UNIQUE,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    worker_id TEXT NOT NULL,
    execution_framework TEXT NOT NULL,
    result_digest TEXT,
    metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bench_job_events (
    event_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    worker_id TEXT,
    detail TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bench_projects (
    project_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bench_sync_items (
    item_key TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    severity TEXT NOT NULL,
    checksum TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class JobManager:
    """Shared authoritative Job Manager backed by PostgreSQL."""

    def __init__(self, dsn: str | None = None, *, min_size: int = 1, max_size: int = 8) -> None:
        self.dsn = dsn or DEFAULT_PG_DSN
        self._pool = ConnectionPool(
            conninfo=self.dsn,
            min_size=min_size,
            max_size=max_size,
            kwargs={"autocommit": True, "row_factory": dict_row},
            open=True,
        )

    def close(self) -> None:
        self._pool.close()

    def __enter__(self) -> "JobManager":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def ensure_schema(self) -> None:
        with self._pool.connection() as conn:
            conn.execute(SCHEMA_SQL)
            conn.execute(
                """
                INSERT INTO bench_projects (project_id, name, version, metadata_json)
                VALUES ('proj-bench-001', 'Benchmark Reference Project', 1, '{"nodes": 1000}'::jsonb)
                ON CONFLICT (project_id) DO NOTHING
                """
            )

    def reset_tables(self) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                "TRUNCATE bench_job_results, bench_job_events, bench_jobs, bench_sync_items RESTART IDENTITY CASCADE"
            )

    def create_job(self, envelope: JobEnvelope) -> bool:
        """Persist initial Pending job record idempotently. Returns False if duplicate idempotency_key."""
        with self._pool.connection() as conn:
            row = conn.execute(
                """
                INSERT INTO bench_jobs (
                    job_id, project_id, snapshot_id, job_type, workload_class, queue,
                    priority, attempt, idempotency_key, contract_version, correlation_id,
                    execution_framework, status, deadline, created_at, envelope_json
                ) VALUES (
                    %(job_id)s, %(project_id)s, %(snapshot_id)s, %(job_type)s, %(workload_class)s, %(queue)s,
                    %(priority)s, %(attempt)s, %(idempotency_key)s, %(contract_version)s, %(correlation_id)s,
                    %(execution_framework)s, %(status)s, %(deadline)s, %(created_at)s, %(envelope_json)s::jsonb
                )
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING job_id
                """,
                {
                    "job_id": envelope.job_id,
                    "project_id": envelope.project_id,
                    "snapshot_id": envelope.snapshot_id,
                    "job_type": envelope.job_type,
                    "workload_class": envelope.workload_class.value,
                    "queue": envelope.queue,
                    "priority": envelope.priority,
                    "attempt": envelope.attempt,
                    "idempotency_key": envelope.idempotency_key,
                    "contract_version": envelope.contract_version,
                    "correlation_id": envelope.correlation_id,
                    "execution_framework": envelope.execution_framework,
                    "status": JobStatus.PENDING.value,
                    "deadline": envelope.deadline,
                    "created_at": envelope.created_at,
                    "envelope_json": envelope.model_dump_json(),
                },
            ).fetchone()
            if row:
                conn.execute(
                    "INSERT INTO bench_job_events (job_id, status, attempt, detail) VALUES (%s, %s, %s, %s)",
                    (envelope.job_id, JobStatus.PENDING.value, envelope.attempt, envelope.execution_framework),
                )
                return True
            return False

    def mark_queued(self, job_id: str, *, framework: str | None = None) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                """
                UPDATE bench_jobs
                SET status = %s,
                    queued_at = COALESCE(queued_at, NOW()),
                    execution_framework = COALESCE(%s, execution_framework)
                WHERE job_id = %s AND status = %s
                """,
                (JobStatus.QUEUED.value, framework, job_id, JobStatus.PENDING.value),
            )

    def claim_running(
        self,
        job_id: str,
        *,
        worker_id: str,
        framework: str,
    ) -> tuple[str, int]:
        """Atomically record delivery and claim execution if not already terminal/cancelled.

        Returns (decision, attempt) where decision is one of:
        - 'RUN': proceed with execution
        - 'ALREADY_COMPLETED': duplicate delivery of finished job -> ack and skip
        - 'CANCELLED': cancel was requested prior to start -> mark Cancelled and skip
        - 'NOT_FOUND': job row absent (e.g. malformed/unregistered broker message)
        """
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    "SELECT status, cancel_requested, delivery_count, attempt FROM bench_jobs WHERE job_id = %s FOR UPDATE",
                    (job_id,),
                ).fetchone()
                if not row:
                    return ("NOT_FOUND", 0)

                new_deliveries = int(row["delivery_count"]) + 1
                status = row["status"]

                if status == JobStatus.COMPLETED.value:
                    conn.execute(
                        "UPDATE bench_jobs SET delivery_count = %s WHERE job_id = %s",
                        (new_deliveries, job_id),
                    )
                    return ("ALREADY_COMPLETED", int(row["attempt"]))

                if row["cancel_requested"] or status == JobStatus.CANCELLED.value:
                    conn.execute(
                        """
                        UPDATE bench_jobs
                        SET status = %s,
                            delivery_count = %s,
                            cancelled_at = COALESCE(cancelled_at, NOW()),
                            finished_at = COALESCE(finished_at, NOW())
                        WHERE job_id = %s
                        """,
                        (JobStatus.CANCELLED.value, new_deliveries, job_id),
                    )
                    return ("CANCELLED", int(row["attempt"]))

                if status in {s.value for s in TERMINAL_STATUSES}:
                    conn.execute(
                        "UPDATE bench_jobs SET delivery_count = %s WHERE job_id = %s",
                        (new_deliveries, job_id),
                    )
                    return ("ALREADY_COMPLETED", int(row["attempt"]))

                attempt = new_deliveries
                conn.execute(
                    """
                    UPDATE bench_jobs
                    SET status = %s,
                        attempt = %s,
                        delivery_count = %s,
                        worker_id = %s,
                        execution_framework = %s,
                        started_at = COALESCE(started_at, NOW()),
                        heartbeat_at = NOW()
                    WHERE job_id = %s
                    """,
                    (JobStatus.RUNNING.value, attempt, new_deliveries, worker_id, framework, job_id),
                )
                conn.execute(
                    "INSERT INTO bench_job_events (job_id, status, attempt, worker_id) VALUES (%s, %s, %s, %s)",
                    (job_id, JobStatus.RUNNING.value, attempt, worker_id),
                )
                return ("RUN", attempt)

    def update_progress(self, job_id: str, progress_pct: float) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                "UPDATE bench_jobs SET progress_pct = %s, heartbeat_at = NOW() WHERE job_id = %s AND status = %s",
                (min(100.0, max(0.0, progress_pct)), job_id, JobStatus.RUNNING.value),
            )

    def is_cancelled(self, job_id: str) -> bool:
        with self._pool.connection() as conn:
            row = conn.execute(
                "SELECT cancel_requested, status FROM bench_jobs WHERE job_id = %s",
                (job_id,),
            ).fetchone()
            if not row:
                return False
            return bool(row["cancel_requested"]) or row["status"] == JobStatus.CANCELLED.value

    def request_cancel(self, job_id: str) -> bool:
        with self._pool.connection() as conn:
            row = conn.execute(
                """
                UPDATE bench_jobs
                SET cancel_requested = TRUE,
                    cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
                    status = CASE
                        WHEN status IN (%s, %s, %s) THEN %s
                        ELSE status
                    END,
                    cancelled_at = CASE
                        WHEN status IN (%s, %s, %s) THEN COALESCE(cancelled_at, NOW())
                        ELSE cancelled_at
                    END,
                    finished_at = CASE
                        WHEN status IN (%s, %s, %s) THEN COALESCE(finished_at, NOW())
                        ELSE finished_at
                    END
                WHERE job_id = %s
                RETURNING job_id
                """,
                (
                    JobStatus.PENDING.value,
                    JobStatus.QUEUED.value,
                    JobStatus.RETRY_SCHEDULED.value,
                    JobStatus.CANCELLED.value,
                    JobStatus.PENDING.value,
                    JobStatus.QUEUED.value,
                    JobStatus.RETRY_SCHEDULED.value,
                    JobStatus.PENDING.value,
                    JobStatus.QUEUED.value,
                    JobStatus.RETRY_SCHEDULED.value,
                    job_id,
                ),
            ).fetchone()
            return row is not None

    def record_result_idempotent(self, result: JobResult) -> bool:
        """Atomically persist result with UNIQUE(idempotency_key) guard.

        Returns True if this call inserted the authoritative result row,
        False if a result for idempotency_key was already persisted (zero duplicates).
        """
        with self._pool.connection() as conn:
            with conn.transaction():
                inserted = conn.execute(
                    """
                    INSERT INTO bench_job_results (
                        job_id, idempotency_key, job_type, status, attempt, worker_id,
                        execution_framework, result_digest, metrics_json, summary_json, completed_at
                    ) VALUES (
                        %(job_id)s, %(idempotency_key)s, %(job_type)s, %(status)s, %(attempt)s, %(worker_id)s,
                        %(execution_framework)s, %(result_digest)s, %(metrics_json)s::jsonb, %(summary_json)s::jsonb, NOW()
                    )
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING result_id
                    """,
                    {
                        "job_id": result.job_id,
                        "idempotency_key": result.idempotency_key,
                        "job_type": result.job_type,
                        "status": result.status.value,
                        "attempt": result.attempt,
                        "worker_id": result.worker_id,
                        "execution_framework": result.execution_framework,
                        "result_digest": result.result_digest,
                        "metrics_json": json.dumps(result.metrics),
                        "summary_json": json.dumps(result.summary),
                    },
                ).fetchone()
                conn.execute(
                    """
                    UPDATE bench_jobs
                    SET status = %s,
                        progress_pct = 100.0,
                        finished_at = COALESCE(finished_at, NOW()),
                        heartbeat_at = NOW(),
                        error_class = NULL,
                        error_message = NULL
                    WHERE job_id = %s AND status != %s
                    """,
                    (JobStatus.COMPLETED.value, result.job_id, JobStatus.COMPLETED.value),
                )
                conn.execute(
                    "INSERT INTO bench_job_events (job_id, status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s)",
                    (result.job_id, JobStatus.COMPLETED.value, result.attempt, result.worker_id, result.result_digest),
                )
                return inserted is not None

    def mark_retry_scheduled(
        self,
        job_id: str,
        *,
        attempt: int,
        error_class: ErrorClass,
        error_message: str,
        worker_id: str,
    ) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                """
                UPDATE bench_jobs
                SET status = %s,
                    error_class = %s,
                    error_message = %s,
                    heartbeat_at = NOW()
                WHERE job_id = %s AND status NOT IN (%s, %s)
                """,
                (
                    JobStatus.RETRY_SCHEDULED.value,
                    error_class.value,
                    error_message[:500],
                    job_id,
                    JobStatus.COMPLETED.value,
                    JobStatus.CANCELLED.value,
                ),
            )
            conn.execute(
                "INSERT INTO bench_job_events (job_id, status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s)",
                (job_id, JobStatus.RETRY_SCHEDULED.value, attempt, worker_id, error_message[:300]),
            )

    def mark_terminal_failure(
        self,
        job_id: str,
        *,
        status: JobStatus,
        attempt: int,
        error_class: ErrorClass,
        error_message: str,
        worker_id: str,
    ) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                """
                UPDATE bench_jobs
                SET status = %s,
                    error_class = %s,
                    error_message = %s,
                    cancelled_at = CASE WHEN %s = %s THEN COALESCE(cancelled_at, NOW()) ELSE cancelled_at END,
                    finished_at = COALESCE(finished_at, NOW()),
                    heartbeat_at = NOW()
                WHERE job_id = %s AND status != %s
                """,
                (
                    status.value,
                    error_class.value,
                    error_message[:500],
                    status.value,
                    JobStatus.CANCELLED.value,
                    job_id,
                    JobStatus.COMPLETED.value,
                ),
            )
            conn.execute(
                "INSERT INTO bench_job_events (job_id, status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s)",
                (job_id, status.value, attempt, worker_id, error_message[:300]),
            )

    def upsert_sync_items(self, items: list[dict[str, str]]) -> int:
        if not items:
            return 0
        with self._pool.connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO bench_sync_items (item_key, source, severity, checksum, updated_at)
                    VALUES (%(item_key)s, %(source)s, %(severity)s, %(checksum)s, NOW())
                    ON CONFLICT (item_key) DO UPDATE SET
                        severity = EXCLUDED.severity,
                        checksum = EXCLUDED.checksum,
                        updated_at = NOW()
                    """,
                    items,
                )
        return len(items)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._pool.connection() as conn:
            return conn.execute(
                """
                SELECT j.*, r.result_digest, r.metrics_json, r.summary_json, r.completed_at AS result_completed_at
                FROM bench_jobs j
                LEFT JOIN bench_job_results r ON r.job_id = j.job_id
                WHERE j.job_id = %s
                """,
                (job_id,),
            ).fetchone()

    def get_jobs_summary(self, job_ids: list[str] | None = None) -> dict[str, Any]:
        with self._pool.connection() as conn:
            if job_ids:
                rows = conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM bench_jobs WHERE job_id = ANY(%s) GROUP BY status",
                    (job_ids,),
                ).fetchall()
                res_cnt = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM bench_job_results WHERE job_id = ANY(%s)",
                    (job_ids,),
                ).fetchone()["cnt"]
                dup_deliveries = conn.execute(
                    "SELECT COALESCE(SUM(GREATEST(delivery_count - 1, 0)), 0) AS dups FROM bench_jobs WHERE job_id = ANY(%s)",
                    (job_ids,),
                ).fetchone()["dups"]
            else:
                rows = conn.execute("SELECT status, COUNT(*) AS cnt FROM bench_jobs GROUP BY status").fetchall()
                res_cnt = conn.execute("SELECT COUNT(*) AS cnt FROM bench_job_results").fetchone()["cnt"]
                dup_deliveries = conn.execute(
                    "SELECT COALESCE(SUM(GREATEST(delivery_count - 1, 0)), 0) AS dups FROM bench_jobs"
                ).fetchone()["dups"]
            counts = {r["status"]: int(r["cnt"]) for r in rows}
            return {
                "status_counts": counts,
                "result_rows": int(res_cnt),
                "duplicate_deliveries": int(dup_deliveries),
            }

    def wait_for_jobs(
        self,
        job_ids: list[str],
        *,
        timeout_s: float = 120.0,
        poll_interval_s: float = 0.05,
    ) -> dict[str, dict[str, Any]]:
        """Wait until all specified jobs reach a terminal state or timeout expires."""
        deadline = time.perf_counter() + timeout_s
        terminal = tuple(s.value for s in TERMINAL_STATUSES)
        while True:
            with self._pool.connection() as conn:
                row = conn.execute(
                    "SELECT COUNT(*) AS done_cnt FROM bench_jobs WHERE job_id = ANY(%s) AND status = ANY(%s)",
                    (job_ids, list(terminal)),
                ).fetchone()
                if int(row["done_cnt"]) >= len(job_ids):
                    break
            if time.perf_counter() >= deadline:
                break
            time.sleep(poll_interval_s)

        with self._pool.connection() as conn:
            rows = conn.execute(
                """
                SELECT j.job_id, j.job_type, j.queue, j.workload_class, j.execution_framework,
                       j.status, j.attempt, j.delivery_count, j.worker_id, j.error_class, j.error_message,
                       j.created_at, j.queued_at, j.started_at, j.finished_at,
                       j.cancel_requested_at, j.cancelled_at,
                       r.result_digest, r.metrics_json, r.summary_json
                FROM bench_jobs j
                LEFT JOIN bench_job_results r ON r.job_id = j.job_id
                WHERE j.job_id = ANY(%s)
                """,
                (job_ids,),
            ).fetchall()
            return {r["job_id"]: dict(r) for r in rows}

    def find_orphaned_running(self, stale_after_s: float = 10.0) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            return conn.execute(
                """
                SELECT job_id, envelope_json, attempt, queue, execution_framework
                FROM bench_jobs
                WHERE status = %s
                  AND heartbeat_at < NOW() - (%s || ' seconds')::interval
                """,
                (JobStatus.RUNNING.value, str(stale_after_s)),
            ).fetchall()

    def project_crud_op(self, project_id: str = "proj-bench-001") -> dict[str, Any]:
        """Representative application project read + version bump write for E2E contention tests."""
        with self._pool.connection() as conn:
            row = conn.execute(
                """
                UPDATE bench_projects
                SET version = version + 1, updated_at = NOW()
                WHERE project_id = %s
                RETURNING project_id, version, updated_at
                """,
                (project_id,),
            ).fetchone()
            return dict(row) if row else {}

    def pg_diagnostics(self) -> dict[str, Any]:
        """Collect PostgreSQL connections, locks, WAL LSN, table sizes, and autovacuum telemetry."""
        with self._pool.connection() as conn:
            conns = conn.execute(
                """
                SELECT state, COUNT(*) AS cnt
                FROM pg_stat_activity
                WHERE datname = current_database()
                GROUP BY state
                """
            ).fetchall()
            locks = conn.execute(
                """
                SELECT mode, granted, COUNT(*) AS cnt
                FROM pg_locks
                WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
                GROUP BY mode, granted
                """
            ).fetchall()
            wal_lsn = conn.execute("SELECT pg_current_wal_lsn()::text AS lsn, pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0') AS wal_bytes").fetchone()
            tables = conn.execute(
                """
                SELECT relname,
                       pg_total_relation_size(relid) AS total_bytes,
                       n_live_tup, n_dead_tup, n_tup_ins, n_tup_upd, n_tup_del,
                       autovacuum_count, vacuum_count
                FROM pg_stat_user_tables
                ORDER BY pg_total_relation_size(relid) DESC
                """
            ).fetchall()
            return {
                "connections": [dict(r) for r in conns],
                "total_connections": sum(int(r["cnt"]) for r in conns),
                "locks": [dict(r) for r in locks],
                "wal_lsn": wal_lsn["lsn"],
                "wal_bytes": int(wal_lsn["wal_bytes"]),
                "tables": [dict(r) for r in tables],
            }
