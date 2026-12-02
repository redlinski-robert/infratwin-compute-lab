"""Authoritative Multi-Tenant Central PostgreSQL Job Manager & Client-Side SQLite Local Runtime Store.

Central `TopologyJobManager` (PostgreSQL 17):
- Enforces legal state-machine transitions, RBAC/tenant/project/workspace/device boundaries,
  per-user and per-organization concurrency quotas, Fair Scheduling aging, transactional outbox
  (`topo_outbox`), device task leasing (`topo_leases`), artifact integrity (`topo_artifacts`),
  and idempotent sync reconciliation (`UNIQUE(idempotency_key)`).

Client `LocalRuntimeStore` (SQLite WAL):
- Powers autonomous Local-First runtimes (`B2`, `C2`, `E1`) so local jobs can be enqueued,
  executed, cancelled, and inspected with ZERO central server connectivity, recording durable
  outbox items (`local_sync_outbox`) reconciled idempotently when connectivity returns.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from messaging.contracts.models import ErrorClass, JobStatus, TERMINAL_STATUSES
from topology.contracts import (
    AuthPrincipal,
    ExecutionTarget,
    SUPPORTED_MODEL_VERSIONS,
    SyncState,
    TopologyJobEnvelope,
    TopologyJobResult,
    is_legal_transition,
)

DEFAULT_TOPO_PG_DSN = os.environ.get(
    "TOPO_PG_DSN",
    "postgresql://bench:benchpass@postgres:5432/msgbench",
)

TOPO_PG_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS topo_projects (
    project_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    active_snapshot_id TEXT NOT NULL DEFAULT 'snap-v1',
    model_version TEXT NOT NULL DEFAULT '2.1',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_revoked_tokens (
    token_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    revoked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_revoked_remote_users (
    user_id TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    revoked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_jobs (
    job_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    execution_target TEXT NOT NULL,
    execution_target_requested TEXT NOT NULL,
    execution_target_actual TEXT,
    job_type TEXT NOT NULL,
    workload_class TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 5,
    model_version TEXT NOT NULL,
    engine_version TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    input_artifact_id TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    output_artifact_id TEXT,
    output_hash TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    correlation_id TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    execution_framework TEXT,
    status TEXT NOT NULL,
    sync_state TEXT NOT NULL DEFAULT 'not_applicable',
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
    synced_at TIMESTAMPTZ,
    error_class TEXT,
    error_message TEXT,
    envelope_json JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_topo_jobs_status ON topo_jobs (status);
CREATE INDEX IF NOT EXISTS idx_topo_jobs_tenant_user ON topo_jobs (tenant_id, user_id, status);
CREATE INDEX IF NOT EXISTS idx_topo_jobs_device_status ON topo_jobs (device_id, execution_target, status);
CREATE INDEX IF NOT EXISTS idx_topo_jobs_project ON topo_jobs (project_id, created_at DESC);

CREATE TABLE IF NOT EXISTS topo_job_results (
    result_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES topo_jobs(job_id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL,
    execution_target_requested TEXT NOT NULL,
    execution_target_actual TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    worker_id TEXT NOT NULL,
    execution_framework TEXT NOT NULL,
    result_digest TEXT,
    output_artifact_id TEXT,
    output_hash TEXT,
    artifact_bytes INTEGER NOT NULL DEFAULT 0,
    metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_job_events (
    event_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL,
    from_status TEXT,
    to_status TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    worker_id TEXT,
    execution_target TEXT,
    detail TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_outbox (
    outbox_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE,
    target_broker TEXT NOT NULL,
    queue TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_leases (
    job_id TEXT PRIMARY KEY REFERENCES topo_jobs(job_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 5,
    leased_by TEXT,
    lease_expires_at TIMESTAMPTZ,
    lease_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topo_artifacts (
    artifact_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    sha256_hash TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    content_preview TEXT,
    verified BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


class TopologyJobManager:
    """Multi-tenant authoritative PostgreSQL Job Manager with outbox, leases, quotas & RBAC."""

    def __init__(self, dsn: str | None = None, *, min_size: int = 1, max_size: int = 12) -> None:
        self.dsn = dsn or DEFAULT_TOPO_PG_DSN
        self._pool = ConnectionPool(
            conninfo=self.dsn,
            min_size=min_size,
            max_size=max_size,
            kwargs={"autocommit": True, "row_factory": dict_row},
            open=True,
        )

    def close(self) -> None:
        self._pool.close()

    def __enter__(self) -> "TopologyJobManager":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def ensure_schema(self) -> None:
        with self._pool.connection() as conn:
            conn.execute(TOPO_PG_SCHEMA_SQL)
            # Seed canonical multi-tenant benchmark projects
            seed_projects = [
                ("proj-org-a-001", "org-a", "ws-org-a-main", "Org A Primary Twin", "snap-v1", "2.1"),
                ("proj-org-a-002", "org-a", "ws-org-a-sec", "Org A Security Twin", "snap-v1", "2.1"),
                ("proj-org-b-001", "org-b", "ws-org-b-main", "Org B Primary Twin", "snap-v1", "2.1"),
                ("proj-bench-001", "org-a", "ws-org-a-main", "Benchmark Reference Project", "snap-v1", "2.1"),
            ]
            for pid, tid, wid, name, snap, mver in seed_projects:
                conn.execute(
                    """
                    INSERT INTO topo_projects (project_id, tenant_id, workspace_id, name, active_snapshot_id, model_version)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (project_id) DO NOTHING
                    """,
                    (pid, tid, wid, name, snap, mver),
                )

    def reset_tables(self) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                """
                TRUNCATE topo_job_results, topo_job_events, topo_outbox, topo_leases,
                         topo_artifacts, topo_revoked_tokens, topo_revoked_remote_users, topo_jobs
                RESTART IDENTITY CASCADE
                """
            )

    def revoke_token(self, token_id: str, user_id: str, reason: str = "revoked") -> None:
        with self._pool.connection() as conn:
            conn.execute(
                "INSERT INTO topo_revoked_tokens (token_id, user_id, reason) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                (token_id, user_id, reason),
            )

    def is_token_revoked(self, token_id: str) -> bool:
        with self._pool.connection() as conn:
            row = conn.execute("SELECT 1 FROM topo_revoked_tokens WHERE token_id = %s", (token_id,)).fetchone()
            return row is not None

    def revoke_remote_privilege(self, user_id: str, reason: str = "policy_revoked") -> None:
        with self._pool.connection() as conn:
            conn.execute(
                "INSERT INTO topo_revoked_remote_users (user_id, reason) VALUES (%s, %s) ON CONFLICT (user_id) DO UPDATE SET reason = EXCLUDED.reason",
                (user_id, reason),
            )

    def restore_remote_privilege(self, user_id: str) -> None:
        with self._pool.connection() as conn:
            conn.execute("DELETE FROM topo_revoked_remote_users WHERE user_id = %s", (user_id,))

    def is_remote_revoked(self, user_id: str) -> bool:
        with self._pool.connection() as conn:
            row = conn.execute("SELECT 1 FROM topo_revoked_remote_users WHERE user_id = %s", (user_id,)).fetchone()
            return row is not None

    def get_project(self, project_id: str) -> dict[str, Any] | None:
        with self._pool.connection() as conn:
            return conn.execute("SELECT * FROM topo_projects WHERE project_id = %s", (project_id,)).fetchone()

    def bump_project_version(self, project_id: str, new_snapshot: str | None = None) -> dict[str, Any] | None:
        with self._pool.connection() as conn:
            return conn.execute(
                """
                UPDATE topo_projects
                SET version = version + 1,
                    active_snapshot_id = COALESCE(%s, active_snapshot_id),
                    updated_at = NOW()
                WHERE project_id = %s
                RETURNING *
                """,
                (new_snapshot, project_id),
            ).fetchone()

    def check_quotas(self, principal: AuthPrincipal, *, enforce_org_quota: bool = True) -> tuple[bool, str | None]:
        active = [JobStatus.PENDING.value, JobStatus.QUEUED.value, JobStatus.RUNNING.value]
        with self._pool.connection() as conn:
            u_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) AS c FROM topo_jobs WHERE user_id = %s AND status = ANY(%s)",
                    (principal.user_id, active),
                ).fetchone()["c"]
            )
            if u_cnt >= principal.max_concurrent_jobs:
                return False, f"User concurrency quota exceeded ({u_cnt}/{principal.max_concurrent_jobs})"
            if enforce_org_quota:
                o_cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) AS c FROM topo_jobs WHERE tenant_id = %s AND status = ANY(%s)",
                        (principal.tenant_id, active),
                    ).fetchone()["c"]
                )
                if o_cnt >= principal.max_org_concurrent_jobs:
                    return False, f"Organization concurrency quota exceeded ({o_cnt}/{principal.max_org_concurrent_jobs})"
        return True, None

    def create_job_with_outbox(
        self,
        envelope: TopologyJobEnvelope,
        *,
        target_broker: str = "redis",
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> tuple[bool, int | None]:
        """Atomically persist job + transactional outbox (+ optional device lease) in one PG transaction."""
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    INSERT INTO topo_jobs (
                        job_id, tenant_id, workspace_id, project_id, user_id, device_id,
                        execution_target, execution_target_requested, execution_target_actual,
                        job_type, workload_class, queue, priority, model_version, engine_version,
                        snapshot_id, input_artifact_id, input_hash, idempotency_key, correlation_id,
                        attempt, execution_framework, status, sync_state, deadline, created_at, envelope_json
                    ) VALUES (
                        %(job_id)s, %(tenant_id)s, %(workspace_id)s, %(project_id)s, %(user_id)s, %(device_id)s,
                        %(execution_target)s, %(execution_target_requested)s, %(execution_target_actual)s,
                        %(job_type)s, %(workload_class)s, %(queue)s, %(priority)s, %(model_version)s, %(engine_version)s,
                        %(snapshot_id)s, %(input_artifact_id)s, %(input_hash)s, %(idempotency_key)s, %(correlation_id)s,
                        %(attempt)s, %(execution_framework)s, %(status)s, %(sync_state)s, %(deadline)s, %(created_at)s, %(envelope_json)s::jsonb
                    )
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING job_id
                    """,
                    {
                        "job_id": envelope.job_id,
                        "tenant_id": envelope.tenant_id,
                        "workspace_id": envelope.workspace_id,
                        "project_id": envelope.project_id,
                        "user_id": envelope.user_id,
                        "device_id": envelope.device_id,
                        "execution_target": envelope.execution_target.value,
                        "execution_target_requested": envelope.execution_target_requested.value,
                        "execution_target_actual": envelope.execution_target_actual.value if envelope.execution_target_actual else None,
                        "job_type": envelope.job_type,
                        "workload_class": envelope.workload_class.value,
                        "queue": envelope.queue,
                        "priority": envelope.priority,
                        "model_version": envelope.model_version,
                        "engine_version": envelope.engine_version,
                        "snapshot_id": envelope.snapshot_id,
                        "input_artifact_id": envelope.input_artifact_id,
                        "input_hash": envelope.input_hash,
                        "idempotency_key": envelope.idempotency_key,
                        "correlation_id": envelope.correlation_id,
                        "attempt": envelope.attempt,
                        "execution_framework": envelope.execution_framework,
                        "status": JobStatus.PENDING.value,
                        "sync_state": envelope.sync_state.value,
                        "deadline": envelope.deadline,
                        "created_at": envelope.created_at,
                        "envelope_json": envelope.model_dump_json(),
                    },
                ).fetchone()
                if not row:
                    return False, None

                conn.execute(
                    """
                    INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, execution_target, detail)
                    VALUES (%s, NULL, %s, %s, %s, %s)
                    """,
                    (
                        envelope.job_id,
                        JobStatus.PENDING.value,
                        envelope.attempt,
                        envelope.execution_target.value,
                        envelope.execution_framework,
                    ),
                )
                ob = conn.execute(
                    """
                    INSERT INTO topo_outbox (job_id, target_broker, queue, payload_json)
                    VALUES (%s, %s, %s, %s::jsonb)
                    RETURNING outbox_id
                    """,
                    (envelope.job_id, target_broker, envelope.queue, envelope.model_dump_json()),
                ).fetchone()
                if create_lease:
                    conn.execute(
                        """
                        INSERT INTO topo_leases (job_id, device_id, user_id, tenant_id, queue, priority)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (job_id) DO NOTHING
                        """,
                        (
                            envelope.job_id,
                            envelope.device_id,
                            envelope.user_id,
                            envelope.tenant_id,
                            envelope.queue,
                            envelope.priority,
                        ),
                    )
                outbox_id = int(ob["outbox_id"])
                if fail_after_db_before_publish:
                    # Transaction commits atomically; caller simulates crash before broker publish!
                    return True, outbox_id
                return True, outbox_id

    def mark_outbox_published(self, job_id: str, *, framework: str | None = None) -> None:
        with self._pool.connection() as conn:
            with conn.transaction():
                conn.execute(
                    "UPDATE topo_outbox SET published = TRUE, published_at = NOW() WHERE job_id = %s",
                    (job_id,),
                )
                row = conn.execute(
                    """
                    UPDATE topo_jobs
                    SET status = %s,
                        queued_at = COALESCE(queued_at, NOW()),
                        execution_framework = COALESCE(%s, execution_framework)
                    WHERE job_id = %s AND status = %s
                    RETURNING job_id
                    """,
                    (JobStatus.QUEUED.value, framework, job_id, JobStatus.PENDING.value),
                ).fetchone()
                if row:
                    conn.execute(
                        "INSERT INTO topo_job_events (job_id, from_status, to_status, detail) VALUES (%s, %s, %s, %s)",
                        (job_id, JobStatus.PENDING.value, JobStatus.QUEUED.value, framework),
                    )

    def fetch_unpublished_outbox(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            return conn.execute(
                """
                SELECT outbox_id, job_id, target_broker, queue, payload_json
                FROM topo_outbox
                WHERE published = FALSE
                ORDER BY outbox_id ASC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()

    def lease_device_jobs(
        self,
        *,
        device_id: str,
        user_id: str,
        tenant_id: str,
        limit: int = 1,
        lease_ttl_s: int = 30,
        queues: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Gateway-enforced device leasing (B1/C0/C1/B3/D1) with Fair priority + aging!
        An agent bound to (tenant_id, user_id, device_id) can NEVER lease another user/device's job.
        """
        with self._pool.connection() as conn:
            with conn.transaction():
                q_clause = "AND l.queue = ANY(%s)" if queues else ""
                params: list[Any] = [device_id, user_id, tenant_id, JobStatus.QUEUED.value, JobStatus.PENDING.value]
                if queues:
                    params.append(queues)
                params.append(limit)
                rows = conn.execute(
                    f"""
                    SELECT l.job_id, j.envelope_json, j.queue, j.priority
                    FROM topo_leases l
                    JOIN topo_jobs j ON j.job_id = l.job_id
                    WHERE l.device_id = %s
                      AND l.user_id = %s
                      AND l.tenant_id = %s
                      AND j.status IN (%s, %s)
                      AND j.cancel_requested = FALSE
                      AND (l.lease_expires_at IS NULL OR l.lease_expires_at < NOW())
                      {q_clause}
                    ORDER BY (l.priority + LEAST(10, EXTRACT(EPOCH FROM (NOW() - l.created_at)) / 5.0)) DESC,
                             l.created_at ASC
                    LIMIT %s
                    FOR UPDATE OF l SKIP LOCKED
                    """,
                    tuple(params),
                ).fetchall()
                leased: list[dict[str, Any]] = []
                for r in rows:
                    conn.execute(
                        """
                        UPDATE topo_leases
                        SET leased_by = %s,
                            lease_expires_at = NOW() + (%s || ' seconds')::interval,
                            lease_count = lease_count + 1
                        WHERE job_id = %s
                        """,
                        (device_id, str(lease_ttl_s), r["job_id"]),
                    )
                    leased.append(dict(r))
                return leased

    def claim_running(
        self,
        job_id: str,
        *,
        worker_id: str,
        framework: str,
        actual_target: ExecutionTarget,
        actual_device_id: str | None = None,
    ) -> tuple[str, int]:
        """Atomically verify target/device/revocation/legal transition and claim execution."""
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    SELECT status, cancel_requested, delivery_count, attempt,
                           execution_target_requested, device_id, user_id, model_version
                    FROM topo_jobs WHERE job_id = %s FOR UPDATE
                    """,
                    (job_id,),
                ).fetchone()
                if not row:
                    return ("NOT_FOUND", 0)

                new_del = int(row["delivery_count"]) + 1
                cur_status = JobStatus(row["status"])

                if cur_status in TERMINAL_STATUSES:
                    conn.execute("UPDATE topo_jobs SET delivery_count = %s WHERE job_id = %s", (new_del, job_id))
                    return ("ALREADY_COMPLETED", int(row["attempt"]))

                if row["cancel_requested"]:
                    conn.execute(
                        """
                        UPDATE topo_jobs
                        SET status = %s, delivery_count = %s,
                            cancelled_at = COALESCE(cancelled_at, NOW()),
                            finished_at = COALESCE(finished_at, NOW())
                        WHERE job_id = %s
                        """,
                        (JobStatus.CANCELLED.value, new_del, job_id),
                    )
                    conn.execute(
                        "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s, %s)",
                        (job_id, cur_status.value, JobStatus.CANCELLED.value, int(row["attempt"]), worker_id, "cancelled_before_start"),
                    )
                    return ("CANCELLED", int(row["attempt"]))

                # G-13: Strictly reject unauthorized Local <-> Remote fallback!
                if row["execution_target_requested"] != actual_target.value:
                    conn.execute(
                        "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, execution_target, detail) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        (job_id, cur_status.value, cur_status.value, new_del, worker_id, actual_target.value, "target_mismatch_rejected"),
                    )
                    return ("TARGET_MISMATCH", int(row["attempt"]))

                # G-02: Local execution must strictly match bound device_id!
                if actual_target == ExecutionTarget.LOCAL and actual_device_id and row["device_id"] != actual_device_id:
                    return ("DEVICE_MISMATCH", int(row["attempt"]))

                # SEC-22 / SEC-24 / FI-13: Re-verify remote privilege on execution & retry!
                if actual_target == ExecutionTarget.REMOTE:
                    rev = conn.execute(
                        "SELECT 1 FROM topo_revoked_remote_users WHERE user_id = %s", (row["user_id"],)
                    ).fetchone()
                    if rev is not None:
                        conn.execute(
                            """
                            UPDATE topo_jobs
                            SET status = %s, error_class = %s, error_message = %s, finished_at = NOW(), delivery_count = %s
                            WHERE job_id = %s
                            """,
                            (
                                JobStatus.FAILED.value,
                                ErrorClass.PERMANENT.value,
                                "Remote Computing privilege revoked prior to execution/retry",
                                new_del,
                                job_id,
                            ),
                        )
                        conn.execute(
                            "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s, %s)",
                            (job_id, cur_status.value, JobStatus.FAILED.value, new_del, worker_id, "remote_privilege_revoked"),
                        )
                        return ("REVOKED", int(row["attempt"]))

                # SEC-10: Model version enforcement
                if row["model_version"] not in SUPPORTED_MODEL_VERSIONS:
                    conn.execute(
                        """
                        UPDATE topo_jobs
                        SET status = %s, error_class = %s, error_message = %s, finished_at = NOW(), delivery_count = %s
                        WHERE job_id = %s
                        """,
                        (
                            JobStatus.FAILED.value,
                            ErrorClass.VALIDATION.value,
                            f"Unsupported model_version: {row['model_version']}",
                            new_del,
                            job_id,
                        ),
                    )
                    return ("INVALID_MODEL", int(row["attempt"]))

                if not is_legal_transition(cur_status, JobStatus.RUNNING):
                    return ("ILLEGAL_TRANSITION", int(row["attempt"]))

                attempt = new_del
                conn.execute(
                    """
                    UPDATE topo_jobs
                    SET status = %s,
                        attempt = %s,
                        delivery_count = %s,
                        worker_id = %s,
                        execution_framework = %s,
                        execution_target_actual = %s,
                        started_at = COALESCE(started_at, NOW()),
                        heartbeat_at = NOW()
                    WHERE job_id = %s
                    """,
                    (
                        JobStatus.RUNNING.value,
                        attempt,
                        new_del,
                        worker_id,
                        framework,
                        actual_target.value,
                        job_id,
                    ),
                )
                conn.execute(
                    "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, execution_target) VALUES (%s, %s, %s, %s, %s, %s)",
                    (job_id, cur_status.value, JobStatus.RUNNING.value, attempt, worker_id, actual_target.value),
                )
                return ("RUN", attempt)

    def record_result_idempotent(self, result: TopologyJobResult) -> bool:
        """Persist job result + artifact metadata idempotently (`UNIQUE(idempotency_key)`)."""
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s FOR UPDATE", (result.job_id,)).fetchone()
                if not row:
                    return False
                cur = JobStatus(row["status"])
                inserted = conn.execute(
                    """
                    INSERT INTO topo_job_results (
                        job_id, idempotency_key, tenant_id, workspace_id, project_id, user_id, device_id,
                        job_type, status, execution_target_requested, execution_target_actual, attempt,
                        worker_id, execution_framework, result_digest, output_artifact_id, output_hash,
                        artifact_bytes, metrics_json, summary_json, completed_at
                    ) VALUES (
                        %(job_id)s, %(idempotency_key)s, %(tenant_id)s, %(workspace_id)s, %(project_id)s, %(user_id)s, %(device_id)s,
                        %(job_type)s, %(status)s, %(execution_target_requested)s, %(execution_target_actual)s, %(attempt)s,
                        %(worker_id)s, %(execution_framework)s, %(result_digest)s, %(output_artifact_id)s, %(output_hash)s,
                        %(artifact_bytes)s, %(metrics_json)s::jsonb, %(summary_json)s::jsonb, NOW()
                    )
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING result_id
                    """,
                    {
                        "job_id": result.job_id,
                        "idempotency_key": result.idempotency_key,
                        "tenant_id": result.tenant_id,
                        "workspace_id": result.workspace_id,
                        "project_id": result.project_id,
                        "user_id": result.user_id,
                        "device_id": result.device_id,
                        "job_type": result.job_type,
                        "status": result.status.value,
                        "execution_target_requested": result.execution_target_requested.value,
                        "execution_target_actual": result.execution_target_actual.value,
                        "attempt": result.attempt,
                        "worker_id": result.worker_id,
                        "execution_framework": result.execution_framework,
                        "result_digest": result.result_digest,
                        "output_artifact_id": result.output_artifact_id,
                        "output_hash": result.output_hash,
                        "artifact_bytes": result.artifact_bytes,
                        "metrics_json": json.dumps(result.metrics),
                        "summary_json": json.dumps(result.summary),
                    },
                ).fetchone()

                if cur != JobStatus.COMPLETED and is_legal_transition(cur, JobStatus.COMPLETED):
                    conn.execute(
                        """
                        UPDATE topo_jobs
                        SET status = %s,
                            execution_target_actual = %s,
                            output_artifact_id = COALESCE(%s, output_artifact_id),
                            output_hash = COALESCE(%s, output_hash),
                            sync_state = %s,
                            progress_pct = 100.0,
                            finished_at = COALESCE(finished_at, NOW()),
                            synced_at = CASE WHEN %s = 'synced' THEN COALESCE(synced_at, NOW()) ELSE synced_at END,
                            heartbeat_at = NOW(),
                            error_class = NULL,
                            error_message = NULL
                        WHERE job_id = %s
                        """,
                        (
                            JobStatus.COMPLETED.value,
                            result.execution_target_actual.value,
                            result.output_artifact_id,
                            result.output_hash,
                            result.sync_state.value,
                            result.sync_state.value,
                            result.job_id,
                        ),
                    )
                    conn.execute(
                        "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, execution_target, detail) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        (
                            result.job_id,
                            cur.value,
                            JobStatus.COMPLETED.value,
                            result.attempt,
                            result.worker_id,
                            result.execution_target_actual.value,
                            result.result_digest,
                        ),
                    )
                if result.output_artifact_id and result.output_hash:
                    conn.execute(
                        """
                        INSERT INTO topo_artifacts (artifact_id, job_id, tenant_id, project_id, sha256_hash, size_bytes)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (artifact_id) DO NOTHING
                        """,
                        (
                            result.output_artifact_id,
                            result.job_id,
                            result.tenant_id,
                            result.project_id,
                            result.output_hash,
                            result.artifact_bytes,
                        ),
                    )
                conn.execute("DELETE FROM topo_leases WHERE job_id = %s", (result.job_id,))
                return inserted is not None

    def upsert_synced_local_job(
        self,
        envelope: TopologyJobEnvelope,
        result: TopologyJobResult | None,
        *,
        status: JobStatus,
        expected_snapshot_id: str | None = None,
    ) -> dict[str, Any]:
        """Idempotently reconcile a job executed offline/autonomously on a Local Runtime (B2/C2/E1)."""
        proj = self.get_project(envelope.project_id)
        if expected_snapshot_id and proj and proj["active_snapshot_id"] != expected_snapshot_id:
            return {"accepted": False, "conflict": True, "reason": "stale_snapshot_conflict"}
        if envelope.model_version not in SUPPORTED_MODEL_VERSIONS:
            return {"accepted": False, "conflict": False, "reason": "unsupported_model_version"}

        created, _ = self.create_job_with_outbox(envelope, target_broker="local_autonomous", create_lease=False)
        if created:
            self.mark_outbox_published(envelope.job_id, framework=envelope.execution_framework or "local-autonomous")

        if status == JobStatus.COMPLETED and result is not None:
            with self._pool.connection() as conn:
                cur_row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s", (envelope.job_id,)).fetchone()
                if cur_row and cur_row["status"] in (JobStatus.PENDING.value, JobStatus.QUEUED.value):
                    self.claim_running(
                        envelope.job_id,
                        worker_id=result.worker_id,
                        framework=result.execution_framework,
                        actual_target=ExecutionTarget.LOCAL,
                        actual_device_id=envelope.device_id,
                    )
            synced_res = result.model_copy(update={"sync_state": SyncState.SYNCED})
            inserted = self.record_result_idempotent(synced_res)
            return {"accepted": True, "inserted": inserted, "sync_state": SyncState.SYNCED.value}

        if status == JobStatus.CANCELLED:
            self.request_cancel(envelope.job_id)
            return {"accepted": True, "inserted": False, "sync_state": SyncState.SYNCED.value}

        if status in (JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.RESOURCE_LIMIT_REACHED):
            self.mark_terminal_failure(
                envelope.job_id,
                status=status,
                attempt=envelope.attempt,
                error_class=ErrorClass.PERMANENT,
                error_message="Synced local terminal status",
                worker_id=envelope.device_id,
            )
            return {"accepted": True, "inserted": False, "sync_state": SyncState.SYNCED.value}

        return {"accepted": True, "inserted": False, "sync_state": SyncState.SYNCED.value}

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
            with conn.transaction():
                row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s FOR UPDATE", (job_id,)).fetchone()
                if not row:
                    return
                cur = JobStatus(row["status"])
                if cur in TERMINAL_STATUSES:
                    return
                conn.execute(
                    """
                    UPDATE topo_jobs
                    SET status = %s, error_class = %s, error_message = %s, heartbeat_at = NOW()
                    WHERE job_id = %s
                    """,
                    (JobStatus.RETRY_SCHEDULED.value, error_class.value, error_message[:500], job_id),
                )
                conn.execute(
                    "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s, %s)",
                    (job_id, cur.value, JobStatus.RETRY_SCHEDULED.value, attempt, worker_id, error_message[:300]),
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
            with conn.transaction():
                row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s FOR UPDATE", (job_id,)).fetchone()
                if not row:
                    return
                cur = JobStatus(row["status"])
                if cur == JobStatus.COMPLETED:
                    return
                if cur != status and not is_legal_transition(cur, status):
                    return
                conn.execute(
                    """
                    UPDATE topo_jobs
                    SET status = %s,
                        error_class = %s,
                        error_message = %s,
                        cancelled_at = CASE WHEN %s = %s THEN COALESCE(cancelled_at, NOW()) ELSE cancelled_at END,
                        finished_at = COALESCE(finished_at, NOW()),
                        heartbeat_at = NOW()
                    WHERE job_id = %s
                    """,
                    (
                        status.value,
                        error_class.value,
                        error_message[:500],
                        status.value,
                        JobStatus.CANCELLED.value,
                        job_id,
                    ),
                )
                conn.execute(
                    "INSERT INTO topo_job_events (job_id, from_status, to_status, attempt, worker_id, detail) VALUES (%s, %s, %s, %s, %s, %s)",
                    (job_id, cur.value, status.value, attempt, worker_id, error_message[:300]),
                )
                conn.execute("DELETE FROM topo_leases WHERE job_id = %s", (job_id,))

    def is_cancelled(self, job_id: str) -> bool:
        with self._pool.connection() as conn:
            row = conn.execute("SELECT cancel_requested, status FROM topo_jobs WHERE job_id = %s", (job_id,)).fetchone()
            if not row:
                return False
            return bool(row["cancel_requested"]) or row["status"] == JobStatus.CANCELLED.value

    def request_cancel(self, job_id: str) -> bool:
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s FOR UPDATE", (job_id,)).fetchone()
                if not row:
                    return False
                cur = JobStatus(row["status"])
                if cur in TERMINAL_STATUSES:
                    return cur == JobStatus.CANCELLED
                if cur in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RETRY_SCHEDULED):
                    conn.execute(
                        """
                        UPDATE topo_jobs
                        SET cancel_requested = TRUE,
                            cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
                            status = %s,
                            cancelled_at = COALESCE(cancelled_at, NOW()),
                            finished_at = COALESCE(finished_at, NOW())
                        WHERE job_id = %s
                        """,
                        (JobStatus.CANCELLED.value, job_id),
                    )
                    conn.execute(
                        "INSERT INTO topo_job_events (job_id, from_status, to_status, detail) VALUES (%s, %s, %s, %s)",
                        (job_id, cur.value, JobStatus.CANCELLED.value, "cancelled_while_queued"),
                    )
                    conn.execute("DELETE FROM topo_leases WHERE job_id = %s", (job_id,))
                else:
                    conn.execute(
                        "UPDATE topo_jobs SET cancel_requested = TRUE, cancel_requested_at = COALESCE(cancel_requested_at, NOW()) WHERE job_id = %s",
                        (job_id,),
                    )
                return True

    def retarget_before_start(self, job_id: str, new_target: ExecutionTarget, new_queue: str) -> bool:
        """Allow explicit user-authorized execution target change ONLY while Pending/Queued (before execution)."""
        with self._pool.connection() as conn:
            with conn.transaction():
                row = conn.execute("SELECT status FROM topo_jobs WHERE job_id = %s FOR UPDATE", (job_id,)).fetchone()
                if not row or row["status"] not in (JobStatus.PENDING.value, JobStatus.QUEUED.value):
                    return False
                conn.execute(
                    """
                    UPDATE topo_jobs
                    SET execution_target = %s,
                        execution_target_requested = %s,
                        queue = %s
                    WHERE job_id = %s
                    """,
                    (new_target.value, new_target.value, new_queue, job_id),
                )
                return True

    def update_progress(self, job_id: str, progress_pct: float) -> None:
        with self._pool.connection() as conn:
            conn.execute(
                "UPDATE topo_jobs SET progress_pct = %s, heartbeat_at = NOW() WHERE job_id = %s AND status = %s",
                (min(100.0, max(0.0, progress_pct)), job_id, JobStatus.RUNNING.value),
            )

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._pool.connection() as conn:
            return conn.execute(
                """
                SELECT j.*, r.result_digest, r.metrics_json, r.summary_json,
                       r.artifact_bytes, r.completed_at AS result_completed_at
                FROM topo_jobs j
                LEFT JOIN topo_job_results r ON r.job_id = j.job_id
                WHERE j.job_id = %s
                """,
                (job_id,),
            ).fetchone()

    def get_job_events(self, job_id: str) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            return [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM topo_job_events WHERE job_id = %s ORDER BY event_id ASC",
                    (job_id,),
                ).fetchall()
            ]

    def count_result_rows(self, job_id: str | None = None) -> int:
        with self._pool.connection() as conn:
            if job_id:
                return int(
                    conn.execute("SELECT COUNT(*) AS c FROM topo_job_results WHERE job_id = %s", (job_id,)).fetchone()["c"]
                )
            return int(conn.execute("SELECT COUNT(*) AS c FROM topo_job_results").fetchone()["c"])

    def find_orphaned_running(self, stale_after_s: float = 8.0) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            return [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT job_id, envelope_json, attempt, queue, execution_target_requested
                    FROM topo_jobs
                    WHERE status = %s
                      AND heartbeat_at < NOW() - (%s || ' seconds')::interval
                    """,
                    (JobStatus.RUNNING.value, str(stale_after_s)),
                ).fetchall()
            ]

    def wait_for_jobs(
        self,
        job_ids: list[str],
        *,
        timeout_s: float = 120.0,
        poll_interval_s: float = 0.04,
    ) -> dict[str, dict[str, Any]]:
        deadline = time.perf_counter() + timeout_s
        terminal = [s.value for s in TERMINAL_STATUSES]
        while True:
            with self._pool.connection() as conn:
                cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) AS c FROM topo_jobs WHERE job_id = ANY(%s) AND status = ANY(%s)",
                        (job_ids, terminal),
                    ).fetchone()["c"]
                )
                if cnt >= len(job_ids):
                    break
            if time.perf_counter() >= deadline:
                break
            time.sleep(poll_interval_s)

        with self._pool.connection() as conn:
            rows = conn.execute(
                """
                SELECT j.*, r.result_digest, r.metrics_json, r.summary_json, r.artifact_bytes
                FROM topo_jobs j
                LEFT JOIN topo_job_results r ON r.job_id = j.job_id
                WHERE j.job_id = ANY(%s)
                """,
                (job_ids,),
            ).fetchall()
            return {r["job_id"]: dict(r) for r in rows}

    def pg_diagnostics(self) -> dict[str, Any]:
        with self._pool.connection() as conn:
            conns = conn.execute(
                "SELECT state, COUNT(*) AS cnt FROM pg_stat_activity WHERE datname = current_database() GROUP BY state"
            ).fetchall()
            wal = conn.execute(
                "SELECT pg_current_wal_lsn()::text AS lsn, pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0') AS wal_bytes"
            ).fetchone()
            return {
                "total_connections": sum(int(r["cnt"]) for r in conns),
                "wal_lsn": wal["lsn"],
                "wal_bytes": int(wal["wal_bytes"]),
            }


# ==================== CLIENT-SIDE LOCAL RUNTIME STORE (SQLITE WAL) ====================

LOCAL_SQLITE_SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS local_jobs (
    job_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    job_type TEXT NOT NULL,
    queue TEXT NOT NULL,
    status TEXT NOT NULL,
    sync_state TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    worker_id TEXT,
    result_digest TEXT,
    output_artifact_id TEXT,
    output_hash TEXT,
    artifact_bytes INTEGER NOT NULL DEFAULT 0,
    metrics_json TEXT DEFAULT '{}',
    summary_json TEXT DEFAULT '{}',
    envelope_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    synced_at TEXT,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS local_sync_outbox (
    outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL UNIQUE,
    payload_json TEXT NOT NULL,
    sync_state TEXT NOT NULL DEFAULT 'pending_sync',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    synced_at TEXT
);
"""


class LocalRuntimeStore:
    """Durable client-side local job registry & sync outbox (works 100% offline in B2/C2/E1)."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(LOCAL_SQLITE_SCHEMA)
            finally:
                conn.close()

    def reset(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("DELETE FROM local_sync_outbox")
                conn.execute("DELETE FROM local_jobs")
            finally:
                conn.close()

    def create_local_job(self, envelope: TopologyJobEnvelope) -> bool:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO local_jobs (
                        job_id, idempotency_key, tenant_id, workspace_id, project_id, user_id, device_id,
                        job_type, queue, status, sync_state, envelope_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        envelope.job_id,
                        envelope.idempotency_key,
                        envelope.tenant_id,
                        envelope.workspace_id,
                        envelope.project_id,
                        envelope.user_id,
                        envelope.device_id,
                        envelope.job_type,
                        envelope.queue,
                        JobStatus.QUEUED.value,
                        SyncState.PENDING_SYNC.value,
                        envelope.model_dump_json(),
                        envelope.created_at,
                    ),
                )
                return cur.rowcount > 0
            finally:
                conn.close()

    def claim_local_running(self, job_id: str, *, worker_id: str) -> tuple[str, int]:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT status, cancel_requested, delivery_count, attempt FROM local_jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if not row:
                    conn.execute("ROLLBACK")
                    return ("NOT_FOUND", 0)
                new_del = int(row["delivery_count"]) + 1
                if row["status"] in {s.value for s in TERMINAL_STATUSES}:
                    conn.execute("UPDATE local_jobs SET delivery_count = ? WHERE job_id = ?", (new_del, job_id))
                    conn.execute("COMMIT")
                    return ("ALREADY_COMPLETED", int(row["attempt"]))
                if row["cancel_requested"]:
                    now = datetime.now(timezone.utc).isoformat()
                    conn.execute(
                        "UPDATE local_jobs SET status = ?, delivery_count = ?, finished_at = ? WHERE job_id = ?",
                        (JobStatus.CANCELLED.value, new_del, now, job_id),
                    )
                    conn.execute("COMMIT")
                    return ("CANCELLED", int(row["attempt"]))
                now = datetime.now(timezone.utc).isoformat()
                conn.execute(
                    """
                    UPDATE local_jobs
                    SET status = ?, attempt = ?, delivery_count = ?, worker_id = ?,
                        started_at = COALESCE(started_at, ?)
                    WHERE job_id = ?
                    """,
                    (JobStatus.RUNNING.value, new_del, new_del, worker_id, now, job_id),
                )
                conn.execute("COMMIT")
                return ("RUN", new_del)
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def is_cancelled(self, job_id: str) -> bool:
        conn = self._connect()
        try:
            row = conn.execute("SELECT cancel_requested, status FROM local_jobs WHERE job_id = ?", (job_id,)).fetchone()
            return bool(row and (row["cancel_requested"] or row["status"] == JobStatus.CANCELLED.value))
        finally:
            conn.close()

    def request_cancel(self, job_id: str) -> bool:
        with self._lock:
            conn = self._connect()
            try:
                now = datetime.now(timezone.utc).isoformat()
                row = conn.execute("SELECT status, envelope_json FROM local_jobs WHERE job_id = ?", (job_id,)).fetchone()
                if not row:
                    return False
                if row["status"] in (JobStatus.PENDING.value, JobStatus.QUEUED.value):
                    conn.execute(
                        "UPDATE local_jobs SET cancel_requested = 1, status = ?, finished_at = ? WHERE job_id = ?",
                        (JobStatus.CANCELLED.value, now, job_id),
                    )
                    payload = json.dumps({"envelope": json.loads(row["envelope_json"]), "result": None, "status": JobStatus.CANCELLED.value})
                    conn.execute(
                        """
                        INSERT INTO local_sync_outbox (job_id, payload_json, sync_state, created_at)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(job_id) DO UPDATE SET payload_json = excluded.payload_json, sync_state = 'pending_sync'
                        """,
                        (job_id, payload, SyncState.PENDING_SYNC.value, now),
                    )
                else:
                    conn.execute("UPDATE local_jobs SET cancel_requested = 1 WHERE job_id = ?", (job_id,))
                return True
            finally:
                conn.close()

    def record_local_completion(self, envelope: TopologyJobEnvelope, result: TopologyJobResult) -> None:
        with self._lock:
            conn = self._connect()
            try:
                now = datetime.now(timezone.utc).isoformat()
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE local_jobs
                    SET status = ?, sync_state = ?, worker_id = ?, result_digest = ?,
                        output_artifact_id = ?, output_hash = ?, artifact_bytes = ?,
                        metrics_json = ?, summary_json = ?, finished_at = ?
                    WHERE job_id = ?
                    """,
                    (
                        result.status.value,
                        SyncState.PENDING_SYNC.value,
                        result.worker_id,
                        result.result_digest,
                        result.output_artifact_id,
                        result.output_hash,
                        result.artifact_bytes,
                        json.dumps(result.metrics),
                        json.dumps(result.summary),
                        now,
                        envelope.job_id,
                    ),
                )
                outbox_payload = json.dumps(
                    {
                        "envelope": json.loads(envelope.model_dump_json()),
                        "result": json.loads(result.model_dump_json()),
                        "status": result.status.value,
                    }
                )
                conn.execute(
                    """
                    INSERT INTO local_sync_outbox (job_id, payload_json, sync_state, created_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        payload_json = excluded.payload_json,
                        sync_state = CASE WHEN local_sync_outbox.sync_state = 'synced' THEN 'synced' ELSE 'pending_sync' END
                    """,
                    (envelope.job_id, outbox_payload, SyncState.PENDING_SYNC.value, now),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def record_local_failure(self, envelope: TopologyJobEnvelope, status: JobStatus, message: str) -> None:
        with self._lock:
            conn = self._connect()
            try:
                now = datetime.now(timezone.utc).isoformat()
                conn.execute(
                    "UPDATE local_jobs SET status = ?, error_message = ?, finished_at = ? WHERE job_id = ?",
                    (status.value, message[:500], now, envelope.job_id),
                )
                payload = json.dumps({"envelope": json.loads(envelope.model_dump_json()), "result": None, "status": status.value})
                conn.execute(
                    """
                    INSERT INTO local_sync_outbox (job_id, payload_json, sync_state, created_at)
                    VALUES (?, ?, 'pending_sync', ?)
                    ON CONFLICT(job_id) DO UPDATE SET payload_json = excluded.payload_json, sync_state = 'pending_sync'
                    """,
                    (envelope.job_id, payload, now),
                )
            finally:
                conn.close()

    def fetch_pending_sync(self, limit: int = 50) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT outbox_id, job_id, payload_json, sync_state, attempts
                FROM local_sync_outbox
                WHERE sync_state IN ('pending_sync', 'sync_failed')
                ORDER BY outbox_id ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def mark_sync_outcome(self, job_id: str, sync_state: SyncState, error: str | None = None) -> None:
        with self._lock:
            conn = self._connect()
            try:
                now = datetime.now(timezone.utc).isoformat()
                conn.execute(
                    """
                    UPDATE local_sync_outbox
                    SET sync_state = ?, attempts = attempts + 1, last_error = ?,
                        synced_at = CASE WHEN ? = 'synced' THEN ? ELSE synced_at END
                    WHERE job_id = ?
                    """,
                    (sync_state.value, error, sync_state.value, now, job_id),
                )
                conn.execute(
                    """
                    UPDATE local_jobs
                    SET sync_state = ?, synced_at = CASE WHEN ? = 'synced' THEN ? ELSE synced_at END
                    WHERE job_id = ?
                    """,
                    (sync_state.value, sync_state.value, now, job_id),
                )
            finally:
                conn.close()

    def get_local_job(self, job_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM local_jobs WHERE job_id = ?", (job_id,)).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def wait_for_local_jobs(self, job_ids: list[str], *, timeout_s: float = 90.0, poll_s: float = 0.03) -> dict[str, dict[str, Any]]:
        deadline = time.perf_counter() + timeout_s
        term = tuple(s.value for s in TERMINAL_STATUSES)
        placeholders = ",".join("?" for _ in job_ids)
        term_ph = ",".join("?" for _ in term)
        while True:
            conn = self._connect()
            try:
                cnt = conn.execute(
                    f"SELECT COUNT(*) FROM local_jobs WHERE job_id IN ({placeholders}) AND status IN ({term_ph})",
                    tuple(job_ids) + term,
                ).fetchone()[0]
                if int(cnt) >= len(job_ids):
                    break
            finally:
                conn.close()
            if time.perf_counter() >= deadline:
                break
            time.sleep(poll_s)
        conn = self._connect()
        try:
            rows = conn.execute(
                f"SELECT * FROM local_jobs WHERE job_id IN ({placeholders})", tuple(job_ids)
            ).fetchall()
            return {r["job_id"]: dict(r) for r in rows}
        finally:
            conn.close()

    def backlog_count(self) -> int:
        conn = self._connect()
        try:
            return int(
                conn.execute("SELECT COUNT(*) FROM local_sync_outbox WHERE sync_state != 'synced'").fetchone()[0]
            )
        finally:
            conn.close()
