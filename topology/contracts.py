"""Extended Multi-Tenant, Local/Remote & Sync Job Contracts for MSG-BENCH-02.

Extends (without duplicating) `messaging.contracts.models` with Section 13 fields:
workspace_id, tenant_id, user_id, device_id, execution_target(_requested/_actual),
model_version, engine_version, input/output artifact IDs & SHA-256 hashes, sync_state,
signed HMAC-SHA256 bearer authentication, RBAC permissions, and tenant quotas.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from messaging.contracts.models import (
    CONTRACT_VERSION,
    FORBIDDEN_SECRET_KEYS,
    MAX_ENVELOPE_BYTES,
    MAX_JSON_DEPTH,
    SAFE_ID_RE,
    ErrorClass,
    JobEnvelope,
    JobResult,
    JobStatus,
    ResourceLimits,
    TERMINAL_STATUSES,
    ValidationJobError,
    WorkloadClass,
    _check_no_secrets_and_depth,
)

TOPO_CONTRACT_VERSION = "2.0.0"
ENGINE_VERSION = "0.2.0-topo-bench"
SUPPORTED_MODEL_VERSIONS = frozenset({"2.0", "2.1"})
DEFAULT_MODEL_VERSION = "2.1"
AUTH_HMAC_SECRET = os.environ.get("TOPO_AUTH_SECRET", "topo-bench-ephemeral-hmac-key-2026").encode("utf-8")

# Strict legal state machine transitions (Section 13 & 17)
LEGAL_STATUS_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset(
        {JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.FAILED, JobStatus.TIMED_OUT}
    ),
    JobStatus.QUEUED: frozenset(
        {JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.FAILED, JobStatus.TIMED_OUT}
    ),
    JobStatus.RUNNING: frozenset(
        {
            JobStatus.COMPLETED,
            JobStatus.FAILED,
            JobStatus.CANCELLED,
            JobStatus.TIMED_OUT,
            JobStatus.RESOURCE_LIMIT_REACHED,
            JobStatus.RETRY_SCHEDULED,
        }
    ),
    JobStatus.RETRY_SCHEDULED: frozenset(
        {JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.FAILED, JobStatus.TIMED_OUT}
    ),
    JobStatus.COMPLETED: frozenset(),
    JobStatus.FAILED: frozenset(),
    JobStatus.CANCELLED: frozenset(),
    JobStatus.TIMED_OUT: frozenset(),
    JobStatus.RESOURCE_LIMIT_REACHED: frozenset(),
}


class ExecutionTarget(str, Enum):
    LOCAL = "local"
    REMOTE = "remote"


class SyncState(str, Enum):
    NOT_APPLICABLE = "not_applicable"
    LOCAL_ONLY = "local_only"
    PENDING_SYNC = "pending_sync"
    SYNCING = "syncing"
    SYNCED = "synced"
    SYNC_CONFLICT = "sync_conflict"
    SYNC_FAILED = "sync_failed"


class TopologyResourceLimits(ResourceLimits):
    """Extends base ResourceLimits with explicit CPU/concurrency guardrails."""

    max_cpu_seconds: float = Field(default=60.0, gt=0.0, le=3600.0)


class TopologyJobEnvelope(BaseModel):
    """Canonical Section 13 multi-tenant Local/Remote job contract (zero secret / thin payload)."""

    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(default_factory=lambda: f"tjob-{uuid.uuid4().hex[:16]}")
    project_id: str = Field(default="proj-org-a-001")
    workspace_id: str = Field(default="ws-org-a-main")
    tenant_id: str = Field(default="org-a")
    user_id: str = Field(default="user-01")
    device_id: str = Field(default="dev-01")

    execution_target: ExecutionTarget = Field(default=ExecutionTarget.LOCAL)
    execution_target_requested: ExecutionTarget = Field(default=ExecutionTarget.LOCAL)
    execution_target_actual: ExecutionTarget | None = Field(default=None)

    job_type: str
    workload_class: WorkloadClass = Field(default=WorkloadClass.CPU_BOUND)
    priority: int = Field(default=5, ge=0, le=10)

    model_version: str = Field(default=DEFAULT_MODEL_VERSION)
    engine_version: str = Field(default=ENGINE_VERSION)
    snapshot_id: str = Field(default="snap-v1")

    input_artifact_id: str = Field(default="art-in-default")
    input_hash: str = Field(default="0" * 64)
    output_artifact_id: str | None = Field(default=None)
    output_hash: str | None = Field(default=None)

    idempotency_key: str = Field(default_factory=lambda: f"tidem-{uuid.uuid4().hex[:16]}")
    correlation_id: str = Field(default_factory=lambda: f"tcorr-{uuid.uuid4().hex[:12]}")
    attempt: int = Field(default=1, ge=1, le=50)

    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    started_at: str | None = Field(default=None)
    completed_at: str | None = Field(default=None)
    deadline: str | None = Field(default=None)

    resource_limits: TopologyResourceLimits = Field(default_factory=TopologyResourceLimits)
    execution_parameters: dict[str, Any] = Field(default_factory=dict)

    queue: str = Field(default="cpu.heavy")
    contract_version: str = Field(default=TOPO_CONTRACT_VERSION)
    sync_state: SyncState = Field(default=SyncState.NOT_APPLICABLE)
    execution_framework: str | None = Field(default=None)

    @field_validator(
        "job_id",
        "project_id",
        "workspace_id",
        "tenant_id",
        "user_id",
        "device_id",
        "job_type",
        "model_version",
        "engine_version",
        "snapshot_id",
        "input_artifact_id",
        "idempotency_key",
        "correlation_id",
        "queue",
    )
    @classmethod
    def _validate_safe_id(cls, value: str) -> str:
        if not SAFE_ID_RE.match(value):
            raise ValueError(f"Unsafe or malformed identifier: {value!r}")
        return value

    @field_validator("contract_version")
    @classmethod
    def _validate_contract(cls, value: str) -> str:
        if value != TOPO_CONTRACT_VERSION:
            raise ValueError(f"Unsupported contract_version {value!r}; expected {TOPO_CONTRACT_VERSION!r}")
        return value

    @field_validator("execution_parameters")
    @classmethod
    def _validate_params(cls, params: dict[str, Any]) -> dict[str, Any]:
        _check_no_secrets_and_depth(params, depth=0)
        if "components" in params or "relationships" in params:
            raise ValueError("Thin-message violation: full graphs must be referenced via snapshot_id/input_artifact_id")
        return params

    def is_past_deadline(self) -> bool:
        if not self.deadline:
            return False
        dt = datetime.fromisoformat(self.deadline.replace("Z", "+00:00"))
        return datetime.now(timezone.utc) > dt

    def to_messaging_envelope(self) -> JobEnvelope:
        """Project into Experiment 02 JobEnvelope so messaging.workloads.catalog runs without code duplication."""
        return JobEnvelope(
            job_id=self.job_id,
            project_id=self.project_id,
            snapshot_id=self.snapshot_id,
            job_type=self.job_type,
            priority=self.priority,
            attempt=self.attempt,
            idempotency_key=self.idempotency_key,
            contract_version=CONTRACT_VERSION,
            execution_parameters=self.execution_parameters,
            resource_limits=ResourceLimits(
                timeout_s=self.resource_limits.timeout_s,
                max_memory_mb=self.resource_limits.max_memory_mb,
                max_retries=self.resource_limits.max_retries,
                backoff_base_s=self.resource_limits.backoff_base_s,
                max_result_bytes=self.resource_limits.max_result_bytes,
            ),
            correlation_id=self.correlation_id,
            deadline=self.deadline,
            created_at=self.created_at,
            queue=self.queue,
            workload_class=self.workload_class,
            execution_framework=self.execution_framework,
        )

    @classmethod
    def make(
        cls,
        job_type: str,
        *,
        tenant_id: str = "org-a",
        workspace_id: str = "ws-org-a-main",
        project_id: str = "proj-org-a-001",
        user_id: str = "user-01",
        device_id: str = "dev-01",
        execution_target: ExecutionTarget = ExecutionTarget.LOCAL,
        snapshot_id: str = "snap-v1",
        model_version: str = DEFAULT_MODEL_VERSION,
        priority: int = 5,
        queue: str = "cpu.heavy",
        workload_class: WorkloadClass = WorkloadClass.CPU_BOUND,
        execution_parameters: dict[str, Any] | None = None,
        resource_limits: TopologyResourceLimits | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        deadline_s: float | None = None,
        job_id: str | None = None,
        sync_state: SyncState = SyncState.NOT_APPLICABLE,
    ) -> "TopologyJobEnvelope":
        now = datetime.now(timezone.utc)
        deadline = (now + timedelta(seconds=deadline_s)).isoformat() if deadline_s else None
        jid = job_id or f"tjob-{uuid.uuid4().hex[:16]}"
        params = execution_parameters or {}
        in_hash = compute_canonical_sha256(
            {
                "job_type": job_type,
                "snapshot_id": snapshot_id,
                "model_version": model_version,
                "params": params,
            }
        )
        return cls(
            job_id=jid,
            project_id=project_id,
            workspace_id=workspace_id,
            tenant_id=tenant_id,
            user_id=user_id,
            device_id=device_id,
            execution_target=execution_target,
            execution_target_requested=execution_target,
            execution_target_actual=None,
            job_type=job_type,
            workload_class=workload_class,
            priority=priority,
            model_version=model_version,
            engine_version=ENGINE_VERSION,
            snapshot_id=snapshot_id,
            input_artifact_id=f"art-in-{snapshot_id}",
            input_hash=in_hash,
            idempotency_key=idempotency_key or f"tidem-{jid}",
            correlation_id=correlation_id or f"tcorr-{jid[-12:]}",
            attempt=1,
            created_at=now.isoformat(),
            deadline=deadline,
            resource_limits=resource_limits or TopologyResourceLimits(),
            execution_parameters=params,
            queue=queue,
            sync_state=sync_state,
        )


class TopologyJobResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str
    idempotency_key: str
    tenant_id: str
    workspace_id: str
    project_id: str
    user_id: str
    device_id: str
    job_type: str
    status: JobStatus
    execution_target_requested: ExecutionTarget
    execution_target_actual: ExecutionTarget
    attempt: int = 1
    worker_id: str = "unknown"
    execution_framework: str = "unknown"
    queue: str = "cpu.heavy"
    model_version: str = DEFAULT_MODEL_VERSION
    engine_version: str = ENGINE_VERSION
    snapshot_id: str = "snap-v1"
    result_digest: str | None = None
    output_artifact_id: str | None = None
    output_hash: str | None = None
    artifact_bytes: int = 0
    metrics: dict[str, Any] = Field(default_factory=dict)
    summary: dict[str, Any] = Field(default_factory=dict)
    error_class: ErrorClass | None = None
    error_message: str | None = None
    sync_state: SyncState = SyncState.NOT_APPLICABLE
    completed_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class AuthPrincipal(BaseModel):
    """Authenticated user or technical Local Agent / Remote Worker identity."""

    model_config = ConfigDict(extra="forbid")

    principal_type: str = Field(default="user")  # "user" | "local_agent" | "remote_worker"
    user_id: str
    tenant_id: str
    workspace_id: str
    device_id: str | None = None
    allowed_projects: list[str] = Field(default_factory=list)
    permissions: list[str] = Field(default_factory=list)
    max_concurrent_jobs: int = 8
    max_memory_mb: int = 512
    max_org_concurrent_jobs: int = 32
    token_id: str = Field(default_factory=lambda: f"tok-{uuid.uuid4().hex[:12]}")
    exp: int = Field(default_factory=lambda: int(time.time()) + 3600)

    def has_perm(self, perm: str) -> bool:
        return perm in self.permissions or "*" in self.permissions


def compute_canonical_sha256(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_artifact_hash(payload_bytes: bytes) -> str:
    return hashlib.sha256(payload_bytes).hexdigest()


def serialize_topo_envelope(envelope: TopologyJobEnvelope) -> str:
    raw = envelope.model_dump_json()
    raw_bytes = raw.encode("utf-8")
    if len(raw_bytes) > MAX_ENVELOPE_BYTES:
        raise ValidationJobError(
            f"Envelope size {len(raw_bytes)} bytes exceeds hard cap {MAX_ENVELOPE_BYTES} bytes"
        )
    return raw


def deserialize_topo_envelope(raw: str | bytes) -> TopologyJobEnvelope:
    if isinstance(raw, bytes):
        if len(raw) > MAX_ENVELOPE_BYTES:
            raise ValidationJobError(f"Raw payload {len(raw)} bytes exceeds cap {MAX_ENVELOPE_BYTES}")
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValidationJobError(f"Non-UTF-8 / binary payload rejected (no pickle allowed): {exc}") from exc
    elif isinstance(raw, str):
        if len(raw.encode("utf-8")) > MAX_ENVELOPE_BYTES:
            raise ValidationJobError(f"Raw payload exceeds cap {MAX_ENVELOPE_BYTES}")
        text = raw
    else:
        raise ValidationJobError("Unsupported raw envelope type")
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValidationJobError(f"Malformed JSON envelope: {exc}") from exc
    if not isinstance(data, dict):
        raise ValidationJobError("Envelope must be a JSON object")
    try:
        return TopologyJobEnvelope.model_validate(data)
    except Exception as exc:
        raise ValidationJobError(f"Invalid topology job envelope: {exc}") from exc


def issue_bearer_token(principal: AuthPrincipal, *, secret: bytes = AUTH_HMAC_SECRET) -> str:
    body = base64.urlsafe_b64encode(
        principal.model_dump_json().encode("utf-8")
    ).decode("ascii").rstrip("=")
    sig = hmac.new(secret, body.encode("ascii"), hashlib.sha256).hexdigest()
    return f"itwt.{body}.{sig}"


def verify_bearer_token(
    token: str,
    *,
    secret: bytes = AUTH_HMAC_SECRET,
    now_ts: int | None = None,
) -> AuthPrincipal:
    if not token or not token.startswith("itwt."):
        raise PermissionError("Missing or malformed bearer token")
    parts = token.split(".")
    if len(parts) != 3:
        raise PermissionError("Malformed bearer token structure")
    _, body, sig = parts
    expected = hmac.new(secret, body.encode("ascii"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        raise PermissionError("Invalid bearer token signature")
    pad = "=" * (-len(body) % 4)
    try:
        raw = base64.urlsafe_b64decode(body + pad)
        principal = AuthPrincipal.model_validate_json(raw)
    except Exception as exc:
        raise PermissionError(f"Corrupted token payload: {exc}") from exc
    now = int(time.time()) if now_ts is None else now_ts
    if principal.exp < now:
        raise PermissionError("Bearer token expired")
    return principal


def is_legal_transition(current: JobStatus, target: JobStatus) -> bool:
    if current == target:
        return True
    return target in LEGAL_STATUS_TRANSITIONS.get(current, frozenset())


# Topology Queue Classification (A1 / B1 / B2 / B3 / C0 / C1 / C2 / E1)
TOPO_QUEUE_MAP: dict[str, tuple[str, WorkloadClass, int]] = {
    "empty_task": ("interactive", WorkloadClass.CPU_BOUND, 9),
    "empty_io_task": ("io", WorkloadClass.IO_BOUND, 8),
    "quick_analysis": ("interactive", WorkloadClass.CPU_BOUND, 10),
    "graph_analysis": ("cpu.heavy", WorkloadClass.CPU_BOUND, 6),
    "failure_propagation": ("cpu.heavy", WorkloadClass.CPU_BOUND, 6),
    "discrete_event_sim": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "rule_evaluation": ("cpu.heavy", WorkloadClass.CPU_BOUND, 6),
    "population_simulation": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "memory_intensive": ("cpu.heavy", WorkloadClass.CPU_BOUND, 4),
    "model_preparation": ("cpu.heavy", WorkloadClass.CPU_BOUND, 7),
    "cached_simulation": ("cpu.heavy", WorkloadClass.CPU_BOUND, 7),
    "report_generation": ("maintenance", WorkloadClass.MAINTENANCE, 3),
    "vulnerability_fetch": ("io", WorkloadClass.IO_BOUND, 5),
    "data_sync": ("io", WorkloadClass.IO_BOUND, 4),
    "maintenance_cleanup": ("maintenance", WorkloadClass.MAINTENANCE, 2),
    "mixed_vuln_applicability": ("cpu.heavy", WorkloadClass.MIXED, 6),
    "mixed_stage2_cpu": ("cpu.heavy", WorkloadClass.CPU_BOUND, 6),
    "cancel_probe_cpu": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "cancel_probe_io": ("io", WorkloadClass.IO_BOUND, 5),
    "transient_fail_n": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "permanent_fail": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "crash_before_write": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "crash_after_write_before_ack": ("cpu.heavy", WorkloadClass.CPU_BOUND, 5),
    "artifact_sync_probe": ("io", WorkloadClass.IO_BOUND, 5),
}

ALLOWED_JOB_TYPES = frozenset(TOPO_QUEUE_MAP.keys())


def resolve_topology_queue(
    job_type: str,
    *,
    execution_target: ExecutionTarget = ExecutionTarget.LOCAL,
    routing_style: str = "isolated",  # "baseline" | "a_split" | "isolated" | "local_remote" | "per_device"
    device_id: str = "dev-01",
    include_maintenance_lane: bool = True,
) -> tuple[str, WorkloadClass, int]:
    if job_type not in TOPO_QUEUE_MAP:
        raise ValidationJobError(f"Unregistered or forbidden job_type: {job_type!r}")
    lane, wclass, prio = TOPO_QUEUE_MAP[job_type]
    if not include_maintenance_lane and lane == "maintenance":
        lane = "io"

    if routing_style == "baseline":
        # A0 compatible logical queues consumed by shared pool
        if lane == "interactive":
            return "interactive", wclass, prio
        if lane == "io":
            return "io", wclass, prio
        if lane == "maintenance":
            return "maintenance", wclass, prio
        return "simulation", wclass, prio

    if routing_style == "a_split":
        if lane in ("io", "maintenance"):
            return lane, wclass, prio
        return ("interactive" if lane == "interactive" else "simulation"), wclass, prio

    if routing_style == "isolated":
        return lane, wclass, prio

    if routing_style == "local_remote":
        prefix = "local" if execution_target == ExecutionTarget.LOCAL else "remote"
        return f"{prefix}.{lane}", wclass, prio

    if routing_style == "per_device":
        if execution_target == ExecutionTarget.REMOTE:
            return f"remote.{lane}", wclass, prio
        safe_dev = re.sub(r"[^A-Za-z0-9_-]", "_", device_id)
        return f"local.dev.{safe_dev}.{lane}", wclass, prio

    raise ValueError(f"Unsupported routing_style: {routing_style!r}")
