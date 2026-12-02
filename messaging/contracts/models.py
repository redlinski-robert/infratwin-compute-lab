"""Broker-independent task contract, result contract, and security validation.

Strictly enforces thin-message discipline (IDs + compact execution parameters only),
maximum envelope size caps, JSON-only safe serialization (never pickle), and
rejection of secret-bearing payload keys.
"""
from __future__ import annotations

import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

CONTRACT_VERSION = "1.0.0"
MAX_ENVELOPE_BYTES = 262_144  # 256 KiB hard wire cap (thin messages only)
MAX_JSON_DEPTH = 16
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
FORBIDDEN_SECRET_KEYS = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "private_key",
        "authorization",
        "dsn_password",
    }
)


class JobStatus(str, Enum):
    PENDING = "Pending"
    QUEUED = "Queued"
    RUNNING = "Running"
    RETRY_SCHEDULED = "Retry Scheduled"
    COMPLETED = "Completed"
    FAILED = "Failed"
    CANCELLED = "Cancelled"
    TIMED_OUT = "Timed Out"
    RESOURCE_LIMIT_REACHED = "Resource Limit Reached"


TERMINAL_STATUSES = frozenset(
    {
        JobStatus.COMPLETED,
        JobStatus.FAILED,
        JobStatus.CANCELLED,
        JobStatus.TIMED_OUT,
        JobStatus.RESOURCE_LIMIT_REACHED,
    }
)


class ErrorClass(str, Enum):
    TRANSIENT = "transient"
    PERMANENT = "permanent"
    VALIDATION = "validation"
    CONFIGURATION = "configuration"
    LIMIT_EXCEEDED = "limit_exceeded"
    CANCELLED = "cancelled"
    PROCESS_CRASH = "process_crash"


RETRYABLE_ERROR_CLASSES = frozenset({ErrorClass.TRANSIENT, ErrorClass.PROCESS_CRASH})


class WorkloadClass(str, Enum):
    CPU_BOUND = "CPU_BOUND"
    IO_BOUND = "IO_BOUND"
    MIXED = "MIXED"
    MAINTENANCE = "MAINTENANCE"


class JobError(Exception):
    """Base typed exception for deterministic retry/DLQ classification."""

    error_class: ErrorClass = ErrorClass.PERMANENT

    def __init__(self, message: str, *, error_class: ErrorClass | None = None) -> None:
        super().__init__(message)
        if error_class is not None:
            self.error_class = error_class


class TransientJobError(JobError):
    error_class = ErrorClass.TRANSIENT


class ValidationJobError(JobError):
    error_class = ErrorClass.VALIDATION


class ConfigurationJobError(JobError):
    error_class = ErrorClass.CONFIGURATION


class ResourceLimitJobError(JobError):
    error_class = ErrorClass.LIMIT_EXCEEDED


class CancelledJobError(JobError):
    error_class = ErrorClass.CANCELLED


class TimedOutJobError(JobError):
    error_class = ErrorClass.LIMIT_EXCEEDED


class ResourceLimits(BaseModel):
    model_config = ConfigDict(extra="forbid")

    timeout_s: float = Field(default=60.0, gt=0.0, le=3600.0)
    max_memory_mb: int = Field(default=384, ge=16, le=4096)
    max_retries: int = Field(default=3, ge=0, le=10)
    backoff_base_s: float = Field(default=0.25, ge=0.05, le=60.0)
    max_result_bytes: int = Field(default=524_288, ge=1024, le=16_777_216)


class JobEnvelope(BaseModel):
    """Broker-independent task envelope (Section 6)."""

    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(default_factory=lambda: f"job-{uuid.uuid4().hex[:16]}")
    project_id: str = Field(default="proj-bench-001")
    snapshot_id: str = Field(default="snap-bench-001")
    job_type: str
    priority: int = Field(default=5, ge=0, le=10)  # Higher number = higher priority (10 = interactive)
    attempt: int = Field(default=1, ge=1, le=50)
    idempotency_key: str = Field(default_factory=lambda: f"idem-{uuid.uuid4().hex[:16]}")
    contract_version: str = Field(default=CONTRACT_VERSION)
    execution_parameters: dict[str, Any] = Field(default_factory=dict)
    resource_limits: ResourceLimits = Field(default_factory=ResourceLimits)
    correlation_id: str = Field(default_factory=lambda: f"corr-{uuid.uuid4().hex[:12]}")
    deadline: str | None = Field(default=None)
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    # Optional logical routing metadata populated by JobManager / Router
    queue: str = Field(default="simulation")
    workload_class: WorkloadClass = Field(default=WorkloadClass.CPU_BOUND)
    execution_framework: str | None = Field(default=None)

    @field_validator("job_id", "project_id", "snapshot_id", "job_type", "idempotency_key", "correlation_id", "queue")
    @classmethod
    def _validate_safe_id(cls, value: str) -> str:
        if not SAFE_ID_RE.match(value):
            raise ValueError(f"Unsafe or malformed identifier: {value!r}")
        return value

    @field_validator("contract_version")
    @classmethod
    def _validate_version(cls, value: str) -> str:
        if value != CONTRACT_VERSION:
            raise ValueError(f"Unsupported contract_version {value!r}; expected {CONTRACT_VERSION!r}")
        return value

    @field_validator("execution_parameters")
    @classmethod
    def _validate_params(cls, params: dict[str, Any]) -> dict[str, Any]:
        _check_no_secrets_and_depth(params, depth=0)
        # Enforce thin-message rule: reject embedded full graphs/catalogs
        if "components" in params or "relationships" in params:
            raise ValueError("Thin-message violation: full graphs/catalogs must be referenced via snapshot_id")
        return params

    def is_past_deadline(self) -> bool:
        if not self.deadline:
            return False
        dt = datetime.fromisoformat(self.deadline.replace("Z", "+00:00"))
        return datetime.now(timezone.utc) > dt

    @classmethod
    def make(
        cls,
        job_type: str,
        *,
        project_id: str = "proj-bench-001",
        snapshot_id: str = "snap-bench-001",
        priority: int = 5,
        queue: str = "simulation",
        workload_class: WorkloadClass = WorkloadClass.CPU_BOUND,
        execution_parameters: dict[str, Any] | None = None,
        resource_limits: ResourceLimits | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        deadline_s: float | None = None,
        job_id: str | None = None,
    ) -> "JobEnvelope":
        now = datetime.now(timezone.utc)
        deadline = (now + timedelta(seconds=deadline_s)).isoformat() if deadline_s else None
        jid = job_id or f"job-{uuid.uuid4().hex[:16]}"
        return cls(
            job_id=jid,
            project_id=project_id,
            snapshot_id=snapshot_id,
            job_type=job_type,
            priority=priority,
            attempt=1,
            idempotency_key=idempotency_key or f"idem-{jid}",
            contract_version=CONTRACT_VERSION,
            execution_parameters=execution_parameters or {},
            resource_limits=resource_limits or ResourceLimits(),
            correlation_id=correlation_id or f"corr-{jid[-12:]}",
            deadline=deadline,
            created_at=now.isoformat(),
            queue=queue,
            workload_class=workload_class,
        )


class JobResult(BaseModel):
    """Common broker-independent result contract (Section 6)."""

    model_config = ConfigDict(extra="forbid")

    job_id: str
    idempotency_key: str
    job_type: str
    status: JobStatus
    contract_version: str = Field(default=CONTRACT_VERSION)
    attempt: int = 1
    worker_id: str = "unknown"
    execution_framework: str = "unknown"
    queue: str = "simulation"
    result_digest: str | None = None
    metrics: dict[str, Any] = Field(default_factory=dict)
    summary: dict[str, Any] = Field(default_factory=dict)
    error_class: ErrorClass | None = None
    error_message: str | None = None
    completed_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


def _check_no_secrets_and_depth(obj: Any, depth: int) -> None:
    if depth > MAX_JSON_DEPTH:
        raise ValueError(f"Payload nesting depth exceeds limit ({MAX_JSON_DEPTH})")
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k).lower()
            if kl in FORBIDDEN_SECRET_KEYS or any(tok in kl for tok in ("secret", "password", "private_key")):
                raise ValueError(f"Secret-bearing key forbidden in message envelope: {k!r}")
            _check_no_secrets_and_depth(v, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            _check_no_secrets_and_depth(item, depth + 1)


def serialize_envelope(envelope: JobEnvelope) -> str:
    raw = envelope.model_dump_json()
    raw_bytes = raw.encode("utf-8")
    if len(raw_bytes) > MAX_ENVELOPE_BYTES:
        raise ValidationJobError(
            f"Envelope size {len(raw_bytes)} bytes exceeds hard cap {MAX_ENVELOPE_BYTES} bytes"
        )
    return raw


def validate_envelope_dict(data: Any) -> JobEnvelope:
    if not isinstance(data, dict):
        raise ValidationJobError("Envelope must be a JSON object")
    try:
        env = JobEnvelope.model_validate(data)
    except Exception as exc:
        raise ValidationJobError(f"Invalid job envelope: {exc}") from exc
    encoded = env.model_dump_json().encode("utf-8")
    if len(encoded) > MAX_ENVELOPE_BYTES:
        raise ValidationJobError(
            f"Envelope size {len(encoded)} bytes exceeds hard cap {MAX_ENVELOPE_BYTES} bytes"
        )
    return env


def deserialize_envelope(raw: str | bytes) -> JobEnvelope:
    if isinstance(raw, bytes):
        if len(raw) > MAX_ENVELOPE_BYTES:
            raise ValidationJobError(f"Raw payload {len(raw)} bytes exceeds cap {MAX_ENVELOPE_BYTES}")
        text = raw.decode("utf-8")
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
    return validate_envelope_dict(data)


def classify_exception(exc: BaseException) -> ErrorClass:
    if isinstance(exc, JobError):
        return exc.error_class
    if isinstance(exc, (TimeoutError,)):
        return ErrorClass.LIMIT_EXCEEDED
    if isinstance(exc, MemoryError):
        return ErrorClass.LIMIT_EXCEEDED
    if isinstance(exc, (ConnectionError, OSError)):
        return ErrorClass.TRANSIENT
    if isinstance(exc, (ValueError, KeyError, TypeError)):
        return ErrorClass.VALIDATION
    return ErrorClass.PERMANENT
