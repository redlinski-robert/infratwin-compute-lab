"""Common BrokerAdapter interface and native-vs-custom capability accounting (Section 8)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from typing import Any

from messaging.contracts.models import JobEnvelope
from messaging.job_manager.store import JobManager


@dataclass(frozen=True)
class AdapterCapabilities:
    variant_id: str
    display_name: str
    broker: str
    framework: str
    # Every capability explicitly tagged: "native" | "partial_native" | "adapter_code"
    publish_durable: str
    consume_ack: str
    retry_backoff: str
    dead_letter: str
    cancellation: str
    priority_queues: str
    delayed_jobs: str
    crash_recovery: str
    idempotency: str
    progress_updates: str
    prepared_model_cache_retention: str
    adapter_loc: int
    notes: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class BrokerAdapter(ABC):
    """Common broker/framework adapter contract across Variants A-G."""

    variant_id: str

    def __init__(self, jm: JobManager) -> None:
        self.jm = jm

    @abstractmethod
    def capabilities(self) -> AdapterCapabilities:
        """Report honest breakdown of native framework vs custom adapter code."""

    @abstractmethod
    def publish(self, envelope: JobEnvelope, *, delay_ms: int = 0) -> str:
        """Persist job in JobManager and enqueue via the underlying framework."""

    def publish_raw(self, raw_payload: str, queue: str = "simulation") -> None:
        """Optional hook for malformed-message / poison-pill fault injection."""
        raise NotImplementedError

    def cancel(self, job_id: str) -> bool:
        """Request cancellation via JobManager + any native framework cancel hook."""
        return self.jm.request_cancel(job_id)

    def get_queue_depth(self) -> dict[str, int]:
        """Inspect pending/in-flight queue depth in the underlying broker."""
        return {}

    def healthcheck(self) -> dict[str, Any]:
        """Verify broker connectivity and return broker-specific diagnostics."""
        return {"ok": True}

    def close(self) -> None:
        """Release any client connections."""
        return None
