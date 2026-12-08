"""GoF Decorator wrappers for topology broker adapters (outbox persistence & telemetry)."""
from __future__ import annotations

import time
from collections import deque
from typing import Any, Protocol


class TopologyBrokerProtocol(Protocol):
    """Minimal transport interface satisfied by every `TopologyBrokerAdapter` implementation."""

    variant_id: str

    def publish(
        self,
        envelope: Any,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str: ...

    def publish_raw(self, raw_payload: str, queue: str) -> None: ...

    def cancel(self, job_id: str) -> bool: ...

    def healthcheck(self) -> dict[str, Any]: ...

    def close(self) -> None: ...


class TopologyBrokerDecorator:
    """Base GoF Decorator delegating broker calls to an inner transport adapter."""

    def __init__(self, inner: TopologyBrokerProtocol) -> None:
        self._inner = inner
        self.variant_id = getattr(inner, "variant_id", "")

    @property
    def inner(self) -> TopologyBrokerProtocol:
        return self._inner

    def publish(
        self,
        envelope: Any,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        return self._inner.publish(
            envelope,
            create_lease=create_lease,
            fail_after_db_before_publish=fail_after_db_before_publish,
        )

    def publish_raw(self, raw_payload: str, queue: str) -> None:
        self._inner.publish_raw(raw_payload, queue)

    def cancel(self, job_id: str) -> bool:
        return self._inner.cancel(job_id)

    def healthcheck(self) -> dict[str, Any]:
        return self._inner.healthcheck()

    def close(self) -> None:
        self._inner.close()


class OutboxBrokerDecorator(TopologyBrokerDecorator):
    """Wraps any pure broker transport with transactional outbox persistence and publish telemetry."""

    def __init__(
        self,
        inner: TopologyBrokerProtocol,
        jm: Any,
        *,
        framework_label: str,
        max_latency_samples: int = 10_000,
    ) -> None:
        super().__init__(inner)
        if jm is not None and getattr(inner, "jm", None) is not None:
            raise ValueError(
                "Inner broker adapter already has an active JobManager (`jm`); "
                "pass a transport with `jm=None` to prevent duplicate outbox writes."
            )
        self.jm = jm
        self.framework_label = framework_label
        self.publish_latencies_ms: deque[float] = deque(maxlen=max(1, int(max_latency_samples)))

    def publish(
        self,
        envelope: Any,
        *,
        create_lease: bool = False,
        fail_after_db_before_publish: bool = False,
    ) -> str:
        t0 = time.perf_counter()
        env = (
            envelope.model_copy(update={"execution_framework": self.framework_label})
            if hasattr(envelope, "model_copy")
            else envelope
        )
        if self.jm is not None:
            created, _ = self.jm.create_job_with_outbox(
                env,
                target_broker=self.framework_label,
                create_lease=create_lease,
                fail_after_db_before_publish=fail_after_db_before_publish,
            )
            if not created or fail_after_db_before_publish:
                self.publish_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                return env.job_id

        job_id = self._inner.publish(
            env,
            create_lease=create_lease,
            fail_after_db_before_publish=False,
        )
        if self.jm is not None:
            self.jm.mark_outbox_published(job_id, framework=self.framework_label)
        self.publish_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        return job_id

    def cancel(self, job_id: str) -> bool:
        if self.jm is not None:
            return bool(self.jm.request_cancel(job_id))
        return self._inner.cancel(job_id)
