"""Static Job Router for logical queue assignment and Variant G framework routing.

Supports:
- Basic 4 logical queues: interactive, simulation, io, maintenance
- Extended 8 logical queues: interactive, simulation, heavy_compute, precompute,
  data_sync, integrations, reports, maintenance
- Variant G specialized queues:
  Dramatiq (CPU): cpu.interactive, cpu.simulation, cpu.heavy, cpu.precompute
  Taskiq (I/O):   io.interactive, io.data_sync, io.integrations, io.maintenance
"""
from __future__ import annotations

from dataclasses import dataclass

from messaging.contracts.models import JobEnvelope, ValidationJobError, WorkloadClass


@dataclass(frozen=True)
class RouteDecision:
    job_type: str
    workload_class: WorkloadClass
    basic_queue: str
    extended_queue: str
    variant_g_framework: str  # "dramatiq" | "taskiq"
    variant_g_queue: str
    default_priority: int


STATIC_ROUTE_TABLE: dict[str, RouteDecision] = {
    # Fast / interactive tasks
    "empty_task": RouteDecision(
        "empty_task", WorkloadClass.CPU_BOUND, "interactive", "interactive", "dramatiq", "cpu.interactive", 9
    ),
    "empty_io_task": RouteDecision(
        "empty_io_task", WorkloadClass.IO_BOUND, "io", "interactive", "taskiq", "io.interactive", 9
    ),
    "quick_analysis": RouteDecision(
        "quick_analysis", WorkloadClass.CPU_BOUND, "interactive", "interactive", "dramatiq", "cpu.interactive", 10
    ),
    # Core CPU-bound Compute Lab workloads
    "graph_analysis": RouteDecision(
        "graph_analysis", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 6
    ),
    "failure_propagation": RouteDecision(
        "failure_propagation", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 6
    ),
    "discrete_event_sim": RouteDecision(
        "discrete_event_sim", WorkloadClass.CPU_BOUND, "simulation", "heavy_compute", "dramatiq", "cpu.heavy", 5
    ),
    "rule_evaluation": RouteDecision(
        "rule_evaluation", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 6
    ),
    "population_simulation": RouteDecision(
        "population_simulation", WorkloadClass.CPU_BOUND, "simulation", "heavy_compute", "dramatiq", "cpu.heavy", 5
    ),
    "memory_intensive": RouteDecision(
        "memory_intensive", WorkloadClass.CPU_BOUND, "simulation", "heavy_compute", "dramatiq", "cpu.heavy", 4
    ),
    "model_preparation": RouteDecision(
        "model_preparation", WorkloadClass.CPU_BOUND, "simulation", "precompute", "dramatiq", "cpu.precompute", 7
    ),
    "cached_simulation": RouteDecision(
        "cached_simulation", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 7
    ),
    "report_generation": RouteDecision(
        "report_generation", WorkloadClass.MAINTENANCE, "maintenance", "reports", "dramatiq", "cpu.simulation", 3
    ),
    # I/O-bound workloads
    "vulnerability_fetch": RouteDecision(
        "vulnerability_fetch", WorkloadClass.IO_BOUND, "io", "integrations", "taskiq", "io.integrations", 5
    ),
    "data_sync": RouteDecision(
        "data_sync", WorkloadClass.IO_BOUND, "io", "data_sync", "taskiq", "io.data_sync", 4
    ),
    "maintenance_cleanup": RouteDecision(
        "maintenance_cleanup", WorkloadClass.MAINTENANCE, "maintenance", "maintenance", "taskiq", "io.maintenance", 2
    ),
    # Mixed multi-stage workflow (I/O fetch -> CPU applicability analysis)
    "mixed_vuln_applicability": RouteDecision(
        "mixed_vuln_applicability", WorkloadClass.MIXED, "simulation", "integrations", "taskiq", "io.data_sync", 6
    ),
    "mixed_stage2_cpu": RouteDecision(
        "mixed_stage2_cpu", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 6
    ),
    # Deterministic fault-injection & cancellation test tasks
    "cancel_probe_cpu": RouteDecision(
        "cancel_probe_cpu", WorkloadClass.CPU_BOUND, "simulation", "heavy_compute", "dramatiq", "cpu.heavy", 5
    ),
    "cancel_probe_io": RouteDecision(
        "cancel_probe_io", WorkloadClass.IO_BOUND, "io", "integrations", "taskiq", "io.integrations", 5
    ),
    "transient_fail_n": RouteDecision(
        "transient_fail_n", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 5
    ),
    "permanent_fail": RouteDecision(
        "permanent_fail", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 5
    ),
    "crash_before_write": RouteDecision(
        "crash_before_write", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 5
    ),
    "crash_after_write_before_ack": RouteDecision(
        "crash_after_write_before_ack", WorkloadClass.CPU_BOUND, "simulation", "simulation", "dramatiq", "cpu.simulation", 5
    ),
}

BASIC_QUEUES = ("interactive", "simulation", "io", "maintenance")
EXTENDED_QUEUES = (
    "interactive",
    "simulation",
    "heavy_compute",
    "precompute",
    "data_sync",
    "integrations",
    "reports",
    "maintenance",
)
VARIANT_G_CPU_QUEUES = ("cpu.interactive", "cpu.simulation", "cpu.heavy", "cpu.precompute")
VARIANT_G_IO_QUEUES = ("io.interactive", "io.data_sync", "io.integrations", "io.maintenance")


class JobRouter:
    """Deterministic static job router (zero ML / zero hidden double-publish)."""

    def __init__(self, *, mode: str = "basic") -> None:
        if mode not in ("basic", "extended", "variant_g"):
            raise ValueError(f"Unsupported routing mode: {mode!r}")
        self.mode = mode

    def resolve(self, job_type: str) -> RouteDecision:
        route = STATIC_ROUTE_TABLE.get(job_type)
        if route is None:
            raise ValidationJobError(f"Unregistered job_type cannot be routed: {job_type!r}")
        return route

    def apply(
        self,
        envelope: JobEnvelope,
        *,
        override_framework: str | None = None,
        override_queue: str | None = None,
    ) -> tuple[JobEnvelope, RouteDecision]:
        route = self.resolve(envelope.job_type)
        if override_queue:
            queue = override_queue
        elif self.mode == "variant_g":
            queue = route.variant_g_queue
        elif self.mode == "extended":
            queue = route.extended_queue
        else:
            queue = route.basic_queue

        framework = override_framework or (
            route.variant_g_framework if self.mode == "variant_g" else envelope.execution_framework
        )
        updated = envelope.model_copy(
            update={
                "queue": queue,
                "workload_class": route.workload_class,
                "execution_framework": framework,
            }
        )
        return updated, route
