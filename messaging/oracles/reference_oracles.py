"""Independent Reference Oracles for Messaging Benchmark Verification (Section 28).

Verifies not merely that jobs finished, but that:
- Every completed job's result_digest matches the deterministic Compute Lab oracle;
- Every job_id / idempotency_key produced at most ONE persisted result row (0 duplicate side-effects);
- Transient errors retried the exact expected number of times and succeeded;
- Permanent / validation errors did NOT retry and transitioned cleanly to Failed;
- Cancelled jobs actually halted compute early and persisted 0 results;
- Routed jobs executed on the expected specialized framework (Variant G).
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from messaging.contracts.models import JobEnvelope, JobStatus
from poc import engine_variant_b, generators


@dataclass
class OracleReport:
    passed: bool
    checks_passed: int = 0
    checks_failed: int = 0
    failures: list[str] = field(default_factory=list)

    def assert_ok(self, condition: bool, message: str) -> None:
        if condition:
            self.checks_passed += 1
        else:
            self.checks_failed += 1
            self.failures.append(message)
            self.passed = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "checks_passed": self.checks_passed,
            "checks_failed": self.checks_failed,
            "failures": self.failures[:20],
        }


def compute_expected_digest(envelope: JobEnvelope) -> str | None:
    """Compute reference expected digest independently of any broker or worker."""
    p = envelope.execution_parameters
    jt = envelope.job_type
    if jt in ("empty_task", "empty_io_task"):
        pad_echo = len(str(p.get("pad", "")))
        return hashlib.sha256(f"empty:{envelope.job_id}:{pad_echo}".encode()).hexdigest()[:16]
    if jt == "quick_analysis":
        payload = generators.generate_graph_workload(
            int(p.get("n_nodes", 200)), topology="mixed", seed=int(p.get("seed", 42)), operation="failure_propagation"
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt == "graph_analysis":
        payload = generators.generate_graph_workload(
            int(p.get("n_nodes", 2000)), topology="mixed", seed=int(p.get("seed", 42)), operation="graph_build_and_traverse"
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt in ("failure_propagation", "cached_simulation"):
        payload = generators.generate_graph_workload(
            int(p.get("n_nodes", 2000)), topology="mixed", seed=int(p.get("seed", 42)), operation="failure_propagation"
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt == "discrete_event_sim":
        payload = generators.generate_des_workload(
            int(p.get("n_events", 15000)), n_nodes=int(p.get("n_nodes", 500)), seed=int(p.get("seed", 101))
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt == "rule_evaluation":
        payload = generators.generate_rule_ast_workload(
            n_components=int(p.get("n_components", 1000)), n_rules=int(p.get("n_rules", 50))
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt == "population_simulation":
        payload = generators.generate_population_workload(
            int(p.get("total_population", 1_000_000)),
            initial_cohorts=int(p.get("initial_cohorts", p.get("n_cohorts", 16))),
            steps=int(p.get("steps", 10)),
        )
        return engine_variant_b.execute(payload)["state_digest"]
    if jt == "vulnerability_fetch":
        batch = int(p.get("batch", 1))
        count = int(p.get("count", 25))
        return hashlib.sha256(f"vulns:{batch}:{count}".encode()).hexdigest()[:16]
    if jt == "data_sync":
        page = int(p.get("page", 1))
        size = int(p.get("size", 40))
        return hashlib.sha256(f"sync:{page}:{size}".encode()).hexdigest()[:16]
    return None


def verify_batch_oracle(
    envelopes: list[JobEnvelope],
    observed: dict[str, dict[str, Any]],
    *,
    result_row_count: int,
    check_digests: bool = True,
    expected_framework_map: dict[str, str] | None = None,
) -> OracleReport:
    rep = OracleReport(passed=True)
    rep.assert_ok(len(observed) == len(envelopes), f"Expected {len(envelopes)} tracked jobs, found {len(observed)}")
    rep.assert_ok(
        result_row_count == len(envelopes),
        f"Expected exactly {len(envelopes)} persisted result rows (0 missing / 0 duplicates), found {result_row_count}",
    )

    digest_cache: dict[tuple[str, str], str | None] = {}
    for env in envelopes:
        row = observed.get(env.job_id)
        rep.assert_ok(row is not None, f"Missing job row for {env.job_id}")
        if row is None:
            continue
        rep.assert_ok(
            row["status"] == JobStatus.COMPLETED.value,
            f"Job {env.job_id} ({env.job_type}) status={row['status']} != Completed (err={row.get('error_message')})",
        )
        if check_digests:
            cache_key = (env.job_type, str(sorted(env.execution_parameters.items())))
            if env.job_type in ("empty_task", "empty_io_task"):
                exp = compute_expected_digest(env)
            else:
                if cache_key not in digest_cache:
                    digest_cache[cache_key] = compute_expected_digest(env)
                exp = digest_cache[cache_key]
            if exp is not None:
                rep.assert_ok(
                    row.get("result_digest") == exp,
                    f"Digest mismatch on {env.job_id} ({env.job_type}): got {row.get('result_digest')!r}, expected {exp!r}",
                )
        if expected_framework_map and env.job_type in expected_framework_map:
            exp_fw = expected_framework_map[env.job_type]
            actual_fw = str(row.get("execution_framework") or "")
            rep.assert_ok(
                actual_fw.startswith(exp_fw),
                f"Routing mismatch on {env.job_id} ({env.job_type}): framework={actual_fw!r}, expected prefix {exp_fw!r}",
            )
    return rep


def verify_retry_oracle(
    transient_row: dict[str, Any] | None,
    permanent_row: dict[str, Any] | None,
    *,
    expected_transient_attempts: int = 3,
) -> OracleReport:
    rep = OracleReport(passed=True)
    rep.assert_ok(transient_row is not None, "Missing transient retry job row")
    if transient_row:
        rep.assert_ok(
            transient_row["status"] == JobStatus.COMPLETED.value,
            f"Transient job expected Completed, got {transient_row['status']}",
        )
        rep.assert_ok(
            int(transient_row["attempt"]) == expected_transient_attempts,
            f"Transient job expected {expected_transient_attempts} attempts, got {transient_row['attempt']}",
        )
    rep.assert_ok(permanent_row is not None, "Missing permanent failure job row")
    if permanent_row:
        rep.assert_ok(
            permanent_row["status"] == JobStatus.FAILED.value,
            f"Permanent failure expected Failed, got {permanent_row['status']}",
        )
        rep.assert_ok(
            int(permanent_row["attempt"]) == 1,
            f"Permanent validation error MUST NOT retry: got attempt={permanent_row['attempt']}",
        )
    return rep


def verify_cancellation_oracle(
    row: dict[str, Any] | None,
    *,
    full_duration_s: float,
    measured_stop_ms: float | None,
) -> OracleReport:
    rep = OracleReport(passed=True)
    rep.assert_ok(row is not None, "Missing cancelled job row")
    if row:
        rep.assert_ok(
            row["status"] == JobStatus.CANCELLED.value,
            f"Cancelled job status={row['status']} != Cancelled",
        )
        rep.assert_ok(
            row.get("result_digest") is None,
            f"Cancelled job must NOT persist a completed result (got {row.get('result_digest')})",
        )
    rep.assert_ok(
        measured_stop_ms is not None and measured_stop_ms < (full_duration_s * 1000.0 * 0.7),
        f"Cancellation did not halt compute early: stop_ms={measured_stop_ms}, full_duration_ms={full_duration_s * 1000.0}",
    )
    return rep


def verify_idempotency_oracle(
    row: dict[str, Any] | None,
    *,
    result_rows_for_job: int,
    expected_min_deliveries: int = 2,
) -> OracleReport:
    rep = OracleReport(passed=True)
    rep.assert_ok(row is not None, "Missing idempotency test job row")
    if row:
        rep.assert_ok(
            row["status"] == JobStatus.COMPLETED.value,
            f"Idempotency job status={row['status']} != Completed",
        )
        rep.assert_ok(
            int(row["delivery_count"]) >= expected_min_deliveries,
            f"Expected >= {expected_min_deliveries} deliveries to verify dedup, got {row['delivery_count']}",
        )
    rep.assert_ok(
        result_rows_for_job == 1,
        f"Duplicate side-effect detected! Expected 1 result row, got {result_rows_for_job}",
    )
    return rep
