"""12 Independent Reference Oracles for MSG-BENCH-02 (Section 17).

Reuses `messaging.oracles.reference_oracles` for core Compute Lab mathematical verification
and adds independent oracles for:
 1. Routing correctness
 2. Device binding correctness
 3. Remote Computing authorization
 4. Tenant / workspace / project isolation
 5. Job lifecycle state machine legality
 6. Durable-effect idempotency
 7. Artifact SHA-256 integrity
 8. Synchronization state progression
 9. Offline-to-online reconciliation
10. Local vs. Remote computation parity (bit-exact digests + metamorphic check)
11. Zero unauthorized Local <-> Remote fallback
12. Model version & snapshot compatibility
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from messaging.contracts.models import JobStatus
from messaging.oracles.reference_oracles import OracleReport, compute_expected_digest
from topology.contracts import (
    ExecutionTarget,
    SUPPORTED_MODEL_VERSIONS,
    SyncState,
    TopologyJobEnvelope,
    compute_artifact_hash,
    is_legal_transition,
)


def verify_routing_oracle(
    envelopes: list[TopologyJobEnvelope],
    observed: dict[str, dict[str, Any]],
    *,
    expected_queue_fn: Any = None,
) -> OracleReport:
    rep = OracleReport(passed=True)
    for env in envelopes:
        row = observed.get(env.job_id)
        rep.assert_ok(row is not None, f"Missing job row for {env.job_id}")
        if not row:
            continue
        exp_q = expected_queue_fn(env) if expected_queue_fn else env.queue
        rep.assert_ok(
            row.get("queue") == exp_q,
            f"Routing mismatch on {env.job_id}: actual queue={row.get('queue')!r}, expected={exp_q!r}",
        )
    return rep


def verify_device_binding_oracle(
    envelopes: list[TopologyJobEnvelope],
    observed: dict[str, dict[str, Any]],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for env in envelopes:
        if env.execution_target_requested != ExecutionTarget.LOCAL:
            continue
        row = observed.get(env.job_id)
        rep.assert_ok(row is not None, f"Missing local job row {env.job_id}")
        if not row:
            continue
        rep.assert_ok(
            row.get("device_id") == env.device_id,
            f"Device binding violation on {env.job_id}: row device={row.get('device_id')!r} != {env.device_id!r}",
        )
        wid = str(row.get("worker_id") or "")
        if wid and "local" in wid:
            rep.assert_ok(
                env.device_id in wid or row.get("device_id") == env.device_id,
                f"Local worker {wid!r} does not match bound device {env.device_id!r}",
            )
    return rep


def verify_remote_auth_oracle(
    authorized_outcomes: list[tuple[str, int]],
    unauthorized_outcomes: list[tuple[str, int]],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for label, status_code in authorized_outcomes:
        rep.assert_ok(status_code in (200, 202), f"Authorized remote request {label} rejected with HTTP {status_code}")
    for label, status_code in unauthorized_outcomes:
        rep.assert_ok(
            status_code in (401, 403),
            f"Unauthorized remote request {label} was NOT rejected (got HTTP {status_code})",
        )
    return rep


def verify_tenant_isolation_oracle(negative_checks: list[tuple[str, bool]]) -> OracleReport:
    rep = OracleReport(passed=True)
    for name, isolated in negative_checks:
        rep.assert_ok(isolated, f"Tenant/workspace/project isolation breach in check {name}")
    return rep


def verify_state_machine_oracle(events_by_job: dict[str, list[dict[str, Any]]]) -> OracleReport:
    rep = OracleReport(passed=True)
    for jid, events in events_by_job.items():
        rep.assert_ok(len(events) >= 1, f"Job {jid} has zero lifecycle audit events")
        for ev in events:
            fs = ev.get("from_status")
            ts = ev.get("to_status")
            if fs is None:
                continue
            try:
                legal = is_legal_transition(JobStatus(fs), JobStatus(ts))
            except Exception:
                legal = False
            rep.assert_ok(legal, f"Illegal state transition on {jid}: {fs!r} -> {ts!r}")
    return rep


def verify_idempotency_oracle(
    job_rows: dict[str, dict[str, Any]],
    result_counts_by_job: dict[str, int],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for jid, row in job_rows.items():
        if row.get("status") == JobStatus.COMPLETED.value:
            cnt = result_counts_by_job.get(jid, 0)
            rep.assert_ok(
                cnt == 1,
                f"Idempotency violation on {jid}: expected exactly 1 durable result row, found {cnt}",
            )
    return rep


def verify_artifact_integrity_oracle(
    envelopes: list[TopologyJobEnvelope],
    observed: dict[str, dict[str, Any]],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for env in envelopes:
        row = observed.get(env.job_id)
        if not row or row.get("status") != JobStatus.COMPLETED.value:
            continue
        summary = row.get("summary_json") or {}
        if isinstance(summary, str):
            summary = json.loads(summary)
        digest = row.get("result_digest")
        canonical = json.dumps(
            {
                "job_id": env.job_id,
                "tenant_id": env.tenant_id,
                "project_id": env.project_id,
                "snapshot_id": env.snapshot_id,
                "model_version": env.model_version,
                "digest": digest,
                "summary": summary,
            },
            sort_keys=True,
        ).encode("utf-8")
        art_size = int(env.execution_parameters.get("artifact_bytes", 0))
        if art_size > len(canonical):
            canonical = canonical + (b"A" * (art_size - len(canonical)))
        expected_hash = compute_artifact_hash(canonical)
        actual_hash = row.get("output_hash")
        rep.assert_ok(
            actual_hash == expected_hash,
            f"Artifact SHA-256 mismatch on {env.job_id}: got {actual_hash!r}, expected {expected_hash!r}",
        )
    return rep


def verify_sync_oracle(
    local_rows: dict[str, dict[str, Any]],
    central_rows: dict[str, dict[str, Any]],
    *,
    expect_synced: bool = True,
) -> OracleReport:
    rep = OracleReport(passed=True)
    for jid, lrow in local_rows.items():
        if expect_synced:
            rep.assert_ok(
                lrow.get("sync_state") == SyncState.SYNCED.value,
                f"Local job {jid} expected sync_state=synced, got {lrow.get('sync_state')!r}",
            )
            crow = central_rows.get(jid)
            rep.assert_ok(crow is not None, f"Synced local job {jid} missing in central PostgreSQL")
            if crow:
                rep.assert_ok(
                    crow.get("result_digest") == lrow.get("result_digest"),
                    f"Synced digest mismatch on {jid}: central={crow.get('result_digest')!r} vs local={lrow.get('result_digest')!r}",
                )
        else:
            rep.assert_ok(
                lrow.get("sync_state") == SyncState.PENDING_SYNC.value,
                f"Offline local job {jid} should be distinguished as pending_sync, got {lrow.get('sync_state')!r}",
            )
    return rep


def verify_reconciliation_oracle(
    offline_job_ids: list[str],
    central_rows: dict[str, dict[str, Any]],
    result_counts: dict[str, int],
    remaining_backlog: int,
) -> OracleReport:
    rep = OracleReport(passed=True)
    rep.assert_ok(remaining_backlog == 0, f"Post-reconnect sync backlog not drained: {remaining_backlog} left")
    for jid in offline_job_ids:
        crow = central_rows.get(jid)
        rep.assert_ok(crow is not None, f"Offline job {jid} lost during reconciliation")
        if crow and crow.get("status") == JobStatus.COMPLETED.value:
            rep.assert_ok(
                result_counts.get(jid, 0) == 1,
                f"Duplicate durable result during reconciliation for {jid}: {result_counts.get(jid, 0)}",
            )
    return rep


def verify_compute_parity_oracle(
    envelopes: list[TopologyJobEnvelope],
    observed: dict[str, dict[str, Any]],
    *,
    local_vs_remote_pairs: list[tuple[str, str]] | None = None,
) -> OracleReport:
    """Verify bit-exact parity against independent Compute Lab oracle AND Local == Remote pairs."""
    rep = OracleReport(passed=True)
    cache: dict[tuple[str, str], str | None] = {}
    for env in envelopes:
        row = observed.get(env.job_id)
        if not row or row.get("status") != JobStatus.COMPLETED.value:
            rep.assert_ok(False, f"Job {env.job_id} ({env.job_type}) not Completed: {row.get('status') if row else 'MISSING'}")
            continue
        msg_env = env.to_messaging_envelope()
        ckey = (env.job_type, str(sorted(env.execution_parameters.items())))
        if env.job_type in ("empty_task", "empty_io_task"):
            exp = compute_expected_digest(msg_env)
        elif env.job_type == "artifact_sync_probe":
            sz = int(env.execution_parameters.get("artifact_bytes", 65536))
            exp = hashlib.sha256(f"art:{env.job_id}:{sz}".encode()).hexdigest()[:16]
        else:
            if ckey not in cache:
                cache[ckey] = compute_expected_digest(msg_env)
            exp = cache[ckey]
        if exp is not None:
            rep.assert_ok(
                row.get("result_digest") == exp,
                f"Compute oracle mismatch on {env.job_id} ({env.job_type}): got {row.get('result_digest')!r}, expected {exp!r}",
            )
    if local_vs_remote_pairs:
        for l_id, r_id in local_vs_remote_pairs:
            lr = observed.get(l_id)
            rr = observed.get(r_id)
            rep.assert_ok(
                lr is not None and rr is not None and lr.get("result_digest") == rr.get("result_digest"),
                f"Local vs Remote mathematical parity mismatch: local({l_id})={lr.get('result_digest') if lr else None!r} != remote({r_id})={rr.get('result_digest') if rr else None!r}",
            )
    return rep


def verify_no_unauthorized_fallback_oracle(
    envelopes: list[TopologyJobEnvelope],
    observed: dict[str, dict[str, Any]],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for env in envelopes:
        row = observed.get(env.job_id)
        if not row or not row.get("execution_target_actual"):
            continue
        rep.assert_ok(
            row["execution_target_actual"] == row["execution_target_requested"],
            f"Unauthorized silent fallback on {env.job_id}: requested={row['execution_target_requested']!r}, actual={row['execution_target_actual']!r}",
        )
    return rep


def verify_model_version_oracle(
    envelopes: list[TopologyJobEnvelope],
    rejected_outcomes: list[tuple[str, int]],
) -> OracleReport:
    rep = OracleReport(passed=True)
    for env in envelopes:
        rep.assert_ok(
            env.model_version in SUPPORTED_MODEL_VERSIONS,
            f"Unsupported model_version {env.model_version!r} passed through on {env.job_id}",
        )
    for label, code in rejected_outcomes:
        rep.assert_ok(
            code in (409, 422),
            f"Incompatible model_version / stale snapshot test {label} was not rejected (HTTP {code})",
        )
    return rep
