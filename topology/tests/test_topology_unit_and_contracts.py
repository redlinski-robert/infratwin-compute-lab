"""Unit, Contract, Token/RBAC, State-Machine, Local SQLite Outbox, Oracle & Hygiene Tests for MSG-BENCH-02."""
from __future__ import annotations

import json
import pickle
import tempfile
import time
from pathlib import Path

import pytest
import yaml

from messaging.contracts.models import JobStatus, ValidationJobError
from topology.contracts import (
    AuthPrincipal,
    ExecutionTarget,
    LEGAL_STATUS_TRANSITIONS,
    SUPPORTED_MODEL_VERSIONS,
    SyncState,
    TopologyJobEnvelope,
    TopologyJobResult,
    compute_artifact_hash,
    deserialize_topo_envelope,
    is_legal_transition,
    issue_bearer_token,
    resolve_topology_queue,
    serialize_topo_envelope,
    verify_bearer_token,
)
from topology.oracles.topology_oracles import (
    verify_artifact_integrity_oracle,
    verify_compute_parity_oracle,
    verify_device_binding_oracle,
    verify_idempotency_oracle,
    verify_no_unauthorized_fallback_oracle,
    verify_routing_oracle,
    verify_state_machine_oracle,
    verify_sync_oracle,
)
from topology.store import LocalRuntimeStore

TOPO_DIR = Path(__file__).resolve().parents[1]


def test_topology_compose_exposes_zero_host_ports():
    cfg = yaml.safe_load((TOPO_DIR / "compose.yaml").read_text(encoding="utf-8"))
    for svc_name, svc_def in cfg.get("services", {}).items():
        assert "ports" not in svc_def, f"Service {svc_name} in topology/compose.yaml must NOT expose host ports!"


def test_topology_envelope_contracts_and_security_guards():
    env = TopologyJobEnvelope.make(
        "quick_analysis",
        tenant_id="org-a",
        workspace_id="ws-org-a-main",
        project_id="proj-org-a-001",
        user_id="user-01",
        device_id="dev-01",
        execution_target=ExecutionTarget.LOCAL,
        execution_parameters={"n_nodes": 200, "seed": 42},
    )
    raw = serialize_topo_envelope(env)
    restored = deserialize_topo_envelope(raw)
    assert restored.job_id == env.job_id
    assert restored.tenant_id == "org-a"
    assert restored.device_id == "dev-01"
    assert restored.execution_target_requested == ExecutionTarget.LOCAL
    assert restored.to_messaging_envelope().job_id == env.job_id

    # Thin-message rejection
    with pytest.raises(ValueError, match="Thin-message violation"):
        TopologyJobEnvelope.make("quick_analysis", execution_parameters={"components": [{"uid": "c1"}]})

    # Secret-bearing key rejection
    with pytest.raises(ValueError, match="Secret-bearing key"):
        TopologyJobEnvelope.make("quick_analysis", execution_parameters={"api_key": "leaked"})

    # Reject pickle bytes
    with pytest.raises(ValidationJobError):
        deserialize_topo_envelope(pickle.dumps({"a": 1}))


def test_bearer_token_sign_verify_expiry_and_tamper():
    p = AuthPrincipal(
        principal_type="user",
        user_id="user-01",
        tenant_id="org-a",
        workspace_id="ws-org-a-main",
        device_id="dev-01",
        allowed_projects=["proj-org-a-001"],
        permissions=["remote_compute:execute"],
    )
    tok = issue_bearer_token(p)
    decoded = verify_bearer_token(tok)
    assert decoded.user_id == "user-01"
    assert decoded.has_perm("remote_compute:execute")

    # Tampered signature rejected
    with pytest.raises(PermissionError, match="Invalid bearer token signature"):
        verify_bearer_token(tok[:-4] + "dead")

    # Expired token rejected
    expired_p = p.model_copy(update={"exp": int(time.time()) - 10})
    expired_tok = issue_bearer_token(expired_p)
    with pytest.raises(PermissionError, match="expired"):
        verify_bearer_token(expired_tok)


def test_legal_state_machine_transitions_and_oracle():
    assert is_legal_transition(JobStatus.PENDING, JobStatus.QUEUED)
    assert is_legal_transition(JobStatus.QUEUED, JobStatus.RUNNING)
    assert is_legal_transition(JobStatus.RUNNING, JobStatus.COMPLETED)
    assert not is_legal_transition(JobStatus.COMPLETED, JobStatus.RUNNING)
    assert not is_legal_transition(JobStatus.CANCELLED, JobStatus.COMPLETED)
    assert not is_legal_transition(JobStatus.FAILED, JobStatus.RUNNING)

    good_events = {
        "j1": [
            {"from_status": None, "to_status": "Pending"},
            {"from_status": "Pending", "to_status": "Queued"},
            {"from_status": "Queued", "to_status": "Running"},
            {"from_status": "Running", "to_status": "Completed"},
        ]
    }
    assert verify_state_machine_oracle(good_events).passed
    bad_events = {"j2": [{"from_status": "Completed", "to_status": "Running"}]}
    assert not verify_state_machine_oracle(bad_events).passed


def test_local_sqlite_outbox_offline_lifecycle_and_oracles():
    with tempfile.TemporaryDirectory() as tmp:
        store = LocalRuntimeStore(Path(tmp) / "local.sqlite")
        env = TopologyJobEnvelope.make(
            "quick_analysis",
            device_id="dev-01",
            execution_target=ExecutionTarget.LOCAL,
            queue="interactive",
            execution_parameters={"n_nodes": 100, "seed": 42},
        )
        assert store.create_local_job(env) is True
        assert store.create_local_job(env) is False  # Idempotent

        dec, att = store.claim_local_running(env.job_id, worker_id="local:dev-01")
        assert dec == "RUN" and att == 1

        # Compute via shared engine and verify artifact & compute oracles
        from messaging.oracles.reference_oracles import compute_expected_digest

        exp_digest = compute_expected_digest(env.to_messaging_envelope())
        assert exp_digest is not None
        summary = {"nodes": 100}
        canon = json.dumps(
            {
                "job_id": env.job_id,
                "tenant_id": env.tenant_id,
                "project_id": env.project_id,
                "snapshot_id": env.snapshot_id,
                "model_version": env.model_version,
                "digest": exp_digest,
                "summary": summary,
            },
            sort_keys=True,
        ).encode("utf-8")
        art_hash = compute_artifact_hash(canon)
        res = TopologyJobResult(
            job_id=env.job_id,
            idempotency_key=env.idempotency_key,
            tenant_id=env.tenant_id,
            workspace_id=env.workspace_id,
            project_id=env.project_id,
            user_id=env.user_id,
            device_id=env.device_id,
            job_type=env.job_type,
            status=JobStatus.COMPLETED,
            execution_target_requested=ExecutionTarget.LOCAL,
            execution_target_actual=ExecutionTarget.LOCAL,
            worker_id="local:dev-01",
            result_digest=exp_digest,
            output_artifact_id=f"art-out-{env.job_id}",
            output_hash=art_hash,
            artifact_bytes=len(canon),
            summary=summary,
            sync_state=SyncState.PENDING_SYNC,
        )
        store.record_local_completion(env, res)
        assert store.backlog_count() == 1

        row = store.get_local_job(env.job_id)
        assert row is not None
        obs = {env.job_id: {**row, "execution_target_requested": "local", "execution_target_actual": "local"}}
        assert verify_routing_oracle([env], obs).passed
        assert verify_device_binding_oracle([env], obs).passed
        assert verify_compute_parity_oracle([env], obs).passed
        assert verify_artifact_integrity_oracle([env], obs).passed
        assert verify_no_unauthorized_fallback_oracle([env], obs).passed
        assert verify_sync_oracle({env.job_id: row}, {}, expect_synced=False).passed

        store.mark_sync_outcome(env.job_id, SyncState.SYNCED)
        assert store.backlog_count() == 0
        row2 = store.get_local_job(env.job_id)
        assert verify_sync_oracle({env.job_id: row2}, {env.job_id: row2}, expect_synced=True).passed
        assert verify_idempotency_oracle({env.job_id: row2}, {env.job_id: 1}).passed


def test_routing_styles_and_public_doc_hygiene():
    q_int, _, _ = resolve_topology_queue("quick_analysis", routing_style="isolated")
    q_hvy, _, _ = resolve_topology_queue("discrete_event_sim", routing_style="isolated")
    q_dev, _, _ = resolve_topology_queue("quick_analysis", execution_target=ExecutionTarget.LOCAL, routing_style="per_device", device_id="dev-07")
    q_rem, _, _ = resolve_topology_queue("discrete_event_sim", execution_target=ExecutionTarget.REMOTE, routing_style="per_device", device_id="dev-07")
    assert q_int == "interactive"
    assert q_hvy == "cpu.heavy"
    assert q_dev == "local.dev.dev-07.interactive"
    assert q_rem == "remote.cpu.heavy"

    with pytest.raises(ValidationJobError):
        resolve_topology_queue("arbitrary_eval_code")

    # Public documentation hygiene check (Section 26)
    required_docs = {"PRE_REGISTERED_CRITERIA.md", "TOPOLOGY_BENCHMARK_REPORT.md", "ADR-COMPUTE-TOPOLOGY.md", "README.md"}
    found_docs = {md.name for md in TOPO_DIR.glob("*.md")}
    assert required_docs.issubset(found_docs), f"Missing required public docs: {required_docs - found_docs}"
    for md in TOPO_DIR.glob("*.md"):
        txt = md.read_text(encoding="utf-8")
        assert "INFRA-" not in txt, f"Internal Plane ID leaked in {md.name}"
        for forbidden in (
            "toporedis", "topoadmin", "topoamqp", "toponats", "benchpass",
            "toponeo4j", "topolocal", "toporemote", "topotenanta", "topormq",
            "C:\\Users\\", "c:\\Repos\\", "topo-bench-ephemeral-hmac-key",
        ):
            assert forbidden not in txt, f"Forbidden secret/private path {forbidden!r} leaked in {md.name}"
    adr_txt = (TOPO_DIR / "ADR-COMPUTE-TOPOLOGY.md").read_text(encoding="utf-8")
    assert "PROPOSED" in adr_txt, "ADR-COMPUTE-TOPOLOGY.md must remain PROPOSED until owner approval"


def test_published_topology_artifacts_and_16_charts():
    raw_dir = TOPO_DIR / "reports" / "raw"
    csv_dir = TOPO_DIR / "reports" / "csv"
    charts_dir = TOPO_DIR / "reports" / "charts"

    consolidated_path = raw_dir / "consolidated_topology_analysis.json"
    assert consolidated_path.exists(), "consolidated_topology_analysis.json missing"
    data = json.loads(consolidated_path.read_text(encoding="utf-8"))
    assert data["benchmark_id"] == "MSG-BENCH-02"
    assert len(data["variant_records"]) == 9
    assert len(data["decision_profiles"]) == 11
    assert len(data["hypotheses_verdicts"]) == 15

    for fname in ("level01_isolation_summary.csv", "topology_summary_matrix.csv", "decision_matrix_scores.csv"):
        p = csv_dir / fname
        assert p.exists() and p.stat().st_size > 200, f"CSV export missing/empty: {fname}"

    charts = sorted(charts_dir.glob("*.png"))
    assert len(charts) == 16, f"Expected 16 PNG charts, found {len(charts)}"
    for c in charts:
        assert c.stat().st_size > 10_000, f"Chart appears empty/corrupt: {c.name}"
