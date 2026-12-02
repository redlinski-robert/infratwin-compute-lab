"""Authenticated Control Plane & Local-Agent Gateway (FastAPI) for MSG-BENCH-02.

Enforces strict separation between management plane and execution plane (Section 4 & 12):
- Untrusted clients & Local Agents NEVER receive direct Central Broker credentials.
- Every request requires a valid, unexpired, unrevoked HMAC-SHA256 bearer token (`AuthPrincipal`).
- Enforces RBAC (`remote_compute:execute`), tenant/workspace/project/device boundaries,
  per-user & per-organization concurrency quotas, model-version compatibility, snapshot
  freshness, SHA-256 artifact integrity, and zero silent Local<->Remote fallback.
- Provides authenticated `/api/v1/agent/lease` & `/api/v1/agent/complete` for central-broker
  Local Agents (`B1`, `B3`, `C0`, `C1`, `D1`) and `/api/v1/sync/batch` for autonomous Local-Broker
  runtimes (`B2`, `C2`, `E1`).
- Also supports Level 6 Full-Stack E2E (`/api/v1/projects/{id}`, `/save`, `/graph` via Neo4j, SSE).
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from neo4j import GraphDatabase
from pydantic import BaseModel, Field

from messaging.contracts.models import JobStatus, ValidationJobError
from topology.adapters.broker_adapters import (
    DramatiqRabbitmqTopoAdapter,
    DramatiqRedisTopoAdapter,
    TaskiqNatsTopoAdapter,
    TopologyBrokerAdapter,
)
from topology.contracts import (
    ALLOWED_JOB_TYPES,
    AuthPrincipal,
    DEFAULT_MODEL_VERSION,
    ExecutionTarget,
    SUPPORTED_MODEL_VERSIONS,
    SyncState,
    TopologyJobEnvelope,
    TopologyJobResult,
    TopologyResourceLimits,
    compute_artifact_hash,
    resolve_topology_queue,
    serialize_topo_envelope,
    verify_bearer_token,
)
from topology.store import DEFAULT_TOPO_PG_DSN, TopologyJobManager

ACTIVE_TOPOLOGY = os.environ.get("TOPO_ACTIVE_VARIANT", "B1")
REMOTE_BROKER_TYPE = os.environ.get("TOPO_REMOTE_BROKER_TYPE", "redis")  # redis | rabbitmq | nats | none
REMOTE_BROKER_URL = os.environ.get("TOPO_REMOTE_BROKER_URL", "redis://:toporedis@redis-central:6379/0")
REMOTE_NAMESPACE = os.environ.get("TOPO_REMOTE_NAMESPACE", "dramatiq")
REMOTE_ROUTING_STYLE = os.environ.get("TOPO_ROUTING_STYLE", "local_remote")
NATS_USER = os.environ.get("TOPO_NATS_REMOTE_USER", "")
NATS_PASS = os.environ.get("TOPO_NATS_REMOTE_PASS", "")
NEO4J_URI = os.environ.get("TOPO_NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.environ.get("TOPO_NEO4J_USER", "neo4j")
NEO4J_PASS = os.environ.get("TOPO_NEO4J_PASS", "toponeo4j")

_STATE: dict[str, Any] = {}


def _build_remote_adapter(jm: TopologyJobManager) -> TopologyBrokerAdapter | None:
    if REMOTE_BROKER_TYPE == "none":
        return None
    if REMOTE_BROKER_TYPE == "rabbitmq":
        return DramatiqRabbitmqTopoAdapter(
            jm,
            amqp_url=REMOTE_BROKER_URL,
            mgmt_url=os.environ.get("TOPO_RABBITMQ_MGMT_URL", "http://rabbitmq-central:15672/api"),
            variant_id=ACTIVE_TOPOLOGY,
        )
    if REMOTE_BROKER_TYPE == "nats":
        return TaskiqNatsTopoAdapter(
            jm,
            nats_url=REMOTE_BROKER_URL,
            user=NATS_USER,
            password=NATS_PASS,
            stream_name=os.environ.get("TOPO_NATS_REMOTE_STREAM", "TOPO_REMOTE_JS"),
            subject_prefix=os.environ.get("TOPO_NATS_REMOTE_PREFIX", "topo.remote"),
            variant_id=ACTIVE_TOPOLOGY,
        )
    return DramatiqRedisTopoAdapter(
        jm,
        redis_url=REMOTE_BROKER_URL,
        namespace=REMOTE_NAMESPACE,
        variant_id=ACTIVE_TOPOLOGY,
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    jm = TopologyJobManager(dsn=os.environ.get("TOPO_PG_DSN", DEFAULT_TOPO_PG_DSN), min_size=2, max_size=12)
    jm.ensure_schema()
    remote_adapter = _build_remote_adapter(jm)
    neo_driver = None
    if os.environ.get("TOPO_ENABLE_NEO4J", "0") == "1":
        try:
            neo_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))
            with neo_driver.session() as session:
                session.run(
                    """
                    MERGE (p:Project {id: 'proj-org-a-001'})
                    WITH p
                    UNWIND range(1, 50) AS i
                    MERGE (c:Component {uid: 'tcmp-' + toString(i)})
                    MERGE (p)-[:HAS_COMPONENT]->(c)
                    """
                )
        except Exception:
            neo_driver = None

    _STATE["jm"] = jm
    _STATE["remote_adapter"] = remote_adapter
    _STATE["neo4j"] = neo_driver
    try:
        yield
    finally:
        if remote_adapter:
            remote_adapter.close()
        jm.close()
        if neo_driver:
            neo_driver.close()


app = FastAPI(title="InfraTwin Topology Control Plane & Local-Agent Gateway", lifespan=lifespan)


def require_principal(authorization: str | None = Header(default=None)) -> AuthPrincipal:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = authorization[7:].strip()
    try:
        principal = verify_bearer_token(token)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    jm: TopologyJobManager = _STATE["jm"]
    if jm.is_token_revoked(principal.token_id):
        raise HTTPException(status_code=401, detail="Bearer token revoked")
    return principal


class SubmitJobBody(BaseModel):
    job_type: str
    project_id: str = "proj-org-a-001"
    workspace_id: str | None = None
    device_id: str | None = None
    execution_target: ExecutionTarget = ExecutionTarget.LOCAL
    snapshot_id: str = "snap-v1"
    model_version: str = DEFAULT_MODEL_VERSION
    priority: int = 5
    execution_parameters: dict[str, Any] = Field(default_factory=dict)
    timeout_s: float = 60.0
    max_memory_mb: int = 384
    max_retries: int = 3
    idempotency_key: str | None = None
    job_id: str | None = None
    enforce_snapshot_freshness: bool = False


class RetargetBody(BaseModel):
    new_target: ExecutionTarget


class LeaseRequestBody(BaseModel):
    device_id: str
    limit: int = 1
    queues: list[str] | None = None


class AgentCompleteBody(BaseModel):
    job_id: str
    result: dict[str, Any]
    canonical_payload_b64: str | None = None


class SyncBatchItem(BaseModel):
    envelope: dict[str, Any]
    result: dict[str, Any] | None = None
    status: str
    expected_snapshot_id: str | None = None
    canonical_payload_b64: str | None = None


class SyncBatchBody(BaseModel):
    items: list[SyncBatchItem]


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "topology": ACTIVE_TOPOLOGY,
        "remote_broker_type": REMOTE_BROKER_TYPE,
        "neo4j": _STATE.get("neo4j") is not None,
    }


@app.get("/api/v1/projects/{project_id}")
def get_project(project_id: str, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    proj = jm.get_project(project_id)
    if not proj:
        raise HTTPException(status_code=404, detail="Project not found")
    if proj["tenant_id"] != principal.tenant_id or project_id not in principal.allowed_projects:
        raise HTTPException(status_code=403, detail="Cross-project or cross-tenant access denied")
    return dict(proj)


@app.post("/api/v1/projects/{project_id}/save")
def save_project(project_id: str, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    proj = jm.get_project(project_id)
    if not proj:
        raise HTTPException(status_code=404, detail="Project not found")
    if proj["tenant_id"] != principal.tenant_id or project_id not in principal.allowed_projects:
        raise HTTPException(status_code=403, detail="Cross-project write denied")
    updated = jm.bump_project_version(project_id)
    return dict(updated or proj)


@app.get("/api/v1/projects/{project_id}/graph")
def read_graph(project_id: str, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    proj = jm.get_project(project_id)
    if not proj or proj["tenant_id"] != principal.tenant_id or project_id not in principal.allowed_projects:
        raise HTTPException(status_code=403, detail="Unauthorized graph read")
    driver = _STATE.get("neo4j")
    if driver is None:
        return {"project_id": project_id, "nodes": 0, "neo4j_available": False}
    t0 = time.perf_counter()
    with driver.session() as session:
        rec = session.run(
            "MATCH (p:Project {id: $pid})-[:HAS_COMPONENT]->(c:Component) RETURN count(c) AS cnt",
            pid=project_id,
        ).single()
    return {
        "project_id": project_id,
        "nodes": int(rec["cnt"]) if rec else 0,
        "neo4j_available": True,
        "query_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


@app.post("/api/v1/jobs", status_code=202)
def submit_job(body: SubmitJobBody, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    remote_adapter: TopologyBrokerAdapter | None = _STATE["remote_adapter"]

    # SEC-14 / SEC-20: allowlist job_type & validate contract strictly
    if body.job_type not in ALLOWED_JOB_TYPES:
        raise HTTPException(status_code=422, detail=f"Forbidden or unregistered job_type: {body.job_type!r}")

    # SEC-10: model version compatibility
    if body.model_version not in SUPPORTED_MODEL_VERSIONS:
        raise HTTPException(status_code=422, detail=f"Unsupported model_version: {body.model_version!r}")

    # SEC-11 & SEC-16: project / tenant / workspace authorization
    proj = jm.get_project(body.project_id)
    if not proj:
        raise HTTPException(status_code=404, detail="Project not found")
    if proj["tenant_id"] != principal.tenant_id or body.project_id not in principal.allowed_projects:
        raise HTTPException(status_code=403, detail="Unauthorized project or tenant access")
    if body.workspace_id and body.workspace_id != principal.workspace_id:
        raise HTTPException(status_code=403, detail="Cross-workspace submission denied")

    # SEC-23: snapshot freshness enforcement when requested
    if body.enforce_snapshot_freshness and body.snapshot_id != proj["active_snapshot_id"]:
        raise HTTPException(status_code=409, detail=f"Stale snapshot {body.snapshot_id!r}; active is {proj['active_snapshot_id']!r}")

    # SEC-01 / SEC-22 / FI-13: Remote Computing authorization + live revocation check
    if body.execution_target == ExecutionTarget.REMOTE:
        if not principal.has_perm("remote_compute:execute") or jm.is_remote_revoked(principal.user_id):
            raise HTTPException(status_code=403, detail="Remote Computing privilege missing or revoked")

    # SEC-26: Local device binding check
    target_device = body.device_id or principal.device_id or "dev-01"
    if body.execution_target == ExecutionTarget.LOCAL and principal.device_id and target_device != principal.device_id:
        raise HTTPException(status_code=403, detail="Cannot assign local job to another user's device")

    # SEC-06 / SEC-17: resource limit & user/org concurrency quota enforcement
    if body.max_memory_mb > principal.max_memory_mb:
        raise HTTPException(status_code=403, detail=f"Requested max_memory_mb={body.max_memory_mb} exceeds quota {principal.max_memory_mb}")
    ok_quota, q_err = jm.check_quotas(principal)
    if not ok_quota:
        raise HTTPException(status_code=429, detail=q_err)

    try:
        queue, wclass, default_prio = resolve_topology_queue(
            body.job_type,
            execution_target=body.execution_target,
            routing_style=REMOTE_ROUTING_STYLE,
            device_id=target_device,
        )
        env = TopologyJobEnvelope.make(
            body.job_type,
            tenant_id=principal.tenant_id,
            workspace_id=principal.workspace_id,
            project_id=body.project_id,
            user_id=principal.user_id,
            device_id=target_device,
            execution_target=body.execution_target,
            snapshot_id=body.snapshot_id,
            model_version=body.model_version,
            priority=body.priority or default_prio,
            queue=queue,
            workload_class=wclass,
            execution_parameters=body.execution_parameters,
            resource_limits=TopologyResourceLimits(
                timeout_s=body.timeout_s,
                max_memory_mb=body.max_memory_mb,
                max_retries=body.max_retries,
            ),
            idempotency_key=body.idempotency_key,
            job_id=body.job_id,
        )
        # Validate thin-message serialization & size guard BEFORE DB/broker publish (SEC-20 -> 422)
        serialize_topo_envelope(env)
    except (ValueError, ValidationJobError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    # SEC-18: Reject duplicate explicit job_id collision from a different idempotency key/user
    if body.job_id and jm.get_job(body.job_id) is not None:
        existing = jm.get_job(body.job_id)
        if existing and existing["idempotency_key"] != env.idempotency_key:
            raise HTTPException(status_code=409, detail="Job ID collision rejected")

    t0 = time.perf_counter()
    if body.execution_target == ExecutionTarget.REMOTE:
        if remote_adapter is None:
            # G-13: NEVER silently fall back to local!
            raise HTTPException(status_code=503, detail="Remote Computing broker unavailable; silent fallback forbidden")
        try:
            jid = remote_adapter.publish(env, create_lease=False)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Remote broker publish failed (no silent fallback): {exc}") from exc
    else:
        # Local job managed through Central Gateway uses authenticated device lease (never raw untrusted broker access!)
        if remote_adapter is not None:
            try:
                jid = remote_adapter.publish(env, create_lease=True)
            except Exception as exc:
                raise HTTPException(status_code=503, detail=f"Central broker unavailable: {exc}") from exc
        else:
            jm.create_job_with_outbox(env, target_broker="gateway_lease", create_lease=True)
            jm.mark_outbox_published(env.job_id, framework="gateway-lease")
            jid = env.job_id

    return {
        "job_id": jid,
        "execution_target": env.execution_target.value,
        "queue": env.queue,
        "enqueue_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


@app.get("/api/v1/jobs/{job_id}")
def get_job(job_id: str, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    row = jm.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    # SEC-11 / SEC-15 / SEC-16: Strict tenant, workspace & user/project isolation
    if (
        row["tenant_id"] != principal.tenant_id
        or row["workspace_id"] != principal.workspace_id
        or row["project_id"] not in principal.allowed_projects
        or (row["user_id"] != principal.user_id and not principal.has_perm("project:admin"))
    ):
        raise HTTPException(status_code=403, detail="Unauthorized access to another user's/workspace's job")
    return {
        "job_id": row["job_id"],
        "status": row["status"],
        "sync_state": row["sync_state"],
        "execution_target_requested": row["execution_target_requested"],
        "execution_target_actual": row["execution_target_actual"],
        "device_id": row["device_id"],
        "queue": row["queue"],
        "attempt": row["attempt"],
        "result_digest": row["result_digest"],
        "output_hash": row["output_hash"],
        "metrics": row["metrics_json"],
    }


@app.post("/api/v1/jobs/{job_id}/cancel")
def cancel_job(job_id: str, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    row = jm.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    # SEC-05: Prevent cancelling another user's job
    if row["tenant_id"] != principal.tenant_id or (
        row["user_id"] != principal.user_id and not principal.has_perm("project:admin")
    ):
        raise HTTPException(status_code=403, detail="Cannot cancel another user's job")
    ok = jm.request_cancel(job_id)
    return {"job_id": job_id, "cancel_requested": ok}


@app.post("/api/v1/jobs/{job_id}/retarget")
def retarget_job(job_id: str, body: RetargetBody, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    jm: TopologyJobManager = _STATE["jm"]
    row = jm.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    if row["user_id"] != principal.user_id:
        raise HTTPException(status_code=403, detail="Cannot retarget another user's job")
    # SEC-02: Unauthorized retargeting to REMOTE rejected!
    if body.new_target == ExecutionTarget.REMOTE and (
        not principal.has_perm("remote_compute:execute") or jm.is_remote_revoked(principal.user_id)
    ):
        raise HTTPException(status_code=403, detail="Unauthorized change of execution_target to REMOTE")
    new_q, _, _ = resolve_topology_queue(
        row["job_type"],
        execution_target=body.new_target,
        routing_style=REMOTE_ROUTING_STYLE,
        device_id=row["device_id"],
    )
    ok = jm.retarget_before_start(job_id, body.new_target, new_q)
    if not ok:
        raise HTTPException(status_code=409, detail="Job already running or terminal; cannot retarget")
    return {"job_id": job_id, "execution_target": body.new_target.value, "queue": new_q}


@app.post("/api/v1/agent/lease")
def agent_lease(body: LeaseRequestBody, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    """Authenticated lease endpoint for central-broker Local Agents (SEC-03 / SEC-09 / SEC-25)."""
    if principal.principal_type != "local_agent":
        raise HTTPException(status_code=403, detail="Only authenticated local_agent principals may lease device tasks")
    if not principal.device_id or body.device_id != principal.device_id:
        raise HTTPException(status_code=403, detail="Device impersonation rejected (SEC-09/SEC-03)")
    jm: TopologyJobManager = _STATE["jm"]
    leased = jm.lease_device_jobs(
        device_id=principal.device_id,
        user_id=principal.user_id,
        tenant_id=principal.tenant_id,
        limit=min(4, max(1, body.limit)),
        queues=body.queues,
    )
    return {"leased": leased}


@app.post("/api/v1/agent/complete")
def agent_complete(body: AgentCompleteBody, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    """Authenticated result submission from a leased Local Agent with SHA-256 tamper verification (SEC-07)."""
    if principal.principal_type != "local_agent":
        raise HTTPException(status_code=403, detail="Only local_agent may submit leased results")
    jm: TopologyJobManager = _STATE["jm"]
    row = jm.get_job(body.job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    if row["device_id"] != principal.device_id or row["user_id"] != principal.user_id:
        raise HTTPException(status_code=403, detail="Device/user mismatch on result submission")
    res = TopologyJobResult.model_validate(body.result)
    if body.canonical_payload_b64:
        import base64

        raw = base64.b64decode(body.canonical_payload_b64)
        actual_hash = compute_artifact_hash(raw)
        if res.output_hash and actual_hash != res.output_hash:
            raise HTTPException(status_code=422, detail="Artifact integrity mismatch (SEC-07 tampered result rejected)")
    jm.claim_running(
        body.job_id,
        worker_id=res.worker_id,
        framework=res.execution_framework,
        actual_target=ExecutionTarget.LOCAL,
        actual_device_id=principal.device_id,
    )
    inserted = jm.record_result_idempotent(res.model_copy(update={"sync_state": SyncState.SYNCED}))
    return {"accepted": True, "inserted": inserted}


@app.post("/api/v1/sync/batch")
def sync_batch(body: SyncBatchBody, principal: AuthPrincipal = Depends(require_principal)) -> dict[str, Any]:
    """Idempotent batch reconciliation endpoint for autonomous Local-Broker runtimes (B2/C2/E1)."""
    if principal.principal_type not in ("local_agent", "user"):
        raise HTTPException(status_code=403, detail="Unauthorized sync principal")
    jm: TopologyJobManager = _STATE["jm"]
    outcomes: list[dict[str, Any]] = []
    for item in body.items:
        env = TopologyJobEnvelope.model_validate(item.envelope)
        if env.tenant_id != principal.tenant_id or env.user_id != principal.user_id:
            raise HTTPException(status_code=403, detail="Cross-user/tenant sync rejected")
        if principal.device_id and env.device_id != principal.device_id:
            raise HTTPException(status_code=403, detail="Cross-device sync rejected (SEC-09)")
        if env.project_id not in principal.allowed_projects:
            raise HTTPException(status_code=403, detail="Cross-project sync rejected (SEC-11)")
        res_obj = TopologyJobResult.model_validate(item.result) if item.result else None
        # SEC-07: Verify SHA-256 artifact integrity before accepting synced result
        if res_obj and item.canonical_payload_b64:
            import base64

            raw = base64.b64decode(item.canonical_payload_b64)
            if res_obj.output_hash and compute_artifact_hash(raw) != res_obj.output_hash:
                raise HTTPException(status_code=422, detail=f"Tampered synced artifact hash for {env.job_id} (SEC-07)")
        out = jm.upsert_synced_local_job(
            env,
            res_obj,
            status=JobStatus(item.status),
            expected_snapshot_id=item.expected_snapshot_id,
        )
        outcomes.append({"job_id": env.job_id, **out})
    return {"synced_count": sum(1 for o in outcomes if o.get("accepted")), "outcomes": outcomes}


@app.get("/api/v1/projects/{project_id}/jobs/{job_id}/stream")
async def stream_job_sse(
    project_id: str,
    job_id: str,
    principal: AuthPrincipal = Depends(require_principal),
) -> StreamingResponse:
    jm: TopologyJobManager = _STATE["jm"]
    row = jm.get_job(job_id)
    if not row or row["project_id"] != project_id or row["tenant_id"] != principal.tenant_id:
        raise HTTPException(status_code=403, detail="Unauthorized SSE subscription")

    async def _gen():
        for _ in range(120):
            cur = jm.get_job(job_id)
            if not cur:
                break
            evt = {"job_id": job_id, "status": cur["status"], "progress_pct": cur["progress_pct"]}
            yield f"data: {json.dumps(evt)}\n\n"
            if cur["status"] in ("Completed", "Failed", "Cancelled", "Timed Out", "Resource Limit Reached"):
                break
            await asyncio.sleep(0.1)

    return StreamingResponse(_gen(), media_type="text/event-stream")
