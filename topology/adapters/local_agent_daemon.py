"""Real Client-Side Local Agent Daemon for MSG-BENCH-02.

Operates on the client side of `net-proxy` (NEVER directly accessing central Redis/RabbitMQ/PG):
1. `gateway_lease` mode (`B1`, `B3`, `C0`, `C1`, `D1`):
   Authenticates with a device-bound HMAC token to `gateway` via `net-proxy`, polls/leases
   ONLY its own device's tasks, executes the shared Compute Engine locally inside the client
   container, computes canonical SHA-256 artifact digests, and submits results via `gateway`.
2. `autonomous_sync` mode (`B2`, `C2`, `E1`):
   Local Dramatiq workers consume from the client's OWN local broker and persist to
   `LocalRuntimeStore` (SQLite WAL, 100% offline-capable). This daemon continuously pushes
   pending outbox entries to `gateway` via `net-proxy` whenever online, with exponential
   backoff + jitter for reconnect storms (`FI-04`, `FI-25`) and idempotent replay (`FI-15`).
"""
from __future__ import annotations

import base64
import json
import os
import random
import signal
import sys
import time
from typing import Any

import httpx

from messaging.contracts.models import JobStatus
from messaging.workloads.catalog import run_workload_sync
from topology.adapters.exec_kernel import _NoopLocalJm, _build_artifact_payload, _scope_snapshot_for_cache
from topology.contracts import (
    AuthPrincipal,
    ExecutionTarget,
    SyncState,
    TopologyJobEnvelope,
    TopologyJobResult,
    issue_bearer_token,
)
from topology.store import LocalRuntimeStore

MODE = os.environ.get("TOPO_AGENT_MODE", "gateway_lease")  # gateway_lease | autonomous_sync
GATEWAY_URL = os.environ.get("TOPO_GATEWAY_URL", "http://net-proxy:18000")
DEVICE_ID = os.environ.get("TOPO_DEVICE_ID", "dev-01")
USER_ID = os.environ.get("TOPO_USER_ID", "user-01")
TENANT_ID = os.environ.get("TOPO_TENANT_ID", "org-a")
WORKSPACE_ID = os.environ.get("TOPO_WORKSPACE_ID", "ws-org-a-main")
ALLOWED_PROJECTS = [p.strip() for p in os.environ.get("TOPO_ALLOWED_PROJECTS", "proj-org-a-001,proj-bench-001").split(",") if p.strip()]
LOCAL_DB_PATH = os.environ.get("TOPO_LOCAL_DB_PATH", "/tmp/local_runtime.sqlite")
POLL_INTERVAL_S = float(os.environ.get("TOPO_AGENT_POLL_S", "0.05"))


def make_agent_token(
    *,
    user_id: str = USER_ID,
    tenant_id: str = TENANT_ID,
    workspace_id: str = WORKSPACE_ID,
    device_id: str = DEVICE_ID,
    allowed_projects: list[str] | None = None,
) -> str:
    principal = AuthPrincipal(
        principal_type="local_agent",
        user_id=user_id,
        tenant_id=tenant_id,
        workspace_id=workspace_id,
        device_id=device_id,
        allowed_projects=allowed_projects or ALLOWED_PROJECTS,
        permissions=["local_compute:execute", "sync:write"],
    )
    return issue_bearer_token(principal)


def run_sync_once(
    store: LocalRuntimeStore,
    *,
    gateway_url: str = GATEWAY_URL,
    token: str | None = None,
    batch_size: int = 25,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Push one batch of pending local_sync_outbox records to Central Gateway idempotently."""
    pending = store.fetch_pending_sync(limit=batch_size)
    if not pending:
        return {"attempted": 0, "synced": 0, "conflicts": 0, "errors": 0}
    tok = token or make_agent_token()
    items = []
    for row in pending:
        body = json.loads(row["payload_json"])
        env = body["envelope"]
        res = body.get("result")
        canonical_b64 = None
        if res and res.get("output_hash"):
            # Include verifiable payload bytes matching _build_artifact_payload for integrity verification
            canon = json.dumps(
                {
                    "job_id": env["job_id"],
                    "tenant_id": env["tenant_id"],
                    "project_id": env["project_id"],
                    "snapshot_id": env["snapshot_id"],
                    "model_version": env["model_version"],
                    "digest": res.get("result_digest"),
                    "summary": res.get("summary", {}),
                },
                sort_keys=True,
            ).encode("utf-8")
            art_size = int(env.get("execution_parameters", {}).get("artifact_bytes", 0))
            if art_size > len(canon):
                canon = canon + (b"A" * (art_size - len(canon)))
            canonical_b64 = base64.b64encode(canon).decode("ascii")
        items.append(
            {
                "envelope": env,
                "result": res,
                "status": body["status"],
                "canonical_payload_b64": canonical_b64,
            }
        )
    t0 = time.perf_counter()
    try:
        with httpx.Client(base_url=gateway_url, timeout=timeout_s) as client:
            r = client.post(
                "/api/v1/sync/batch",
                headers={"Authorization": f"Bearer {tok}"},
                json={"items": items},
            )
            r.raise_for_status()
            data = r.json()
    except Exception as exc:
        for row in pending:
            store.mark_sync_outcome(row["job_id"], SyncState.SYNC_FAILED, error=str(exc)[:200])
        return {"attempted": len(pending), "synced": 0, "conflicts": 0, "errors": len(pending), "error": str(exc)}

    synced = 0
    conflicts = 0
    for outcome in data.get("outcomes", []):
        jid = outcome["job_id"]
        if outcome.get("accepted"):
            store.mark_sync_outcome(jid, SyncState.SYNCED)
            synced += 1
        elif outcome.get("conflict"):
            store.mark_sync_outcome(jid, SyncState.SYNC_CONFLICT, error=outcome.get("reason"))
            conflicts += 1
        else:
            store.mark_sync_outcome(jid, SyncState.SYNC_FAILED, error=outcome.get("reason"))
    return {
        "attempted": len(pending),
        "synced": synced,
        "conflicts": conflicts,
        "errors": len(pending) - synced - conflicts,
        "sync_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


def _run_gateway_lease_loop(stop_flag: list[bool]) -> None:
    tok = make_agent_token()
    headers = {"Authorization": f"Bearer {tok}"}
    backoff_s = POLL_INTERVAL_S
    with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
        while not stop_flag[0]:
            try:
                r = client.post(
                    "/api/v1/agent/lease",
                    headers=headers,
                    json={"device_id": DEVICE_ID, "limit": 1},
                )
                if r.status_code != 200:
                    time.sleep(min(2.0, backoff_s))
                    backoff_s = min(2.0, backoff_s * 1.5)
                    continue
                leased = r.json().get("leased", [])
                backoff_s = POLL_INTERVAL_S
                if not leased:
                    time.sleep(POLL_INTERVAL_S)
                    continue
                for item in leased:
                    t0 = time.perf_counter()
                    env = TopologyJobEnvelope.model_validate(item["envelope_json"])
                    scoped = _scope_snapshot_for_cache(env)
                    msg_env = scoped.to_messaging_envelope()
                    digest, metrics, summary = run_workload_sync(
                        msg_env,
                        attempt=env.attempt,
                        jm=_NoopLocalJm(),  # type: ignore[arg-type]
                    )
                    art_id, art_hash, art_bytes = _build_artifact_payload(env, digest, summary)
                    metrics["worker_total_ms"] = round((time.perf_counter() - t0) * 1000.0, 3)
                    metrics["leased_local_agent"] = True
                    res = TopologyJobResult(
                        job_id=env.job_id,
                        idempotency_key=env.idempotency_key,
                        tenant_id=env.tenant_id,
                        workspace_id=env.workspace_id,
                        project_id=env.project_id,
                        user_id=env.user_id,
                        device_id=DEVICE_ID,
                        job_type=env.job_type,
                        status=JobStatus.COMPLETED,
                        execution_target_requested=ExecutionTarget.LOCAL,
                        execution_target_actual=ExecutionTarget.LOCAL,
                        attempt=env.attempt,
                        worker_id=f"local-agent:{DEVICE_ID}:{os.getpid()}",
                        execution_framework="gateway-lease-agent",
                        queue=env.queue,
                        model_version=env.model_version,
                        engine_version=env.engine_version,
                        snapshot_id=env.snapshot_id,
                        result_digest=digest,
                        output_artifact_id=art_id,
                        output_hash=art_hash,
                        artifact_bytes=art_bytes,
                        metrics=metrics,
                        summary=summary,
                        sync_state=SyncState.SYNCED,
                    )
                    client.post(
                        "/api/v1/agent/complete",
                        headers=headers,
                        json={"job_id": env.job_id, "result": json.loads(res.model_dump_json())},
                    )
            except Exception:
                time.sleep(min(2.0, backoff_s + random.uniform(0.0, 0.1)))
                backoff_s = min(2.0, backoff_s * 1.5)


def _run_autonomous_sync_loop(stop_flag: list[bool]) -> None:
    store = LocalRuntimeStore(LOCAL_DB_PATH)
    tok = make_agent_token()
    backoff_s = 0.25
    while not stop_flag[0]:
        out = run_sync_once(store, gateway_url=GATEWAY_URL, token=tok)
        if out["errors"] > 0:
            time.sleep(min(3.0, backoff_s + random.uniform(0.0, 0.2)))
            backoff_s = min(3.0, backoff_s * 1.5)
        elif out["attempted"] > 0:
            backoff_s = 0.25
            time.sleep(0.05)
        else:
            backoff_s = 0.25
            time.sleep(0.15)


def main() -> None:
    stop_flag = [False]

    def _handle(_sig: int, _frame: Any) -> None:
        stop_flag[0] = True

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    if MODE == "autonomous_sync":
        _run_autonomous_sync_loop(stop_flag)
    else:
        _run_gateway_lease_loop(stop_flag)


if __name__ == "__main__":
    main()
