"""Level 6 Full-Stack End-to-End Benchmark (Section 24).

Exercises the complete representative InfraTwin Studio stack:
  Client -> Caddy (:8080) -> FastAPI Gateway (:8000) -> PostgreSQL 17 + Neo4j 5.26
  + Active Broker(s) + Local Runtime + Remote Workers + Sync + SSE Stream

Explicitly distinguishes API E2E from browser UI rendering tests (`ui_browser_test: NOT_EXECUTED`).
"""
from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx

from messaging.contracts.models import JobStatus
from topology.adapters.broker_adapters import (
    DramatiqRabbitmqTopoAdapter,
    DramatiqRedisTopoAdapter,
    LocalAutonomousAdapter,
)
from topology.adapters.local_agent_daemon import run_sync_once
from topology.benchmarks.stats_utils import summarize_samples
from topology.contracts import AuthPrincipal, ExecutionTarget, TopologyJobEnvelope, issue_bearer_token
from topology.store import LocalRuntimeStore, TopologyJobManager

CADDY_URL = "http://caddy:8080"


def _token() -> str:
    p = AuthPrincipal(
        principal_type="user",
        user_id="user-01",
        tenant_id="org-a",
        workspace_id="ws-org-a-main",
        device_id="dev-01",
        allowed_projects=["proj-org-a-001", "proj-bench-001"],
        permissions=["local_compute:execute", "remote_compute:execute"],
        max_concurrent_jobs=64,
        max_org_concurrent_jobs=128,
    )
    return issue_bearer_token(p)


def run_level6_e2e(
    variant: str,
    out_path: Path,
    *,
    autonomous_local: bool = False,
    local_broker_type: str = "redis",
    local_broker_url: str = "redis://:toporedis@redis-local-1:6379/0",
    local_db_path: str = "/local1/local_runtime.sqlite",
) -> dict[str, Any]:
    jm = TopologyJobManager(min_size=2, max_size=8)
    jm.ensure_schema()
    jm.reset_tables()
    pg_before = jm.pg_diagnostics()

    local_store = LocalRuntimeStore(local_db_path) if autonomous_local else None
    local_adapter = None
    if autonomous_local and local_store is not None:
        local_store.reset()
        lb: Any = (
            DramatiqRabbitmqTopoAdapter(None, amqp_url=local_broker_url, mgmt_url="http://rabbitmq-local-1:15672/api", variant_id=variant)
            if local_broker_type == "rabbitmq"
            else DramatiqRedisTopoAdapter(None, redis_url=local_broker_url, namespace="dramatiq", variant_id=variant)
        )
        local_adapter = LocalAutonomousAdapter(local_store, lb, variant_id=variant)

    tok = _token()
    hdrs = {"Authorization": f"Bearer {tok}"}

    try:
        with httpx.Client(base_url=CADDY_URL, timeout=15.0) as client:
            for _ in range(30):
                try:
                    if client.get("/health").status_code == 200:
                        break
                except Exception:
                    pass
                time.sleep(0.5)

            # Idle API baseline
            idle_crud, idle_save, idle_graph = [], [], []
            for _ in range(15):
                t0 = time.perf_counter()
                assert client.get("/api/v1/projects/proj-org-a-001", headers=hdrs).status_code == 200
                idle_crud.append((time.perf_counter() - t0) * 1000.0)
                t0 = time.perf_counter()
                assert client.post("/api/v1/projects/proj-org-a-001/save", headers=hdrs).status_code == 200
                idle_save.append((time.perf_counter() - t0) * 1000.0)
                t0 = time.perf_counter()
                assert client.get("/api/v1/projects/proj-org-a-001/graph", headers=hdrs).status_code == 200
                idle_graph.append((time.perf_counter() - t0) * 1000.0)

            # Heavy Load Phase: 6 Remote DES + 8 Remote I/O + 4 Local DES + concurrent API CRUD + 8 Interactive Remote + 8 Interactive Local + SSE check
            rem_heavy_ids: list[str] = []
            submit_ms: list[float] = []
            for i in range(6):
                t0 = time.perf_counter()
                r = client.post(
                    "/api/v1/jobs", headers=hdrs,
                    json={"job_type": "discrete_event_sim", "execution_target": "remote", "execution_parameters": {"n_events": 25000, "n_nodes": 500, "seed": 101 + i}},
                )
                assert r.status_code == 202
                submit_ms.append((time.perf_counter() - t0) * 1000.0)
                rem_heavy_ids.append(r.json()["job_id"])

            for i in range(8):
                r = client.post(
                    "/api/v1/jobs", headers=hdrs,
                    json={"job_type": "vulnerability_fetch", "execution_target": "remote", "execution_parameters": {"batch": i + 1, "count": 25, "delay_ms": 25}},
                )
                assert r.status_code == 202
                rem_heavy_ids.append(r.json()["job_id"])

            loc_heavy_ids: list[str] = []
            if autonomous_local and local_adapter:
                for i in range(3):
                    le = TopologyJobEnvelope.make("discrete_event_sim", device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue="cpu.heavy", execution_parameters={"n_events": 20000, "n_nodes": 400, "seed": 200 + i})
                    loc_heavy_ids.append(local_adapter.publish(le))

            # Concurrent API probe thread
            load_crud, load_save, load_graph = [], [], []
            stop_ev = threading.Event()

            def _probe():
                with httpx.Client(base_url=CADDY_URL, timeout=10.0) as c:
                    while not stop_ev.is_set():
                        ts = time.perf_counter()
                        if c.get("/api/v1/projects/proj-org-a-001", headers=hdrs).status_code == 200:
                            load_crud.append((time.perf_counter() - ts) * 1000.0)
                        ts = time.perf_counter()
                        if c.post("/api/v1/projects/proj-org-a-001/save", headers=hdrs).status_code == 200:
                            load_save.append((time.perf_counter() - ts) * 1000.0)
                        ts = time.perf_counter()
                        if c.get("/api/v1/projects/proj-org-a-001/graph", headers=hdrs).status_code == 200:
                            load_graph.append((time.perf_counter() - ts) * 1000.0)
                        time.sleep(0.05)

            pt = threading.Thread(target=_probe, daemon=True)
            pt.start()

            # Submit & measure 8 Remote interactive + 8 Local interactive during active heavy load!
            rem_int_e2e: list[float] = []
            loc_int_e2e: list[float] = []
            sse_verified = False
            for i in range(8):
                tr0 = time.perf_counter()
                r = client.post(
                    "/api/v1/jobs", headers=hdrs,
                    json={"job_type": "quick_analysis", "execution_target": "remote", "priority": 10, "execution_parameters": {"n_nodes": 200, "seed": 42 + i}},
                )
                assert r.status_code == 202
                submit_ms.append((time.perf_counter() - tr0) * 1000.0)
                rjid = r.json()["job_id"]
                if i == 0:
                    # Verify real SSE streaming through Caddy (flush_interval -1)!
                    with client.stream("GET", f"/api/v1/projects/proj-org-a-001/jobs/{rjid}/stream", headers=hdrs) as sresp:
                        for line in sresp.iter_lines():
                            if "Completed" in line:
                                sse_verified = True
                                break
                    rem_int_e2e.append((time.perf_counter() - tr0) * 1000.0)
                else:
                    jm.wait_for_jobs([rjid], timeout_s=30.0, poll_interval_s=0.015)
                    rem_int_e2e.append((time.perf_counter() - tr0) * 1000.0)

                tl0 = time.perf_counter()
                if autonomous_local and local_adapter and local_store:
                    le = TopologyJobEnvelope.make("quick_analysis", device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue="interactive", priority=10, execution_parameters={"n_nodes": 200, "seed": 80 + i})
                    local_adapter.publish(le)
                    local_store.wait_for_local_jobs([le.job_id], timeout_s=30.0, poll_s=0.015)
                    loc_int_e2e.append((time.perf_counter() - tl0) * 1000.0)
                else:
                    rl = client.post(
                        "/api/v1/jobs", headers=hdrs,
                        json={"job_type": "quick_analysis", "execution_target": "local", "device_id": "dev-01", "priority": 10, "execution_parameters": {"n_nodes": 200, "seed": 80 + i}},
                    )
                    assert rl.status_code == 202
                    ljid = rl.json()["job_id"]
                    jm.wait_for_jobs([ljid], timeout_s=30.0, poll_interval_s=0.015)
                    loc_int_e2e.append((time.perf_counter() - tl0) * 1000.0)

            rem_rows = jm.wait_for_jobs(rem_heavy_ids, timeout_s=90.0)
            if autonomous_local and local_store:
                local_store.wait_for_local_jobs(loc_heavy_ids, timeout_s=90.0)
                run_sync_once(local_store, gateway_url=CADDY_URL, batch_size=50)
            stop_ev.set()
            pt.join(timeout=3.0)

        pg_after = jm.pg_diagnostics()
    finally:
        if local_adapter:
            local_adapter.close()
        jm.close()

    res = {
        "variant": variant,
        "ui_browser_test": "NOT_EXECUTED",
        "api_e2e_via_caddy": "PASSED",
        "sse_stream_verified": sse_verified,
        "remote_heavy_completed": sum(1 for r in rem_rows.values() if r["status"] == JobStatus.COMPLETED.value),
        "remote_heavy_total": len(rem_heavy_ids),
        "api_idle": {
            "crud_read": summarize_samples(idle_crud),
            "project_save": summarize_samples(idle_save),
            "neo4j_graph": summarize_samples(idle_graph),
        },
        "api_under_load": {
            "crud_read": summarize_samples(load_crud),
            "project_save": summarize_samples(load_save),
            "neo4j_graph": summarize_samples(load_graph),
            "job_submit_202": summarize_samples(submit_ms),
        },
        "remote_interactive_e2e": summarize_samples(rem_int_e2e),
        "local_interactive_e2e": summarize_samples(loc_int_e2e),
        "pg_impact": {
            "connections_before": pg_before["total_connections"],
            "connections_after": pg_after["total_connections"],
            "wal_delta_kb": round((pg_after["wal_bytes"] - pg_before["wal_bytes"]) / 1024.0, 2),
        },
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(res, indent=2, default=str), encoding="utf-8")
    print(f"[Level 6 E2E] {variant}: loc_int_p95={res['local_interactive_e2e']['p95_ms']} ms, rem_int_p95={res['remote_interactive_e2e']['p95_ms']} ms, sse={sse_verified} -> {out_path}", flush=True)
    return res


if __name__ == "__main__":
    run_level6_e2e(
        variant=sys.argv[1],
        out_path=Path(sys.argv[2]),
        autonomous_local=(sys.argv[3] == "1"),
        local_broker_type=sys.argv[4] if len(sys.argv) > 4 else "redis",
        local_broker_url=sys.argv[5] if len(sys.argv) > 5 else "redis://:toporedis@redis-local-1:6379/0",
    )
