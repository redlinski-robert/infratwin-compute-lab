"""Isolated representative InfraTwin FastAPI application for Level 3 E2E Benchmarks.

Exercises:
- Synchronous CRUD reads & project writes against PostgreSQL
- Synchronous Neo4j graph query (reading synthetic infrastructure graph)
- Asynchronous job submission, status polling, and cancellation via active BrokerAdapter
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from neo4j import GraphDatabase
from pydantic import BaseModel

from messaging.adapters.factory import create_adapter
from messaging.contracts.models import JobEnvelope, ResourceLimits
from messaging.job_manager.router import JobRouter
from messaging.job_manager.store import DEFAULT_PG_DSN, JobManager

ACTIVE_VARIANT = os.environ.get("MSGBENCH_ACTIVE_VARIANT", "variant_a")
NEO4J_URI = os.environ.get("MSGBENCH_NEO4J_URI", "bolt://neo4j:7687")
NEO4J_AUTH = (os.environ.get("MSGBENCH_NEO4J_USER", "neo4j"), os.environ.get("MSGBENCH_NEO4J_PASS", "benchneo4j"))

_STATE: dict[str, Any] = {}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    jm = JobManager(dsn=os.environ.get("MSGBENCH_PG_DSN", DEFAULT_PG_DSN), min_size=2, max_size=8)
    jm.ensure_schema()
    adapter = create_adapter(ACTIVE_VARIANT, jm)
    router = JobRouter(mode="variant_g" if ACTIVE_VARIANT.startswith("variant_g") else "basic")
    neo_driver = None
    try:
        neo_driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        with neo_driver.session() as session:
            session.run(
                """
                MERGE (p:Project {id: 'proj-bench-001'})
                WITH p
                UNWIND range(1, 50) AS i
                MERGE (c:Component {uid: 'cmp-' + toString(i)})
                MERGE (p)-[:HAS_COMPONENT]->(c)
                """
            )
    except Exception:
        neo_driver = None

    _STATE["jm"] = jm
    _STATE["adapter"] = adapter
    _STATE["router"] = router
    _STATE["neo4j"] = neo_driver
    try:
        yield
    finally:
        adapter.close()
        jm.close()
        if neo_driver is not None:
            neo_driver.close()


app = FastAPI(title="InfraTwin E2E Benchmark API", lifespan=lifespan)


class SubmitJobRequest(BaseModel):
    job_type: str
    project_id: str = "proj-bench-001"
    snapshot_id: str = "snap-bench-001"
    priority: int = 5
    execution_parameters: dict[str, Any] = {}
    timeout_s: float = 60.0


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "variant": ACTIVE_VARIANT, "neo4j": _STATE.get("neo4j") is not None}


@app.get("/api/v1/projects/{project_id}")
def get_project(project_id: str) -> dict[str, Any]:
    jm: JobManager = _STATE["jm"]
    with jm._pool.connection() as conn:
        row = conn.execute("SELECT * FROM bench_projects WHERE project_id = %s", (project_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Project not found")
    return dict(row)


@app.post("/api/v1/projects/{project_id}/save")
def save_project(project_id: str) -> dict[str, Any]:
    jm: JobManager = _STATE["jm"]
    row = jm.project_crud_op(project_id)
    if not row:
        raise HTTPException(status_code=404, detail="Project not found")
    return row


@app.get("/api/v1/projects/{project_id}/graph")
def read_graph(project_id: str) -> dict[str, Any]:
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
def submit_job(req: SubmitJobRequest) -> dict[str, Any]:
    router: JobRouter = _STATE["router"]
    adapter = _STATE["adapter"]
    env = JobEnvelope.make(
        req.job_type,
        project_id=req.project_id,
        snapshot_id=req.snapshot_id,
        priority=req.priority,
        execution_parameters=req.execution_parameters,
        resource_limits=ResourceLimits(timeout_s=req.timeout_s),
    )
    routed, _ = router.apply(env)
    t0 = time.perf_counter()
    job_id = adapter.publish(routed)
    return {
        "job_id": job_id,
        "queue": routed.queue,
        "framework": routed.execution_framework,
        "enqueue_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }


@app.get("/api/v1/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    jm: JobManager = _STATE["jm"]
    row = jm.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job_id": row["job_id"],
        "status": row["status"],
        "attempt": row["attempt"],
        "queue": row["queue"],
        "execution_framework": row["execution_framework"],
        "result_digest": row["result_digest"],
        "metrics": row["metrics_json"],
    }


@app.post("/api/v1/jobs/{job_id}/cancel")
def cancel_job(job_id: str) -> dict[str, Any]:
    adapter = _STATE["adapter"]
    ok = adapter.cancel(job_id)
    return {"job_id": job_id, "cancel_requested": ok}
