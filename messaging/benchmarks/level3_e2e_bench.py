"""Level 3 - Full Application End-to-End Benchmark (Sections 10 & 23).

Runs against the full isolated local-first stack:
  Test Client -> Caddy (:8080) -> FastAPI (:8000) -> PostgreSQL 17 + Neo4j 5.26 + Active Queue Stack + Synth API

Measures API CRUD, project write, Neo4j graph read, job submission, and simulation E2E
latencies UNDER concurrent heavy simulation + background I/O synchronization, plus
PostgreSQL contention telemetry (connections, locks, WAL bytes, table sizes, autovacuum).
"""
from __future__ import annotations

import json
import statistics
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx

from messaging.job_manager.store import JobManager

CADDY_URL = "http://caddy:8080"


def _pct(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "mean_ms": None}
    s = sorted(vals)
    n = len(s)

    def _q(p: float) -> float:
        return round(s[min(n - 1, max(0, int(round((p / 100.0) * (n - 1)))))], 3)

    return {"n": n, "p50_ms": _q(50), "p95_ms": _q(95), "p99_ms": _q(99), "mean_ms": round(statistics.mean(s), 3)}


def run_e2e(variant: str, out_path: Path) -> dict[str, Any]:
    jm = JobManager(min_size=1, max_size=4)
    jm.ensure_schema()
    jm.reset_tables()
    pg_before = jm.pg_diagnostics()

    with httpx.Client(base_url=CADDY_URL, timeout=15.0) as client:
        # Wait for Caddy -> API readiness
        for _ in range(30):
            try:
                r = client.get("/health")
                if r.status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.5)

        # Baseline idle API latencies (before heavy background load)
        idle_crud: list[float] = []
        idle_save: list[float] = []
        idle_graph: list[float] = []
        for _ in range(15):
            t0 = time.perf_counter()
            assert client.get("/api/v1/projects/proj-bench-001").status_code == 200
            idle_crud.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            assert client.post("/api/v1/projects/proj-bench-001/save").status_code == 200
            idle_save.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            assert client.get("/api/v1/projects/proj-bench-001/graph").status_code == 200
            idle_graph.append((time.perf_counter() - t0) * 1000.0)

        # Active Load Phase: submit heavy DES simulations + background data_sync + quick interactive analyses
        load_crud: list[float] = []
        load_save: list[float] = []
        load_graph: list[float] = []
        submit_ms: list[float] = []
        job_ids: list[str] = []
        interactive_ids: list[str] = []

        # Launch 6 heavy simulations + 12 background sync jobs
        for i in range(6):
            t0 = time.perf_counter()
            r = client.post(
                "/api/v1/jobs",
                json={
                    "job_type": "discrete_event_sim",
                    "priority": 5,
                    "execution_parameters": {"n_events": 25000, "n_nodes": 500, "seed": 101 + i},
                },
            )
            assert r.status_code == 202
            submit_ms.append((time.perf_counter() - t0) * 1000.0)
            job_ids.append(r.json()["job_id"])

        for i in range(12):
            t0 = time.perf_counter()
            r = client.post(
                "/api/v1/jobs",
                json={
                    "job_type": "data_sync",
                    "priority": 4,
                    "execution_parameters": {"page": i + 1, "size": 30, "delay_ms": 25},
                },
            )
            assert r.status_code == 202
            submit_ms.append((time.perf_counter() - t0) * 1000.0)
            job_ids.append(r.json()["job_id"])

        # Concurrently hammer API CRUD/Save/Graph & submit 8 interactive quick analyses
        stop_ev = threading.Event()

        def _api_probe() -> None:
            with httpx.Client(base_url=CADDY_URL, timeout=15.0) as c:
                while not stop_ev.is_set():
                    ts = time.perf_counter()
                    if c.get("/api/v1/projects/proj-bench-001").status_code == 200:
                        load_crud.append((time.perf_counter() - ts) * 1000.0)
                    ts = time.perf_counter()
                    if c.post("/api/v1/projects/proj-bench-001/save").status_code == 200:
                        load_save.append((time.perf_counter() - ts) * 1000.0)
                    ts = time.perf_counter()
                    if c.get("/api/v1/projects/proj-bench-001/graph").status_code == 200:
                        load_graph.append((time.perf_counter() - ts) * 1000.0)
                    time.sleep(0.05)

        t_probe = threading.Thread(target=_api_probe, daemon=True)
        t_probe.start()

        for i in range(8):
            t0 = time.perf_counter()
            r = client.post(
                "/api/v1/jobs",
                json={
                    "job_type": "quick_analysis",
                    "priority": 10,
                    "execution_parameters": {"n_nodes": 200, "seed": 42 + i},
                },
            )
            assert r.status_code == 202
            submit_ms.append((time.perf_counter() - t0) * 1000.0)
            jid = r.json()["job_id"]
            interactive_ids.append(jid)
            job_ids.append(jid)
            time.sleep(0.15)

        t_wait = time.perf_counter()
        rows = jm.wait_for_jobs(job_ids, timeout_s=90.0, poll_interval_s=0.05)
        wait_s = time.perf_counter() - t_wait
        stop_ev.set()
        t_probe.join(timeout=3.0)

        # Measure E2E latencies for interactive vs heavy simulations
        int_e2e = []
        heavy_e2e = []
        for jid, row in rows.items():
            if row.get("created_at") and row.get("finished_at"):
                dur = (row["finished_at"] - row["created_at"]).total_seconds() * 1000.0
                if jid in interactive_ids:
                    int_e2e.append(dur)
                elif row["job_type"] == "discrete_event_sim":
                    heavy_e2e.append(dur)

    pg_after = jm.pg_diagnostics()
    jm.close()

    result = {
        "variant": variant,
        "ui_browser_test": "NOT_EXECUTED (API via Caddy reverse proxy tested directly; no browser rendering claimed)",
        "jobs_submitted": len(job_ids),
        "jobs_completed": sum(1 for r in rows.values() if r["status"] == "Completed"),
        "drain_time_s": round(wait_s, 3),
        "api_idle": {
            "crud_read": _pct(idle_crud),
            "project_save": _pct(idle_save),
            "neo4j_graph_read": _pct(idle_graph),
        },
        "api_under_load": {
            "crud_read": _pct(load_crud),
            "project_save": _pct(load_save),
            "neo4j_graph_read": _pct(load_graph),
            "job_submit_202": _pct(submit_ms),
        },
        "interactive_job_e2e": _pct(int_e2e),
        "heavy_simulation_e2e": _pct(heavy_e2e),
        "pg_impact": {
            "connections_before": pg_before["total_connections"],
            "connections_after": pg_after["total_connections"],
            "wal_delta_bytes": pg_after["wal_bytes"] - pg_before["wal_bytes"],
            "tables_after": pg_after["tables"][:10],
            "locks_after": pg_after["locks"],
        },
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(f"[Level 3 E2E] {variant}: completed {result['jobs_completed']}/{result['jobs_submitted']} -> {out_path}")
    return result


if __name__ == "__main__":
    run_e2e(sys.argv[1], Path(sys.argv[2]))
