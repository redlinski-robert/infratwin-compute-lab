"""Shared Language-Neutral Async Load Generator & Timing Decomposer (Stages III, VI, VII).

Used identically against ALL four remote backends (R01 Python Native, R02 C# Native,
R03 Python+Neo4j, R04 C#+Neo4j) so client measurement overhead is identical across languages.

Separately captures:
- client_e2e_ms: full wall-clock latency observed by client
- backend_total_ms: X-Backend-Total-Ms header reported by server
- graph_op_ms: X-Graph-Op-Ms header reported by server
- neo4j_ms: X-Neo4j-Ms header reported by server
- serialize_ms: X-Serialize-Ms header reported by server
- deserialize_ms: client JSON decode time
- network_wire_ms: max(0, client_e2e_ms - backend_total_ms - deserialize_ms)
- bytes_received: payload size in bytes
- queue_wait_ms: open-loop scheduling/queue wait time
- error_rate & timeout_rate

Supports:
- Controlled-rate (open-loop) tests vs maximum-throughput (closed-loop) tests
- Concurrency levels: 1, 5, 10, 25, 50, 100
- Workloads: single shared graph, multi-graph, mixed read + background refresh,
  point lookup, multi-hop dependencies, full graph, subgraph, periodic burst spike,
  and mass client reconnect (thundering herd).
"""
from __future__ import annotations

import asyncio
import json
import math
import random
import statistics
import time
from typing import Any

import httpx


def _pct(sorted_vals: list[float], p: float) -> float | None:
    """Linear-interpolated percentile (Hyndman & Fan Type 7), returning None for empty input."""
    if not sorted_vals:
        return None
    n = len(sorted_vals)
    if n == 1:
        return float(sorted_vals[0])
    pos = (p / 100.0) * (n - 1)
    lo = int(math.floor(pos))
    hi = min(n - 1, lo + 1)
    frac = pos - lo
    return float(sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo]))


def summarize_timings(vals: list[float]) -> dict[str, Any]:
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    if not clean:
        return {"n": 0, "p50": None, "p95": None, "p99": None, "mean": None, "min": None, "max": None}
    s = sorted(clean)
    return {
        "n": len(s),
        "p50": round(_pct(s, 50.0), 4),
        "p95": round(_pct(s, 95.0), 4),
        "p99": round(_pct(s, 99.0), 4),
        "mean": round(statistics.mean(s), 4),
        "min": round(s[0], 4),
        "max": round(s[-1], 4),
    }


async def execute_single_request(
    client: httpx.AsyncClient,
    base_url: str,
    project_id: str,
    op: str,
    params: dict[str, Any],
    *,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    """Execute one timed request with full server+network+client timing decomposition."""
    t0 = time.perf_counter()
    try:
        if op == "get_node":
            resp = await client.get(f"{base_url}/api/v1/graphs/{project_id}/nodes/{params['node_id']}", timeout=timeout_s)
        elif op == "get_neighbors":
            resp = await client.get(
                f"{base_url}/api/v1/graphs/{project_id}/nodes/{params['node_id']}/neighbors",
                params={"direction": params.get("direction", "both")},
                timeout=timeout_s,
            )
        elif op == "get_dependencies":
            resp = await client.get(
                f"{base_url}/api/v1/graphs/{project_id}/nodes/{params['node_id']}/dependencies",
                params={"max_depth": params.get("max_depth", 4), "propagates_only": str(params.get("propagates_only", False)).lower()},
                timeout=timeout_s,
            )
        elif op == "get_reverse_dependencies":
            resp = await client.get(
                f"{base_url}/api/v1/graphs/{project_id}/nodes/{params['node_id']}/reverse-dependencies",
                params={"max_depth": params.get("max_depth", 4), "propagates_only": str(params.get("propagates_only", True)).lower()},
                timeout=timeout_s,
            )
        elif op == "shortest_path":
            resp = await client.get(
                f"{base_url}/api/v1/graphs/{project_id}/shortest-path",
                params={"source_id": params["source_id"], "target_id": params["target_id"], "max_depth": params.get("max_depth", 8)},
                timeout=timeout_s,
            )
        elif op == "extract_subgraph":
            resp = await client.post(
                f"{base_url}/api/v1/graphs/{project_id}/subgraph",
                json={"root_ids": params["root_ids"], "max_depth": params.get("max_depth", 2), "direction": params.get("direction", "both")},
                timeout=timeout_s,
            )
        elif op == "filter_graph":
            resp = await client.post(
                f"{base_url}/api/v1/graphs/{project_id}/filter",
                json={"node_type": params.get("node_type"), "layer": params.get("layer"), "property_filters": params.get("property_filters")},
                timeout=timeout_s,
            )
        elif op == "detect_cycles":
            resp = await client.get(f"{base_url}/api/v1/graphs/{project_id}/cycles", timeout=timeout_s)
        elif op == "get_graph":
            resp = await client.get(f"{base_url}/api/v1/graphs/{project_id}", timeout=timeout_s)
        elif op == "get_version":
            resp = await client.get(f"{base_url}/api/v1/graphs/{project_id}/version", timeout=timeout_s)
        else:
            raise ValueError(f"Unsupported load op: {op}")

        raw = resp.content
        t_recv = time.perf_counter()
        if resp.status_code >= 400:
            return {"ok": False, "timeout": False, "status": resp.status_code, "e2e_ms": (t_recv - t0) * 1000.0}

        t_deser0 = time.perf_counter()
        _ = json.loads(raw)
        deser_ms = (time.perf_counter() - t_deser0) * 1000.0
        e2e_ms = (time.perf_counter() - t0) * 1000.0

        def _parse_header_ms(name: str) -> float | None:
            raw_h = resp.headers.get(name)
            if raw_h is None or raw_h.strip() == "":
                return None
            val = float(raw_h)
            return val if math.isfinite(val) else None

        backend_ms = _parse_header_ms("X-Backend-Total-Ms")
        op_ms = _parse_header_ms("X-Graph-Op-Ms")
        neo4j_ms = _parse_header_ms("X-Neo4j-Ms")
        ser_ms = _parse_header_ms("X-Serialize-Ms")
        net_ms = max(0.0, e2e_ms - backend_ms - deser_ms) if backend_ms is not None else None

        return {
            "ok": True,
            "timeout": False,
            "status": resp.status_code,
            "e2e_ms": round(e2e_ms, 4),
            "backend_total_ms": round(backend_ms, 4) if backend_ms is not None else None,
            "graph_op_ms": round(op_ms, 4) if op_ms is not None else None,
            "neo4j_ms": round(neo4j_ms, 4) if neo4j_ms is not None else None,
            "serialize_ms": round(ser_ms, 4) if ser_ms is not None else None,
            "deserialize_ms": round(deser_ms, 4),
            "network_wire_ms": round(net_ms, 4) if net_ms is not None else None,
            "bytes": len(raw),
        }
    except (httpx.TimeoutException, asyncio.TimeoutError):
        return {"ok": False, "timeout": True, "status": 0, "e2e_ms": round((time.perf_counter() - t0) * 1000.0, 4)}
    except Exception as exc:
        return {"ok": False, "timeout": False, "status": -1, "error": str(exc), "e2e_ms": round((time.perf_counter() - t0) * 1000.0, 4)}


async def run_load_scenario(
    *,
    base_url: str,
    project_ids: list[str],
    op_mix: list[tuple[str, dict[str, Any]]],
    concurrency: int = 10,
    duration_s: float = 6.0,
    mode: str = "max_throughput",  # "max_throughput" | "controlled_rate" | "burst" | "reconnect_herd"
    target_rps: float = 50.0,
    timeout_s: float = 15.0,
    background_refresh_fn=None,
) -> dict[str, Any]:
    """Execute a multi-client load scenario and return full latency, throughput & error metrics."""
    limits = httpx.Limits(max_connections=max(concurrency * 2, 128), max_keepalive_connections=max(concurrency, 64))
    records: list[dict[str, Any]] = []
    queue_waits: list[float] = []

    # Sample server metrics before & after for CPU/1000 req & RAM
    async with httpx.AsyncClient(limits=limits) as mclient:
        try:
            m_before = (await mclient.get(f"{base_url}/metrics", timeout=5.0)).json()
        except Exception:
            m_before = {}

    t_start = time.perf_counter()
    t_end = t_start + duration_s
    stop_evt = asyncio.Event()

    async def _bg_refresh():
        if background_refresh_fn is None:
            return
        while not stop_evt.is_set():
            try:
                await background_refresh_fn()
            except Exception:
                pass
            await asyncio.sleep(0.5)

    bg_task = asyncio.create_task(_bg_refresh()) if background_refresh_fn else None

    async def _worker_closed(wid: int, client: httpx.AsyncClient):
        rng = random.Random(20261204 + wid)
        while time.perf_counter() < t_end:
            pid = project_ids[wid % len(project_ids)]
            op, params = op_mix[rng.randrange(len(op_mix))]
            rec = await execute_single_request(client, base_url, pid, op, params, timeout_s=timeout_s)
            records.append(rec)

    async def _worker_reconnect_herd(wid: int):
        rng = random.Random(20261204 + wid)
        # Every wave closes and opens fresh TCP connections simultaneously (mass reconnect)
        while time.perf_counter() < t_end:
            async with httpx.AsyncClient(limits=httpx.Limits(max_connections=2, max_keepalive_connections=0)) as c:
                pid = project_ids[wid % len(project_ids)]
                op, params = op_mix[rng.randrange(len(op_mix))]
                rec = await execute_single_request(c, base_url, pid, op, params, timeout_s=timeout_s)
                records.append(rec)

    async def _run_open_loop(client: httpx.AsyncClient, rps: float):
        rng = random.Random(20261204)
        sem = asyncio.Semaphore(max(concurrency * 2, 100))
        tasks: list[asyncio.Task] = []
        interval = 1.0 / max(rps, 1.0)
        next_t = time.perf_counter()
        idx = 0

        async def _dispatch(scheduled_t: float, i: int):
            async with sem:
                q_wait = max(0.0, (time.perf_counter() - scheduled_t) * 1000.0)
                queue_waits.append(round(q_wait, 4))
                pid = project_ids[i % len(project_ids)]
                op, params = op_mix[rng.randrange(len(op_mix))]
                rec = await execute_single_request(client, base_url, pid, op, params, timeout_s=timeout_s)
                records.append(rec)

        while time.perf_counter() < t_end:
            now = time.perf_counter()
            if now < next_t:
                await asyncio.sleep(min(0.05, next_t - now))
                continue
            tasks.append(asyncio.create_task(_dispatch(next_t, idx)))
            idx += 1
            # In burst mode, double rate during middle third of duration
            eff_interval = interval * 0.35 if (mode == "burst" and (now - t_start) > duration_s / 3.0 and (now - t_start) < 2.0 * duration_s / 3.0) else interval
            next_t += eff_interval
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    if mode == "reconnect_herd":
        await asyncio.gather(*(_worker_reconnect_herd(i) for i in range(concurrency)))
    elif mode in ("controlled_rate", "burst"):
        async with httpx.AsyncClient(limits=limits) as client:
            await _run_open_loop(client, target_rps)
    else:
        async with httpx.AsyncClient(limits=limits) as client:
            await asyncio.gather(*(_worker_closed(i, client) for i in range(concurrency)))

    actual_dur = max(0.001, time.perf_counter() - t_start)
    stop_evt.set()
    if bg_task:
        bg_task.cancel()
        try:
            await bg_task
        except asyncio.CancelledError:
            pass

    async with httpx.AsyncClient(limits=limits) as mclient:
        try:
            m_after = (await mclient.get(f"{base_url}/metrics", timeout=5.0)).json()
        except Exception:
            m_after = {}

    ok_recs = [r for r in records if r.get("ok")]
    err_cnt = sum(1 for r in records if not r.get("ok") and not r.get("timeout"))
    to_cnt = sum(1 for r in records if r.get("timeout"))
    total_cnt = len(records)

    cpu_delta_s = max(0.0, float(m_after.get("cpu_total_s", 0.0)) - float(m_before.get("cpu_total_s", 0.0)))
    cpu_ms_per_1k = (cpu_delta_s * 1000.0 * 1000.0 / len(ok_recs)) if ok_recs else 0.0
    total_bytes = sum(int(r.get("bytes", 0)) for r in ok_recs)

    return {
        "mode": mode,
        "concurrency": concurrency,
        "duration_s": round(actual_dur, 3),
        "total_requests": total_cnt,
        "ok_requests": len(ok_recs),
        "error_count": err_cnt,
        "timeout_count": to_cnt,
        "error_rate_pct": round(100.0 * err_cnt / max(1, total_cnt), 3),
        "timeout_rate_pct": round(100.0 * to_cnt / max(1, total_cnt), 3),
        "throughput_rps": round(len(ok_recs) / actual_dur, 2),
        "bytes_total": total_bytes,
        "e2e_ms": summarize_timings([r["e2e_ms"] for r in ok_recs]),
        "backend_total_ms": summarize_timings([r["backend_total_ms"] for r in ok_recs]),
        "graph_op_ms": summarize_timings([r["graph_op_ms"] for r in ok_recs]),
        "neo4j_ms": summarize_timings([r["neo4j_ms"] for r in ok_recs]),
        "serialize_ms": summarize_timings([r["serialize_ms"] for r in ok_recs]),
        "deserialize_ms": summarize_timings([r["deserialize_ms"] for r in ok_recs]),
        "network_wire_ms": summarize_timings([r["network_wire_ms"] for r in ok_recs]),
        "queue_wait_ms": summarize_timings(queue_waits),
        "server_cpu_delta_s": round(cpu_delta_s, 4),
        "server_cpu_ms_per_1k_req": round(cpu_ms_per_1k, 3) if ok_recs else None,
        "server_rss_mib_before": m_before.get("rss_mib"),
        "server_rss_mib_after": m_after.get("rss_mib"),
        "raw_e2e_ms_sample": [r["e2e_ms"] for r in ok_recs[:250]],
    }
