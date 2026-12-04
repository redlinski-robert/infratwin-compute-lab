"""Unified FastAPI HTTP + SSE + WebSocket Server for Python Native (A) & Python+Neo4j (C).

Exposes the exact same API contract and timing headers/fields as the C# ASP.NET Core server:
- X-Backend-Runtime: python-native | python-neo4j
- X-Backend-Track: equiv | opt
- X-Backend-Total-Ms, X-Graph-Op-Ms, X-Neo4j-Ms, X-Serialize-Ms
Supports:
- All 18 common contract operations + DetectCycles, CompareVersions, QueryMultiLayer
- Versioned Snapshot Swap (S08) & strategy hooks (S01-S08)
- Delta log endpoint (/deltas) & SSE push stream (/events) + WebSocket (/ws/events) for C01-C07
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import psutil
from fastapi import FastAPI, HTTPException, Query, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

try:
    import orjson
except ImportError:
    orjson = None

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

BACKEND_MODE = os.environ.get("GRAPH_BACKEND_MODE", "python-native")  # python-native | python-neo4j
TRACK = os.environ.get("GRAPH_TRACK", "equiv")  # equiv | opt
STORAGE_DIR = os.environ.get("GRAPH_STORAGE_DIR", "/tmp/graphbench_py_store")


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


if BACKEND_MODE == "python-neo4j":
    _eng_mod = _load_module("py_neo4j_engine", "implementations/python-neo4j/engine.py")
    ENGINE = _eng_mod.PythonNeo4jGraphEngine(track=TRACK)
else:
    _eng_mod = _load_module("py_native_engine", "implementations/python-native/engine.py")
    ENGINE = _eng_mod.PythonNativeGraphEngine(track=TRACK, storage_dir=STORAGE_DIR)

PROCESS = psutil.Process(os.getpid())
START_TS = time.perf_counter()

# Pub/sub subscribers for C06 Push Notifications (SSE / WebSocket)
_SUBSCRIBERS: dict[str, set[asyncio.Queue]] = {}


def _publish_version_event(project_id: str, version: int, state_hash: str) -> None:
    payload = {
        "project_id": project_id,
        "version": version,
        "state_hash": state_hash,
        "emitted_at_ms": int(time.time() * 1000),
    }
    for q in list(_SUBSCRIBERS.get(project_id, ())):
        try:
            q.put_nowait(payload)
        except asyncio.QueueFull:
            pass


def _timed_response(data: dict[str, Any], t_req0: float, op_ms: float, neo4j_ms: float = 0.0) -> Response:
    t_ser0 = time.perf_counter()
    if TRACK == "opt" and orjson is not None:
        raw = orjson.dumps(data)
    else:
        raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
    ser_ms = (time.perf_counter() - t_ser0) * 1000.0
    total_ms = (time.perf_counter() - t_req0) * 1000.0
    headers = {
        "X-Backend-Runtime": BACKEND_MODE,
        "X-Backend-Track": TRACK,
        "X-Backend-Total-Ms": f"{total_ms:.4f}",
        "X-Graph-Op-Ms": f"{op_ms:.4f}",
        "X-Neo4j-Ms": f"{neo4j_ms:.4f}",
        "X-Serialize-Ms": f"{ser_ms:.4f}",
    }
    return Response(content=raw, media_type="application/json", headers=headers)


app = FastAPI(title=f"InfraTwin Graph Benchmark API ({BACKEND_MODE}/{TRACK})")


class BuildGraphReq(BaseModel):
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]] | None = None
    rules: list[dict[str, Any]] | None = None
    version: int = 1
    atomic_swap: bool = False


class SubgraphReq(BaseModel):
    root_ids: list[str]
    max_depth: int = 3
    direction: str = "both"
    rel_types: list[str] | None = None


class FilterReq(BaseModel):
    node_type: str | None = None
    layer: str | None = None
    property_filters: dict[str, Any] | None = None
    rel_types: list[str] | None = None


class MultiLayerReq(BaseModel):
    layers: list[str]
    rel_types: list[str] | None = None
    root_id: str | None = None
    max_depth: int = 4


class PropPatchReq(BaseModel):
    target_kind: str
    target_id: str
    properties_patch: dict[str, Any]


class SaveLoadReq(BaseModel):
    format: str = "json"
    path: str | None = None


@app.get("/health")
def health() -> dict[str, Any]:
    mem = PROCESS.memory_info()
    return {
        "status": "ok",
        "runtime": BACKEND_MODE,
        "track": TRACK,
        "uptime_s": round(time.perf_counter() - START_TS, 3),
        "rss_mib": round(mem.rss / (1024 * 1024), 2),
        "cpu_time_s": round(sum(PROCESS.cpu_times()[:2]), 4),
    }


@app.get("/metrics")
def metrics() -> dict[str, Any]:
    mem = PROCESS.memory_info()
    ct = PROCESS.cpu_times()
    return {
        "runtime": BACKEND_MODE,
        "track": TRACK,
        "rss_bytes": mem.rss,
        "rss_mib": round(mem.rss / (1024 * 1024), 3),
        "cpu_user_s": round(ct.user, 6),
        "cpu_system_s": round(ct.system, 6),
        "cpu_total_s": round(ct.user + ct.system, 6),
        "uptime_s": round(time.perf_counter() - START_TS, 4),
    }


@app.post("/api/v1/graphs/{project_id}/build")
def build_graph(project_id: str, req: BuildGraphReq) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    if req.atomic_swap and BACKEND_MODE == "python-native" and req.edges is not None:
        res = ENGINE.versioned_snapshot_swap(project_id, req.nodes, req.edges, version=req.version)
    else:
        res = ENGINE.build_graph(project_id, req.nodes, req.edges, rules=req.rules, version=req.version)
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/save")
def save_graph(project_id: str, req: SaveLoadReq) -> Response:
    if BACKEND_MODE != "python-native":
        raise HTTPException(status_code=400, detail="Snapshot save applies to native engine; Neo4j persists natively.")
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    res = ENGINE.save_graph(project_id, fmt=req.format, path=req.path)
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms)


@app.post("/api/v1/graphs/{project_id}/load")
def load_graph(project_id: str, req: SaveLoadReq) -> Response:
    if BACKEND_MODE != "python-native":
        raise HTTPException(status_code=400, detail="Snapshot load applies to native engine.")
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    res = ENGINE.load_graph(project_id, fmt=req.format, path=req.path)
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms)


@app.get("/api/v1/graphs/{project_id}")
def get_graph(project_id: str) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_graph(project_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/version")
def get_version(project_id: str) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_graph_version(project_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/nodes/{node_id}")
def get_node(project_id: str, node_id: str) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_node(project_id, node_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/nodes/{node_id}/neighbors")
def get_neighbors(
    project_id: str,
    node_id: str,
    direction: str = Query(default="out"),
    rel_types: str | None = Query(default=None),
) -> Response:
    rt = [x for x in rel_types.split(",") if x] if rel_types else None
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_neighbors(project_id, node_id, direction=direction, rel_types=rt)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/nodes/{node_id}/dependencies")
def get_dependencies(
    project_id: str,
    node_id: str,
    max_depth: int = Query(default=6, ge=1, le=15),
    rel_types: str | None = Query(default=None),
    propagates_only: bool = Query(default=False),
) -> Response:
    rt = [x for x in rel_types.split(",") if x] if rel_types else None
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_dependencies(project_id, node_id, max_depth=max_depth, rel_types=rt, propagates_only=propagates_only)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/nodes/{node_id}/reverse-dependencies")
def get_reverse_dependencies(
    project_id: str,
    node_id: str,
    max_depth: int = Query(default=6, ge=1, le=15),
    rel_types: str | None = Query(default=None),
    propagates_only: bool = Query(default=True),
) -> Response:
    rt = [x for x in rel_types.split(",") if x] if rel_types else None
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_reverse_dependencies(project_id, node_id, max_depth=max_depth, rel_types=rt, propagates_only=propagates_only)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/shortest-path")
def shortest_path(
    project_id: str,
    source_id: str = Query(...),
    target_id: str = Query(...),
    max_depth: int = Query(default=10, ge=1, le=15),
    rel_types: str | None = Query(default=None),
) -> Response:
    rt = [x for x in rel_types.split(",") if x] if rel_types else None
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.find_shortest_path(project_id, source_id, target_id, max_depth=max_depth, rel_types=rt)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/subgraph")
def extract_subgraph(project_id: str, req: SubgraphReq) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.extract_subgraph(project_id, req.root_ids, max_depth=req.max_depth, direction=req.direction, rel_types=req.rel_types)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/filter")
def filter_graph(project_id: str, req: FilterReq) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.filter_graph(
            project_id,
            node_type=req.node_type,
            layer=req.layer,
            property_filters=req.property_filters,
            rel_types=req.rel_types,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/cycles")
def detect_cycles(project_id: str, rel_types: str | None = Query(default=None)) -> Response:
    rt = [x for x in rel_types.split(",") if x] if rel_types else None
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.detect_cycles(project_id, rel_types=rt)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/nodes")
def add_node(project_id: str, node: dict[str, Any]) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.add_node(project_id, node)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.delete("/api/v1/graphs/{project_id}/nodes/{node_id}")
def remove_node(project_id: str, node_id: str) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.remove_node(project_id, node_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/edges")
def add_edge(project_id: str, edge: dict[str, Any]) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.add_edge(project_id, edge)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.delete("/api/v1/graphs/{project_id}/edges/{edge_id}")
def remove_edge(project_id: str, edge_id: str) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.remove_edge(project_id, edge_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.patch("/api/v1/graphs/{project_id}/properties")
def update_properties(project_id: str, req: PropPatchReq) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.update_properties(project_id, req.target_kind, req.target_id, req.properties_patch)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.post("/api/v1/graphs/{project_id}/delta")
def apply_delta(project_id: str, delta: dict[str, Any], recompute_hash: bool = Query(default=True)) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        if BACKEND_MODE == "python-neo4j":
            res = ENGINE.apply_delta(project_id, delta, recompute_hash=recompute_hash)
        else:
            res = ENGINE.apply_delta(project_id, delta)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    _publish_version_event(project_id, int(res["version"]), str(res["state_hash"]))
    return _timed_response(res, t_req0, op_ms, float(res.get("neo4j_ms", 0.0)))


@app.get("/api/v1/graphs/{project_id}/deltas")
def get_deltas(project_id: str, since_version: int = Query(default=1, ge=0)) -> Response:
    t_req0 = time.perf_counter()
    t_op0 = time.perf_counter()
    try:
        res = ENGINE.get_deltas_since(project_id, since_version)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    op_ms = (time.perf_counter() - t_op0) * 1000.0
    return _timed_response(res, t_req0, op_ms)


@app.get("/api/v1/graphs/{project_id}/events")
async def sse_events(project_id: str) -> StreamingResponse:
    """SSE push channel for C06 Push Notification strategy."""
    q: asyncio.Queue = asyncio.Queue(maxsize=64)
    _SUBSCRIBERS.setdefault(project_id, set()).add(q)

    async def _gen():
        try:
            yield f"data: {json.dumps({'event': 'connected', 'project_id': project_id})}\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield f"data: {json.dumps(msg)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            _SUBSCRIBERS.get(project_id, set()).discard(q)

    return StreamingResponse(_gen(), media_type="text/event-stream")


@app.websocket("/ws/v1/graphs/{project_id}/events")
async def ws_events(websocket: WebSocket, project_id: str) -> None:
    """WebSocket push channel for C06 Push Notification strategy."""
    await websocket.accept()
    q: asyncio.Queue = asyncio.Queue(maxsize=64)
    _SUBSCRIBERS.setdefault(project_id, set()).add(q)
    try:
        await websocket.send_json({"event": "connected", "project_id": project_id})
        while True:
            msg = await q.get()
            await websocket.send_json(msg)
    except WebSocketDisconnect:
        pass
    finally:
        _SUBSCRIBERS.get(project_id, set()).discard(q)
