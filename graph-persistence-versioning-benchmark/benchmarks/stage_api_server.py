"""Production-like FastAPI Integration Server for Stage VI, Stage X, and Stage XI.

Mirrors InfraTwin Studio's actual backend request path (without modifying `infratwin-studio`):
- Bearer token auth verification
- Pydantic request validation
- PostgreSQL ACID transactions + optimistic CAS (`expected_revision` -> HTTP 409)
- Revision-keyed in-memory Python graph cache vs on-demand build vs Neo4j projection
- Endpoints:
  - GET  /health
  - POST /api/v1/twins
  - GET  /api/v1/twins/{twin_id}/model
  - GET  /api/v1/twins/{twin_id}/graph
  - PUT  /api/v1/twins/{twin_id}/model
  - POST /api/v1/twins/{twin_id}/snapshots
  - GET  /api/v1/twins/{twin_id}/revisions/{revision}
  - GET  /api/v1/twins/{twin_id}/revisions/{revision}/bundle
  - GET  /api/v1/twins/{twin_id}/deltas
  - GET  /api/v1/twins/{twin_id}/components/{component_id}/impact
"""
from __future__ import annotations

import base64
import os
import sys
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

_BENCH02_ROOT = Path(__file__).resolve().parent.parent
_REPO_ROOT = _BENCH02_ROOT.parent
_BENCH01_ROOT = _REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(_REPO_ROOT), str(_BENCH01_ROOT), str(_BENCH02_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from cache.cache_strategies import GraphCacheManager, GraphSnapshot
from storage.base import GraphNotFoundError, RevisionConflictError
from storage.postgres.connection import init_all_schemas
from storage.registry import create_store

API_MODE = os.environ.get("GB02_API_MODE", "D_best_snapshot_cache")
STORAGE_VARIANT = os.environ.get("GB02_STORAGE_VARIANT", "P07")
AUTH_TOKEN = os.environ.get("GB02_AUTH_TOKEN", "gb02-bench-token")

app = FastAPI(title="InfraTwin GRAPH-BENCH-02 Integration Server", version="1.0.0")

_STORE_LOCK = threading.RLock()
_STORE = None
_CACHE: GraphCacheManager | None = None


def _resolve_variant_and_cache() -> tuple[str, str]:
    mode = os.environ.get("GB02_API_MODE", API_MODE)
    if mode == "A_pg_neo4j":
        return "P10", "no_cache"
    if mode == "B_pg_ondemand":
        return "P01", "on_demand"
    if mode == "C_pg_rev_cache":
        return "P01", "revision_keyed"
    if mode == "D_best_snapshot_cache":
        return os.environ.get("GB02_STORAGE_VARIANT", STORAGE_VARIANT), "revision_keyed"
    return os.environ.get("GB02_STORAGE_VARIANT", STORAGE_VARIANT), "revision_keyed"


def _get_runtime():
    global _STORE, _CACHE
    with _STORE_LOCK:
        if _STORE is None:
            init_all_schemas()
            vid, cache_mode = _resolve_variant_and_cache()
            _STORE = create_store(vid, measure_wal=False)
            _CACHE = GraphCacheManager(cache_mode, max_entries=256, single_flight=True)
        return _STORE, _CACHE


def require_auth(authorization: str | None = Header(default=None)) -> str:
    if not authorization or authorization != f"Bearer {AUTH_TOKEN}":
        raise HTTPException(status_code=401, detail="Unauthorized")
    return "bench-actor"


class CreateTwinBody(BaseModel):
    graph_id: str
    org_id: str = "org-001"
    project_id: str = "proj-001"
    nodes: list[dict[str, Any]] = Field(default_factory=list)
    edges: list[dict[str, Any]] = Field(default_factory=list)


class SaveModelBody(BaseModel):
    expected_revision: int
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]]
    delta: dict[str, Any] | None = None


def _compute_blast_radius_snapshot(snap: GraphSnapshot, component_id: str, max_depth: int = 4) -> dict[str, Any]:
    if component_id not in snap.nodes:
        raise HTTPException(status_code=404, detail="Component not found")
    dist: dict[str, int] = {component_id: 0}
    q: deque[str] = deque([component_id])
    while q:
        u = q.popleft()
        d = dist[u]
        if d >= max_depth:
            continue
        for eid in snap.in_adj.get(u, ()):
            e = snap.edges[eid]
            if not e["propagates_availability"]:
                continue
            src = e["source"]
            if src not in dist:
                dist[src] = d + 1
                q.append(src)
    dist.pop(component_id, None)
    return {"impacted": dist, "count": len(dist)}


@app.get("/health")
def health() -> dict[str, Any]:
    vid, cmode = _resolve_variant_and_cache()
    return {"status": "ok", "api_mode": os.environ.get("GB02_API_MODE", API_MODE), "variant": vid, "cache_mode": cmode}


@app.post("/api/v1/twins", status_code=201)
def create_twin(body: CreateTwinBody, actor: str = Depends(require_auth)) -> dict[str, Any]:
    store, cache = _get_runtime()
    with _STORE_LOCK:
        cm = store.create_graph(body.model_dump())
        cache.invalidate(body.graph_id)
    return {"graph_id": body.graph_id, "revision": cm.revision, "state_hash": cm.state_hash, "commit": cm.to_dict()}


@app.get("/api/v1/twins/{twin_id}/model")
def get_model(twin_id: str, actor: str = Depends(require_auth)) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, _ = _get_runtime()
    try:
        with _STORE_LOCK:
            rev = store.get_current_revision_number(twin_id)
            state, rm = store.get_revision(twin_id, rev)
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "graph_id": twin_id,
        "revision": rev,
        "state_hash": state["state_hash"],
        "nodes": state["nodes"],
        "edges": state["edges"],
        "db_ms": rm.db_ms,
        "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
    }


@app.get("/api/v1/twins/{twin_id}/graph")
def get_graph(twin_id: str, actor: str = Depends(require_auth)) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, cache = _get_runtime()
    mode = os.environ.get("GB02_API_MODE", API_MODE)
    try:
        with _STORE_LOCK:
            if mode == "A_pg_neo4j":
                state, rm = store.get_latest(twin_id)
                return {
                    "graph_id": twin_id,
                    "revision": state["revision"],
                    "state_hash": state["state_hash"],
                    "node_count": len(state["nodes"]),
                    "edge_count": len(state["edges"]),
                    "db_ms": rm.db_ms,
                    "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
                }
            rev = store.get_current_revision_number(twin_id)
            snap = cache.get_graph(twin_id, rev, lambda gid, r: store.get_revision(gid, r)[0])
            return {
                "graph_id": twin_id,
                "revision": snap.version,
                "state_hash": snap.state_hash(),
                "node_count": len(snap.nodes),
                "edge_count": len(snap.edges),
                "cache_hit_ratio": round(cache.metrics.hit_ratio, 4),
                "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            }
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.put("/api/v1/twins/{twin_id}/model")
def save_model(twin_id: str, body: SaveModelBody, actor: str = Depends(require_auth)) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, cache = _get_runtime()
    try:
        with _STORE_LOCK:
            cm = store.commit_revision(
                twin_id,
                body.expected_revision,
                body.nodes,
                body.edges,
                delta=body.delta,
            )
            cache.invalidate(twin_id)
    except RevisionConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "graph_id": twin_id,
        "revision": cm.revision,
        "state_hash": cm.state_hash,
        "db_ms": cm.db_ms,
        "sync_projection_ms": cm.sync_projection_ms,
        "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
    }


@app.get("/api/v1/twins/{twin_id}/revisions/{revision}")
def get_historical_revision(twin_id: str, revision: int, actor: str = Depends(require_auth)) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, _ = _get_runtime()
    try:
        with _STORE_LOCK:
            state, rm = store.get_revision(twin_id, revision)
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "graph_id": twin_id,
        "revision": revision,
        "state_hash": state["state_hash"],
        "nodes": state["nodes"],
        "edges": state["edges"],
        "db_ms": rm.db_ms,
        "reconstruct_ms": rm.reconstruct_ms,
        "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
    }


@app.get("/api/v1/twins/{twin_id}/revisions/{revision}/bundle")
def get_revision_bundle(twin_id: str, revision: int, actor: str = Depends(require_auth)) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, _ = _get_runtime()
    if not hasattr(store, "get_transfer_bundle"):
        raise HTTPException(status_code=400, detail=f"Variant {store.variant_id} does not support raw checkpoint+delta bundle")
    try:
        with _STORE_LOCK:
            b = store.get_transfer_bundle(twin_id, revision)
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "graph_id": twin_id,
        "revision": b["revision"],
        "checkpoint_revision": b["checkpoint_revision"],
        "state_hash": b["state_hash"],
        "checkpoint_b64": base64.b64encode(b["checkpoint_blob"]).decode("ascii"),
        "deltas_b64": [base64.b64encode(d).decode("ascii") for d in b["delta_blobs"]],
        "db_ms": b["db_ms"],
        "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
    }


@app.get("/api/v1/twins/{twin_id}/deltas")
def get_deltas(
    twin_id: str,
    since_revision: int = Query(default=0, ge=0),
    actor: str = Depends(require_auth),
) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, _ = _get_runtime()
    if not hasattr(store, "get_deltas_since"):
        with _STORE_LOCK:
            rev = store.get_current_revision_number(twin_id)
        return {"contiguous": False, "current_revision": rev, "deltas": [], "server_ms": round((time.perf_counter() - t0) * 1000.0, 4)}
    try:
        with _STORE_LOCK:
            res = store.get_deltas_since(twin_id, since_revision)
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    res["server_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
    return res


@app.get("/api/v1/twins/{twin_id}/components/{component_id}/impact")
def get_component_impact(
    twin_id: str,
    component_id: str,
    max_depth: int = Query(default=4, ge=1, le=10),
    actor: str = Depends(require_auth),
) -> dict[str, Any]:
    t0 = time.perf_counter()
    store, cache = _get_runtime()
    mode = os.environ.get("GB02_API_MODE", API_MODE)
    try:
        with _STORE_LOCK:
            if mode == "A_pg_neo4j":
                rev = store.get_current_revision_number(twin_id)
                res = store.query_blast_radius_neo4j(twin_id, component_id, max_depth=max_depth)
                return {
                    "graph_id": twin_id,
                    "revision": rev,
                    **res,
                    "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
                }
            rev = store.get_current_revision_number(twin_id)
            snap = cache.get_graph(twin_id, rev, lambda gid, r: store.get_revision(gid, r)[0])
            t_mem0 = time.perf_counter()
            br = _compute_blast_radius_snapshot(snap, component_id, max_depth=max_depth)
            mem_ms = (time.perf_counter() - t_mem0) * 1000.0
            return {
                "graph_id": twin_id,
                "revision": snap.version,
                **br,
                "memory_ms": round(mem_ms, 4),
                "server_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            }
    except GraphNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/v1/cache/stats")
def get_cache_stats(actor: str = Depends(require_auth)) -> dict[str, Any]:
    _, cache = _get_runtime()
    return cache.metrics.to_dict()
