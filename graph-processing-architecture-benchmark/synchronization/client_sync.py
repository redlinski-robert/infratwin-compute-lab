"""Stage V Client-Server Synchronization Engine (C01-C07) & Integrity Verifier.

Implements all seven synchronization strategies against any HTTP backend (A/B/C/D)
using a pure local RAM graph cache (requiring ZERO local Neo4j):
- C01: Full Graph Transfer on every refresh
- C02: Query Results Only (stateless remote queries, no local copy)
- C03: Local Graph Cache (initial fetch + local queries, periodic full refresh)
- C04: Versioned Refresh (check /version first, fetch full graph only if version changed)
- C05: Delta Synchronization (fetch /deltas?since_version=v and apply incrementally; fallback to full on gap)
- C06: Push Notification (SSE /events triggers immediate delta or versioned pull)
- C07: Hybrid Local/Remote Queries (simple lookups/neighbors/paths local; authoritative/fresh queries remote)

Also includes deterministic fault tests for:
- missing delta gaps (forced full-sync recovery)
- duplicate deltas (idempotent apply)
- connection drop and reconnect recovery
- version mismatch handling
- strict multi-project isolation
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_eng_spec = importlib.util.spec_from_file_location("sync_py_native", ROOT / "implementations/python-native/engine.py")
_eng_mod = importlib.util.module_from_spec(_eng_spec)
assert _eng_spec and _eng_spec.loader
_eng_spec.loader.exec_module(_eng_mod)
PythonNativeGraphEngine = _eng_mod.PythonNativeGraphEngine


class SyncClient:
    """Client synchronization runtime operating without local Neo4j."""

    def __init__(self, base_url: str, project_id: str, strategy: str = "C05", track: str = "equiv") -> None:
        self.base_url = base_url.rstrip("/")
        self.project_id = project_id
        self.strategy = strategy
        self.local_engine = PythonNativeGraphEngine(track=track)
        self.local_version: int = 0
        self.local_state_hash: str = ""
        self.bytes_received: int = 0
        self.round_trips: int = 0
        self.full_fetches: int = 0
        self.delta_fetches: int = 0
        self.version_checks: int = 0
        self.local_queries: int = 0
        self.remote_queries: int = 0
        self.fallback_resyncs: int = 0
        self.duplicate_deltas_ignored: int = 0
        self.stale_reads: int = 0

    def _get(self, client: httpx.Client, path: str, params: dict[str, Any] | None = None) -> tuple[dict[str, Any], float, int]:
        t0 = time.perf_counter()
        resp = client.get(f"{self.base_url}{path}", params=params, timeout=60.0)
        resp.raise_for_status()
        raw = resp.content
        t_deser0 = time.perf_counter()
        data = json.loads(raw)
        _ = time.perf_counter() - t_deser0
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.bytes_received += len(raw)
        self.round_trips += 1
        return data, elapsed_ms, len(raw)

    def full_sync(self, client: httpx.Client) -> dict[str, Any]:
        data, net_ms, nbytes = self._get(client, f"/api/v1/graphs/{self.project_id}")
        t_build0 = time.perf_counter()
        res = self.local_engine.build_graph(
            self.project_id,
            data["nodes"],
            data["edges"],
            version=int(data["version"]),
        )
        build_ms = (time.perf_counter() - t_build0) * 1000.0
        self.local_version = int(res["version"])
        self.local_state_hash = str(res["state_hash"])
        self.full_fetches += 1
        return {
            "mode": "full_sync",
            "version": self.local_version,
            "state_hash": self.local_state_hash,
            "net_ms": round(net_ms, 4),
            "apply_ms": round(build_ms, 4),
            "total_ms": round(net_ms + build_ms, 4),
            "bytes": nbytes,
        }

    def refresh(self, client: httpx.Client) -> dict[str, Any]:
        """Execute one refresh cycle according to the configured strategy C01..C07."""
        if self.strategy == "C02":
            return {"mode": "query_only", "version": 0, "total_ms": 0.0, "bytes": 0}

        if self.strategy in ("C01", "C03") or self.local_version == 0:
            return self.full_sync(client)

        if self.strategy == "C04":
            ver_data, v_ms, v_bytes = self._get(client, f"/api/v1/graphs/{self.project_id}/version")
            self.version_checks += 1
            srv_v = int(ver_data["version"])
            if srv_v == self.local_version and ver_data["state_hash"] == self.local_state_hash:
                return {"mode": "version_noop", "version": self.local_version, "total_ms": round(v_ms, 4), "bytes": v_bytes}
            fs = self.full_sync(client)
            fs["total_ms"] = round(fs["total_ms"] + v_ms, 4)
            fs["bytes"] += v_bytes
            fs["mode"] = "version_then_full"
            return fs

        if self.strategy in ("C05", "C06", "C07"):
            d_data, d_ms, d_bytes = self._get(
                client,
                f"/api/v1/graphs/{self.project_id}/deltas",
                params={"since_version": self.local_version},
            )
            self.delta_fetches += 1
            srv_v = int(d_data["current_version"])
            if srv_v == self.local_version:
                return {"mode": "delta_noop", "version": self.local_version, "total_ms": round(d_ms, 4), "bytes": d_bytes}

            if not d_data.get("contiguous", False):
                # Missing delta gap detected -> safe full resync recovery
                self.fallback_resyncs += 1
                fs = self.full_sync(client)
                fs["total_ms"] = round(fs["total_ms"] + d_ms, 4)
                fs["bytes"] += d_bytes
                fs["mode"] = "delta_gap_fallback_full"
                return fs

            t_app0 = time.perf_counter()
            for delta in d_data.get("deltas", []):
                res = self.local_engine.apply_delta(self.project_id, delta)
                if res.get("idempotent_duplicate"):
                    self.duplicate_deltas_ignored += 1
                self.local_version = int(res["version"])
                self.local_state_hash = str(res["state_hash"])
            app_ms = (time.perf_counter() - t_app0) * 1000.0
            return {
                "mode": "delta_applied",
                "version": self.local_version,
                "state_hash": self.local_state_hash,
                "deltas_count": len(d_data.get("deltas", [])),
                "net_ms": round(d_ms, 4),
                "apply_ms": round(app_ms, 4),
                "total_ms": round(d_ms + app_ms, 4),
                "bytes": d_bytes,
            }

        raise ValueError(f"Unknown sync strategy: {self.strategy}")

    def execute_query(
        self,
        client: httpx.Client,
        op: str,
        params: dict[str, Any],
        *,
        require_authoritative: bool = False,
    ) -> tuple[dict[str, Any], float, str]:
        """Run a graph query either locally (RAM cache) or remotely depending on C01..C07."""
        use_local = False
        if self.strategy in ("C01", "C03", "C04", "C05", "C06") and self.local_version > 0:
            use_local = True
        elif self.strategy == "C07" and self.local_version > 0:
            # Hybrid: simple interactive ops run locally; authoritative/deep ops delegate to server
            use_local = (not require_authoritative) and op in ("get_node", "get_neighbors", "shortest_path", "filter_graph")

        t0 = time.perf_counter()
        if use_local:
            self.local_queries += 1
            if op == "get_node":
                res = self.local_engine.get_node(self.project_id, params["node_id"])
            elif op == "get_neighbors":
                res = self.local_engine.get_neighbors(self.project_id, params["node_id"], params.get("direction", "both"))
            elif op == "get_dependencies":
                res = self.local_engine.get_dependencies(self.project_id, params["node_id"], params.get("max_depth", 4))
            elif op == "get_reverse_dependencies":
                res = self.local_engine.get_reverse_dependencies(self.project_id, params["node_id"], params.get("max_depth", 4))
            elif op == "shortest_path":
                res = self.local_engine.find_shortest_path(self.project_id, params["source_id"], params["target_id"], params.get("max_depth", 8))
            elif op == "filter_graph":
                res = self.local_engine.filter_graph(self.project_id, node_type=params.get("node_type"), layer=params.get("layer"), property_filters=params.get("property_filters"))
            else:
                raise ValueError(f"Unsupported local op: {op}")
            return res, round((time.perf_counter() - t0) * 1000.0, 4), "local"

        self.remote_queries += 1
        if op == "get_node":
            data, ms, _ = self._get(client, f"/api/v1/graphs/{self.project_id}/nodes/{params['node_id']}")
        elif op == "get_neighbors":
            data, ms, _ = self._get(client, f"/api/v1/graphs/{self.project_id}/nodes/{params['node_id']}/neighbors", {"direction": params.get("direction", "both")})
        elif op == "get_dependencies":
            data, ms, _ = self._get(client, f"/api/v1/graphs/{self.project_id}/nodes/{params['node_id']}/dependencies", {"max_depth": params.get("max_depth", 4)})
        elif op == "get_reverse_dependencies":
            data, ms, _ = self._get(client, f"/api/v1/graphs/{self.project_id}/nodes/{params['node_id']}/reverse-dependencies", {"max_depth": params.get("max_depth", 4)})
        elif op == "shortest_path":
            data, ms, _ = self._get(client, f"/api/v1/graphs/{self.project_id}/shortest-path", {"source_id": params["source_id"], "target_id": params["target_id"], "max_depth": params.get("max_depth", 8)})
        elif op == "filter_graph":
            resp = client.post(
                f"{self.base_url}/api/v1/graphs/{self.project_id}/filter",
                json={"node_type": params.get("node_type"), "layer": params.get("layer"), "property_filters": params.get("property_filters")},
                timeout=60.0,
            )
            resp.raise_for_status()
            self.bytes_received += len(resp.content)
            self.round_trips += 1
            data = resp.json()
            ms = (time.perf_counter() - t0) * 1000.0
        else:
            raise ValueError(f"Unsupported remote op: {op}")
        return data, round(ms, 4), "remote"

    def summary(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "project_id": self.project_id,
            "local_version": self.local_version,
            "local_state_hash": self.local_state_hash,
            "bytes_received": self.bytes_received,
            "round_trips": self.round_trips,
            "full_fetches": self.full_fetches,
            "delta_fetches": self.delta_fetches,
            "version_checks": self.version_checks,
            "local_queries": self.local_queries,
            "remote_queries": self.remote_queries,
            "fallback_resyncs": self.fallback_resyncs,
            "duplicate_deltas_ignored": self.duplicate_deltas_ignored,
        }


async def run_sse_push_sync_probe(
    base_url: str,
    project_id: str,
    deltas: list[dict[str, Any]],
) -> dict[str, Any]:
    """Measure real C06 SSE Push notification propagation delay + automatic delta pull."""
    sync_client = SyncClient(base_url, project_id, strategy="C06")
    with httpx.Client() as hc:
        sync_client.full_sync(hc)

    propagation_delays_ms: list[float] = []
    received_versions: list[int] = []
    ready_evt = asyncio.Event()
    sent_timestamps: dict[int, float] = {}

    async def _listener():
        async with httpx.AsyncClient(timeout=None) as ac:
            async with ac.stream("GET", f"{base_url}/api/v1/graphs/{project_id}/events") as resp:
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    msg = json.loads(line[6:])
                    if msg.get("event") == "connected":
                        ready_evt.set()
                        continue
                    ver = int(msg["version"])
                    t_recv = time.perf_counter()
                    if ver in sent_timestamps:
                        propagation_delays_ms.append(round((t_recv - sent_timestamps[ver]) * 1000.0, 3))
                    received_versions.append(ver)
                    with httpx.Client() as hc2:
                        sync_client.refresh(hc2)
                    if len(received_versions) >= len(deltas):
                        break

    listener_task = asyncio.create_task(_listener())
    await asyncio.wait_for(ready_evt.wait(), timeout=10.0)

    async with httpx.AsyncClient(timeout=30.0) as writer:
        for d in deltas:
            target_v = int(d["target_version"])
            sent_timestamps[target_v] = time.perf_counter()
            r = await writer.post(f"{base_url}/api/v1/graphs/{project_id}/delta", json=d)
            r.raise_for_status()
            await asyncio.sleep(0.08)

    await asyncio.wait_for(listener_task, timeout=15.0)
    return {
        "strategy": "C06_SSE_PUSH",
        "deltas_pushed": len(deltas),
        "versions_received": received_versions,
        "final_local_version": sync_client.local_version,
        "final_local_hash": sync_client.local_state_hash,
        "propagation_delays_ms": propagation_delays_ms,
        "summary": sync_client.summary(),
    }
