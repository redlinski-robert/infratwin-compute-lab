"""Stage X Local vs Remote Reconstruction & Offline Client Resync Engine.

Compares against a live HTTP API under real kernel `tc/netem` network profiles:
1. Server-side reconstruction + full graph JSON transfer
2. Checkpoint + delta bundle transfer + local client reconstruction
3. Periodic incremental delta sync (reusing GRAPH-BENCH-01 C05 semantics)
4. Local query execution vs remote query execution
5. Long-offline client whose required delta history was pruned -> automatic fallback to full checkpoint resync!
"""
from __future__ import annotations

import base64
import time
from typing import Any

import httpx
import psutil

from cache.cache_strategies import GraphSnapshot
from contracts.canonical import compute_graph_state_hash
from generators.revision_generator import apply_delta_to_state
from snapshot_strategies.codec import decode_binary_compressed


class LocalReconstructionClient:
    """Lightweight client holding local RAM graph without Neo4j."""

    def __init__(self, base_url: str, graph_id: str, auth_token: str = "gb02-bench-token") -> None:
        self.base_url = base_url.rstrip("/")
        self.graph_id = graph_id
        self.headers = {"Authorization": f"Bearer {auth_token}"}
        self.local_revision: int = 0
        self.local_nodes: dict[str, dict[str, Any]] = {}
        self.local_edges: dict[str, dict[str, Any]] = {}
        self.local_snapshot: GraphSnapshot | None = None
        self.local_state_hash: str = ""

    def _rebuild_snapshot(self) -> float:
        t0 = time.perf_counter()
        nodes_list = sorted(self.local_nodes.values(), key=lambda x: x["id"])
        edges_list = sorted(self.local_edges.values(), key=lambda x: x["id"])
        self.local_snapshot = GraphSnapshot(
            self.graph_id, nodes_list, edges_list, version=self.local_revision, build_opt=True
        )
        self.local_state_hash = compute_graph_state_hash(nodes_list, edges_list)
        return (time.perf_counter() - t0) * 1000.0

    def fetch_server_reconstructed_full(self, client: httpx.Client, revision: int) -> dict[str, Any]:
        """Mode 1: Server reconstructs historical revision and sends full JSON graph."""
        proc = psutil.Process()
        cpu0 = proc.cpu_times()
        t0 = time.perf_counter()
        resp = client.get(
            f"{self.base_url}/api/v1/twins/{self.graph_id}/revisions/{revision}",
            headers=self.headers,
            timeout=60.0,
        )
        resp.raise_for_status()
        wire_bytes = len(resp.content)
        t_net_ms = (time.perf_counter() - t0) * 1000.0
        t_des0 = time.perf_counter()
        data = resp.json()
        self.local_revision = int(data["revision"])
        self.local_nodes = {n["id"]: n for n in data["nodes"]}
        self.local_edges = {e["id"]: e for e in data["edges"]}
        build_ms = self._rebuild_snapshot()
        client_ms = (time.perf_counter() - t_des0) * 1000.0
        cpu1 = proc.cpu_times()
        return {
            "mode": "server_reconstruct_full_transfer",
            "revision": self.local_revision,
            "state_hash": self.local_state_hash,
            "wire_bytes": wire_bytes,
            "network_and_server_ms": round(t_net_ms, 4),
            "client_deserialize_build_ms": round(client_ms, 4),
            "client_build_only_ms": round(build_ms, 4),
            "total_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            "client_cpu_ms": round(((cpu1.user - cpu0.user) + (cpu1.system - cpu0.system)) * 1000.0, 4),
            "server_ms": data.get("server_ms", 0.0),
        }

    def fetch_bundle_and_reconstruct_locally(self, client: httpx.Client, revision: int) -> dict[str, Any]:
        """Mode 2: Server sends raw compressed checkpoint + deltas; client reconstructs locally."""
        proc = psutil.Process()
        cpu0 = proc.cpu_times()
        t0 = time.perf_counter()
        resp = client.get(
            f"{self.base_url}/api/v1/twins/{self.graph_id}/revisions/{revision}/bundle",
            headers=self.headers,
            timeout=60.0,
        )
        resp.raise_for_status()
        wire_bytes = len(resp.content)
        t_net_ms = (time.perf_counter() - t0) * 1000.0

        t_loc0 = time.perf_counter()
        bundle = resp.json()
        ckpt_raw = base64.b64decode(bundle["checkpoint_b64"])
        base_obj, _ = decode_binary_compressed(ckpt_raw)
        self.local_nodes = {n["id"]: n for n in base_obj["nodes"]}
        self.local_edges = {e["id"]: e for e in base_obj["edges"]}
        for d_b64 in bundle["deltas_b64"]:
            d_obj, _ = decode_binary_compressed(base64.b64decode(d_b64))
            apply_delta_to_state(self.local_nodes, self.local_edges, d_obj)
        self.local_revision = int(bundle["revision"])
        build_ms = self._rebuild_snapshot()
        local_ms = (time.perf_counter() - t_loc0) * 1000.0
        cpu1 = proc.cpu_times()
        return {
            "mode": "bundle_transfer_local_reconstruct",
            "revision": self.local_revision,
            "state_hash": self.local_state_hash,
            "expected_hash_match": self.local_state_hash == bundle["state_hash"],
            "wire_bytes": wire_bytes,
            "deltas_applied": len(bundle["deltas_b64"]),
            "network_and_server_ms": round(t_net_ms, 4),
            "client_reconstruct_ms": round(local_ms, 4),
            "client_build_only_ms": round(build_ms, 4),
            "total_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            "client_cpu_ms": round(((cpu1.user - cpu0.user) + (cpu1.system - cpu0.system)) * 1000.0, 4),
            "server_ms": bundle.get("server_ms", 0.0),
        }

    def sync_incremental(self, client: httpx.Client) -> dict[str, Any]:
        """Mode 3: Incremental delta sync with automatic fallback to full bundle when offline gap occurs."""
        t0 = time.perf_counter()
        resp = client.get(
            f"{self.base_url}/api/v1/twins/{self.graph_id}/deltas",
            params={"since_revision": self.local_revision},
            headers=self.headers,
            timeout=60.0,
        )
        resp.raise_for_status()
        wire_bytes = len(resp.content)
        data = resp.json()
        srv_rev = int(data["current_revision"])

        if srv_rev == self.local_revision:
            return {
                "mode": "incremental_noop",
                "revision": self.local_revision,
                "wire_bytes": wire_bytes,
                "fallback_resync": False,
                "total_ms": round((time.perf_counter() - t0) * 1000.0, 4),
            }

        if not data.get("contiguous", False):
            fb = self.fetch_bundle_and_reconstruct_locally(client, srv_rev)
            fb["mode"] = "offline_gap_fallback_resync"
            fb["fallback_resync"] = True
            fb["wire_bytes"] += wire_bytes
            fb["total_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
            return fb

        t_app0 = time.perf_counter()
        for d in data.get("deltas", []):
            apply_delta_to_state(self.local_nodes, self.local_edges, d)
        self.local_revision = srv_rev
        self._rebuild_snapshot()
        apply_ms = (time.perf_counter() - t_app0) * 1000.0
        return {
            "mode": "incremental_delta_sync",
            "revision": self.local_revision,
            "state_hash": self.local_state_hash,
            "deltas_applied": len(data.get("deltas", [])),
            "wire_bytes": wire_bytes,
            "apply_ms": round(apply_ms, 4),
            "fallback_resync": False,
            "total_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def query_blast_radius_local(self, node_id: str, max_depth: int = 4) -> tuple[dict[str, Any], float]:
        assert self.local_snapshot is not None
        t0 = time.perf_counter()
        # Use local snapshot's in-adjacency for exact reverse availability-propagating BFS
        snap = self.local_snapshot
        from collections import deque

        dist: dict[str, int] = {node_id: 0}
        q: deque[str] = deque([node_id])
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
        dist.pop(node_id, None)
        return {"impacted": dist, "count": len(dist)}, round((time.perf_counter() - t0) * 1000.0, 4)

    def query_blast_radius_remote(self, client: httpx.Client, node_id: str, max_depth: int = 4) -> tuple[dict[str, Any], float, int]:
        t0 = time.perf_counter()
        resp = client.get(
            f"{self.base_url}/api/v1/twins/{self.graph_id}/components/{node_id}/impact",
            params={"max_depth": max_depth},
            headers=self.headers,
            timeout=30.0,
        )
        resp.raise_for_status()
        return resp.json(), round((time.perf_counter() - t0) * 1000.0, 4), len(resp.content)
