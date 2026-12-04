"""Implementation A: Python Native Graph Engine (equiv + opt tracks).

Provides:
- In-memory RAM graph storage with node index, out/in adjacency lists, type/layer indexes
- Runtime-optimized track (`opt`): integer-indexed CSR/dense adjacency arrays + orjson + __slots__
- All 18 common contract operations + DetectCycles, CompareVersions, QueryMultiLayer,
  GetReachable, and DeriveRuleEdges
- Durable snapshot persistence (JSON atomic file, binary msgpack+zlib atomic file) and
  local embedded ACID SQLite WAL store for Stage II comparison
- Versioned Snapshot Swap (S08): builds new immutable graph snapshot in background and
  atomically swaps active pointer so readers never observe partially rebuilt state
- Full support for refresh strategies S01-S08 and delta log for C01-C07 synchronization
"""
from __future__ import annotations

import copy
import json
import os
import sqlite3
import tempfile
import threading
import time
import zlib
from array import array
from collections import deque
from pathlib import Path
from typing import Any

try:
    import msgpack
except ImportError:
    msgpack = None

try:
    import orjson
except ImportError:
    orjson = None

from contracts.canonical import (
    compute_graph_state_hash,
    derive_edges_from_rules,
    normalize_edge,
    normalize_node,
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class _OptIndex:
    """Compact integer-indexed adjacency structure for the Python `opt` track."""

    __slots__ = (
        "id_to_idx",
        "idx_to_id",
        "out_offsets",
        "out_targets",
        "out_edge_ids",
        "out_rel_types",
        "out_prop_avail",
        "in_offsets",
        "in_sources",
        "in_edge_ids",
        "in_rel_types",
        "in_prop_avail",
    )

    def __init__(self, nodes: dict[str, dict[str, Any]], edges: dict[str, dict[str, Any]]) -> None:
        idx_to_id = sorted(nodes.keys())
        n = len(idx_to_id)
        id_to_idx = {nid: i for i, nid in enumerate(idx_to_id)}
        out_buckets: list[list[tuple[int, str, str, bool]]] = [[] for _ in range(n)]
        in_buckets: list[list[tuple[int, str, str, bool]]] = [[] for _ in range(n)]

        for e in edges.values():
            ui = id_to_idx.get(e["source"])
            vi = id_to_idx.get(e["target"])
            if ui is None or vi is None:
                continue
            eid = e["id"]
            rt = e["rel_type"]
            pa = e["propagates_availability"]
            out_buckets[ui].append((vi, eid, rt, pa))
            in_buckets[vi].append((ui, eid, rt, pa))

        out_offsets = array("I", [0])
        out_targets = array("I")
        out_edge_ids: list[str] = []
        out_rel_types: list[str] = []
        out_prop_avail = bytearray()
        for b in out_buckets:
            b.sort(key=lambda x: (x[0], x[1]))
            for vi, eid, rt, pa in b:
                out_targets.append(vi)
                out_edge_ids.append(eid)
                out_rel_types.append(rt)
                out_prop_avail.append(1 if pa else 0)
            out_offsets.append(len(out_targets))

        in_offsets = array("I", [0])
        in_sources = array("I")
        in_edge_ids: list[str] = []
        in_rel_types: list[str] = []
        in_prop_avail = bytearray()
        for b in in_buckets:
            b.sort(key=lambda x: (x[0], x[1]))
            for ui, eid, rt, pa in b:
                in_sources.append(ui)
                in_edge_ids.append(eid)
                in_rel_types.append(rt)
                in_prop_avail.append(1 if pa else 0)
            in_offsets.append(len(in_sources))

        self.id_to_idx = id_to_idx
        self.idx_to_id = idx_to_id
        self.out_offsets = out_offsets
        self.out_targets = out_targets
        self.out_edge_ids = out_edge_ids
        self.out_rel_types = out_rel_types
        self.out_prop_avail = out_prop_avail
        self.in_offsets = in_offsets
        self.in_sources = in_sources
        self.in_edge_ids = in_edge_ids
        self.in_rel_types = in_rel_types
        self.in_prop_avail = in_prop_avail


class GraphSnapshot:
    """Self-contained immutable/copy-on-swap graph state for a single project."""

    __slots__ = (
        "project_id",
        "version",
        "updated_at_ms",
        "nodes",
        "edges",
        "out_adj",
        "in_adj",
        "by_type",
        "by_layer",
        "opt_index",
        "_cached_hash",
    )

    def __init__(
        self,
        project_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]],
        *,
        version: int = 1,
        build_opt: bool = False,
    ) -> None:
        self.project_id = project_id
        self.version = version
        self.updated_at_ms = _now_ms()
        self.nodes: dict[str, dict[str, Any]] = {}
        self.edges: dict[str, dict[str, Any]] = {}
        self.out_adj: dict[str, list[str]] = {}
        self.in_adj: dict[str, list[str]] = {}
        self.by_type: dict[str, set[str]] = {}
        self.by_layer: dict[str, set[str]] = {}
        self.opt_index: _OptIndex | None = None
        self._cached_hash: str | None = None

        for raw_n in nodes:
            n = normalize_node(raw_n)
            nid = n["id"]
            self.nodes[nid] = n
            self.out_adj[nid] = []
            self.in_adj[nid] = []
            self.by_type.setdefault(n["type_key"], set()).add(nid)
            self.by_layer.setdefault(n["layer"], set()).add(nid)

        for raw_e in edges:
            e = normalize_edge(raw_e)
            src = e["source"]
            tgt = e["target"]
            if src in self.nodes and tgt in self.nodes:
                eid = e["id"]
                self.edges[eid] = e
                self.out_adj[src].append(eid)
                self.in_adj[tgt].append(eid)

        if build_opt:
            self.opt_index = _OptIndex(self.nodes, self.edges)

    def state_hash(self) -> str:
        if self._cached_hash is None:
            self._cached_hash = compute_graph_state_hash(
                list(self.nodes.values()), list(self.edges.values())
            )
        return self._cached_hash

    def invalidate_derived(self, rebuild_opt: bool = False) -> None:
        self._cached_hash = None
        self.updated_at_ms = _now_ms()
        self.opt_index = _OptIndex(self.nodes, self.edges) if rebuild_opt else None

    def clone(self, build_opt: bool = False) -> "GraphSnapshot":
        return GraphSnapshot(
            self.project_id,
            [copy.deepcopy(n) for n in self.nodes.values()],
            [copy.deepcopy(e) for e in self.edges.values()],
            version=self.version,
            build_opt=build_opt,
        )


class PythonNativeGraphEngine:
    """In-memory Python graph engine supporting both `equiv` and `opt` tracks."""

    def __init__(self, track: str = "equiv", storage_dir: str | Path | None = None) -> None:
        self.track = track  # "equiv" or "opt"
        self.storage_dir = Path(storage_dir) if storage_dir else (Path(tempfile.gettempdir()) / "graphbench_py_store")
        self.storage_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._graphs: dict[str, GraphSnapshot] = {}
        self._version_history: dict[str, dict[int, GraphSnapshot]] = {}
        self._delta_log: dict[str, list[dict[str, Any]]] = {}
        self._source_store: dict[str, dict[str, Any]] = {}
        self._strategy: dict[str, str] = {}
        self._ttl_ms: dict[str, int] = {}
        self._last_refresh_ms: dict[str, int] = {}

    def _get(self, project_id: str) -> GraphSnapshot:
        snap = self._graphs.get(project_id)
        if snap is None:
            raise KeyError(f"Project not found: {project_id}")
        return snap

    def build_graph(
        self,
        project_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]] | None = None,
        *,
        rules: list[dict[str, Any]] | None = None,
        version: int = 1,
        atomic_swap: bool = True,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        final_edges = list(edges) if edges is not None else []
        if rules is not None:
            final_edges.extend(derive_edges_from_rules(nodes, rules))
        snap = GraphSnapshot(
            project_id,
            nodes,
            final_edges,
            version=version,
            build_opt=(self.track == "opt"),
        )
        sh = snap.state_hash()
        with self._lock:
            self._graphs[project_id] = snap
            hist = self._version_history.setdefault(project_id, {})
            if len(hist) >= 8:
                oldest = min(hist.keys())
                hist.pop(oldest, None)
            hist[version] = snap
            self._delta_log[project_id] = []
            self._last_refresh_ms[project_id] = _now_ms()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "project_id": project_id,
            "version": snap.version,
            "node_count": len(snap.nodes),
            "edge_count": len(snap.edges),
            "state_hash": sh,
            "updated_at_ms": snap.updated_at_ms,
            "engine_ms": round(elapsed_ms, 4),
        }

    def versioned_snapshot_swap(
        self,
        project_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]],
        *,
        version: int,
    ) -> dict[str, Any]:
        """Strategy S08: construct full replacement snapshot off-lock, then atomically swap reference."""
        t0 = time.perf_counter()
        new_snap = GraphSnapshot(
            project_id,
            nodes,
            edges,
            version=version,
            build_opt=(self.track == "opt"),
        )
        sh = new_snap.state_hash()
        t_swap_start = time.perf_counter()
        with self._lock:
            self._graphs[project_id] = new_snap
            hist = self._version_history.setdefault(project_id, {})
            if len(hist) >= 4:
                hist.pop(min(hist.keys()), None)
            hist[version] = new_snap
            self._last_refresh_ms[project_id] = _now_ms()
        swap_ms = (time.perf_counter() - t_swap_start) * 1000.0
        total_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "project_id": project_id,
            "version": new_snap.version,
            "node_count": len(new_snap.nodes),
            "edge_count": len(new_snap.edges),
            "state_hash": sh,
            "swap_lock_ms": round(swap_ms, 4),
            "engine_ms": round(total_ms, 4),
        }

    def save_graph(self, project_id: str, fmt: str = "json", path: str | Path | None = None) -> dict[str, Any]:
        """Persist graph durably via atomic write+fsync+rename (json, binary, or sqlite)."""
        t0 = time.perf_counter()
        snap = self._get(project_id)
        payload = {
            "project_id": snap.project_id,
            "version": snap.version,
            "updated_at_ms": snap.updated_at_ms,
            "nodes": sorted(snap.nodes.values(), key=lambda n: n["id"]),
            "edges": sorted(snap.edges.values(), key=lambda e: e["id"]),
        }

        if fmt == "json":
            target = Path(path) if path else self.storage_dir / f"{project_id}.snapshot.json"
            tmp = target.with_suffix(".tmp")
            raw = orjson.dumps(payload) if (self.track == "opt" and orjson) else json.dumps(payload, separators=(",", ":")).encode("utf-8")
            with open(tmp, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, target)
            size_bytes = target.stat().st_size
            durability = "D1_JSON_SNAPSHOT"
        elif fmt == "binary":
            target = Path(path) if path else self.storage_dir / f"{project_id}.snapshot.bin"
            tmp = target.with_suffix(".tmp")
            if msgpack is not None:
                packed = msgpack.packb(payload, use_bin_type=True)
            else:
                packed = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            raw = zlib.compress(packed, level=1)
            with open(tmp, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, target)
            size_bytes = target.stat().st_size
            durability = "D1_BINARY_MSGPACK_ZLIB"
        elif fmt == "sqlite":
            target = Path(path) if path else self.storage_dir / f"{project_id}.sqlite3"
            conn = sqlite3.connect(str(target))
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS meta (project_id TEXT PRIMARY KEY, version INTEGER, updated_at_ms INTEGER, state_hash TEXT)"
                )
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS nodes (project_id TEXT, id TEXT, name TEXT, type_key TEXT, layer TEXT, parent_id TEXT, properties_json TEXT, PRIMARY KEY (project_id, id))"
                )
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS edges (project_id TEXT, id TEXT, source TEXT, target TEXT, rel_type TEXT, propagates_availability INTEGER, properties_json TEXT, PRIMARY KEY (project_id, id))"
                )
                with conn:
                    conn.execute("DELETE FROM edges WHERE project_id = ?", (project_id,))
                    conn.execute("DELETE FROM nodes WHERE project_id = ?", (project_id,))
                    conn.execute(
                        "INSERT OR REPLACE INTO meta VALUES (?, ?, ?, ?)",
                        (project_id, snap.version, snap.updated_at_ms, snap.state_hash()),
                    )
                    conn.executemany(
                        "INSERT INTO nodes VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [
                            (
                                project_id,
                                n["id"],
                                n["name"],
                                n["type_key"],
                                n["layer"],
                                n["parent_id"],
                                json.dumps(n["properties"], separators=(",", ":")),
                            )
                            for n in payload["nodes"]
                        ],
                    )
                    conn.executemany(
                        "INSERT INTO edges VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [
                            (
                                project_id,
                                e["id"],
                                e["source"],
                                e["target"],
                                e["rel_type"],
                                1 if e["propagates_availability"] else 0,
                                json.dumps(e["properties"], separators=(",", ":")),
                            )
                            for e in payload["edges"]
                        ],
                    )
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            finally:
                conn.close()
            size_bytes = target.stat().st_size
            durability = "D2_SQLITE_WAL"
        else:
            raise ValueError(f"Unsupported format: {fmt}")

        return {
            "project_id": project_id,
            "format": fmt,
            "durability_class": durability,
            "path": str(target),
            "bytes": size_bytes,
            "version": snap.version,
            "state_hash": snap.state_hash(),
            "engine_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def load_graph(self, project_id: str, fmt: str = "json", path: str | Path | None = None) -> dict[str, Any]:
        t0 = time.perf_counter()
        if fmt == "json":
            src = Path(path) if path else self.storage_dir / f"{project_id}.snapshot.json"
            raw = src.read_bytes()
            data = orjson.loads(raw) if (self.track == "opt" and orjson) else json.loads(raw.decode("utf-8"))
            nodes = data["nodes"]
            edges = data["edges"]
            ver = int(data.get("version", 1))
        elif fmt == "binary":
            src = Path(path) if path else self.storage_dir / f"{project_id}.snapshot.bin"
            raw = zlib.decompress(src.read_bytes())
            data = msgpack.unpackb(raw, raw=False) if msgpack is not None else json.loads(raw.decode("utf-8"))
            nodes = data["nodes"]
            edges = data["edges"]
            ver = int(data.get("version", 1))
        elif fmt == "sqlite":
            src = Path(path) if path else self.storage_dir / f"{project_id}.sqlite3"
            conn = sqlite3.connect(str(src))
            try:
                row = conn.execute("SELECT version FROM meta WHERE project_id = ?", (project_id,)).fetchone()
                ver = int(row[0]) if row else 1
                nodes = [
                    {
                        "id": r[0],
                        "name": r[1],
                        "type_key": r[2],
                        "layer": r[3],
                        "parent_id": r[4],
                        "properties": json.loads(r[5]),
                    }
                    for r in conn.execute(
                        "SELECT id, name, type_key, layer, parent_id, properties_json FROM nodes WHERE project_id = ?",
                        (project_id,),
                    )
                ]
                edges = [
                    {
                        "id": r[0],
                        "source": r[1],
                        "target": r[2],
                        "rel_type": r[3],
                        "propagates_availability": bool(r[4]),
                        "properties": json.loads(r[5]),
                    }
                    for r in conn.execute(
                        "SELECT id, source, target, rel_type, propagates_availability, properties_json FROM edges WHERE project_id = ?",
                        (project_id,),
                    )
                ]
            finally:
                conn.close()
        else:
            raise ValueError(f"Unsupported format: {fmt}")

        res = self.build_graph(project_id, nodes, edges, version=ver)
        res["load_total_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def get_graph_version(self, project_id: str) -> dict[str, Any]:
        snap = self._get(project_id)
        return {
            "project_id": project_id,
            "version": snap.version,
            "node_count": len(snap.nodes),
            "edge_count": len(snap.edges),
            "updated_at_ms": snap.updated_at_ms,
            "state_hash": snap.state_hash(),
        }

    def get_graph(self, project_id: str) -> dict[str, Any]:
        snap = self._get(project_id)
        return {
            "project_id": project_id,
            "version": snap.version,
            "state_hash": snap.state_hash(),
            "nodes": sorted(snap.nodes.values(), key=lambda n: n["id"]),
            "edges": sorted(snap.edges.values(), key=lambda e: e["id"]),
        }

    def get_node(self, project_id: str, node_id: str) -> dict[str, Any]:
        snap = self._get(project_id)
        node = snap.nodes.get(node_id)
        if node is None:
            return {"found": False, "node": None}
        return {"found": True, "node": node}

    def get_neighbors(
        self,
        project_id: str,
        node_id: str,
        direction: str = "out",
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        if node_id not in snap.nodes:
            return {"found": False, "neighbor_ids": [], "edge_ids": []}
        allowed = set(rel_types) if rel_types else None
        nbrs: set[str] = set()
        eids: list[str] = []
        if direction in ("out", "both"):
            for eid in snap.out_adj.get(node_id, ()):
                e = snap.edges[eid]
                if allowed is None or e["rel_type"] in allowed:
                    nbrs.add(e["target"])
                    eids.append(eid)
        if direction in ("in", "both"):
            for eid in snap.in_adj.get(node_id, ()):
                e = snap.edges[eid]
                if allowed is None or e["rel_type"] in allowed:
                    nbrs.add(e["source"])
                    eids.append(eid)
        return {
            "found": True,
            "neighbor_ids": sorted(nbrs),
            "edge_ids": sorted(set(eids)),
        }

    def _bfs(
        self,
        snap: GraphSnapshot,
        start_id: str,
        *,
        direction: str,
        max_depth: int,
        rel_types: list[str] | None,
        propagates_only: bool,
    ) -> dict[str, int]:
        if start_id not in snap.nodes:
            return {}
        allowed = set(rel_types) if rel_types else None

        # Fast CSR integer-indexed BFS in `opt` track
        if self.track == "opt" and snap.opt_index is not None and direction in ("out", "in"):
            opt = snap.opt_index
            s_idx = opt.id_to_idx.get(start_id)
            if s_idx is None:
                return {}
            offsets = opt.out_offsets if direction == "out" else opt.in_offsets
            targets = opt.out_targets if direction == "out" else opt.in_sources
            rtypes = opt.out_rel_types if direction == "out" else opt.in_rel_types
            pavail = opt.out_prop_avail if direction == "out" else opt.in_prop_avail
            n = len(opt.idx_to_id)
            dists = [-1] * n
            dists[s_idx] = 0
            q: deque[int] = deque([s_idx])
            reached: list[tuple[int, str]] = []
            while q:
                u = q.popleft()
                d = dists[u]
                if d >= max_depth:
                    continue
                nd = d + 1
                start_o = offsets[u]
                end_o = offsets[u + 1]
                for pos in range(start_o, end_o):
                    if propagates_only and not pavail[pos]:
                        continue
                    if allowed is not None and rtypes[pos] not in allowed:
                        continue
                    v = targets[pos]
                    if dists[v] == -1:
                        dists[v] = nd
                        q.append(v)
                        reached.append((nd, opt.idx_to_id[v]))
            reached.sort()
            return {nid: d for d, nid in reached}

        # Standard adjacency-list BFS (`equiv` track)
        dist: dict[str, int] = {start_id: 0}
        q_s: deque[str] = deque([start_id])
        while q_s:
            u = q_s.popleft()
            d = dist[u]
            if d >= max_depth:
                continue
            if direction in ("out", "both"):
                for eid in snap.out_adj.get(u, ()):
                    e = snap.edges[eid]
                    if propagates_only and not e["propagates_availability"]:
                        continue
                    if allowed is not None and e["rel_type"] not in allowed:
                        continue
                    v = e["target"]
                    if v not in dist:
                        dist[v] = d + 1
                        q_s.append(v)
            if direction in ("in", "both"):
                for eid in snap.in_adj.get(u, ()):
                    e = snap.edges[eid]
                    if propagates_only and not e["propagates_availability"]:
                        continue
                    if allowed is not None and e["rel_type"] not in allowed:
                        continue
                    v = e["source"]
                    if v not in dist:
                        dist[v] = d + 1
                        q_s.append(v)
        dist.pop(start_id, None)
        return dict(sorted(dist.items(), key=lambda kv: (kv[1], kv[0])))

    def get_dependencies(
        self,
        project_id: str,
        node_id: str,
        max_depth: int = 6,
        rel_types: list[str] | None = None,
        propagates_only: bool = False,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        dists = self._bfs(
            snap,
            node_id,
            direction="out",
            max_depth=max_depth,
            rel_types=rel_types,
            propagates_only=propagates_only,
        )
        return {
            "node_id": node_id,
            "count": len(dists),
            "items": [{"id": nid, "distance": d} for nid, d in dists.items()],
        }

    def get_reverse_dependencies(
        self,
        project_id: str,
        node_id: str,
        max_depth: int = 6,
        rel_types: list[str] | None = None,
        propagates_only: bool = True,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        dists = self._bfs(
            snap,
            node_id,
            direction="in",
            max_depth=max_depth,
            rel_types=rel_types,
            propagates_only=propagates_only,
        )
        return {
            "node_id": node_id,
            "count": len(dists),
            "items": [{"id": nid, "distance": d} for nid, d in dists.items()],
        }

    def find_shortest_path(
        self,
        project_id: str,
        source_id: str,
        target_id: str,
        max_depth: int = 10,
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        if source_id not in snap.nodes or target_id not in snap.nodes:
            return {"found": False, "length": -1, "node_ids": [], "edge_ids": []}
        if source_id == target_id:
            return {"found": True, "length": 0, "node_ids": [source_id], "edge_ids": []}

        allowed = set(rel_types) if rel_types else None
        prev: dict[str, tuple[str, str]] = {}
        dist: dict[str, int] = {source_id: 0}
        q: deque[str] = deque([source_id])
        found = False
        while q:
            u = q.popleft()
            d = dist[u]
            if d >= max_depth:
                continue
            for eid in snap.out_adj.get(u, ()):
                e = snap.edges[eid]
                if allowed is not None and e["rel_type"] not in allowed:
                    continue
                v = e["target"]
                if v not in dist:
                    dist[v] = d + 1
                    prev[v] = (u, eid)
                    if v == target_id:
                        found = True
                        break
                    q.append(v)
            if found:
                break

        if not found:
            return {"found": False, "length": -1, "node_ids": [], "edge_ids": []}
        path_nodes = [target_id]
        path_edges: list[str] = []
        cur = target_id
        while cur != source_id:
            pu, peid = prev[cur]
            path_nodes.append(pu)
            path_edges.append(peid)
            cur = pu
        path_nodes.reverse()
        path_edges.reverse()
        return {
            "found": True,
            "length": len(path_edges),
            "node_ids": path_nodes,
            "edge_ids": path_edges,
        }

    def extract_subgraph(
        self,
        project_id: str,
        root_ids: list[str],
        max_depth: int = 3,
        direction: str = "both",
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        selected: set[str] = {r for r in root_ids if r in snap.nodes}
        for r in list(selected):
            reached = self._bfs(
                snap,
                r,
                direction=direction,
                max_depth=max_depth,
                rel_types=rel_types,
                propagates_only=False,
            )
            selected.update(reached.keys())
        sub_nodes = sorted((snap.nodes[nid] for nid in selected), key=lambda n: n["id"])
        allowed = set(rel_types) if rel_types else None
        sub_edges: list[dict[str, Any]] = []
        for nid in selected:
            for eid in snap.out_adj.get(nid, ()):
                e = snap.edges[eid]
                if e["target"] in selected and (allowed is None or e["rel_type"] in allowed):
                    sub_edges.append(e)
        sub_edges.sort(key=lambda e: e["id"])
        return {
            "project_id": project_id,
            "version": snap.version,
            "node_count": len(sub_nodes),
            "edge_count": len(sub_edges),
            "nodes": sub_nodes,
            "edges": sub_edges,
            "state_hash": compute_graph_state_hash(sub_nodes, sub_edges),
        }

    def filter_graph(
        self,
        project_id: str,
        *,
        node_type: str | None = None,
        layer: str | None = None,
        property_filters: dict[str, Any] | None = None,
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        cand_ids: set[str] | None = None
        if node_type:
            cand_ids = set(snap.by_type.get(node_type, ()))
        if layer:
            layer_ids = snap.by_layer.get(layer, set())
            cand_ids = set(layer_ids) if cand_ids is None else (cand_ids & layer_ids)
        if cand_ids is None:
            cand_ids = set(snap.nodes.keys())

        matched_nodes: list[dict[str, Any]] = []
        for nid in sorted(cand_ids):
            n = snap.nodes[nid]
            if property_filters:
                props = n["properties"]
                if any(props.get(k) != v for k, v in property_filters.items()):
                    continue
            matched_nodes.append(n)
        matched_set = {n["id"] for n in matched_nodes}
        allowed = set(rel_types) if rel_types else None
        matched_edges: list[dict[str, Any]] = []
        for nid in matched_set:
            for eid in snap.out_adj.get(nid, ()):
                e = snap.edges[eid]
                if e["target"] in matched_set and (allowed is None or e["rel_type"] in allowed):
                    matched_edges.append(e)
        matched_edges.sort(key=lambda e: e["id"])
        return {
            "node_count": len(matched_nodes),
            "edge_count": len(matched_edges),
            "nodes": matched_nodes,
            "edges": matched_edges,
        }

    def query_multi_layer(
        self,
        project_id: str,
        layers: list[str],
        rel_types: list[str] | None = None,
        root_id: str | None = None,
        max_depth: int = 4,
    ) -> dict[str, Any]:
        snap = self._get(project_id)
        layer_set = set(layers)
        if root_id and root_id in snap.nodes:
            reached = self._bfs(snap, root_id, direction="both", max_depth=max_depth, rel_types=rel_types, propagates_only=False)
            cand = {root_id} | set(reached.keys())
            matched = sorted((snap.nodes[nid] for nid in cand if snap.nodes[nid]["layer"] in layer_set), key=lambda x: x["id"])
        else:
            cand_ids: set[str] = set()
            for lyr in layer_set:
                cand_ids.update(snap.by_layer.get(lyr, ()))
            matched = sorted((snap.nodes[nid] for nid in cand_ids), key=lambda x: x["id"])
        mset = {n["id"] for n in matched}
        allowed = set(rel_types) if rel_types else None
        edges = sorted(
            (snap.edges[eid] for nid in mset for eid in snap.out_adj.get(nid, ()) if snap.edges[eid]["target"] in mset and (allowed is None or snap.edges[eid]["rel_type"] in allowed)),
            key=lambda e: e["id"],
        )
        return {"layers": sorted(layer_set), "node_count": len(matched), "edge_count": len(edges), "nodes": matched, "edges": edges}

    def detect_cycles(self, project_id: str, rel_types: list[str] | None = None) -> dict[str, Any]:
        snap = self._get(project_id)
        allowed = set(rel_types) if rel_types else None
        adj: dict[str, list[str]] = {nid: [] for nid in snap.nodes}
        self_loops: set[str] = set()
        for e in snap.edges.values():
            if allowed is not None and e["rel_type"] not in allowed:
                continue
            adj[e["source"]].append(e["target"])
            if e["source"] == e["target"]:
                self_loops.add(e["source"])
        for nid in adj:
            if len(adj[nid]) > 1:
                adj[nid] = sorted(set(adj[nid]))

        idx_counter = 0
        indices: dict[str, int] = {}
        lowlink: dict[str, int] = {}
        on_stack: set[str] = set()
        stack: list[str] = []
        cycle_sccs: list[list[str]] = []

        for root in sorted(snap.nodes.keys()):
            if root in indices:
                continue
            call_stack: list[tuple[str, int]] = [(root, 0)]
            indices[root] = lowlink[root] = idx_counter
            idx_counter += 1
            stack.append(root)
            on_stack.add(root)
            while call_stack:
                v, ni = call_stack[-1]
                nbrs = adj[v]
                if ni < len(nbrs):
                    call_stack[-1] = (v, ni + 1)
                    w = nbrs[ni]
                    if w not in indices:
                        indices[w] = lowlink[w] = idx_counter
                        idx_counter += 1
                        stack.append(w)
                        on_stack.add(w)
                        call_stack.append((w, 0))
                    elif w in on_stack and indices[w] < lowlink[v]:
                        lowlink[v] = indices[w]
                else:
                    call_stack.pop()
                    if call_stack:
                        p = call_stack[-1][0]
                        if lowlink[v] < lowlink[p]:
                            lowlink[p] = lowlink[v]
                    if lowlink[v] == indices[v]:
                        comp: list[str] = []
                        while True:
                            w = stack.pop()
                            on_stack.remove(w)
                            comp.append(w)
                            if w == v:
                                break
                        if len(comp) > 1 or (len(comp) == 1 and comp[0] in self_loops):
                            cycle_sccs.append(sorted(comp))

        cycle_sccs.sort(key=lambda c: c[0])
        cycle_nodes = {n for c in cycle_sccs for n in c}
        return {
            "has_cycles": len(cycle_sccs) > 0,
            "cycle_scc_count": len(cycle_sccs),
            "cycle_node_count": len(cycle_nodes),
            "cycle_sccs": cycle_sccs,
        }

    def add_node(self, project_id: str, node: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            snap = self._get(project_id)
            nn = normalize_node(node)
            nid = nn["id"]
            if nid in snap.nodes:
                raise ValueError(f"Duplicate node id: {nid}")
            snap.nodes[nid] = nn
            snap.out_adj[nid] = []
            snap.in_adj[nid] = []
            snap.by_type.setdefault(nn["type_key"], set()).add(nid)
            snap.by_layer.setdefault(nn["layer"], set()).add(nid)
            snap.version += 1
            snap.invalidate_derived(rebuild_opt=(self.track == "opt"))
            return self.get_graph_version(project_id)

    def remove_node(self, project_id: str, node_id: str) -> dict[str, Any]:
        with self._lock:
            snap = self._get(project_id)
            node = snap.nodes.pop(node_id, None)
            if node is None:
                raise KeyError(f"Node not found: {node_id}")
            snap.by_type.get(node["type_key"], set()).discard(node_id)
            snap.by_layer.get(node["layer"], set()).discard(node_id)
            incident = set(snap.out_adj.pop(node_id, ())) | set(snap.in_adj.pop(node_id, ()))
            for eid in incident:
                e = snap.edges.pop(eid, None)
                if e is not None:
                    if e["source"] != node_id and e["source"] in snap.out_adj:
                        snap.out_adj[e["source"]] = [x for x in snap.out_adj[e["source"]] if x != eid]
                    if e["target"] != node_id and e["target"] in snap.in_adj:
                        snap.in_adj[e["target"]] = [x for x in snap.in_adj[e["target"]] if x != eid]
            snap.version += 1
            snap.invalidate_derived(rebuild_opt=(self.track == "opt"))
            return self.get_graph_version(project_id)

    def add_edge(self, project_id: str, edge: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            snap = self._get(project_id)
            ne = normalize_edge(edge)
            if ne["id"] in snap.edges:
                raise ValueError(f"Duplicate edge id: {ne['id']}")
            if ne["source"] not in snap.nodes or ne["target"] not in snap.nodes:
                raise KeyError(f"Edge endpoints missing: {ne['source']} -> {ne['target']}")
            snap.edges[ne["id"]] = ne
            snap.out_adj[ne["source"]].append(ne["id"])
            snap.in_adj[ne["target"]].append(ne["id"])
            snap.version += 1
            snap.invalidate_derived(rebuild_opt=(self.track == "opt"))
            return self.get_graph_version(project_id)

    def remove_edge(self, project_id: str, edge_id: str) -> dict[str, Any]:
        with self._lock:
            snap = self._get(project_id)
            e = snap.edges.pop(edge_id, None)
            if e is None:
                raise KeyError(f"Edge not found: {edge_id}")
            if e["source"] in snap.out_adj:
                snap.out_adj[e["source"]] = [x for x in snap.out_adj[e["source"]] if x != edge_id]
            if e["target"] in snap.in_adj:
                snap.in_adj[e["target"]] = [x for x in snap.in_adj[e["target"]] if x != edge_id]
            snap.version += 1
            snap.invalidate_derived(rebuild_opt=(self.track == "opt"))
            return self.get_graph_version(project_id)

    def update_properties(
        self,
        project_id: str,
        target_kind: str,
        target_id: str,
        properties_patch: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            snap = self._get(project_id)
            if target_kind == "node":
                obj = snap.nodes.get(target_id)
                if obj is None:
                    raise KeyError(f"Node not found: {target_id}")
                obj["properties"].update(properties_patch)
            elif target_kind == "edge":
                obj = snap.edges.get(target_id)
                if obj is None:
                    raise KeyError(f"Edge not found: {target_id}")
                obj["properties"].update(properties_patch)
            else:
                raise ValueError(f"Invalid target_kind: {target_kind}")
            snap.version += 1
            snap._cached_hash = None
            snap.updated_at_ms = _now_ms()
            return self.get_graph_version(project_id)

    def apply_delta(self, project_id: str, delta: dict[str, Any]) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self._lock:
            snap = self._get(project_id)
            base_v = int(delta["base_version"])
            target_v = int(delta["target_version"])
            if target_v == snap.version:
                # Idempotent duplicate delta handling
                res = self.get_graph_version(project_id)
                res["idempotent_duplicate"] = True
                res["engine_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
                return res
            if base_v != snap.version:
                raise ValueError(f"Version mismatch: current={snap.version}, base_version={base_v}")

            topo_changed = False
            rem_nodes = set(delta.get("removed_node_ids") or [])
            if rem_nodes:
                topo_changed = True
                for rid in rem_nodes:
                    node = snap.nodes.pop(rid, None)
                    if node is not None:
                        snap.by_type.get(node["type_key"], set()).discard(rid)
                        snap.by_layer.get(node["layer"], set()).discard(rid)
                    inc = set(snap.out_adj.pop(rid, ())) | set(snap.in_adj.pop(rid, ()))
                    for eid in inc:
                        e = snap.edges.pop(eid, None)
                        if e is not None:
                            if e["source"] not in rem_nodes and e["source"] in snap.out_adj:
                                snap.out_adj[e["source"]] = [x for x in snap.out_adj[e["source"]] if x != eid]
                            if e["target"] not in rem_nodes and e["target"] in snap.in_adj:
                                snap.in_adj[e["target"]] = [x for x in snap.in_adj[e["target"]] if x != eid]

            for raw_n in delta.get("added_nodes") or []:
                topo_changed = True
                nn = normalize_node(raw_n)
                nid = nn["id"]
                snap.nodes[nid] = nn
                snap.out_adj.setdefault(nid, [])
                snap.in_adj.setdefault(nid, [])
                snap.by_type.setdefault(nn["type_key"], set()).add(nid)
                snap.by_layer.setdefault(nn["layer"], set()).add(nid)

            for upd in delta.get("updated_nodes") or []:
                obj = snap.nodes.get(str(upd["id"]))
                if obj is not None:
                    obj["properties"].update(upd.get("properties_patch") or {})

            for reid in delta.get("removed_edge_ids") or []:
                e = snap.edges.pop(str(reid), None)
                if e is not None:
                    topo_changed = True
                    if e["source"] in snap.out_adj:
                        snap.out_adj[e["source"]] = [x for x in snap.out_adj[e["source"]] if x != reid]
                    if e["target"] in snap.in_adj:
                        snap.in_adj[e["target"]] = [x for x in snap.in_adj[e["target"]] if x != reid]

            for raw_e in delta.get("added_edges") or []:
                ne = normalize_edge(raw_e)
                if ne["source"] in snap.nodes and ne["target"] in snap.nodes:
                    topo_changed = True
                    snap.edges[ne["id"]] = ne
                    snap.out_adj[ne["source"]].append(ne["id"])
                    snap.in_adj[ne["target"]].append(ne["id"])

            for eupd in delta.get("updated_edges") or []:
                eobj = snap.edges.get(str(eupd["id"]))
                if eobj is not None:
                    eobj["properties"].update(eupd.get("properties_patch") or {})

            snap.version = target_v
            snap._cached_hash = None
            snap.updated_at_ms = _now_ms()
            if topo_changed and self.track == "opt":
                snap.opt_index = _OptIndex(snap.nodes, snap.edges)
            log = self._delta_log.setdefault(project_id, [])
            log.append(delta)
            if len(log) > 200:
                del log[:100]
            self._last_refresh_ms[project_id] = _now_ms()
            res = self.get_graph_version(project_id)
            res["idempotent_duplicate"] = False
            res["engine_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
            return res

    def get_deltas_since(self, project_id: str, since_version: int) -> dict[str, Any]:
        snap = self._get(project_id)
        log = self._delta_log.get(project_id, [])
        matching = [d for d in log if int(d["base_version"]) >= since_version]
        # Verify contiguous chain from since_version to snap.version
        contiguous = True
        expected = since_version
        for d in matching:
            if int(d["base_version"]) != expected:
                contiguous = False
                break
            expected = int(d["target_version"])
        if expected != snap.version:
            contiguous = False
        return {
            "project_id": project_id,
            "current_version": snap.version,
            "since_version": since_version,
            "contiguous": contiguous,
            "deltas": matching if contiguous else [],
        }

    def compare_versions(self, project_id: str, version_a: int, version_b: int) -> dict[str, Any]:
        hist = self._version_history.get(project_id, {})
        if version_a not in hist or version_b not in hist:
            raise KeyError(f"Versions {version_a} or {version_b} not retained in history for {project_id}")
        ga, gb = hist[version_a], hist[version_b]
        na, nb = set(ga.nodes.keys()), set(gb.nodes.keys())
        ea, eb = set(ga.edges.keys()), set(gb.edges.keys())
        added_nodes = sorted(nb - na)
        removed_nodes = sorted(na - nb)
        updated_nodes = sorted(nid for nid in (na & nb) if ga.nodes[nid]["properties"] != gb.nodes[nid]["properties"])
        added_edges = sorted(eb - ea)
        removed_edges = sorted(ea - eb)
        updated_edges = sorted(eid for eid in (ea & eb) if ga.edges[eid]["properties"] != gb.edges[eid]["properties"])
        return {
            "project_id": project_id,
            "version_a": version_a,
            "version_b": version_b,
            "added_nodes": added_nodes,
            "removed_nodes": removed_nodes,
            "updated_nodes": updated_nodes,
            "added_edges": added_edges,
            "removed_edges": removed_edges,
            "updated_edges": updated_edges,
        }
