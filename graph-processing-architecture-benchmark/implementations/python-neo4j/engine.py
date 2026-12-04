"""Implementation C: Python + Neo4j Graph Engine (official neo4j driver).

Uses byte-identical Cypher queries, schema constraints/indexes, batch sizes (2000),
and connection pooling (50) loaded directly from contracts/cypher_queries.json so
Python+Neo4j (C) and C#+Neo4j (D) are strictly apples-to-apples comparable.

Tracks:
- `equiv`: standard parameterized Cypher execution with full JSON property fidelity
- `opt`: tuned Neo4j session/fetch_size pipelining and batching with identical Cypher
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from neo4j import GraphDatabase

from contracts.canonical import (
    compute_graph_state_hash,
    derive_edges_from_rules,
    normalize_edge,
    normalize_node,
)

CYPHER_SPEC_PATH = Path(__file__).resolve().parents[2] / "contracts" / "cypher_queries.json"


def _load_cypher_spec() -> dict[str, Any]:
    return json.loads(CYPHER_SPEC_PATH.read_text(encoding="utf-8"))


def _now_ms() -> int:
    return int(time.time() * 1000)


def _node_to_row(n: dict[str, Any]) -> dict[str, Any]:
    props = n.get("properties") or {}
    return {
        "id": n["id"],
        "name": n["name"],
        "type_key": n["type_key"],
        "layer": n["layer"],
        "parent_id": n["parent_id"],
        "zone": props.get("zone"),
        "env": props.get("env"),
        "criticality": props.get("criticality"),
        "properties_json": json.dumps(props, sort_keys=True, separators=(",", ":")),
    }


def _edge_to_row(e: dict[str, Any]) -> dict[str, Any]:
    props = e.get("properties") or {}
    return {
        "id": e["id"],
        "source": e["source"],
        "target": e["target"],
        "rel_type": e["rel_type"],
        "propagates_availability": bool(e["propagates_availability"]),
        "properties_json": json.dumps(props, sort_keys=True, separators=(",", ":")),
    }


def _record_to_node(rec: dict[str, Any]) -> dict[str, Any]:
    pjson = rec.get("properties_json") or "{}"
    return {
        "id": rec["id"],
        "name": rec["name"],
        "type_key": rec["type_key"],
        "layer": rec["layer"],
        "parent_id": rec.get("parent_id"),
        "properties": json.loads(pjson),
    }


def _record_to_edge(rec: dict[str, Any]) -> dict[str, Any]:
    pjson = rec.get("properties_json") or "{}"
    return {
        "id": rec["id"],
        "source": rec["source"],
        "target": rec["target"],
        "rel_type": rec["rel_type"],
        "propagates_availability": bool(rec["propagates_availability"]),
        "properties": json.loads(pjson),
    }


class PythonNeo4jGraphEngine:
    """Neo4j-backed graph engine using the official Python `neo4j` driver."""

    def __init__(
        self,
        uri: str | None = None,
        user: str | None = None,
        password: str | None = None,
        *,
        track: str = "equiv",
    ) -> None:
        self.spec = _load_cypher_spec()
        self.q = self.spec["queries"]
        self.batch_size = int(self.spec["batch_size"])
        self.pool_size = int(self.spec["pool_size"])
        self.track = track
        self.uri = uri or os.environ.get("GRAPH_NEO4J_URI", "bolt://neo4j:7687")
        self.user = user or os.environ.get("GRAPH_NEO4J_USER", "neo4j")
        self.password = password or os.environ.get("GRAPH_NEO4J_PASSWORD", "graphbenchpass")
        self.driver = GraphDatabase.driver(
            self.uri,
            auth=(self.user, self.password),
            max_connection_pool_size=self.pool_size,
            connection_timeout=15.0,
            connection_acquisition_timeout=30.0,
            fetch_size=5000 if track == "opt" else 1000,
        )
        self._delta_log: dict[str, list[dict[str, Any]]] = {}
        self._schema_ready = False

    def close(self) -> None:
        self.driver.close()

    def init_schema(self) -> None:
        if self._schema_ready:
            return
        with self.driver.session() as session:
            for stmt in self.spec["schema_statements"]:
                session.run(stmt).consume()
        self._schema_ready = True

    def _chunked(self, items: list[Any], size: int) -> list[list[Any]]:
        return [items[i : i + size] for i in range(0, len(items), size)]

    def build_graph(
        self,
        project_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]] | None = None,
        *,
        rules: list[dict[str, Any]] | None = None,
        version: int = 1,
    ) -> dict[str, Any]:
        self.init_schema()
        t0 = time.perf_counter()
        norm_nodes = [normalize_node(n) for n in nodes]
        node_set = {n["id"] for n in norm_nodes}
        raw_edges = list(edges) if edges is not None else []
        if rules is not None:
            raw_edges.extend(derive_edges_from_rules(norm_nodes, rules))
        norm_edges = [normalize_edge(e) for e in raw_edges]
        norm_edges = [e for e in norm_edges if e["source"] in node_set and e["target"] in node_set]

        sh = compute_graph_state_hash(norm_nodes, norm_edges)
        node_rows = [_node_to_row(n) for n in norm_nodes]
        edge_rows = [_edge_to_row(e) for e in norm_edges]
        updated_at = _now_ms()

        t_db0 = time.perf_counter()
        with self.driver.session() as session:
            def _clean(tx):
                tx.run(self.q["delete_project_nodes"], pid=project_id).consume()
            session.execute_write(_clean)

            for chunk in self._chunked(node_rows, self.batch_size):
                def _ins_n(tx, rows=chunk):
                    tx.run(self.q["bulk_create_nodes"], pid=project_id, rows=rows).consume()
                session.execute_write(_ins_n)

            for chunk in self._chunked(edge_rows, self.batch_size):
                def _ins_e(tx, rows=chunk):
                    tx.run(self.q["bulk_create_edges"], pid=project_id, rows=rows).consume()
                session.execute_write(_ins_e)

            def _meta(tx):
                tx.run(
                    self.q["upsert_project_meta"],
                    pid=project_id,
                    version=version,
                    updated_at_ms=updated_at,
                    state_hash=sh,
                    node_count=len(norm_nodes),
                    edge_count=len(norm_edges),
                ).consume()
            session.execute_write(_meta)
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        self._delta_log[project_id] = []
        return {
            "project_id": project_id,
            "version": version,
            "node_count": len(norm_nodes),
            "edge_count": len(norm_edges),
            "state_hash": sh,
            "updated_at_ms": updated_at,
            "neo4j_ms": round(db_ms, 4),
            "engine_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def get_graph_version(self, project_id: str) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rec = session.execute_read(lambda tx: tx.run(self.q["get_project_meta"], pid=project_id).single())
        if rec is None:
            raise KeyError(f"Project not found: {project_id}")
        return {
            "project_id": rec["project_id"],
            "version": int(rec["version"]),
            "node_count": int(rec["node_count"]),
            "edge_count": int(rec["edge_count"]),
            "updated_at_ms": int(rec["updated_at_ms"]),
            "state_hash": str(rec["state_hash"]),
            "neo4j_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def get_graph(self, project_id: str) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _read(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                if meta is None:
                    return None
                nrecs = [dict(r) for r in tx.run(self.q["get_all_nodes"], pid=project_id)]
                erecs = [dict(r) for r in tx.run(self.q["get_all_edges"], pid=project_id)]
                return dict(meta), nrecs, erecs
            res = session.execute_read(_read)
        db_ms = (time.perf_counter() - t0) * 1000.0
        if res is None:
            raise KeyError(f"Project not found: {project_id}")
        meta, nrecs, erecs = res
        nodes = [_record_to_node(r) for r in nrecs]
        edges = [_record_to_edge(r) for r in erecs]
        return {
            "project_id": project_id,
            "version": int(meta["version"]),
            "state_hash": str(meta["state_hash"]),
            "nodes": nodes,
            "edges": edges,
            "neo4j_ms": round(db_ms, 4),
        }

    def get_node(self, project_id: str, node_id: str) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rec = session.execute_read(lambda tx: tx.run(self.q["get_node"], pid=project_id, nid=node_id).single())
        db_ms = (time.perf_counter() - t0) * 1000.0
        if rec is None:
            return {"found": False, "node": None, "neo4j_ms": round(db_ms, 4)}
        return {"found": True, "node": _record_to_node(dict(rec)), "neo4j_ms": round(db_ms, 4)}

    def get_neighbors(
        self,
        project_id: str,
        node_id: str,
        direction: str = "out",
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        qkey = {"out": "get_neighbors_out", "in": "get_neighbors_in", "both": "get_neighbors_both"}[direction]
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rec = session.execute_read(
                lambda tx: tx.run(self.q[qkey], pid=project_id, nid=node_id, rel_types=rel_types).single()
            )
        db_ms = (time.perf_counter() - t0) * 1000.0
        if rec is None or rec["found_id"] is None:
            return {"found": False, "neighbor_ids": [], "edge_ids": [], "neo4j_ms": round(db_ms, 4)}
        nbrs = sorted(x for x in (rec["neighbor_ids"] or []) if x is not None)
        eids = sorted(x for x in (rec["edge_ids"] or []) if x is not None)
        return {"found": True, "neighbor_ids": nbrs, "edge_ids": eids, "neo4j_ms": round(db_ms, 4)}

    def get_dependencies(
        self,
        project_id: str,
        node_id: str,
        max_depth: int = 6,
        rel_types: list[str] | None = None,
        propagates_only: bool = False,
    ) -> dict[str, Any]:
        depth = max(1, min(int(max_depth), 15))
        cypher = self.q["get_dependencies_template"].replace("__DEPTH__", str(depth))
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rows = session.execute_read(
                lambda tx: [
                    {"id": r["id"], "distance": int(r["distance"])}
                    for r in tx.run(
                        cypher,
                        pid=project_id,
                        nid=node_id,
                        rel_types=rel_types,
                        prop_only=bool(propagates_only),
                    )
                ]
            )
        db_ms = (time.perf_counter() - t0) * 1000.0
        return {"node_id": node_id, "count": len(rows), "items": rows, "neo4j_ms": round(db_ms, 4)}

    def get_reverse_dependencies(
        self,
        project_id: str,
        node_id: str,
        max_depth: int = 6,
        rel_types: list[str] | None = None,
        propagates_only: bool = True,
    ) -> dict[str, Any]:
        depth = max(1, min(int(max_depth), 15))
        cypher = self.q["get_reverse_dependencies_template"].replace("__DEPTH__", str(depth))
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rows = session.execute_read(
                lambda tx: [
                    {"id": r["id"], "distance": int(r["distance"])}
                    for r in tx.run(
                        cypher,
                        pid=project_id,
                        nid=node_id,
                        rel_types=rel_types,
                        prop_only=bool(propagates_only),
                    )
                ]
            )
        db_ms = (time.perf_counter() - t0) * 1000.0
        return {"node_id": node_id, "count": len(rows), "items": rows, "neo4j_ms": round(db_ms, 4)}

    def find_shortest_path(
        self,
        project_id: str,
        source_id: str,
        target_id: str,
        max_depth: int = 10,
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        if source_id == target_id:
            res = self.get_node(project_id, source_id)
            if not res["found"]:
                return {"found": False, "length": -1, "node_ids": [], "edge_ids": [], "neo4j_ms": res["neo4j_ms"]}
            return {"found": True, "length": 0, "node_ids": [source_id], "edge_ids": [], "neo4j_ms": res["neo4j_ms"]}

        depth = max(1, min(int(max_depth), 15))
        cypher = self.q["shortest_path_template"].replace("__DEPTH__", str(depth))
        t0 = time.perf_counter()
        with self.driver.session() as session:
            rec = session.execute_read(
                lambda tx: tx.run(
                    cypher,
                    pid=project_id,
                    src=source_id,
                    tgt=target_id,
                    rel_types=rel_types,
                ).single()
            )
        db_ms = (time.perf_counter() - t0) * 1000.0
        if rec is None:
            return {"found": False, "length": -1, "node_ids": [], "edge_ids": [], "neo4j_ms": round(db_ms, 4)}
        return {
            "found": True,
            "length": int(rec["length"]),
            "node_ids": list(rec["node_ids"]),
            "edge_ids": list(rec["edge_ids"]),
            "neo4j_ms": round(db_ms, 4),
        }

    def extract_subgraph(
        self,
        project_id: str,
        root_ids: list[str],
        max_depth: int = 3,
        direction: str = "both",
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        depth = max(0, min(int(max_depth), 10))
        qkey = {
            "out": "extract_subgraph_nodes_out_template",
            "in": "extract_subgraph_nodes_in_template",
            "both": "extract_subgraph_nodes_both_template",
        }[direction]
        cypher = self.q[qkey].replace("__DEPTH__", str(depth))
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _read(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                nrecs = [dict(r) for r in tx.run(cypher, pid=project_id, roots=root_ids, rel_types=rel_types)]
                nids = [r["id"] for r in nrecs]
                erecs = (
                    [dict(r) for r in tx.run(self.q["extract_subgraph_edges"], pid=project_id, node_ids=nids, rel_types=rel_types)]
                    if nids
                    else []
                )
                return (int(meta["version"]) if meta else 1), nrecs, erecs
            ver, nrecs, erecs = session.execute_read(_read)
        db_ms = (time.perf_counter() - t0) * 1000.0
        nodes = [_record_to_node(r) for r in nrecs]
        edges = [_record_to_edge(r) for r in erecs]
        return {
            "project_id": project_id,
            "version": ver,
            "node_count": len(nodes),
            "edge_count": len(edges),
            "nodes": nodes,
            "edges": edges,
            "state_hash": compute_graph_state_hash(nodes, edges),
            "neo4j_ms": round(db_ms, 4),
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
        pf = dict(property_filters or {})
        zone = pf.get("zone")
        env = pf.get("env")
        crit = pf.get("criticality")
        extra_filters = {k: v for k, v in pf.items() if k not in ("zone", "env", "criticality")}

        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _read(tx):
                nrecs = [
                    dict(r)
                    for r in tx.run(
                        self.q["filter_nodes"],
                        pid=project_id,
                        node_type=node_type,
                        layer=layer,
                        zone=zone,
                        env=env,
                        criticality=crit,
                    )
                ]
                nodes_parsed = [_record_to_node(r) for r in nrecs]
                if extra_filters:
                    nodes_parsed = [
                        n for n in nodes_parsed if all(n["properties"].get(k) == v for k, v in extra_filters.items())
                    ]
                nids = [n["id"] for n in nodes_parsed]
                erecs = (
                    [dict(r) for r in tx.run(self.q["extract_subgraph_edges"], pid=project_id, node_ids=nids, rel_types=rel_types)]
                    if nids
                    else []
                )
                return nodes_parsed, [_record_to_edge(r) for r in erecs]
            nodes, edges = session.execute_read(_read)
        db_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "node_count": len(nodes),
            "edge_count": len(edges),
            "nodes": nodes,
            "edges": edges,
            "neo4j_ms": round(db_ms, 4),
        }

    def detect_cycles(self, project_id: str, rel_types: list[str] | None = None) -> dict[str, Any]:
        """Stream edge topology from Neo4j (without GDS) and compute exact Tarjan SCCs."""
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _read(tx):
                nids = [r["id"] for r in tx.run(self.q["get_all_node_ids"], pid=project_id)]
                erecs = [(r["source"], r["target"]) for r in tx.run(self.q["get_edges_for_cycles"], pid=project_id, rel_types=rel_types)]
                return nids, erecs
            nids, erecs = session.execute_read(_read)
        db_ms = (time.perf_counter() - t0) * 1000.0

        adj: dict[str, list[str]] = {nid: [] for nid in nids}
        self_loops: set[str] = set()
        for u, v in erecs:
            if u in adj:
                adj[u].append(v)
            if u == v:
                self_loops.add(u)
        for nid in adj:
            if len(adj[nid]) > 1:
                adj[nid] = sorted(set(adj[nid]))

        idx_counter = 0
        indices: dict[str, int] = {}
        lowlink: dict[str, int] = {}
        on_stack: set[str] = set()
        stack: list[str] = []
        cycle_sccs: list[list[str]] = []

        for root in nids:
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
            "neo4j_ms": round(db_ms, 4),
        }

    def _recompute_meta_in_tx(self, tx, project_id: str, new_version: int) -> dict[str, Any]:
        nrecs = [_record_to_node(dict(r)) for r in tx.run(self.q["get_all_nodes"], pid=project_id)]
        erecs = [_record_to_edge(dict(r)) for r in tx.run(self.q["get_all_edges"], pid=project_id)]
        sh = compute_graph_state_hash(nrecs, erecs)
        ts = _now_ms()
        tx.run(
            self.q["upsert_project_meta"],
            pid=project_id,
            version=new_version,
            updated_at_ms=ts,
            state_hash=sh,
            node_count=len(nrecs),
            edge_count=len(erecs),
        ).consume()
        return {
            "project_id": project_id,
            "version": new_version,
            "node_count": len(nrecs),
            "edge_count": len(erecs),
            "updated_at_ms": ts,
            "state_hash": sh,
        }

    def add_node(self, project_id: str, node: dict[str, Any]) -> dict[str, Any]:
        nn = normalize_node(node)
        row = _node_to_row(nn)
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                ver = (int(meta["version"]) if meta else 0) + 1
                tx.run(self.q["add_node"], pid=project_id, **row).consume()
                return self._recompute_meta_in_tx(tx, project_id, ver)
            res = session.execute_write(_tx)
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def remove_node(self, project_id: str, node_id: str) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                ver = (int(meta["version"]) if meta else 0) + 1
                tx.run(self.q["remove_node"], pid=project_id, id=node_id).consume()
                return self._recompute_meta_in_tx(tx, project_id, ver)
            res = session.execute_write(_tx)
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def add_edge(self, project_id: str, edge: dict[str, Any]) -> dict[str, Any]:
        ne = normalize_edge(edge)
        row = _edge_to_row(ne)
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                ver = (int(meta["version"]) if meta else 0) + 1
                rec = tx.run(self.q["add_edge"], pid=project_id, **row).single()
                if rec is None:
                    raise KeyError(f"Edge endpoints missing: {ne['source']} -> {ne['target']}")
                return self._recompute_meta_in_tx(tx, project_id, ver)
            res = session.execute_write(_tx)
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def remove_edge(self, project_id: str, edge_id: str) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                ver = (int(meta["version"]) if meta else 0) + 1
                tx.run(self.q["remove_edge"], pid=project_id, id=edge_id).consume()
                return self._recompute_meta_in_tx(tx, project_id, ver)
            res = session.execute_write(_tx)
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def update_properties(
        self,
        project_id: str,
        target_kind: str,
        target_id: str,
        properties_patch: dict[str, Any],
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                ver = (int(meta["version"]) if meta else 0) + 1
                if target_kind == "node":
                    rec = tx.run(self.q["get_node"], pid=project_id, nid=target_id).single()
                    if rec is None:
                        raise KeyError(f"Node not found: {target_id}")
                    props = json.loads(rec["properties_json"] or "{}")
                    props.update(properties_patch)
                    tx.run(
                        self.q["update_node_props"],
                        pid=project_id,
                        id=target_id,
                        zone=props.get("zone"),
                        env=props.get("env"),
                        criticality=props.get("criticality"),
                        properties_json=json.dumps(props, sort_keys=True, separators=(",", ":")),
                    ).consume()
                else:
                    recs = list(tx.run(self.q["get_edges_by_ids"], pid=project_id, ids=[target_id]))
                    if not recs:
                        raise KeyError(f"Edge not found: {target_id}")
                    props = json.loads(recs[0]["properties_json"] or "{}")
                    props.update(properties_patch)
                    tx.run(
                        self.q["update_edge_props"],
                        pid=project_id,
                        id=target_id,
                        properties_json=json.dumps(props, sort_keys=True, separators=(",", ":")),
                    ).consume()
                return self._recompute_meta_in_tx(tx, project_id, ver)
            res = session.execute_write(_tx)
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        return res

    def apply_delta(self, project_id: str, delta: dict[str, Any], *, recompute_hash: bool = True) -> dict[str, Any]:
        t0 = time.perf_counter()
        base_v = int(delta["base_version"])
        target_v = int(delta["target_version"])
        with self.driver.session() as session:
            def _tx(tx):
                meta = tx.run(self.q["get_project_meta"], pid=project_id).single()
                if meta is None:
                    raise KeyError(f"Project not found: {project_id}")
                cur_v = int(meta["version"])
                if cur_v == target_v:
                    return {
                        "project_id": project_id,
                        "version": cur_v,
                        "node_count": int(meta["node_count"]),
                        "edge_count": int(meta["edge_count"]),
                        "updated_at_ms": int(meta["updated_at_ms"]),
                        "state_hash": str(meta["state_hash"]),
                        "idempotent_duplicate": True,
                    }
                if cur_v != base_v:
                    raise ValueError(f"Version mismatch: current={cur_v}, base_version={base_v}")

                rem_nodes = list(delta.get("removed_node_ids") or [])
                if rem_nodes:
                    for ch in self._chunked(rem_nodes, self.batch_size):
                        tx.run(self.q["delta_remove_nodes"], pid=project_id, ids=ch).consume()

                add_nodes = [_node_to_row(normalize_node(n)) for n in (delta.get("added_nodes") or [])]
                if add_nodes:
                    for ch in self._chunked(add_nodes, self.batch_size):
                        tx.run(self.q["bulk_create_nodes"], pid=project_id, rows=ch).consume()

                upd_nodes = list(delta.get("updated_nodes") or [])
                if upd_nodes:
                    ids = [str(u["id"]) for u in upd_nodes]
                    existing = {
                        r["id"]: json.loads(r["properties_json"] or "{}")
                        for r in tx.run(self.q["get_nodes_by_ids"], pid=project_id, ids=ids)
                    }
                    rows = []
                    for u in upd_nodes:
                        nid = str(u["id"])
                        if nid in existing:
                            props = existing[nid]
                            props.update(u.get("properties_patch") or {})
                            rows.append(
                                {
                                    "id": nid,
                                    "zone": props.get("zone"),
                                    "env": props.get("env"),
                                    "criticality": props.get("criticality"),
                                    "properties_json": json.dumps(props, sort_keys=True, separators=(",", ":")),
                                }
                            )
                    if rows:
                        for ch in self._chunked(rows, self.batch_size):
                            tx.run(self.q["delta_update_nodes"], pid=project_id, rows=ch).consume()

                rem_edges = list(delta.get("removed_edge_ids") or [])
                if rem_edges:
                    for ch in self._chunked(rem_edges, self.batch_size):
                        tx.run(self.q["delta_remove_edges"], pid=project_id, ids=ch).consume()

                add_edges = [_edge_to_row(normalize_edge(e)) for e in (delta.get("added_edges") or [])]
                if add_edges:
                    for ch in self._chunked(add_edges, self.batch_size):
                        tx.run(self.q["bulk_create_edges"], pid=project_id, rows=ch).consume()

                upd_edges = list(delta.get("updated_edges") or [])
                if upd_edges:
                    eids = [str(u["id"]) for u in upd_edges]
                    existing_e = {
                        r["id"]: json.loads(r["properties_json"] or "{}")
                        for r in tx.run(self.q["get_edges_by_ids"], pid=project_id, ids=eids)
                    }
                    erows = []
                    for u in upd_edges:
                        eid = str(u["id"])
                        if eid in existing_e:
                            props = existing_e[eid]
                            props.update(u.get("properties_patch") or {})
                            erows.append(
                                {
                                    "id": eid,
                                    "properties_json": json.dumps(props, sort_keys=True, separators=(",", ":")),
                                }
                            )
                    if erows:
                        for ch in self._chunked(erows, self.batch_size):
                            tx.run(self.q["delta_update_edges"], pid=project_id, rows=ch).consume()

                if recompute_hash:
                    res_meta = self._recompute_meta_in_tx(tx, project_id, target_v)
                else:
                    cnt = tx.run(self.q["count_nodes_edges"], pid=project_id).single()
                    ts = _now_ms()
                    tx.run(
                        self.q["upsert_project_meta"],
                        pid=project_id,
                        version=target_v,
                        updated_at_ms=ts,
                        state_hash=f"incremental-v{target_v}",
                        node_count=int(cnt["node_count"]),
                        edge_count=int(cnt["edge_count"]),
                    ).consume()
                    res_meta = {
                        "project_id": project_id,
                        "version": target_v,
                        "node_count": int(cnt["node_count"]),
                        "edge_count": int(cnt["edge_count"]),
                        "updated_at_ms": ts,
                        "state_hash": f"incremental-v{target_v}",
                    }
                res_meta["idempotent_duplicate"] = False
                return res_meta

            res = session.execute_write(_tx)
        if not res.get("idempotent_duplicate"):
            log = self._delta_log.setdefault(project_id, [])
            log.append(delta)
            if len(log) > 200:
                del log[:100]
        res["neo4j_ms"] = round((time.perf_counter() - t0) * 1000.0, 4)
        res["engine_ms"] = res["neo4j_ms"]
        return res

    def get_deltas_since(self, project_id: str, since_version: int) -> dict[str, Any]:
        meta = self.get_graph_version(project_id)
        cur_v = int(meta["version"])
        log = self._delta_log.get(project_id, [])
        matching = [d for d in log if int(d["base_version"]) >= since_version]
        contiguous = True
        expected = since_version
        for d in matching:
            if int(d["base_version"]) != expected:
                contiguous = False
                break
            expected = int(d["target_version"])
        if expected != cur_v:
            contiguous = False
        return {
            "project_id": project_id,
            "current_version": cur_v,
            "since_version": since_version,
            "contiguous": contiguous,
            "deltas": matching if contiguous else [],
        }
