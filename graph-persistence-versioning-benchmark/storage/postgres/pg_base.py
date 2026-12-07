"""Shared PostgreSQL helper base class for variants P01-P12."""
from __future__ import annotations

import copy
import datetime as dt
import time
from collections import deque
from typing import Any

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from storage.base import (
    CommitMetrics,
    GraphNotFoundError,
    GraphPersistenceStore,
    ReadMetrics,
    RevisionConflictError,
)
from storage.postgres.connection import connect_pg, get_relation_sizes, get_wal_bytes


def extract_subgraph_in_memory(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    root_ids: list[str],
    max_depth: int = 2,
) -> dict[str, Any]:
    """Deterministic BFS induced subgraph extraction on an in-memory graph."""
    node_map = {n["id"]: n for n in nodes}
    adj: dict[str, set[str]] = {nid: set() for nid in node_map}
    for e in edges:
        if e["source"] in node_map and e["target"] in node_map:
            adj[e["source"]].add(e["target"])
            adj[e["target"]].add(e["source"])

    selected: set[str] = {r for r in root_ids if r in node_map}
    q: deque[tuple[str, int]] = deque((r, 0) for r in sorted(selected))
    while q:
        u, d = q.popleft()
        if d >= max_depth:
            continue
        for v in sorted(adj.get(u, ())):
            if v not in selected:
                selected.add(v)
                q.append((v, d + 1))

    sub_nodes = sorted((node_map[nid] for nid in selected), key=lambda x: x["id"])
    sub_edges = sorted(
        (e for e in edges if e["source"] in selected and e["target"] in selected),
        key=lambda x: x["id"],
    )
    return {
        "nodes": sub_nodes,
        "edges": sub_edges,
        "state_hash": compute_graph_state_hash(sub_nodes, sub_edges),
    }


class PostgresStoreBase(GraphPersistenceStore):
    """Base PostgreSQL persistence implementation handling registry CAS, WAL deltas, and common lookups."""

    owned_tables: tuple[str, ...] = ()

    def __init__(self, dsn: str | None = None, *, measure_wal: bool = True) -> None:
        self.dsn = dsn
        self.measure_wal = measure_wal
        self._conn: psycopg.Connection | None = None

    def conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = connect_pg(self.dsn, autocommit=False)
        return self._conn

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
        self._conn = None

    def _wal_now(self) -> int:
        if not self.measure_wal:
            return 0
        try:
            return get_wal_bytes(self.conn())
        except Exception:
            return 0

    def _now_ts(self, created_at: str | None) -> str:
        if created_at:
            return created_at
        return dt.datetime.now(dt.timezone.utc).isoformat()

    def _register_graph(
        self,
        cur: psycopg.Cursor,
        graph_id: str,
        org_id: str,
        project_id: str,
        name: str,
        state_hash: str,
        node_count: int,
        edge_count: int,
        *,
        parent_graph_id: str | None = None,
        branched_from_rev: int | None = None,
        ts_iso: str,
    ) -> None:
        cur.execute(
            """
            INSERT INTO gb02_graphs (
                variant_id, graph_id, org_id, project_id, name,
                current_revision, graph_revision, latest_hash,
                parent_graph_id, branched_from_rev, node_count, edge_count,
                created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, 1, 1, %s, %s, %s, %s, %s, %s::timestamptz, %s::timestamptz)
            ON CONFLICT (variant_id, graph_id) DO UPDATE SET
                current_revision = 1,
                graph_revision = 1,
                latest_hash = EXCLUDED.latest_hash,
                node_count = EXCLUDED.node_count,
                edge_count = EXCLUDED.edge_count,
                updated_at = EXCLUDED.updated_at
            """,
            (
                self.variant_id,
                graph_id,
                org_id,
                project_id,
                name,
                state_hash,
                parent_graph_id,
                branched_from_rev,
                node_count,
                edge_count,
                ts_iso,
                ts_iso,
            ),
        )

    def _cas_advance_revision(
        self,
        cur: psycopg.Cursor,
        graph_id: str,
        expected_revision: int,
        new_hash: str,
        node_count: int,
        edge_count: int,
        ts_iso: str,
        *,
        pessimistic_lock: bool = False,
    ) -> tuple[int, str]:
        """Optimistically (or pessimistically) advance `current_revision` and return `(new_rev, prev_hash)`."""
        if pessimistic_lock:
            cur.execute(
                "SELECT current_revision, latest_hash FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s FOR UPDATE",
                (self.variant_id, graph_id),
            )
            row = cur.fetchone()
            if row is None:
                raise GraphNotFoundError(f"Graph not found: {graph_id}")
            if int(row[0]) != int(expected_revision):
                raise RevisionConflictError(
                    f"Revision conflict for {graph_id}: expected {expected_revision}, actual {row[0]}"
                )
            prev_hash = str(row[1])
            new_rev = expected_revision + 1
            cur.execute(
                """
                UPDATE gb02_graphs
                SET current_revision = %s, latest_hash = %s, node_count = %s, edge_count = %s, updated_at = %s::timestamptz
                WHERE variant_id = %s AND graph_id = %s
                """,
                (new_rev, new_hash, node_count, edge_count, ts_iso, self.variant_id, graph_id),
            )
            return new_rev, prev_hash

        cur.execute(
            "SELECT current_revision, latest_hash FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s",
            (self.variant_id, graph_id),
        )
        row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"Graph not found: {graph_id}")
        prev_hash = str(row[1])
        new_rev = expected_revision + 1
        cur.execute(
            """
            UPDATE gb02_graphs
            SET current_revision = %s, latest_hash = %s, node_count = %s, edge_count = %s, updated_at = %s::timestamptz
            WHERE variant_id = %s AND graph_id = %s AND current_revision = %s
            """,
            (new_rev, new_hash, node_count, edge_count, ts_iso, self.variant_id, graph_id, expected_revision),
        )
        if cur.rowcount != 1:
            raise RevisionConflictError(
                f"CAS conflict for {graph_id}: expected_revision={expected_revision}"
            )
        return new_rev, prev_hash

    def get_current_revision_number(self, graph_id: str) -> int:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT current_revision FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s",
                (self.variant_id, graph_id),
            )
            row = cur.fetchone()
            if row is None:
                raise GraphNotFoundError(f"Graph not found: {graph_id}")
            return int(row[0])

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        rev = self.get_current_revision_number(graph_id)
        return self.get_revision(graph_id, rev)

    def get_component(
        self, graph_id: str, node_id: str, *, revision: int | None = None
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        t0 = time.perf_counter()
        target_rev = revision if revision is not None else self.get_current_revision_number(graph_id)
        g, rm = self.get_revision(graph_id, target_rev)
        found = next((n for n in g["nodes"] if n["id"] == node_id), None)
        rm.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        return found, rm

    def get_subgraph(
        self,
        graph_id: str,
        root_ids: list[str],
        *,
        max_depth: int = 2,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        target_rev = revision if revision is not None else self.get_current_revision_number(graph_id)
        g, rm = self.get_revision(graph_id, target_rev)
        t_rec = time.perf_counter()
        sub = extract_subgraph_in_memory(g["nodes"], g["edges"], root_ids, max_depth=max_depth)
        rm.reconstruct_ms = round(rm.reconstruct_ms + (time.perf_counter() - t_rec) * 1000.0, 4)
        rm.total_ms = round((time.perf_counter() - t0) * 1000.0, 4)
        rm.node_count = len(sub["nodes"])
        rm.edge_count = len(sub["edges"])
        rm.state_hash = sub["state_hash"]
        return sub, rm

    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        src_rev = at_revision if at_revision is not None else self.get_current_revision_number(source_graph_id)
        state, _ = self.get_revision(source_graph_id, src_rev)
        cloned = {
            "graph_id": target_graph_id,
            "org_id": state.get("org_id", "org-001"),
            "project_id": state.get("project_id", "proj-001"),
            "nodes": copy.deepcopy(state["nodes"]),
            "edges": copy.deepcopy(state["edges"]),
            "state_hash": state["state_hash"],
            "parent_graph_id": source_graph_id,
            "branched_from_rev": src_rev,
        }
        cm = self.create_graph(cloned)
        with self.conn().cursor() as cur:
            cur.execute(
                "UPDATE gb02_graphs SET parent_graph_id = %s, branched_from_rev = %s WHERE variant_id = %s AND graph_id = %s",
                (source_graph_id, src_rev, self.variant_id, target_graph_id),
            )
        self.conn().commit()
        return cm

    def storage_footprint(self) -> dict[str, Any]:
        sizes = get_relation_sizes(self.conn(), list(self.owned_tables))
        return {
            "variant_id": self.variant_id,
            "pg_total_bytes": sizes["total_bytes"],
            "pg_table_bytes": sizes["table_bytes"],
            "pg_index_bytes": sizes["index_bytes"],
            "pg_toast_bytes": sizes["toast_bytes"],
            "external_bytes": 0,
            "combined_bytes": sizes["total_bytes"],
            "per_table": sizes["per_table"],
        }

    def clear_variant_data(self) -> None:
        conn = self.conn()
        with conn.cursor() as cur:
            for tbl in self.owned_tables:
                cur.execute(f"TRUNCATE TABLE {tbl} RESTART IDENTITY CASCADE")
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s", (self.variant_id,))
        conn.commit()
