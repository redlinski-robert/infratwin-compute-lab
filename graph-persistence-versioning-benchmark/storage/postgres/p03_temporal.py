"""P03: PostgreSQL Relational Temporal Versioning (`valid_from_rev`, `valid_to_rev`).

Implements SCD Type 2 half-open intervals `[valid_from_rev, valid_to_rev)` for nodes and edges.
Key capability: direct SQL historical point/subgraph queries at ANY revision R WITHOUT replaying
a delta chain or deserializing the entire graph.
"""
from __future__ import annotations

import json
import time
from typing import Any

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from snapshot_strategies.codec import entity_content_hash
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.postgres.pg_base import PostgresStoreBase


class P03RelationalTemporalStore(PostgresStoreBase):
    """P03: Relational SCD-2 temporal versioning of nodes and edges."""

    variant_id = "P03"
    variant_label = "PostgreSQL Relational Temporal Versioning (valid_from/valid_to)"
    owned_tables = ("p03_revisions", "p03_nodes_hist", "p03_edges_hist")

    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._wal_now()
        gid = graph["graph_id"]
        nodes = [normalize_node(n) for n in graph["nodes"]]
        edges = [normalize_edge(e) for e in graph["edges"]]
        sh = graph.get("state_hash") or compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        t_ser0 = time.perf_counter()
        node_rows = [
            (
                gid,
                n["id"],
                1,
                None,
                n["name"],
                n["type_key"],
                n["layer"],
                n["parent_id"],
                json.dumps(n["properties"], sort_keys=True, separators=(",", ":")),
                entity_content_hash(n),
            )
            for n in nodes
        ]
        edge_rows = [
            (
                gid,
                e["id"],
                1,
                None,
                e["source"],
                e["target"],
                e["rel_type"],
                bool(e["propagates_availability"]),
                json.dumps(e["properties"], sort_keys=True, separators=(",", ":")),
                entity_content_hash(e),
            )
            for e in edges
        ]
        ser_ms = (time.perf_counter() - t_ser0) * 1000.0
        raw_bytes = sum(len(r[8]) for r in node_rows) + sum(len(r[8]) for r in edge_rows)

        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p03_edges_hist WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p03_nodes_hist WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p03_revisions WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur,
                gid,
                org_id or graph.get("org_id", "org-001"),
                project_id or graph.get("project_id", "proj-001"),
                gid,
                sh,
                len(nodes),
                len(edges),
                ts_iso=ts,
            )
            cur.execute(
                "INSERT INTO p03_revisions (graph_id, revision, state_hash, node_count, edge_count, created_at) VALUES (%s, 1, %s, %s, %s, %s::timestamptz)",
                (gid, sh, len(nodes), len(edges), ts),
            )
            if node_rows:
                with cur.copy(
                    "COPY p03_nodes_hist (graph_id, node_id, valid_from_rev, valid_to_rev, name, type_key, layer, parent_id, properties, row_hash) FROM STDIN"
                ) as cp:
                    for row in node_rows:
                        cp.write_row(row)
            if edge_rows:
                with cur.copy(
                    "COPY p03_edges_hist (graph_id, edge_id, valid_from_rev, valid_to_rev, source, target, rel_type, propagates_availability, properties, row_hash) FROM STDIN"
                ) as cp:
                    for row in edge_rows:
                        cp.write_row(row)
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=gid,
            revision=1,
            state_hash=sh,
            kind="temporal",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_bytes,
            stored_bytes=raw_bytes,
            wal_bytes_delta=wal_delta,
        )

    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
        pessimistic_lock: bool = False,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._wal_now()
        nodes = {n["id"]: normalize_node(n) for n in new_nodes}
        edges = {e["id"]: normalize_edge(e) for e in new_edges}
        sh = compute_graph_state_hash(list(nodes.values()), list(edges.values()))
        ts = self._now_ts(created_at)

        conn = self.conn()
        diff_ms = 0.0
        ser_ms = 0.0
        raw_bytes = 0
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                cur.execute(
                    "INSERT INTO p03_revisions (graph_id, revision, state_hash, node_count, edge_count, created_at) VALUES (%s, %s, %s, %s, %s, %s::timestamptz)",
                    (graph_id, new_rev, sh, len(nodes), len(edges), ts),
                )
                if not is_noop:
                    # Fetch current active row hashes (lightweight index-only/partial-index scan)
                    cur.execute(
                        "SELECT node_id, row_hash FROM p03_nodes_hist WHERE graph_id = %s AND valid_to_rev IS NULL",
                        (graph_id,),
                    )
                    cur_node_hashes = {r[0]: r[1] for r in cur.fetchall()}
                    cur.execute(
                        "SELECT edge_id, row_hash FROM p03_edges_hist WHERE graph_id = %s AND valid_to_rev IS NULL",
                        (graph_id,),
                    )
                    cur_edge_hashes = {r[0]: r[1] for r in cur.fetchall()}

                    t_diff0 = time.perf_counter()
                    new_node_hashes = {nid: entity_content_hash(n) for nid, n in nodes.items()}
                    new_edge_hashes = {eid: entity_content_hash(e) for eid, e in edges.items()}

                    close_nids = [
                        nid
                        for nid, old_h in cur_node_hashes.items()
                        if nid not in new_node_hashes or new_node_hashes[nid] != old_h
                    ]
                    insert_nids = [
                        nid
                        for nid, new_h in new_node_hashes.items()
                        if nid not in cur_node_hashes or cur_node_hashes[nid] != new_h
                    ]
                    close_eids = [
                        eid
                        for eid, old_h in cur_edge_hashes.items()
                        if eid not in new_edge_hashes or new_edge_hashes[eid] != old_h
                    ]
                    insert_eids = [
                        eid
                        for eid, new_h in new_edge_hashes.items()
                        if eid not in cur_edge_hashes or cur_edge_hashes[eid] != new_h
                    ]
                    diff_ms = (time.perf_counter() - t_diff0) * 1000.0

                    t_ser0 = time.perf_counter()
                    ins_node_rows = [
                        (
                            graph_id,
                            nid,
                            new_rev,
                            None,
                            nodes[nid]["name"],
                            nodes[nid]["type_key"],
                            nodes[nid]["layer"],
                            nodes[nid]["parent_id"],
                            json.dumps(nodes[nid]["properties"], sort_keys=True, separators=(",", ":")),
                            new_node_hashes[nid],
                        )
                        for nid in insert_nids
                    ]
                    ins_edge_rows = [
                        (
                            graph_id,
                            eid,
                            new_rev,
                            None,
                            edges[eid]["source"],
                            edges[eid]["target"],
                            edges[eid]["rel_type"],
                            bool(edges[eid]["propagates_availability"]),
                            json.dumps(edges[eid]["properties"], sort_keys=True, separators=(",", ":")),
                            new_edge_hashes[eid],
                        )
                        for eid in insert_eids
                    ]
                    ser_ms = (time.perf_counter() - t_ser0) * 1000.0
                    raw_bytes = sum(len(r[8]) for r in ins_node_rows) + sum(len(r[8]) for r in ins_edge_rows)

                    if close_nids:
                        cur.execute(
                            "UPDATE p03_nodes_hist SET valid_to_rev = %s WHERE graph_id = %s AND valid_to_rev IS NULL AND node_id = ANY(%s)",
                            (new_rev, graph_id, close_nids),
                        )
                    if ins_node_rows:
                        with cur.copy(
                            "COPY p03_nodes_hist (graph_id, node_id, valid_from_rev, valid_to_rev, name, type_key, layer, parent_id, properties, row_hash) FROM STDIN"
                        ) as cp:
                            for r in ins_node_rows:
                                cp.write_row(r)
                    if close_eids:
                        cur.execute(
                            "UPDATE p03_edges_hist SET valid_to_rev = %s WHERE graph_id = %s AND valid_to_rev IS NULL AND edge_id = ANY(%s)",
                            (new_rev, graph_id, close_eids),
                        )
                    if ins_edge_rows:
                        with cur.copy(
                            "COPY p03_edges_hist (graph_id, edge_id, valid_from_rev, valid_to_rev, source, target, rel_type, propagates_availability, properties, row_hash) FROM STDIN"
                        ) as cp:
                            for r in ins_edge_rows:
                                cp.write_row(r)
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - diff_ms - ser_ms)
        except Exception:
            conn.rollback()
            raise

        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=new_rev,
            state_hash=sh,
            kind="noop" if is_noop else "temporal",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(db_ms, 4),
            diff_ms=round(diff_ms, 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_bytes,
            stored_bytes=raw_bytes,
            wal_bytes_delta=wal_delta,
            is_noop=is_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT state_hash FROM p03_revisions WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            rev_row = cur.fetchone()
            if rev_row is None:
                raise GraphNotFoundError(f"P03 revision not found: {graph_id}@{revision}")
            sh = str(rev_row[0])
            cur.execute(
                """
                SELECT node_id, name, type_key, layer, parent_id, properties
                FROM p03_nodes_hist
                WHERE graph_id = %s AND valid_from_rev <= %s AND (valid_to_rev IS NULL OR valid_to_rev > %s)
                ORDER BY node_id
                """,
                (graph_id, revision, revision),
            )
            nodes = [
                {
                    "id": r[0],
                    "name": r[1],
                    "type_key": r[2],
                    "layer": r[3],
                    "parent_id": r[4],
                    "properties": r[5],
                }
                for r in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT edge_id, source, target, rel_type, propagates_availability, properties
                FROM p03_edges_hist
                WHERE graph_id = %s AND valid_from_rev <= %s AND (valid_to_rev IS NULL OR valid_to_rev > %s)
                ORDER BY edge_id
                """,
                (graph_id, revision, revision),
            )
            edges = [
                {
                    "id": r[0],
                    "source": r[1],
                    "target": r[2],
                    "rel_type": r[3],
                    "propagates_availability": bool(r[4]),
                    "properties": r[5],
                }
                for r in cur.fetchall()
            ]
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id,
                graph_id=graph_id,
                revision=revision,
                state_hash=sh,
                node_count=len(nodes),
                edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
                db_ms=round(db_ms, 4),
                chain_length=1,
            ),
        )

    def get_component(
        self, graph_id: str, node_id: str, *, revision: int | None = None
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        """Direct historical SQL point lookup WITHOUT full graph reconstruction!"""
        t0 = time.perf_counter()
        target_rev = revision if revision is not None else self.get_current_revision_number(graph_id)
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                """
                SELECT node_id, name, type_key, layer, parent_id, properties
                FROM p03_nodes_hist
                WHERE graph_id = %s AND node_id = %s
                  AND valid_from_rev <= %s AND (valid_to_rev IS NULL OR valid_to_rev > %s)
                LIMIT 1
                """,
                (graph_id, node_id, target_rev, target_rev),
            )
            r = cur.fetchone()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        node = (
            {
                "id": r[0],
                "name": r[1],
                "type_key": r[2],
                "layer": r[3],
                "parent_id": r[4],
                "properties": r[5],
            }
            if r
            else None
        )
        return (
            node,
            ReadMetrics(
                variant_id=self.variant_id,
                graph_id=graph_id,
                revision=target_rev,
                state_hash="",
                node_count=1 if node else 0,
                edge_count=0,
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
                db_ms=round(db_ms, 4),
                chain_length=1,
                extra={"direct_historical_sql": True},
            ),
        )

    def get_subgraph(
        self,
        graph_id: str,
        root_ids: list[str],
        *,
        max_depth: int = 2,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], ReadMetrics]:
        """Direct recursive SQL CTE historical k-hop subgraph WITHOUT reconstructing entire graph!"""
        t0 = time.perf_counter()
        target_rev = revision if revision is not None else self.get_current_revision_number(graph_id)
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                """
                WITH RECURSIVE bfs(node_id, depth) AS (
                    SELECT node_id, 0
                    FROM p03_nodes_hist
                    WHERE graph_id = %s AND node_id = ANY(%s)
                      AND valid_from_rev <= %s AND (valid_to_rev IS NULL OR valid_to_rev > %s)
                    UNION
                    SELECT CASE WHEN e.source = b.node_id THEN e.target ELSE e.source END, b.depth + 1
                    FROM bfs b
                    JOIN p03_edges_hist e
                      ON e.graph_id = %s
                     AND e.valid_from_rev <= %s AND (e.valid_to_rev IS NULL OR e.valid_to_rev > %s)
                     AND (e.source = b.node_id OR e.target = b.node_id)
                    WHERE b.depth < %s
                ),
                uniq AS (SELECT DISTINCT node_id FROM bfs)
                SELECT n.node_id, n.name, n.type_key, n.layer, n.parent_id, n.properties
                FROM p03_nodes_hist n
                JOIN uniq u ON u.node_id = n.node_id
                WHERE n.graph_id = %s AND n.valid_from_rev <= %s AND (n.valid_to_rev IS NULL OR n.valid_to_rev > %s)
                ORDER BY n.node_id
                """,
                (
                    graph_id,
                    root_ids,
                    target_rev,
                    target_rev,
                    graph_id,
                    target_rev,
                    target_rev,
                    max_depth,
                    graph_id,
                    target_rev,
                    target_rev,
                ),
            )
            nodes = [
                {
                    "id": r[0],
                    "name": r[1],
                    "type_key": r[2],
                    "layer": r[3],
                    "parent_id": r[4],
                    "properties": r[5],
                }
                for r in cur.fetchall()
            ]
            nids = [n["id"] for n in nodes]
            edges: list[dict[str, Any]] = []
            if nids:
                cur.execute(
                    """
                    SELECT edge_id, source, target, rel_type, propagates_availability, properties
                    FROM p03_edges_hist
                    WHERE graph_id = %s
                      AND valid_from_rev <= %s AND (valid_to_rev IS NULL OR valid_to_rev > %s)
                      AND source = ANY(%s) AND target = ANY(%s)
                    ORDER BY edge_id
                    """,
                    (graph_id, target_rev, target_rev, nids, nids),
                )
                edges = [
                    {
                        "id": r[0],
                        "source": r[1],
                        "target": r[2],
                        "rel_type": r[3],
                        "propagates_availability": bool(r[4]),
                        "properties": r[5],
                    }
                    for r in cur.fetchall()
                ]
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        sh = compute_graph_state_hash(nodes, edges)
        return (
            {"nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id,
                graph_id=graph_id,
                revision=target_rev,
                state_hash=sh,
                node_count=len(nodes),
                edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
                db_ms=round(db_ms, 4),
                chain_length=1,
                extra={"direct_historical_sql": True},
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p03_revisions WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P03 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p03_edges_hist WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p03_nodes_hist WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p03_revisions WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)
