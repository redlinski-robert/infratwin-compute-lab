"""P10: PostgreSQL + Neo4j Reference Architecture faithfully mirroring `infratwin-studio`.

Exact architectural fidelity to `infratwin-studio/backend`:
- PostgreSQL 17 is the authoritative source of truth:
  - `p10_components` & `p10_relationships`: current relational state (updated via incremental diff)
  - `p10_snapshots`: full JSONB snapshots per revision (matching `snapshots` table)
  - `p10_outbox`: transactional outbox row emitted inside the same PG commit
- Neo4j 5.26 holds ONLY the latest revision projection (`:TwinProjection`, `:Component`, `[:RELATES_TO]`):
  - Synchronized from PG via `sync_outbox_to_neo4j()` (matching `graph_worker.py:process_one`)
  - Does not fabricate nonexistent Neo4j revision history; historical revisions come from PostgreSQL.
  - Accounts for BOTH databases' disk/RAM footprint, outbox sync lag, and full Neo4j projection rebuild RTO.
"""
from __future__ import annotations

import json
import os
import time
from typing import Any

try:
    from neo4j import GraphDatabase
except ImportError:  # pragma: no cover
    GraphDatabase = None

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from snapshot_strategies.codec import encode_json_bytes
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.postgres.pg_base import PostgresStoreBase


class P10PgNeo4jReferenceStore(PostgresStoreBase):
    """P10: Faithful InfraTwin Studio reference architecture (PostgreSQL + Outbox + Neo4j Projection)."""

    variant_id = "P10"
    variant_label = "PostgreSQL + Neo4j Reference (InfraTwin Studio)"
    owned_tables = ("p10_components", "p10_relationships", "p10_snapshots", "p10_outbox")

    def __init__(
        self,
        dsn: str | None = None,
        *,
        neo4j_uri: str | None = None,
        neo4j_user: str | None = None,
        neo4j_password: str | None = None,
        sync_immediately: bool = True,
        measure_wal: bool = True,
    ) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.neo4j_uri = neo4j_uri or os.environ.get("GB02_NEO4J_URI", "bolt://neo4j:7687")
        self.neo4j_user = neo4j_user or os.environ.get("GB02_NEO4J_USER", "neo4j")
        self.neo4j_password = neo4j_password or os.environ.get("GB02_NEO4J_PASSWORD", "gb02benchpass")
        self.sync_immediately = sync_immediately
        self._driver = None
        self._neo4j_schema_ready = False

    def neo4j_driver(self):
        if self._driver is None:
            self._driver = GraphDatabase.driver(
                self.neo4j_uri,
                auth=(self.neo4j_user, self.neo4j_password),
                max_connection_pool_size=32,
                connection_timeout=10.0,
            )
        return self._driver

    def close(self) -> None:
        super().close()
        if self._driver is not None:
            self._driver.close()
            self._driver = None

    def init_neo4j_schema(self) -> None:
        if self._neo4j_schema_ready:
            return
        drv = self.neo4j_driver()
        with drv.session() as sess:
            sess.run(
                "CREATE CONSTRAINT gb02_twin_proj IF NOT EXISTS FOR (p:GB02TwinProjection) REQUIRE p.graph_id IS UNIQUE"
            ).consume()
            sess.run(
                "CREATE CONSTRAINT gb02_comp_id IF NOT EXISTS FOR (n:GB02Component) REQUIRE (n.graph_id, n.id) IS UNIQUE"
            ).consume()
        self._neo4j_schema_ready = True

    def _project_to_neo4j(self, graph_id: str, revision: int, nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> float:
        """Mirror `infratwin-studio/backend/app/persistence/neo4j_graph.py:project`."""
        self.init_neo4j_schema()
        t0 = time.perf_counter()
        sync_marker = f"rev:{revision}:{int(t0 * 1e6)}"
        n_rows = [
            {
                "id": n["id"],
                "name": n["name"],
                "type_key": n["type_key"],
                "layer": n["layer"],
                "parent_id": n["parent_id"],
                "properties_json": json.dumps(n["properties"], sort_keys=True, separators=(",", ":")),
            }
            for n in nodes
        ]
        e_rows = [
            {
                "id": e["id"],
                "source": e["source"],
                "target": e["target"],
                "rel_type": e["rel_type"],
                "propagates_availability": bool(e["propagates_availability"]),
                "properties_json": json.dumps(e["properties"], sort_keys=True, separators=(",", ":")),
            }
            for e in edges
        ]
        active_ids = [n["id"] for n in nodes]
        batch = 1500

        def _tx(tx):
            tx.run(
                "MERGE (p:GB02TwinProjection {graph_id: $gid}) SET p.revision = $rev, p._marker = $mk",
                gid=graph_id,
                rev=revision,
                mk=sync_marker,
            ).consume()
            for i in range(0, len(n_rows), batch):
                tx.run(
                    """
                    UNWIND $rows AS row
                    MERGE (n:GB02Component {graph_id: $gid, id: row.id})
                    SET n.name = row.name, n.type_key = row.type_key, n.layer = row.layer,
                        n.parent_id = row.parent_id, n.properties_json = row.properties_json,
                        n.projected_revision = $rev
                    """,
                    gid=graph_id,
                    rev=revision,
                    rows=n_rows[i : i + batch],
                ).consume()
            tx.run(
                "MATCH (n:GB02Component {graph_id: $gid}) WHERE NOT n.id IN $ids DETACH DELETE n",
                gid=graph_id,
                ids=active_ids,
            ).consume()
            for i in range(0, len(e_rows), batch):
                tx.run(
                    """
                    UNWIND $rows AS row
                    MATCH (a:GB02Component {graph_id: $gid, id: row.source}),
                          (b:GB02Component {graph_id: $gid, id: row.target})
                    MERGE (a)-[r:GB02_RELATES_TO {id: row.id}]->(b)
                    SET r.rel_type = row.rel_type,
                        r.propagates_availability = row.propagates_availability,
                        r.properties_json = row.properties_json,
                        r._sync_marker = $mk
                    """,
                    gid=graph_id,
                    mk=sync_marker,
                    rows=e_rows[i : i + batch],
                ).consume()
            tx.run(
                "MATCH (a:GB02Component {graph_id: $gid})-[r:GB02_RELATES_TO]->(b:GB02Component {graph_id: $gid}) "
                "WHERE coalesce(r._sync_marker, '') <> $mk DELETE r",
                gid=graph_id,
                mk=sync_marker,
            ).consume()

        with self.neo4j_driver().session() as sess:
            sess.execute_write(_tx)
        return (time.perf_counter() - t0) * 1000.0

    def sync_outbox_to_neo4j(self, graph_id: str) -> dict[str, Any]:
        """Process pending outbox entries for `graph_id` exactly like InfraTwin's `graph-worker`."""
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT current_revision FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s",
                (self.variant_id, graph_id),
            )
            row = cur.fetchone()
            if row is None:
                raise GraphNotFoundError(f"P10 graph not found: {graph_id}")
            rev = int(row[0])
            cur.execute(
                "SELECT id, name, type_key, layer, parent_id, properties FROM p10_components WHERE graph_id = %s ORDER BY id",
                (graph_id,),
            )
            nodes = [
                {"id": r[0], "name": r[1], "type_key": r[2], "layer": r[3], "parent_id": r[4], "properties": r[5]}
                for r in cur.fetchall()
            ]
            cur.execute(
                "SELECT id, source, target, rel_type, propagates_availability, properties FROM p10_relationships WHERE graph_id = %s ORDER BY id",
                (graph_id,),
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
        neo_ms = self._project_to_neo4j(graph_id, rev, nodes, edges)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE gb02_graphs SET graph_revision = %s WHERE variant_id = %s AND graph_id = %s",
                (rev, self.variant_id, graph_id),
            )
            cur.execute(
                "UPDATE p10_outbox SET status = 'done', processed_at = now() WHERE graph_id = %s AND revision <= %s AND status = 'pending'",
                (graph_id, rev),
            )
        conn.commit()
        return {
            "graph_id": graph_id,
            "projected_revision": rev,
            "neo4j_project_ms": round(neo_ms, 4),
            "total_sync_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def _batched_wipe_neo4j(self) -> None:
        """Delete all GB02 nodes/projections in bounded 2000-node transactions to avoid Neo4j transaction OOM."""
        with self.neo4j_driver().session() as sess:
            while True:
                rec = sess.run(
                    "MATCH (n:GB02Component) WITH n LIMIT 2000 DETACH DELETE n RETURN count(*) AS c"
                ).single()
                if not rec or int(rec["c"]) == 0:
                    break
            while True:
                rec = sess.run(
                    "MATCH (p:GB02TwinProjection) WITH p LIMIT 2000 DETACH DELETE p RETURN count(*) AS c"
                ).single()
                if not rec or int(rec["c"]) == 0:
                    break

    def rebuild_all_neo4j_projections(self) -> dict[str, Any]:
        """Wipe Neo4j projection completely and rebuild every P10 graph from PostgreSQL (Stage VIII RTO)."""
        t0 = time.perf_counter()
        self.init_neo4j_schema()
        self._batched_wipe_neo4j()
        with self.conn().cursor() as cur:
            cur.execute("SELECT graph_id FROM gb02_graphs WHERE variant_id = %s ORDER BY graph_id", (self.variant_id,))
            gids = [r[0] for r in cur.fetchall()]
        rebuilt = 0
        for gid in gids:
            self.sync_outbox_to_neo4j(gid)
            rebuilt += 1
        return {"rebuilt_graphs": rebuilt, "rebuild_rto_ms": round((time.perf_counter() - t0) * 1000.0, 4)}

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

        raw_json, ser_ms = encode_json_bytes({"nodes": nodes, "edges": edges})
        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p10_relationships WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p10_components WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p10_snapshots WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p10_outbox WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                "UPDATE gb02_graphs SET graph_revision = 0 WHERE variant_id = %s AND graph_id = %s",
                (self.variant_id, gid),
            )
            if nodes:
                with cur.copy("COPY p10_components (graph_id, id, name, type_key, layer, parent_id, properties) FROM STDIN") as cp:
                    for n in nodes:
                        cp.write_row((gid, n["id"], n["name"], n["type_key"], n["layer"], n["parent_id"], json.dumps(n["properties"])))
            if edges:
                with cur.copy("COPY p10_relationships (graph_id, id, source, target, rel_type, propagates_availability, properties) FROM STDIN") as cp:
                    for e in edges:
                        cp.write_row((gid, e["id"], e["source"], e["target"], e["rel_type"], bool(e["propagates_availability"]), json.dumps(e["properties"])))
            cur.execute(
                "INSERT INTO p10_snapshots (graph_id, revision, state_hash, node_count, edge_count, payload, created_at) VALUES (%s, 1, %s, %s, %s, %s::jsonb, %s::timestamptz)",
                (gid, sh, len(nodes), len(edges), raw_json.decode("utf-8"), ts),
            )
            cur.execute("INSERT INTO p10_outbox (graph_id, revision, status) VALUES (%s, 1, 'pending')", (gid,))
        conn.commit()
        pg_ms = (time.perf_counter() - t_db0) * 1000.0

        sync_ms = 0.0
        if self.sync_immediately:
            sres = self.sync_outbox_to_neo4j(gid)
            sync_ms = sres["total_sync_ms"]

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(pg_ms, 4),
            serialize_ms=round(ser_ms, 4), sync_projection_ms=round(sync_ms, 4),
            raw_bytes=len(raw_json), stored_bytes=len(raw_json),
            wal_bytes_delta=max(0, self._wal_now() - wal0),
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
        nodes = [normalize_node(n) for n in new_nodes]
        edges = [normalize_edge(e) for e in new_edges]
        sh = compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        raw_json, ser_ms = encode_json_bytes({"nodes": nodes, "edges": edges})
        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                if not is_noop:
                    cur.execute("DELETE FROM p10_relationships WHERE graph_id = %s", (graph_id,))
                    cur.execute("DELETE FROM p10_components WHERE graph_id = %s", (graph_id,))
                    if nodes:
                        with cur.copy("COPY p10_components (graph_id, id, name, type_key, layer, parent_id, properties) FROM STDIN") as cp:
                            for n in nodes:
                                cp.write_row((graph_id, n["id"], n["name"], n["type_key"], n["layer"], n["parent_id"], json.dumps(n["properties"])))
                    if edges:
                        with cur.copy("COPY p10_relationships (graph_id, id, source, target, rel_type, propagates_availability, properties) FROM STDIN") as cp:
                            for e in edges:
                                cp.write_row((graph_id, e["id"], e["source"], e["target"], e["rel_type"], bool(e["propagates_availability"]), json.dumps(e["properties"])))
                    cur.execute("INSERT INTO p10_outbox (graph_id, revision, status) VALUES (%s, %s, 'pending')", (graph_id, new_rev))
                cur.execute(
                    "INSERT INTO p10_snapshots (graph_id, revision, state_hash, node_count, edge_count, payload, created_at) VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::timestamptz)",
                    (graph_id, new_rev, sh, len(nodes), len(edges), raw_json.decode("utf-8"), ts),
                )
            conn.commit()
            pg_ms = (time.perf_counter() - t_db0) * 1000.0
        except Exception:
            conn.rollback()
            raise

        sync_ms = 0.0
        if self.sync_immediately and not is_noop:
            sres = self.sync_outbox_to_neo4j(graph_id)
            sync_ms = sres["total_sync_ms"]
        elif is_noop:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE gb02_graphs SET graph_revision = %s WHERE variant_id = %s AND graph_id = %s",
                    (new_rev, self.variant_id, graph_id),
                )
            conn.commit()

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh,
            kind="noop" if is_noop else "snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(pg_ms, 4),
            serialize_ms=round(ser_ms, 4), sync_projection_ms=round(sync_ms, 4),
            raw_bytes=len(raw_json), stored_bytes=len(raw_json),
            wal_bytes_delta=max(0, self._wal_now() - wal0), is_noop=is_noop,
        )

    def get_latest_from_neo4j(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        """Read projected latest graph directly from Neo4j (mirrors `GET /twins/{id}/graph`)."""
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.neo4j_driver().session() as sess:
            meta = sess.run(
                "MATCH (p:GB02TwinProjection {graph_id: $gid}) RETURN p.revision AS rev", gid=graph_id
            ).single()
            if meta is None:
                raise GraphNotFoundError(f"Neo4j projection not found for {graph_id}")
            rev = int(meta["rev"])
            nodes = [
                {
                    "id": r["id"],
                    "name": r["name"],
                    "type_key": r["type_key"],
                    "layer": r["layer"],
                    "parent_id": r["parent_id"],
                    "properties": json.loads(r["properties_json"] or "{}"),
                }
                for r in sess.run(
                    "MATCH (n:GB02Component {graph_id: $gid}) RETURN n.id AS id, n.name AS name, n.type_key AS type_key, n.layer AS layer, n.parent_id AS parent_id, n.properties_json AS properties_json ORDER BY n.id",
                    gid=graph_id,
                )
            ]
            edges = [
                {
                    "id": r["id"],
                    "source": r["source"],
                    "target": r["target"],
                    "rel_type": r["rel_type"],
                    "propagates_availability": bool(r["propagates_availability"]),
                    "properties": json.loads(r["properties_json"] or "{}"),
                }
                for r in sess.run(
                    "MATCH (a:GB02Component {graph_id: $gid})-[r:GB02_RELATES_TO]->(b:GB02Component {graph_id: $gid}) RETURN r.id AS id, a.id AS source, b.id AS target, r.rel_type AS rel_type, r.propagates_availability AS propagates_availability, r.properties_json AS properties_json ORDER BY r.id",
                    gid=graph_id,
                )
            ]
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        sh = compute_graph_state_hash(nodes, edges)
        return (
            {"graph_id": graph_id, "revision": rev, "nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=rev, state_hash=sh,
                node_count=len(nodes), edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                chain_length=1, storage_tier="neo4j_projection",
            ),
        )

    def query_blast_radius_neo4j(self, graph_id: str, node_id: str, max_depth: int = 4) -> dict[str, Any]:
        """Execute upstream blast radius query directly in Neo4j (mirrors `/impact` endpoint)."""
        t0 = time.perf_counter()
        with self.neo4j_driver().session() as sess:
            recs = list(
                sess.run(
                    f"""
                    MATCH p = (src:GB02Component {{graph_id: $gid}})-[r:GB02_RELATES_TO*1..{int(max_depth)}]->(tgt:GB02Component {{graph_id: $gid, id: $nid}})
                    WHERE ALL(rel IN r WHERE rel.propagates_availability = true) AND src.id <> $nid
                    RETURN src.id AS impacted_id, min(length(p)) AS dist
                    ORDER BY dist ASC, impacted_id ASC
                    """,
                    gid=graph_id,
                    nid=node_id,
                )
            )
        impacted = {str(r["impacted_id"]): int(r["dist"]) for r in recs}
        return {"impacted": impacted, "count": len(impacted), "neo4j_ms": round((time.perf_counter() - t0) * 1000.0, 4)}

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        """Historical revisions ALWAYS come from PostgreSQL `p10_snapshots` (Neo4j has no history)."""
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT state_hash, payload FROM p10_snapshots WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            row = cur.fetchone()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        if row is None:
            raise GraphNotFoundError(f"P10 snapshot not found: {graph_id}@{revision}")
        payload = row[1]
        nodes = payload["nodes"]
        edges = payload["edges"]
        sh = str(row[0])
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=sh,
                node_count=len(nodes), edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                chain_length=1, storage_tier="pg_snapshot_history",
            ),
        )

    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        return self.get_latest_from_neo4j(graph_id)

    def get_component(
        self, graph_id: str, node_id: str, *, revision: int | None = None
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        if revision is not None:
            return super().get_component(graph_id, node_id, revision=revision)
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.neo4j_driver().session() as sess:
            rec = sess.run(
                "MATCH (n:GB02Component {graph_id: $gid, id: $nid}) RETURN n.id AS id, n.name AS name, n.type_key AS type_key, n.layer AS layer, n.parent_id AS parent_id, n.properties_json AS properties_json",
                gid=graph_id,
                nid=node_id,
            ).single()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        node = (
            {
                "id": rec["id"],
                "name": rec["name"],
                "type_key": rec["type_key"],
                "layer": rec["layer"],
                "parent_id": rec["parent_id"],
                "properties": json.loads(rec["properties_json"] or "{}"),
            }
            if rec
            else None
        )
        return (
            node,
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=self.get_current_revision_number(graph_id),
                state_hash="", node_count=1 if node else 0, edge_count=0,
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                storage_tier="neo4j_projection",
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
        if revision is not None:
            return super().get_subgraph(graph_id, root_ids, max_depth=max_depth, revision=revision)
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.neo4j_driver().session() as sess:
            n_recs = list(
                sess.run(
                    f"""
                    MATCH (root:GB02Component {{graph_id: $gid}}) WHERE root.id IN $roots
                    OPTIONAL MATCH (root)-[:GB02_RELATES_TO*0..{int(max_depth)}]-(nbr:GB02Component {{graph_id: $gid}})
                    WITH collect(DISTINCT root) + collect(DISTINCT nbr) AS ns
                    UNWIND ns AS n
                    WITH DISTINCT n WHERE n IS NOT NULL
                    RETURN n.id AS id, n.name AS name, n.type_key AS type_key, n.layer AS layer, n.parent_id AS parent_id, n.properties_json AS properties_json
                    ORDER BY n.id
                    """,
                    gid=graph_id,
                    roots=root_ids,
                )
            )
            nodes = [
                {
                    "id": r["id"],
                    "name": r["name"],
                    "type_key": r["type_key"],
                    "layer": r["layer"],
                    "parent_id": r["parent_id"],
                    "properties": json.loads(r["properties_json"] or "{}"),
                }
                for r in n_recs
            ]
            nids = [n["id"] for n in nodes]
            edges = []
            if nids:
                e_recs = list(
                    sess.run(
                        """
                        MATCH (a:GB02Component {graph_id: $gid})-[r:GB02_RELATES_TO]->(b:GB02Component {graph_id: $gid})
                        WHERE a.id IN $nids AND b.id IN $nids
                        RETURN r.id AS id, a.id AS source, b.id AS target, r.rel_type AS rel_type, r.propagates_availability AS propagates_availability, r.properties_json AS properties_json
                        ORDER BY r.id
                        """,
                        gid=graph_id,
                        nids=nids,
                    )
                )
                edges = [
                    {
                        "id": r["id"],
                        "source": r["source"],
                        "target": r["target"],
                        "rel_type": r["rel_type"],
                        "propagates_availability": bool(r["propagates_availability"]),
                        "properties": json.loads(r["properties_json"] or "{}"),
                    }
                    for r in e_recs
                ]
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        sh = compute_graph_state_hash(nodes, edges)
        return (
            {"nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=self.get_current_revision_number(graph_id),
                state_hash=sh, node_count=len(nodes), edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                storage_tier="neo4j_projection",
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p10_snapshots WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P10 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def neo4j_telemetry(self) -> dict[str, Any]:
        """Collect Neo4j store & node/rel counts via Cypher / JMX."""
        info: dict[str, Any] = {"neo4j_nodes": 0, "neo4j_rels": 0, "neo4j_store_bytes": 0, "neo4j_heap_used_bytes": 0}
        try:
            with self.neo4j_driver().session() as sess:
                c = sess.run(
                    "MATCH (n:GB02Component) OPTIONAL MATCH (n)-[r:GB02_RELATES_TO]->() RETURN count(DISTINCT n) AS nc, count(r) AS rc"
                ).single()
                if c:
                    info["neo4j_nodes"] = int(c["nc"] or 0)
                    info["neo4j_rels"] = int(c["rc"] or 0)
                try:
                    for rec in sess.run("CALL dbms.queryJmx('org.neo4j:instance=kernel#0,name=Store sizes') YIELD attributes RETURN attributes"):
                        attrs = rec["attributes"]
                        if "TotalStoreSize" in attrs:
                            info["neo4j_store_bytes"] = int(attrs["TotalStoreSize"].get("value", 0))
                except Exception:
                    pass
                try:
                    for rec in sess.run("CALL dbms.queryJmx('java.lang:type=Memory') YIELD attributes RETURN attributes"):
                        attrs = rec["attributes"]
                        hm = attrs.get("HeapMemoryUsage", {}).get("value", {})
                        if isinstance(hm, dict) and "used" in hm:
                            info["neo4j_heap_used_bytes"] = int(hm["used"])
                except Exception:
                    pass
        except Exception as exc:
            info["error"] = str(exc)
        return info

    def storage_footprint(self) -> dict[str, Any]:
        fp = super().storage_footprint()
        nt = self.neo4j_telemetry()
        fp["neo4j"] = nt
        fp["external_bytes"] = int(nt.get("neo4j_store_bytes", 0))
        fp["combined_bytes"] = fp["pg_total_bytes"] + fp["external_bytes"]
        return fp

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p10_relationships WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p10_components WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p10_snapshots WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p10_outbox WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        try:
            with self.neo4j_driver().session() as sess:
                sess.run("MATCH (n:GB02Component {graph_id: $gid}) DETACH DELETE n", gid=graph_id).consume()
                sess.run("MATCH (p:GB02TwinProjection {graph_id: $gid}) DETACH DELETE p", gid=graph_id).consume()
        except Exception:
            pass
        return round((time.perf_counter() - t0) * 1000.0, 4)

    def clear_variant_data(self) -> None:
        super().clear_variant_data()
        try:
            self._batched_wipe_neo4j()
        except Exception:
            pass
