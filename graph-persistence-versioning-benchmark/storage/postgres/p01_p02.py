"""P01 (PostgreSQL Full JSONB Snapshots) and P02 (PostgreSQL Full Binary Compressed Snapshots)."""
from __future__ import annotations

import time
from typing import Any

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from snapshot_strategies.codec import (
    decode_binary_compressed,
    encode_binary_compressed,
    encode_json_bytes,
)
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.postgres.pg_base import PostgresStoreBase


class P01JsonbSnapshotStore(PostgresStoreBase):
    """P01: Full graph JSONB snapshot per revision (mirrors current InfraTwin Studio `snapshots`)."""

    variant_id = "P01"
    variant_label = "PostgreSQL Full JSONB Snapshots"
    owned_tables = ("p01_snapshots",)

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

        payload_obj = {"nodes": nodes, "edges": edges}
        raw_json, ser_ms = encode_json_bytes(payload_obj)
        json_str = raw_json.decode("utf-8")

        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p01_snapshots WHERE graph_id = %s", (gid,))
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
                """
                INSERT INTO p01_snapshots
                    (graph_id, revision, state_hash, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                VALUES (%s, 1, %s, %s, %s, FALSE, %s::jsonb, NULL, %s::timestamptz)
                """,
                (gid, sh, len(nodes), len(edges), json_str, ts),
            )
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=gid,
            revision=1,
            state_hash=sh,
            kind="snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=len(raw_json),
            stored_bytes=len(raw_json),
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
        nodes = [normalize_node(n) for n in new_nodes]
        edges = [normalize_edge(e) for e in new_edges]
        sh = compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                if is_noop:
                    cur.execute(
                        "SELECT COALESCE(ref_revision, revision) FROM p01_snapshots WHERE graph_id = %s AND revision = %s",
                        (graph_id, expected_revision),
                    )
                    ref_r = int(cur.fetchone()[0])
                    cur.execute(
                        """
                        INSERT INTO p01_snapshots
                            (graph_id, revision, state_hash, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                        VALUES (%s, %s, %s, %s, %s, TRUE, NULL, %s, %s::timestamptz)
                        """,
                        (graph_id, new_rev, sh, len(nodes), len(edges), ref_r, ts),
                    )
                    ser_ms = 0.0
                    raw_b = 0
                else:
                    raw_json, ser_ms = encode_json_bytes({"nodes": nodes, "edges": edges})
                    raw_b = len(raw_json)
                    cur.execute(
                        """
                        INSERT INTO p01_snapshots
                            (graph_id, revision, state_hash, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                        VALUES (%s, %s, %s, %s, %s, FALSE, %s::jsonb, NULL, %s::timestamptz)
                        """,
                        (graph_id, new_rev, sh, len(nodes), len(edges), raw_json.decode("utf-8"), ts),
                    )
            conn.commit()
            db_ms = (time.perf_counter() - t_db0) * 1000.0 - ser_ms
        except Exception:
            conn.rollback()
            raise

        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=new_rev,
            state_hash=sh,
            kind="noop" if is_noop else "snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(max(0.0, db_ms), 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b,
            stored_bytes=raw_b,
            wal_bytes_delta=wal_delta,
            is_noop=is_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                """
                SELECT s.state_hash, s.is_noop, s.ref_revision,
                       COALESCE(s.payload, r.payload) AS eff_payload
                FROM p01_snapshots s
                LEFT JOIN p01_snapshots r ON r.graph_id = s.graph_id AND r.revision = s.ref_revision
                WHERE s.graph_id = %s AND s.revision = %s
                """,
                (graph_id, revision),
            )
            row = cur.fetchone()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        if row is None or row[3] is None:
            raise GraphNotFoundError(f"P01 revision not found: {graph_id}@{revision}")
        payload = row[3]
        nodes = payload["nodes"]
        edges = payload["edges"]
        sh = str(row[0])
        total_ms = (time.perf_counter() - t0) * 1000.0
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id,
                graph_id=graph_id,
                revision=revision,
                state_hash=sh,
                node_count=len(nodes),
                edge_count=len(edges),
                total_ms=round(total_ms, 4),
                db_ms=round(db_ms, 4),
                chain_length=1,
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p01_snapshots WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P01 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p01_snapshots WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)


class P02BinaryCompressedStore(PostgresStoreBase):
    """P02: Full canonical msgpack+zlib binary snapshot per revision in BYTEA."""

    variant_id = "P02"
    variant_label = "PostgreSQL Binary Compressed Snapshots (msgpack+zlib)"
    owned_tables = ("p02_snapshots",)

    def __init__(self, dsn: str | None = None, *, compression_level: int = 6, measure_wal: bool = True) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.compression_level = compression_level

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

        comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=self.compression_level)

        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p02_snapshots WHERE graph_id = %s", (gid,))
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
                """
                INSERT INTO p02_snapshots
                    (graph_id, revision, state_hash, codec, raw_bytes, stored_bytes, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                VALUES (%s, 1, %s, 'msgpack+zlib', %s, %s, %s, %s, FALSE, %s, NULL, %s::timestamptz)
                """,
                (gid, sh, raw_b, len(comp), len(nodes), len(edges), comp, ts),
            )
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=gid,
            revision=1,
            state_hash=sh,
            kind="snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b,
            stored_bytes=len(comp),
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
        nodes = [normalize_node(n) for n in new_nodes]
        edges = [normalize_edge(e) for e in new_edges]
        sh = compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                if is_noop:
                    cur.execute(
                        "SELECT COALESCE(ref_revision, revision) FROM p02_snapshots WHERE graph_id = %s AND revision = %s",
                        (graph_id, expected_revision),
                    )
                    ref_r = int(cur.fetchone()[0])
                    cur.execute(
                        """
                        INSERT INTO p02_snapshots
                            (graph_id, revision, state_hash, codec, raw_bytes, stored_bytes, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                        VALUES (%s, %s, %s, 'msgpack+zlib', 0, 0, %s, %s, TRUE, NULL, %s, %s::timestamptz)
                        """,
                        (graph_id, new_rev, sh, len(nodes), len(edges), ref_r, ts),
                    )
                    ser_ms = 0.0
                    raw_b = 0
                    stored_b = 0
                else:
                    comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=self.compression_level)
                    stored_b = len(comp)
                    cur.execute(
                        """
                        INSERT INTO p02_snapshots
                            (graph_id, revision, state_hash, codec, raw_bytes, stored_bytes, node_count, edge_count, is_noop, payload, ref_revision, created_at)
                        VALUES (%s, %s, %s, 'msgpack+zlib', %s, %s, %s, %s, FALSE, %s, NULL, %s::timestamptz)
                        """,
                        (graph_id, new_rev, sh, raw_b, stored_b, len(nodes), len(edges), comp, ts),
                    )
            conn.commit()
            db_ms = (time.perf_counter() - t_db0) * 1000.0 - ser_ms
        except Exception:
            conn.rollback()
            raise

        wal_delta = max(0, self._wal_now() - wal0)
        return CommitMetrics(
            variant_id=self.variant_id,
            graph_id=graph_id,
            revision=new_rev,
            state_hash=sh,
            kind="noop" if is_noop else "snapshot",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4),
            db_ms=round(max(0.0, db_ms), 4),
            serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b,
            stored_bytes=stored_b,
            wal_bytes_delta=wal_delta,
            is_noop=is_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                """
                SELECT s.state_hash, COALESCE(s.payload, r.payload) AS eff_payload
                FROM p02_snapshots s
                LEFT JOIN p02_snapshots r ON r.graph_id = s.graph_id AND r.revision = s.ref_revision
                WHERE s.graph_id = %s AND s.revision = %s
                """,
                (graph_id, revision),
            )
            row = cur.fetchone()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        if row is None or row[1] is None:
            raise GraphNotFoundError(f"P02 revision not found: {graph_id}@{revision}")
        blob = bytes(row[1])
        obj, deser_ms = decode_binary_compressed(blob)
        nodes = obj["nodes"]
        edges = obj["edges"]
        sh = str(row[0])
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
                deserialize_ms=round(deser_ms, 4),
                chain_length=1,
                bytes_read=len(blob),
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p02_snapshots WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P02 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p02_snapshots WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)
