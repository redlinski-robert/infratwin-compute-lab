"""P04 (Differential Snapshots), P05 (Incremental Snapshots), and P06 (Append-Only Event Log)."""
from __future__ import annotations

import json
import time
from typing import Any

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from generators.revision_generator import (
    apply_delta_to_state,
    apply_events_to_state,
    compute_state_delta,
    delta_to_domain_events,
)
from snapshot_strategies.codec import decode_binary_compressed, encode_binary_compressed
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.postgres.pg_base import PostgresStoreBase


class P04DifferentialStore(PostgresStoreBase):
    """P04: Differential snapshots. Each revision stores the diff relative to the latest anchor snapshot."""

    variant_id = "P04"
    variant_label = "PostgreSQL Differential Snapshots (Diff vs Anchor)"
    owned_tables = ("p04_anchors", "p04_differentials")

    def __init__(self, dsn: str | None = None, *, anchor_interval: int = 100000, measure_wal: bool = True) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.anchor_interval = anchor_interval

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

        comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p04_differentials WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p04_anchors WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                "INSERT INTO p04_anchors (graph_id, revision, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, 1, %s, %s, %s, %s, %s::timestamptz)",
                (gid, sh, raw_b, len(comp), comp, ts),
            )
            cur.execute(
                "INSERT INTO p04_differentials (graph_id, revision, anchor_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, 1, 1, %s, FALSE, 0, 0, NULL, %s::timestamptz)",
                (gid, sh, ts),
            )
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="checkpoint",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4), raw_bytes=raw_b, stored_bytes=len(comp),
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

        conn = self.conn()
        diff_ms = 0.0
        ser_ms = 0.0
        raw_b = 0
        stored_b = 0
        kind = "delta"
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                cur.execute(
                    "SELECT revision, payload FROM p04_anchors WHERE graph_id = %s ORDER BY revision DESC LIMIT 1",
                    (graph_id,),
                )
                arow = cur.fetchone()
                if arow is None:
                    raise GraphNotFoundError(f"P04 anchor missing for {graph_id}")
                anchor_rev = int(arow[0])

                if is_noop:
                    kind = "noop"
                    cur.execute(
                        "SELECT delta_payload, raw_bytes, stored_bytes FROM p04_differentials WHERE graph_id = %s AND revision = %s",
                        (graph_id, expected_revision),
                    )
                    # Store lightweight marker referencing previous revision via is_noop=TRUE
                    cur.execute(
                        "INSERT INTO p04_differentials (graph_id, revision, anchor_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, %s, %s, %s, TRUE, 0, 0, NULL, %s::timestamptz)",
                        (graph_id, new_rev, anchor_rev, sh, ts),
                    )
                elif (new_rev - anchor_rev) >= self.anchor_interval:
                    kind = "checkpoint"
                    comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        "INSERT INTO p04_anchors (graph_id, revision, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s::timestamptz)",
                        (graph_id, new_rev, sh, raw_b, stored_b, comp, ts),
                    )
                    cur.execute(
                        "INSERT INTO p04_differentials (graph_id, revision, anchor_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, %s, %s, %s, FALSE, 0, 0, NULL, %s::timestamptz)",
                        (graph_id, new_rev, new_rev, sh, ts),
                    )
                else:
                    anchor_obj, _ = decode_binary_compressed(arow[1])
                    t_d0 = time.perf_counter()
                    diff_obj = compute_state_delta(
                        {n["id"]: n for n in anchor_obj["nodes"]},
                        {e["id"]: e for e in anchor_obj["edges"]},
                        {n["id"]: n for n in nodes},
                        {e["id"]: e for e in edges},
                        base_revision=anchor_rev,
                        target_revision=new_rev,
                    )
                    diff_ms = (time.perf_counter() - t_d0) * 1000.0
                    comp, raw_b, ser_ms = encode_binary_compressed(diff_obj, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        "INSERT INTO p04_differentials (graph_id, revision, anchor_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, %s, %s, %s, FALSE, %s, %s, %s, %s::timestamptz)",
                        (graph_id, new_rev, anchor_rev, sh, raw_b, stored_b, comp, ts),
                    )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - diff_ms - ser_ms)
        except Exception:
            conn.rollback()
            raise

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh, kind=kind,
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(diff_ms, 4), serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b, stored_bytes=stored_b, wal_bytes_delta=max(0, self._wal_now() - wal0),
            is_noop=is_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                """
                SELECT d.revision, d.anchor_revision, d.state_hash, d.is_noop, d.delta_payload, a.payload
                FROM p04_differentials d
                JOIN p04_anchors a ON a.graph_id = d.graph_id AND a.revision = d.anchor_revision
                WHERE d.graph_id = %s AND d.revision <= %s AND (d.is_noop = FALSE OR d.revision = d.anchor_revision)
                ORDER BY d.revision DESC LIMIT 1
                """,
                (graph_id, revision),
            )
            eff = cur.fetchone()
            cur.execute("SELECT state_hash FROM p04_differentials WHERE graph_id = %s AND revision = %s", (graph_id, revision))
            req = cur.fetchone()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        if req is None or eff is None:
            raise GraphNotFoundError(f"P04 revision not found: {graph_id}@{revision}")

        anchor_blob = bytes(eff[5])
        diff_blob = bytes(eff[4]) if eff[4] is not None else None
        base_obj, d_ms1 = decode_binary_compressed(anchor_blob)
        deser_ms = d_ms1
        rec_ms = 0.0
        bytes_read = len(anchor_blob)
        chain_len = 1

        nodes_map = {n["id"]: n for n in base_obj["nodes"]}
        edges_map = {e["id"]: e for e in base_obj["edges"]}
        if diff_blob is not None:
            bytes_read += len(diff_blob)
            delta_obj, d_ms2 = decode_binary_compressed(diff_blob)
            deser_ms += d_ms2
            t_rec = time.perf_counter()
            apply_delta_to_state(nodes_map, edges_map, delta_obj)
            rec_ms = (time.perf_counter() - t_rec) * 1000.0
            chain_len = 2

        nodes_list = sorted(nodes_map.values(), key=lambda x: x["id"])
        edges_list = sorted(edges_map.values(), key=lambda x: x["id"])
        sh = str(req[0])
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes_list, "edges": edges_list, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=sh,
                node_count=len(nodes_list), edge_count=len(edges_list),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                deserialize_ms=round(deser_ms, 4), reconstruct_ms=round(rec_ms, 4),
                chain_length=chain_len, bytes_read=bytes_read,
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p04_differentials WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P04 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p04_differentials WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p04_anchors WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)


class P05IncrementalStore(PostgresStoreBase):
    """P05: Incremental snapshots: rev 1 base snapshot + sequential delta chain R(i-1) -> R(i)."""

    variant_id = "P05"
    variant_label = "PostgreSQL Incremental Snapshots (Base + Delta Chain)"
    owned_tables = ("p05_base_snapshots", "p05_deltas")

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

        comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p05_deltas WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p05_base_snapshots WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                "INSERT INTO p05_base_snapshots (graph_id, revision, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, 1, %s, %s, %s, %s, %s::timestamptz)",
                (gid, sh, raw_b, len(comp), comp, ts),
            )
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="checkpoint",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4), raw_bytes=raw_b, stored_bytes=len(comp),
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

        diff_ms = 0.0
        ser_ms = 0.0
        raw_b = 0
        stored_b = 0
        if delta is None:
            prev_state, _ = self.get_revision(graph_id, expected_revision)
            t_d0 = time.perf_counter()
            delta = compute_state_delta(
                {n["id"]: n for n in prev_state["nodes"]},
                {e["id"]: e for e in prev_state["edges"]},
                {n["id"]: n for n in nodes},
                {e["id"]: e for e in edges},
                base_revision=expected_revision,
                target_revision=expected_revision + 1,
            )
            diff_ms = (time.perf_counter() - t_d0) * 1000.0

        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and (prev_hash == sh or delta.get("is_noop")))
                if is_noop:
                    cur.execute(
                        "INSERT INTO p05_deltas (graph_id, revision, base_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, %s, %s, %s, TRUE, 0, 0, NULL, %s::timestamptz)",
                        (graph_id, new_rev, expected_revision, sh, ts),
                    )
                else:
                    comp, raw_b, ser_ms = encode_binary_compressed(delta, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        "INSERT INTO p05_deltas (graph_id, revision, base_revision, state_hash, is_noop, raw_bytes, stored_bytes, delta_payload, created_at) VALUES (%s, %s, %s, %s, FALSE, %s, %s, %s, %s::timestamptz)",
                        (graph_id, new_rev, expected_revision, sh, raw_b, stored_b, comp, ts),
                    )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - ser_ms)
        except Exception:
            conn.rollback()
            raise

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh,
            kind="noop" if is_noop else "delta",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(diff_ms, 4), serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b, stored_bytes=stored_b, wal_bytes_delta=max(0, self._wal_now() - wal0),
            is_noop=is_noop,
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT state_hash, payload FROM p05_base_snapshots WHERE graph_id = %s AND revision = 1",
                (graph_id,),
            )
            base_row = cur.fetchone()
            if base_row is None:
                raise GraphNotFoundError(f"P05 base not found: {graph_id}")
            delta_rows = []
            if revision > 1:
                cur.execute(
                    "SELECT revision, state_hash, is_noop, delta_payload FROM p05_deltas WHERE graph_id = %s AND revision <= %s ORDER BY revision ASC",
                    (graph_id, revision),
                )
                delta_rows = cur.fetchall()
                if not delta_rows or int(delta_rows[-1][0]) != revision:
                    raise GraphNotFoundError(f"P05 revision {revision} missing for {graph_id}")
        db_ms = (time.perf_counter() - t_db0) * 1000.0

        base_blob = bytes(base_row[1])
        base_obj, deser_ms = decode_binary_compressed(base_blob)
        bytes_read = len(base_blob)
        nodes_map = {n["id"]: n for n in base_obj["nodes"]}
        edges_map = {e["id"]: e for e in base_obj["edges"]}
        rec_ms = 0.0
        applied = 0
        sh = str(base_row[0])

        for r_rev, r_hash, r_noop, r_payload in delta_rows:
            sh = str(r_hash)
            if r_noop or r_payload is None:
                continue
            d_blob = bytes(r_payload)
            bytes_read += len(d_blob)
            d_obj, dms = decode_binary_compressed(d_blob)
            deser_ms += dms
            t_r0 = time.perf_counter()
            apply_delta_to_state(nodes_map, edges_map, d_obj)
            rec_ms += (time.perf_counter() - t_r0) * 1000.0
            applied += 1

        nodes_list = sorted(nodes_map.values(), key=lambda x: x["id"])
        edges_list = sorted(edges_map.values(), key=lambda x: x["id"])
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes_list, "edges": edges_list, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=sh,
                node_count=len(nodes_list), edge_count=len(edges_list),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                deserialize_ms=round(deser_ms, 4), reconstruct_ms=round(rec_ms, 4),
                chain_length=1 + applied, bytes_read=bytes_read,
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                """
                SELECT revision FROM (
                    SELECT revision, created_at FROM p05_base_snapshots WHERE graph_id = %s
                    UNION ALL
                    SELECT revision, created_at FROM p05_deltas WHERE graph_id = %s
                ) t WHERE created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1
                """,
                (graph_id, graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P05 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p05_deltas WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p05_base_snapshots WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)


class P06AppendOnlyEventLogStore(PostgresStoreBase):
    """P06: Append-only Event Sourcing log (ADD/UPDATE/DELETE_NODE, ADD/UPDATE/DELETE_EDGE, UPDATE_PROPERTY)."""

    variant_id = "P06"
    variant_label = "PostgreSQL Append-Only Domain Event Log (Event Sourcing)"
    owned_tables = ("p06_revisions", "p06_events")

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
        rows = []
        seq = 0
        raw_bytes = 0
        for n in sorted(nodes, key=lambda x: x["id"]):
            seq += 1
            pl = json.dumps(n, sort_keys=True, separators=(",", ":"))
            raw_bytes += len(pl)
            rows.append((gid, 1, seq, f"{gid}:r1:{seq:06d}", "ADD_NODE", "node", n["id"], pl, ts))
        for e in sorted(edges, key=lambda x: x["id"]):
            seq += 1
            pl = json.dumps(e, sort_keys=True, separators=(",", ":"))
            raw_bytes += len(pl)
            rows.append((gid, 1, seq, f"{gid}:r1:{seq:06d}", "ADD_EDGE", "edge", e["id"], pl, ts))
        ser_ms = (time.perf_counter() - t_ser0) * 1000.0

        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p06_events WHERE graph_id = %s", (gid,))
            cur.execute("DELETE FROM p06_revisions WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                "INSERT INTO p06_revisions (graph_id, revision, state_hash, event_count, is_noop, created_at) VALUES (%s, 1, %s, %s, FALSE, %s::timestamptz)",
                (gid, sh, len(rows), ts),
            )
            if rows:
                with cur.copy(
                    "COPY p06_events (graph_id, revision, event_order, event_id, event_type, entity_kind, entity_id, payload, created_at) FROM STDIN"
                ) as cp:
                    for r in rows:
                        cp.write_row(r)
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="event_log",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4), raw_bytes=raw_bytes, stored_bytes=raw_bytes,
            wal_bytes_delta=max(0, self._wal_now() - wal0), extra={"event_count": len(rows)},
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

        diff_ms = 0.0
        if events is None:
            if delta is None:
                prev_state, _ = self.get_revision(graph_id, expected_revision)
                t_d0 = time.perf_counter()
                delta = compute_state_delta(
                    {n["id"]: n for n in prev_state["nodes"]},
                    {e["id"]: e for e in prev_state["edges"]},
                    {n["id"]: n for n in nodes},
                    {e["id"]: e for e in edges},
                    base_revision=expected_revision,
                    target_revision=expected_revision + 1,
                )
                diff_ms = (time.perf_counter() - t_d0) * 1000.0
            events = delta_to_domain_events(graph_id, expected_revision + 1, delta)

        conn = self.conn()
        ser_ms = 0.0
        raw_bytes = 0
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and (prev_hash == sh or not events))
                cur.execute(
                    "INSERT INTO p06_revisions (graph_id, revision, state_hash, event_count, is_noop, created_at) VALUES (%s, %s, %s, %s, %s, %s::timestamptz)",
                    (graph_id, new_rev, sh, 0 if is_noop else len(events), is_noop, ts),
                )
                if not is_noop and events:
                    t_s0 = time.perf_counter()
                    rows = []
                    for idx, ev in enumerate(events, start=1):
                        pl = json.dumps(ev["payload"], sort_keys=True, separators=(",", ":"))
                        raw_bytes += len(pl)
                        ev_id = ev.get("event_id") or f"{graph_id}:r{new_rev}:{idx:06d}"
                        rows.append(
                            (graph_id, new_rev, int(ev.get("event_order", idx)), ev_id, ev["event_type"], ev["entity_kind"], ev["entity_id"], pl, ts)
                        )
                    ser_ms = (time.perf_counter() - t_s0) * 1000.0
                    # Idempotent insert (ON CONFLICT DO NOTHING prevents duplicate event replay corruption)
                    cur.executemany(
                        """
                        INSERT INTO p06_events
                            (graph_id, revision, event_order, event_id, event_type, entity_kind, entity_id, payload, created_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::timestamptz)
                        ON CONFLICT (graph_id, event_id) DO NOTHING
                        """,
                        rows,
                    )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - ser_ms)
        except Exception:
            conn.rollback()
            raise

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh,
            kind="noop" if is_noop else "event_log",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(diff_ms, 4), serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_bytes, stored_bytes=raw_bytes, wal_bytes_delta=max(0, self._wal_now() - wal0),
            is_noop=is_noop, extra={"event_count": 0 if is_noop else len(events)},
        )

    def replay_duplicate_event(self, graph_id: str, event: dict[str, Any], revision: int) -> bool:
        """Stage VIII idempotency check: attempt to insert an already-committed event_id."""
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO p06_events (graph_id, revision, event_order, event_id, event_type, entity_kind, entity_id, payload)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (graph_id, event_id) DO NOTHING
                """,
                (
                    graph_id,
                    revision,
                    int(event.get("event_order", 1)),
                    event["event_id"],
                    event["event_type"],
                    event["entity_kind"],
                    event["entity_id"],
                    json.dumps(event["payload"]),
                ),
            )
            inserted = cur.rowcount
        conn.commit()
        return inserted == 0  # True => duplicate safely ignored

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute("SELECT state_hash FROM p06_revisions WHERE graph_id = %s AND revision = %s", (graph_id, revision))
            rrow = cur.fetchone()
            if rrow is None:
                raise GraphNotFoundError(f"P06 revision not found: {graph_id}@{revision}")
            sh = str(rrow[0])
            cur.execute(
                """
                SELECT event_type, entity_kind, entity_id, payload
                FROM p06_events
                WHERE graph_id = %s AND revision <= %s
                ORDER BY revision ASC, event_order ASC
                """,
                (graph_id, revision),
            )
            evs = [
                {"event_type": r[0], "entity_kind": r[1], "entity_id": r[2], "payload": r[3]}
                for r in cur.fetchall()
            ]
        db_ms = (time.perf_counter() - t_db0) * 1000.0

        t_rec0 = time.perf_counter()
        nodes_map: dict[str, dict[str, Any]] = {}
        edges_map: dict[str, dict[str, Any]] = {}
        apply_events_to_state(nodes_map, edges_map, evs)
        nodes_list = sorted(nodes_map.values(), key=lambda x: x["id"])
        edges_list = sorted(edges_map.values(), key=lambda x: x["id"])
        rec_ms = (time.perf_counter() - t_rec0) * 1000.0

        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes_list, "edges": edges_list, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=sh,
                node_count=len(nodes_list), edge_count=len(edges_list),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                reconstruct_ms=round(rec_ms, 4), chain_length=len(evs),
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p06_revisions WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P06 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p06_events WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM p06_revisions WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)
