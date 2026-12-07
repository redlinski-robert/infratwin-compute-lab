"""P07 (Checkpoint+Delta), P08 (Partitioned Checkpoint+Delta), and P12 (Adaptive Checkpoint+Delta)."""
from __future__ import annotations

import time
from typing import Any

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from generators.revision_generator import apply_delta_to_state, compute_state_delta
from snapshot_strategies.adaptive_policy import AdaptiveCheckpointConfig, AdaptiveCheckpointPolicy
from snapshot_strategies.codec import decode_binary_compressed, encode_binary_compressed
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.postgres.pg_base import PostgresStoreBase


class P07CheckpointDeltaStore(PostgresStoreBase):
    """P07: Hybrid periodic compressed checkpoints (every `checkpoint_interval` revs) + incremental deltas."""

    variant_id = "P07"
    variant_label = "PostgreSQL Hybrid Checkpoint + Delta"
    owned_tables = ("p07_revisions",)
    table_name = "p07_revisions"

    def __init__(
        self,
        dsn: str | None = None,
        *,
        checkpoint_interval: int = 25,
        measure_wal: bool = True,
    ) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.checkpoint_interval = max(1, int(checkpoint_interval))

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
        oid = org_id or graph.get("org_id", "org-001")
        pid = project_id or graph.get("project_id", "proj-001")
        nodes = [normalize_node(n) for n in graph["nodes"]]
        edges = [normalize_edge(e) for e in graph["edges"]]
        sh = graph.get("state_hash") or compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute(f"DELETE FROM {self.table_name} WHERE graph_id = %s", (gid,))
            self._register_graph(cur, gid, oid, pid, gid, sh, len(nodes), len(edges), ts_iso=ts)
            cur.execute(
                f"""
                INSERT INTO {self.table_name}
                    (graph_id, revision, org_id, kind, checkpoint_revision, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                VALUES (%s, 1, %s, 'checkpoint', 1, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                """,
                (gid, oid, sh, raw_b, len(comp), len(nodes), len(edges), comp, ts),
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
        org_id: str = "org-001",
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
        need_ckpt = ((expected_revision) % self.checkpoint_interval) == 0

        if not need_ckpt and delta is None:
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
                cur.execute(
                    f"SELECT checkpoint_revision, org_id FROM {self.table_name} WHERE graph_id = %s AND revision = %s",
                    (graph_id, expected_revision),
                )
                prow = cur.fetchone()
                prev_ckpt = int(prow[0]) if prow else 1
                eff_org = str(prow[1]) if prow else org_id

                is_noop = bool(suppress_noop and (prev_hash == sh or (delta is not None and delta.get("is_noop"))))
                if is_noop:
                    kind = "noop"
                    cur.execute(
                        f"""
                        INSERT INTO {self.table_name}
                            (graph_id, revision, org_id, kind, checkpoint_revision, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                        VALUES (%s, %s, %s, 'noop', %s, %s, 0, 0, %s, %s, NULL, %s::timestamptz)
                        """,
                        (graph_id, new_rev, eff_org, prev_ckpt, sh, len(nodes), len(edges), ts),
                    )
                elif need_ckpt:
                    kind = "checkpoint"
                    comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        f"""
                        INSERT INTO {self.table_name}
                            (graph_id, revision, org_id, kind, checkpoint_revision, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                        VALUES (%s, %s, %s, 'checkpoint', %s, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                        """,
                        (graph_id, new_rev, eff_org, new_rev, sh, raw_b, stored_b, len(nodes), len(edges), comp, ts),
                    )
                else:
                    kind = "delta"
                    comp, raw_b, ser_ms = encode_binary_compressed(delta, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        f"""
                        INSERT INTO {self.table_name}
                            (graph_id, revision, org_id, kind, checkpoint_revision, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                        VALUES (%s, %s, %s, 'delta', %s, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                        """,
                        (graph_id, new_rev, eff_org, prev_ckpt, sh, raw_b, stored_b, len(nodes), len(edges), comp, ts),
                    )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - ser_ms)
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
                f"SELECT checkpoint_revision, state_hash FROM {self.table_name} WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            meta = cur.fetchone()
            if meta is None:
                raise GraphNotFoundError(f"{self.variant_id} revision not found: {graph_id}@{revision}")
            ckpt_rev = int(meta[0])
            target_hash = str(meta[1])
            cur.execute(
                f"""
                SELECT revision, kind, payload
                FROM {self.table_name}
                WHERE graph_id = %s AND revision >= %s AND revision <= %s
                ORDER BY revision ASC
                """,
                (graph_id, ckpt_rev, revision),
            )
            rows = cur.fetchall()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        if not rows or rows[0][1] != "checkpoint" or rows[0][2] is None:
            raise GraphNotFoundError(f"{self.variant_id} checkpoint {ckpt_rev} missing for {graph_id}")

        base_blob = bytes(rows[0][2])
        base_obj, deser_ms = decode_binary_compressed(base_blob)
        bytes_read = len(base_blob)
        nodes_map = {n["id"]: n for n in base_obj["nodes"]}
        edges_map = {e["id"]: e for e in base_obj["edges"]}
        rec_ms = 0.0
        chain_len = 1

        for r_rev, r_kind, r_payload in rows[1:]:
            if r_kind == "noop" or r_payload is None:
                continue
            d_blob = bytes(r_payload)
            bytes_read += len(d_blob)
            d_obj, dms = decode_binary_compressed(d_blob)
            deser_ms += dms
            t_r0 = time.perf_counter()
            apply_delta_to_state(nodes_map, edges_map, d_obj)
            rec_ms += (time.perf_counter() - t_r0) * 1000.0
            chain_len += 1

        nodes_list = sorted(nodes_map.values(), key=lambda x: x["id"])
        edges_list = sorted(edges_map.values(), key=lambda x: x["id"])
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes_list, "edges": edges_list, "state_hash": target_hash},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=target_hash,
                node_count=len(nodes_list), edge_count=len(edges_list),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                deserialize_ms=round(deser_ms, 4), reconstruct_ms=round(rec_ms, 4),
                chain_length=chain_len, bytes_read=bytes_read,
            ),
        )

    def get_transfer_bundle(self, graph_id: str, revision: int) -> dict[str, Any]:
        """Return raw compressed checkpoint + delta chain bytes for Stage X client-side reconstruction."""
        t0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                f"SELECT checkpoint_revision, state_hash FROM {self.table_name} WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            meta = cur.fetchone()
            if meta is None:
                raise GraphNotFoundError(f"Not found: {graph_id}@{revision}")
            ckpt_rev = int(meta[0])
            target_hash = str(meta[1])
            cur.execute(
                f"SELECT revision, kind, payload FROM {self.table_name} WHERE graph_id = %s AND revision >= %s AND revision <= %s ORDER BY revision ASC",
                (graph_id, ckpt_rev, revision),
            )
            rows = cur.fetchall()
        ckpt_blob = bytes(rows[0][2])
        deltas = [bytes(r[2]) for r in rows[1:] if r[1] == "delta" and r[2] is not None]
        return {
            "graph_id": graph_id,
            "revision": revision,
            "checkpoint_revision": ckpt_rev,
            "state_hash": target_hash,
            "checkpoint_blob": ckpt_blob,
            "delta_blobs": deltas,
            "total_wire_bytes": len(ckpt_blob) + sum(len(d) for d in deltas),
            "db_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def get_deltas_since(self, graph_id: str, since_revision: int) -> dict[str, Any]:
        """Return incremental deltas after `since_revision` (detects pruned gaps for offline resync)."""
        with self.conn().cursor() as cur:
            cur.execute(
                f"SELECT MIN(revision), MAX(revision) FROM {self.table_name} WHERE graph_id = %s",
                (graph_id,),
            )
            minmax = cur.fetchone()
            if not minmax or minmax[1] is None:
                raise GraphNotFoundError(f"Graph not found: {graph_id}")
            min_rev, max_rev = int(minmax[0]), int(minmax[1])
            if since_revision < min_rev:
                return {"contiguous": False, "current_revision": max_rev, "min_available_revision": min_rev, "deltas": []}
            if since_revision >= max_rev:
                return {"contiguous": True, "current_revision": max_rev, "deltas": []}
            cur.execute(
                f"SELECT revision, kind, payload FROM {self.table_name} WHERE graph_id = %s AND revision > %s ORDER BY revision ASC",
                (graph_id, since_revision),
            )
            rows = cur.fetchall()
        # Verify contiguous revision numbers & delta presence (if a checkpoint has no delta, client can accept full ckpt)
        expected = since_revision + 1
        out_deltas: list[dict[str, Any]] = []
        for r_rev, r_kind, r_payload in rows:
            if int(r_rev) != expected:
                return {"contiguous": False, "current_revision": max_rev, "deltas": []}
            expected += 1
            if r_kind == "noop" or r_payload is None:
                continue
            if r_kind == "checkpoint":
                # Client receives checkpoint replacement or triggers full resync cleanly
                return {"contiguous": False, "current_revision": max_rev, "reason": "checkpoint_boundary", "deltas": []}
            d_obj, _ = decode_binary_compressed(bytes(r_payload))
            out_deltas.append(d_obj)
        return {"contiguous": True, "current_revision": max_rev, "deltas": out_deltas}

    def prune_revisions_before(self, graph_id: str, keep_from_revision: int) -> int:
        """Safely promote `keep_from_revision` to a self-contained checkpoint, then delete older revisions."""
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT kind, checkpoint_revision FROM {self.table_name} WHERE graph_id = %s AND revision = %s",
                (graph_id, keep_from_revision),
            )
            row = cur.fetchone()
        if row is not None and row[0] != "checkpoint":
            # Re-anchor keep_from_revision as a full compressed checkpoint before dropping earlier history!
            old_ckpt = int(row[1])
            state, _ = self.get_revision(graph_id, keep_from_revision)
            comp, raw_b, _ = encode_binary_compressed({"nodes": state["nodes"], "edges": state["edges"]}, level=6)
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {self.table_name}
                    SET kind = 'checkpoint', checkpoint_revision = %s, raw_bytes = %s, stored_bytes = %s, payload = %s
                    WHERE graph_id = %s AND revision = %s
                    """,
                    (keep_from_revision, raw_b, len(comp), comp, graph_id, keep_from_revision),
                )
                cur.execute(
                    f"""
                    UPDATE {self.table_name}
                    SET checkpoint_revision = %s
                    WHERE graph_id = %s AND revision > %s AND checkpoint_revision = %s
                    """,
                    (keep_from_revision, graph_id, keep_from_revision, old_ckpt),
                )
            conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                f"DELETE FROM {self.table_name} WHERE graph_id = %s AND revision < %s",
                (graph_id, keep_from_revision),
            )
            deleted = cur.rowcount
        conn.commit()
        return deleted

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                f"SELECT revision FROM {self.table_name} WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No {self.variant_id} revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute(f"DELETE FROM {self.table_name} WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)


class P08PartitionedStore(P07CheckpointDeltaStore):
    """P08: Declaratively partitioned Checkpoint + Delta (`hash` by graph_id, `time` by created_at, or `org` by org_id)."""

    variant_id = "P08"
    variant_label = "PostgreSQL Partitioned Checkpoint + Delta"

    def __init__(
        self,
        dsn: str | None = None,
        *,
        checkpoint_interval: int = 25,
        partition_mode: str = "hash",
        measure_wal: bool = True,
    ) -> None:
        super().__init__(dsn, checkpoint_interval=checkpoint_interval, measure_wal=measure_wal)
        if partition_mode not in ("hash", "time", "org"):
            raise ValueError(f"Invalid partition_mode: {partition_mode}")
        self.partition_mode = partition_mode
        tbl_map = {
            "hash": "p08_revisions_hash",
            "time": "p08_revisions_time",
            "org": "p08_revisions_org",
        }
        self.table_name = tbl_map[partition_mode]
        self.owned_tables = (self.table_name,)
        self.variant_id = "P08" if partition_mode == "hash" else f"P08_{partition_mode}"


class P12AdaptiveCheckpointStore(PostgresStoreBase):
    """P12: Adaptive Checkpoint + Delta dynamically triggered by chain length, cumulative delta bytes & read pressure."""

    variant_id = "P12"
    variant_label = "PostgreSQL Adaptive Checkpoint + Delta"
    owned_tables = ("p12_revisions",)

    def __init__(
        self,
        dsn: str | None = None,
        *,
        policy_config: AdaptiveCheckpointConfig | None = None,
        measure_wal: bool = True,
    ) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.policy = AdaptiveCheckpointPolicy(policy_config)
        self._historical_reads: dict[str, int] = {}
        self._total_reads: dict[str, int] = {}
        self._last_ckpt_bytes: dict[str, int] = {}
        self._avg_delta_replay_ms: float = 0.35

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
        self._last_ckpt_bytes[gid] = len(comp)
        conn = self.conn()
        t_db0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p12_revisions WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                """
                INSERT INTO p12_revisions
                    (graph_id, revision, kind, checkpoint_revision, trigger_reason, chain_len, cum_delta_bytes, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                VALUES (%s, 1, 'checkpoint', 1, 'initial_checkpoint', 0, 0, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                """,
                (gid, sh, raw_b, len(comp), len(nodes), len(edges), comp, ts),
            )
        conn.commit()
        db_ms = (time.perf_counter() - t_db0) * 1000.0
        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="checkpoint",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            serialize_ms=round(ser_ms, 4), raw_bytes=raw_b, stored_bytes=len(comp),
            wal_bytes_delta=max(0, self._wal_now() - wal0), extra={"trigger_reason": "initial_checkpoint"},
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
        historical_read_ratio_override: float | None = None,
    ) -> CommitMetrics:
        t0 = time.perf_counter()
        wal0 = self._wal_now()
        nodes = [normalize_node(n) for n in new_nodes]
        edges = [normalize_edge(e) for e in new_edges]
        sh = compute_graph_state_hash(nodes, edges)
        ts = self._now_ts(created_at)

        diff_ms = 0.0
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

        ser_ms = 0.0
        raw_b = 0
        stored_b = 0
        trigger_reason = "delta"
        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                cur.execute(
                    "SELECT checkpoint_revision, chain_len, cum_delta_bytes FROM p12_revisions WHERE graph_id = %s AND revision = %s",
                    (graph_id, expected_revision),
                )
                prow = cur.fetchone()
                prev_ckpt = int(prow[0]) if prow else 1
                prev_chain = int(prow[1]) if prow else 0
                prev_cum = int(prow[2]) if prow else 0

                is_noop = bool(suppress_noop and (prev_hash == sh or delta.get("is_noop")))
                if is_noop:
                    kind = "noop"
                    trigger_reason = "noop"
                    cur.execute(
                        """
                        INSERT INTO p12_revisions
                            (graph_id, revision, kind, checkpoint_revision, trigger_reason, chain_len, cum_delta_bytes, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                        VALUES (%s, %s, 'noop', %s, 'noop', %s, %s, %s, 0, 0, %s, %s, NULL, %s::timestamptz)
                        """,
                        (graph_id, new_rev, prev_ckpt, prev_chain, prev_cum, sh, len(nodes), len(edges), ts),
                    )
                else:
                    comp_d, raw_d, ser_d_ms = encode_binary_compressed(delta, level=6)
                    ser_ms += ser_d_ms
                    next_chain = prev_chain + 1
                    next_cum = prev_cum + len(comp_d)
                    if graph_id not in self._last_ckpt_bytes:
                        cur.execute(
                            "SELECT stored_bytes FROM p12_revisions WHERE graph_id = %s AND revision = %s",
                            (graph_id, prev_ckpt),
                        )
                        cb = cur.fetchone()
                        self._last_ckpt_bytes[graph_id] = int(cb[0]) if cb else len(comp_d) * 5

                    tot_r = self._total_reads.get(graph_id, 0)
                    hist_r = self._historical_reads.get(graph_id, 0)
                    h_ratio = (
                        historical_read_ratio_override
                        if historical_read_ratio_override is not None
                        else (hist_r / tot_r if tot_r > 0 else 0.1)
                    )
                    dec = self.policy.decide(
                        chain_len=next_chain,
                        cum_delta_bytes=next_cum,
                        last_checkpoint_bytes=self._last_ckpt_bytes[graph_id],
                        est_replay_ms=next_chain * self._avg_delta_replay_ms,
                        historical_read_ratio=h_ratio,
                        node_count=len(nodes),
                    )
                    trigger_reason = dec.reason
                    if dec.should_checkpoint:
                        kind = "checkpoint"
                        comp_c, raw_b, ser_c_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
                        ser_ms += ser_c_ms
                        stored_b = len(comp_c)
                        self._last_ckpt_bytes[graph_id] = stored_b
                        cur.execute(
                            """
                            INSERT INTO p12_revisions
                                (graph_id, revision, kind, checkpoint_revision, trigger_reason, chain_len, cum_delta_bytes, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                            VALUES (%s, %s, 'checkpoint', %s, %s, 0, 0, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                            """,
                            (graph_id, new_rev, new_rev, trigger_reason, sh, raw_b, stored_b, len(nodes), len(edges), comp_c, ts),
                        )
                    else:
                        kind = "delta"
                        raw_b = raw_d
                        stored_b = len(comp_d)
                        cur.execute(
                            """
                            INSERT INTO p12_revisions
                                (graph_id, revision, kind, checkpoint_revision, trigger_reason, chain_len, cum_delta_bytes, state_hash, raw_bytes, stored_bytes, node_count, edge_count, payload, created_at)
                            VALUES (%s, %s, 'delta', %s, 'delta', %s, %s, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                            """,
                            (graph_id, new_rev, prev_ckpt, next_chain, next_cum, sh, raw_b, stored_b, len(nodes), len(edges), comp_d, ts),
                        )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - ser_ms)
        except Exception:
            conn.rollback()
            raise

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh, kind=kind,
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(diff_ms, 4), serialize_ms=round(ser_ms, 4),
            raw_bytes=raw_b, stored_bytes=stored_b, wal_bytes_delta=max(0, self._wal_now() - wal0),
            is_noop=is_noop, extra={"trigger_reason": trigger_reason},
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT checkpoint_revision, state_hash FROM p12_revisions WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            meta = cur.fetchone()
            if meta is None:
                raise GraphNotFoundError(f"P12 revision not found: {graph_id}@{revision}")
            ckpt_rev = int(meta[0])
            target_hash = str(meta[1])
            cur.execute(
                "SELECT MAX(revision) FROM p12_revisions WHERE graph_id = %s",
                (graph_id,),
            )
            max_rev = int(cur.fetchone()[0])
            cur.execute(
                "SELECT revision, kind, payload FROM p12_revisions WHERE graph_id = %s AND revision >= %s AND revision <= %s ORDER BY revision ASC",
                (graph_id, ckpt_rev, revision),
            )
            rows = cur.fetchall()
        db_ms = (time.perf_counter() - t_db0) * 1000.0

        self._total_reads[graph_id] = self._total_reads.get(graph_id, 0) + 1
        if revision < max_rev:
            self._historical_reads[graph_id] = self._historical_reads.get(graph_id, 0) + 1

        base_blob = bytes(rows[0][2])
        base_obj, deser_ms = decode_binary_compressed(base_blob)
        bytes_read = len(base_blob)
        nodes_map = {n["id"]: n for n in base_obj["nodes"]}
        edges_map = {e["id"]: e for e in base_obj["edges"]}
        rec_ms = 0.0
        deltas_applied = 0

        for r_rev, r_kind, r_payload in rows[1:]:
            if r_kind == "noop" or r_payload is None:
                continue
            d_blob = bytes(r_payload)
            bytes_read += len(d_blob)
            d_obj, dms = decode_binary_compressed(d_blob)
            deser_ms += dms
            t_r0 = time.perf_counter()
            apply_delta_to_state(nodes_map, edges_map, d_obj)
            rec_ms += (time.perf_counter() - t_r0) * 1000.0
            deltas_applied += 1

        if deltas_applied > 0:
            step_ms = (rec_ms + deser_ms) / max(1, deltas_applied)
            self._avg_delta_replay_ms = 0.7 * self._avg_delta_replay_ms + 0.3 * step_ms

        nodes_list = sorted(nodes_map.values(), key=lambda x: x["id"])
        edges_list = sorted(edges_map.values(), key=lambda x: x["id"])
        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes_list, "edges": edges_list, "state_hash": target_hash},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=target_hash,
                node_count=len(nodes_list), edge_count=len(edges_list),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
                deserialize_ms=round(deser_ms, 4), reconstruct_ms=round(rec_ms, 4),
                chain_length=1 + deltas_applied, bytes_read=bytes_read,
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p12_revisions WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P12 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p12_revisions WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)
