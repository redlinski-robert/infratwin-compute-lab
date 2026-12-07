"""P09 (PostgreSQL + Cold Object Storage Tiering) and P11 (Content-Addressed Deduplication)."""
from __future__ import annotations

import time
from typing import Any

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from generators.revision_generator import apply_delta_to_state, compute_state_delta
from snapshot_strategies.cas_dedup import decode_cas_manifest, encode_cas_manifest
from snapshot_strategies.codec import decode_binary_compressed, encode_binary_compressed, entity_content_hash
from storage.base import CommitMetrics, GraphNotFoundError, ReadMetrics
from storage.object_storage.s3_client import LocalCompressedColdStore, S3ColdStoreClient
from storage.postgres.pg_base import PostgresStoreBase


class P09ColdTierStore(PostgresStoreBase):
    """P09: PostgreSQL Checkpoint+Delta with archival offloading to Local Compressed or S3/Silo object storage."""

    variant_id = "P09"
    variant_label = "PostgreSQL + Object Storage Cold Tier"
    owned_tables = ("p09_revisions",)

    def __init__(
        self,
        dsn: str | None = None,
        *,
        checkpoint_interval: int = 25,
        cold_backend: str = "local",  # "local" | "s3"
        measure_wal: bool = True,
    ) -> None:
        super().__init__(dsn, measure_wal=measure_wal)
        self.checkpoint_interval = max(1, int(checkpoint_interval))
        self.cold_backend = cold_backend
        self.local_store = LocalCompressedColdStore()
        self.s3_store: S3ColdStoreClient | None = None
        if cold_backend == "s3":
            self.s3_store = S3ColdStoreClient()
            self.s3_store.ensure_bucket()

    def _active_cold(self) -> tuple[str, Any]:
        if self.cold_backend == "s3" and self.s3_store is not None:
            return "cold_s3", self.s3_store
        return "cold_local", self.local_store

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
            cur.execute("DELETE FROM p09_revisions WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            cur.execute(
                """
                INSERT INTO p09_revisions
                    (graph_id, revision, kind, checkpoint_revision, storage_tier, state_hash, raw_bytes, stored_bytes, payload, created_at)
                VALUES (%s, 1, 'checkpoint', 1, 'hot_pg', %s, %s, %s, %s, %s::timestamptz)
                """,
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

        need_ckpt = (expected_revision % self.checkpoint_interval) == 0
        diff_ms = 0.0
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

        ser_ms = 0.0
        raw_b = 0
        stored_b = 0
        conn = self.conn()
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                cur.execute(
                    "SELECT checkpoint_revision FROM p09_revisions WHERE graph_id = %s AND revision = %s",
                    (graph_id, expected_revision),
                )
                prow = cur.fetchone()
                prev_ckpt = int(prow[0]) if prow else 1

                is_noop = bool(suppress_noop and (prev_hash == sh or (delta is not None and delta.get("is_noop"))))
                if is_noop:
                    kind = "noop"
                    cur.execute(
                        "INSERT INTO p09_revisions (graph_id, revision, kind, checkpoint_revision, storage_tier, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, %s, 'noop', %s, 'hot_pg', %s, 0, 0, NULL, %s::timestamptz)",
                        (graph_id, new_rev, prev_ckpt, sh, ts),
                    )
                elif need_ckpt:
                    kind = "checkpoint"
                    comp, raw_b, ser_ms = encode_binary_compressed({"nodes": nodes, "edges": edges}, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        "INSERT INTO p09_revisions (graph_id, revision, kind, checkpoint_revision, storage_tier, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, %s, 'checkpoint', %s, 'hot_pg', %s, %s, %s, %s, %s::timestamptz)",
                        (graph_id, new_rev, new_rev, sh, raw_b, stored_b, comp, ts),
                    )
                else:
                    kind = "delta"
                    comp, raw_b, ser_ms = encode_binary_compressed(delta, level=6)
                    stored_b = len(comp)
                    cur.execute(
                        "INSERT INTO p09_revisions (graph_id, revision, kind, checkpoint_revision, storage_tier, state_hash, raw_bytes, stored_bytes, payload, created_at) VALUES (%s, %s, 'delta', %s, 'hot_pg', %s, %s, %s, %s, %s::timestamptz)",
                        (graph_id, new_rev, prev_ckpt, sh, raw_b, stored_b, comp, ts),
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

    def archive_revisions(
        self,
        graph_id: str,
        *,
        older_than_revision: int,
        mode: str = "all_old",  # "all_old" | "checkpoints_only" | "deltas_only" | "metadata_only"
    ) -> dict[str, Any]:
        """Offload qualifying hot_pg blobs to cold storage, verify SHA-256, and null out PG BYTEA."""
        t0 = time.perf_counter()
        tier_name, store = self._active_cold()
        conn = self.conn()
        archived_count = 0
        archived_bytes = 0
        put_ms_total = 0.0

        kind_filter = ""
        if mode == "checkpoints_only":
            kind_filter = "AND kind = 'checkpoint'"
        elif mode == "deltas_only":
            kind_filter = "AND kind = 'delta'"
        # metadata_only archives ALL revisions (regardless of older_than_revision)
        rev_clause = "" if mode == "metadata_only" else "AND revision <= %s"

        with conn.cursor() as cur:
            params: tuple[Any, ...] = (graph_id,) if mode == "metadata_only" else (graph_id, older_than_revision)
            cur.execute(
                f"""
                SELECT revision, kind, payload
                FROM p09_revisions
                WHERE graph_id = %s AND storage_tier = 'hot_pg' AND payload IS NOT NULL
                  {rev_clause} {kind_filter}
                ORDER BY revision ASC
                """,
                params,
            )
            candidates = cur.fetchall()

            for rev, kind, payload in candidates:
                blob = bytes(payload)
                obj_key = f"p09/{graph_id}/r{rev:06d}_{kind}.bin"
                res = store.put_object(obj_key, blob)
                put_ms_total += res["ms"]
                cur.execute(
                    """
                    UPDATE p09_revisions
                    SET storage_tier = %s, object_key = %s, object_sha256 = %s, payload = NULL, archived_at = now()
                    WHERE graph_id = %s AND revision = %s
                    """,
                    (tier_name, res["key"], res["sha256"], graph_id, rev),
                )
                archived_count += 1
                archived_bytes += len(blob)
        conn.commit()
        return {
            "graph_id": graph_id,
            "mode": mode,
            "tier": tier_name,
            "archived_count": archived_count,
            "archived_bytes": archived_bytes,
            "object_put_ms": round(put_ms_total, 4),
            "total_ms": round((time.perf_counter() - t0) * 1000.0, 4),
        }

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT checkpoint_revision, state_hash FROM p09_revisions WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            meta = cur.fetchone()
            if meta is None:
                raise GraphNotFoundError(f"P09 revision not found: {graph_id}@{revision}")
            ckpt_rev = int(meta[0])
            target_hash = str(meta[1])
            cur.execute(
                """
                SELECT revision, kind, storage_tier, object_key, object_sha256, payload
                FROM p09_revisions
                WHERE graph_id = %s AND revision >= %s AND revision <= %s
                ORDER BY revision ASC
                """,
                (graph_id, ckpt_rev, revision),
            )
            rows = cur.fetchall()
        db_ms = (time.perf_counter() - t_db0) * 1000.0

        def _fetch_blob(row: tuple[Any, ...]) -> tuple[bytes, float, str]:
            _, _, tier, obj_key, obj_sha, payload = row
            if payload is not None:
                return bytes(payload), 0.0, "hot_pg"
            if tier == "cold_s3" and self.s3_store is not None:
                b, ms = self.s3_store.get_object(str(obj_key), expected_sha256=str(obj_sha))
                return b, ms, "cold_s3"
            b, ms = self.local_store.get_object(str(obj_key), expected_sha256=str(obj_sha))
            return b, ms, "cold_local"

        base_blob, cold_ms, tier_used = _fetch_blob(rows[0])
        base_obj, deser_ms = decode_binary_compressed(base_blob)
        bytes_read = len(base_blob)
        nodes_map = {n["id"]: n for n in base_obj["nodes"]}
        edges_map = {e["id"]: e for e in base_obj["edges"]}
        rec_ms = 0.0
        chain_len = 1

        for row in rows[1:]:
            if row[1] == "noop":
                continue
            d_blob, cms, t_u = _fetch_blob(row)
            cold_ms += cms
            if t_u != "hot_pg":
                tier_used = t_u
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
                chain_length=chain_len, bytes_read=bytes_read, storage_tier=tier_used,
                extra={"cold_fetch_ms": round(cold_ms, 4)},
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p09_revisions WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P09 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def storage_footprint(self) -> dict[str, Any]:
        fp = super().storage_footprint()
        ext_b = self.local_store.total_bytes()
        if self.s3_store is not None:
            ext_b += self.s3_store.total_bytes()
        fp["external_bytes"] = ext_b
        fp["combined_bytes"] = fp["pg_total_bytes"] + ext_b
        return fp

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p09_revisions WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        self.local_store.delete_prefix(f"p09/{graph_id}")
        return round((time.perf_counter() - t0) * 1000.0, 4)

    def clear_variant_data(self) -> None:
        super().clear_variant_data()
        self.local_store.clear_all()
        if self.s3_store is not None:
            self.s3_store.clear_known()


class P11CasDedupStore(PostgresStoreBase):
    """P11: Content-Addressed Storage (CAS) deduplicating unchanged entities across revisions and cloned graphs."""

    variant_id = "P11"
    variant_label = "PostgreSQL Content-Addressed Deduplicated Snapshots (CAS)"
    owned_tables = ("p11_cas_blobs", "p11_manifests")

    def _hash_entities(
        self, nodes: list[dict[str, Any]], edges: list[dict[str, Any]]
    ) -> tuple[dict[str, tuple[str, dict[str, Any]]], list[str], list[str], float]:
        t_h0 = time.perf_counter()
        uniq: dict[str, tuple[str, dict[str, Any]]] = {}
        nh: list[str] = []
        eh: list[str] = []
        for n in sorted(nodes, key=lambda x: x["id"]):
            ch = entity_content_hash(n)
            nh.append(ch)
            if ch not in uniq:
                uniq[ch] = ("node", n)
        for e in sorted(edges, key=lambda x: x["id"]):
            ch = entity_content_hash(e)
            eh.append(ch)
            if ch not in uniq:
                uniq[ch] = ("edge", e)
        return uniq, nh, eh, (time.perf_counter() - t_h0) * 1000.0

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

        uniq, n_hashes, e_hashes, hash_ms = self._hash_entities(nodes, edges)
        man_blob, man_raw, man_ms = encode_cas_manifest(n_hashes, e_hashes)

        conn = self.conn()
        t_db0 = time.perf_counter()
        new_blob_bytes = 0
        raw_new_bytes = 0
        dedup_hits = 0
        pack_ms = 0.0
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p11_manifests WHERE graph_id = %s", (gid,))
            self._register_graph(
                cur, gid, org_id or graph.get("org_id", "org-001"), project_id or graph.get("project_id", "proj-001"),
                gid, sh, len(nodes), len(edges), ts_iso=ts,
            )
            all_hashes = list(uniq.keys())
            cur.execute("SELECT content_hash FROM p11_cas_blobs WHERE content_hash = ANY(%s)", (all_hashes,))
            existing = {r[0] for r in cur.fetchall()}
            to_insert = []
            t_pk0 = time.perf_counter()
            for ch, (kind, obj) in uniq.items():
                if ch in existing:
                    dedup_hits += 1
                else:
                    comp, raw_len, _ = encode_binary_compressed(obj, level=3)
                    new_blob_bytes += len(comp)
                    raw_new_bytes += raw_len
                    to_insert.append((ch, kind, raw_len, len(comp), comp))
            pack_ms = (time.perf_counter() - t_pk0) * 1000.0
            if to_insert:
                cur.executemany(
                    "INSERT INTO p11_cas_blobs (content_hash, entity_kind, raw_bytes, stored_bytes, payload) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (content_hash) DO NOTHING",
                    to_insert,
                )
            cur.execute(
                "INSERT INTO p11_manifests (graph_id, revision, state_hash, node_count, edge_count, is_noop, manifest_bytes, created_at) VALUES (%s, 1, %s, %s, %s, FALSE, %s, %s::timestamptz)",
                (gid, sh, len(nodes), len(edges), man_blob, ts),
            )
        conn.commit()
        db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - pack_ms)
        return CommitMetrics(
            variant_id=self.variant_id, graph_id=gid, revision=1, state_hash=sh, kind="cas",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(hash_ms, 4), serialize_ms=round(man_ms + pack_ms, 4),
            raw_bytes=raw_new_bytes + man_raw, stored_bytes=new_blob_bytes + len(man_blob),
            wal_bytes_delta=max(0, self._wal_now() - wal0),
            dedup_hits=dedup_hits, dedup_total=len(uniq),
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

        uniq, n_hashes, e_hashes, hash_ms = self._hash_entities(nodes, edges)
        man_blob, man_raw, man_ms = encode_cas_manifest(n_hashes, e_hashes)

        conn = self.conn()
        new_blob_bytes = 0
        raw_new_bytes = 0
        dedup_hits = 0
        pack_ms = 0.0
        try:
            t_db0 = time.perf_counter()
            with conn.cursor() as cur:
                new_rev, prev_hash = self._cas_advance_revision(
                    cur, graph_id, expected_revision, sh, len(nodes), len(edges), ts, pessimistic_lock=pessimistic_lock
                )
                is_noop = bool(suppress_noop and prev_hash == sh)
                if is_noop:
                    dedup_hits = len(uniq)
                    cur.execute(
                        "INSERT INTO p11_manifests (graph_id, revision, state_hash, node_count, edge_count, is_noop, manifest_bytes, created_at) VALUES (%s, %s, %s, %s, %s, TRUE, %s, %s::timestamptz)",
                        (graph_id, new_rev, sh, len(nodes), len(edges), man_blob, ts),
                    )
                else:
                    all_hashes = list(uniq.keys())
                    cur.execute("SELECT content_hash FROM p11_cas_blobs WHERE content_hash = ANY(%s)", (all_hashes,))
                    existing = {r[0] for r in cur.fetchall()}
                    to_insert = []
                    t_pk0 = time.perf_counter()
                    for ch, (kind, obj) in uniq.items():
                        if ch in existing:
                            dedup_hits += 1
                        else:
                            comp, raw_len, _ = encode_binary_compressed(obj, level=3)
                            new_blob_bytes += len(comp)
                            raw_new_bytes += raw_len
                            to_insert.append((ch, kind, raw_len, len(comp), comp))
                    pack_ms = (time.perf_counter() - t_pk0) * 1000.0
                    if to_insert:
                        cur.executemany(
                            "INSERT INTO p11_cas_blobs (content_hash, entity_kind, raw_bytes, stored_bytes, payload) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (content_hash) DO NOTHING",
                            to_insert,
                        )
                    cur.execute(
                        "INSERT INTO p11_manifests (graph_id, revision, state_hash, node_count, edge_count, is_noop, manifest_bytes, created_at) VALUES (%s, %s, %s, %s, %s, FALSE, %s, %s::timestamptz)",
                        (graph_id, new_rev, sh, len(nodes), len(edges), man_blob, ts),
                    )
            conn.commit()
            db_ms = max(0.0, (time.perf_counter() - t_db0) * 1000.0 - pack_ms)
        except Exception:
            conn.rollback()
            raise

        return CommitMetrics(
            variant_id=self.variant_id, graph_id=graph_id, revision=new_rev, state_hash=sh,
            kind="noop" if is_noop else "cas",
            total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(db_ms, 4),
            diff_ms=round(hash_ms, 4), serialize_ms=round(man_ms + pack_ms, 4),
            raw_bytes=raw_new_bytes + man_raw, stored_bytes=new_blob_bytes + len(man_blob),
            wal_bytes_delta=max(0, self._wal_now() - wal0),
            is_noop=is_noop, dedup_hits=dedup_hits, dedup_total=len(uniq),
        )

    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        t0 = time.perf_counter()
        t_db0 = time.perf_counter()
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT state_hash, manifest_bytes FROM p11_manifests WHERE graph_id = %s AND revision = %s",
                (graph_id, revision),
            )
            mrow = cur.fetchone()
            if mrow is None:
                raise GraphNotFoundError(f"P11 revision not found: {graph_id}@{revision}")
            sh = str(mrow[0])
            mblob = bytes(mrow[1])
            n_hashes, e_hashes, man_deser_ms = decode_cas_manifest(mblob)
            all_h = list(set(n_hashes) | set(e_hashes))
            blob_map: dict[str, bytes] = {}
            if all_h:
                cur.execute("SELECT content_hash, payload FROM p11_cas_blobs WHERE content_hash = ANY(%s)", (all_h,))
                for ch, pl in cur.fetchall():
                    blob_map[str(ch)] = bytes(pl)
        db_ms = (time.perf_counter() - t_db0) * 1000.0 - man_deser_ms

        t_des0 = time.perf_counter()
        decoded_cache: dict[str, dict[str, Any]] = {}
        for ch, b in blob_map.items():
            decoded_cache[ch], _ = decode_binary_compressed(b)
        nodes = [decoded_cache[ch] for ch in n_hashes]
        edges = [decoded_cache[ch] for ch in e_hashes]
        deser_ms = man_deser_ms + (time.perf_counter() - t_des0) * 1000.0
        bytes_read = len(mblob) + sum(len(b) for b in blob_map.values())

        return (
            {"graph_id": graph_id, "revision": revision, "nodes": nodes, "edges": edges, "state_hash": sh},
            ReadMetrics(
                variant_id=self.variant_id, graph_id=graph_id, revision=revision, state_hash=sh,
                node_count=len(nodes), edge_count=len(edges),
                total_ms=round((time.perf_counter() - t0) * 1000.0, 4), db_ms=round(max(0.0, db_ms), 4),
                deserialize_ms=round(deser_ms, 4), chain_length=1, bytes_read=bytes_read,
            ),
        )

    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        with self.conn().cursor() as cur:
            cur.execute(
                "SELECT revision FROM p11_manifests WHERE graph_id = %s AND created_at <= %s::timestamptz ORDER BY revision DESC LIMIT 1",
                (graph_id, timestamp_iso),
            )
            row = cur.fetchone()
        if row is None:
            raise GraphNotFoundError(f"No P11 revision <= {timestamp_iso} for {graph_id}")
        return self.get_revision(graph_id, int(row[0]))

    def delete_graph(self, graph_id: str) -> float:
        t0 = time.perf_counter()
        conn = self.conn()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM p11_manifests WHERE graph_id = %s", (graph_id,))
            cur.execute("DELETE FROM gb02_graphs WHERE variant_id = %s AND graph_id = %s", (self.variant_id, graph_id))
        conn.commit()
        return round((time.perf_counter() - t0) * 1000.0, 4)
