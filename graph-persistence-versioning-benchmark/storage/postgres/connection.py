"""PostgreSQL 17 connection manager, schema loader, and deep telemetry introspection."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

DEFAULT_PG_DSN = "postgresql://gb02:gb02benchpass@postgres:5432/gb02"
SCHEMAS_DIR = Path(__file__).resolve().parents[2] / "schemas"


def get_pg_dsn(dsn: str | None = None) -> str:
    return dsn or os.environ.get("GB02_PG_DSN", DEFAULT_PG_DSN)


def connect_pg(dsn: str | None = None, *, autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(get_pg_dsn(dsn), autocommit=autocommit)


def init_all_schemas(dsn: str | None = None) -> list[str]:
    """Execute all ordered SQL schema files idempotently."""
    applied: list[str] = []
    sql_files = sorted(SCHEMAS_DIR.glob("*.sql"))
    with connect_pg(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for sf in sql_files:
                cur.execute(sf.read_text(encoding="utf-8"))
                applied.append(sf.name)
    return applied


def get_wal_bytes(conn: psycopg.Connection) -> int:
    """Read cumulative PostgreSQL WAL bytes from `pg_stat_wal` (PG 14+)."""
    with conn.cursor() as cur:
        cur.execute("SELECT COALESCE(wal_bytes, 0)::bigint FROM pg_stat_wal")
        row = cur.fetchone()
        return int(row[0]) if row else 0


def get_relation_sizes(conn: psycopg.Connection, table_names: list[str]) -> dict[str, Any]:
    """Collect exact heap, TOAST, index, and total relation sizes (including partition children)."""
    total_bytes = 0
    table_bytes = 0
    index_bytes = 0
    toast_bytes = 0
    per_table: dict[str, dict[str, int]] = {}

    with conn.cursor() as cur:
        for tname in table_names:
            cur.execute(
                """
                WITH target_rels AS (
                    SELECT c.oid, c.relname, c.relkind, c.reltoastrelid
                    FROM pg_class c
                    WHERE c.relname = %s
                    UNION ALL
                    SELECT child.oid, child.relname, child.relkind, child.reltoastrelid
                    FROM pg_inherits inh
                    JOIN pg_class parent ON parent.oid = inh.inhparent
                    JOIN pg_class child ON child.oid = inh.inhrelid
                    WHERE parent.relname = %s
                )
                SELECT
                    COALESCE(SUM(pg_total_relation_size(oid)), 0)::bigint AS total_b,
                    COALESCE(SUM(pg_relation_size(oid)), 0)::bigint AS main_b,
                    COALESCE(SUM(pg_indexes_size(oid)), 0)::bigint AS idx_b,
                    COALESCE(SUM(CASE WHEN reltoastrelid <> 0 THEN pg_total_relation_size(reltoastrelid) ELSE 0 END), 0)::bigint AS toast_b
                FROM target_rels
                WHERE relkind IN ('r', 'm')
                """,
                (tname, tname),
            )
            row = cur.fetchone()
            if not row:
                continue
            tb, mb, ib, tob = int(row[0]), int(row[1]), int(row[2]), int(row[3])
            per_table[tname] = {
                "total_bytes": tb,
                "table_bytes": mb,
                "index_bytes": ib,
                "toast_bytes": tob,
            }
            total_bytes += tb
            table_bytes += mb
            index_bytes += ib
            toast_bytes += tob

    return {
        "total_bytes": total_bytes,
        "table_bytes": table_bytes,
        "index_bytes": index_bytes,
        "toast_bytes": toast_bytes,
        "per_table": per_table,
    }


def collect_pg_maintenance_stats(conn: psycopg.Connection, table_prefixes: tuple[str, ...] = ("p0", "p1", "gb02_")) -> dict[str, Any]:
    """Collect `pg_stat_user_tables`, `pg_stat_wal`, `pg_stat_io`, and top `pg_stat_statements`."""
    out: dict[str, Any] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT relname, n_live_tup, n_dead_tup, seq_scan, idx_scan,
                   n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd,
                   vacuum_count, autovacuum_count, analyze_count, autoanalyze_count,
                   pg_total_relation_size(relid)::bigint AS total_bytes,
                   pg_indexes_size(relid)::bigint AS index_bytes
            FROM pg_stat_user_tables
            ORDER BY pg_total_relation_size(relid) DESC
            LIMIT 40
            """
        )
        out["tables"] = [
            {
                "table": r[0],
                "live_tup": int(r[1] or 0),
                "dead_tup": int(r[2] or 0),
                "seq_scan": int(r[3] or 0),
                "idx_scan": int(r[4] or 0),
                "ins": int(r[5] or 0),
                "upd": int(r[6] or 0),
                "del": int(r[7] or 0),
                "hot_upd": int(r[8] or 0),
                "vacuum_count": int(r[9] or 0),
                "autovacuum_count": int(r[10] or 0),
                "total_bytes": int(r[13] or 0),
                "index_bytes": int(r[14] or 0),
            }
            for r in cur.fetchall()
            if not table_prefixes or r[0].startswith(table_prefixes)
        ]

        cur.execute(
            "SELECT wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync FROM pg_stat_wal"
        )
        w = cur.fetchone()
        if w:
            out["wal"] = {
                "wal_records": int(w[0] or 0),
                "wal_fpi": int(w[1] or 0),
                "wal_bytes": int(w[2] or 0),
                "wal_buffers_full": int(w[3] or 0),
                "wal_write": int(w[4] or 0),
                "wal_sync": int(w[5] or 0),
            }

        try:
            cur.execute(
                """
                SELECT backend_type, object, context, reads, writes, extends, hits, evictions, fsyncs
                FROM pg_stat_io
                WHERE COALESCE(reads, 0) + COALESCE(writes, 0) + COALESCE(hits, 0) > 0
                ORDER BY COALESCE(writes, 0) + COALESCE(reads, 0) DESC
                LIMIT 20
                """
            )
            out["io"] = [
                {
                    "backend_type": r[0],
                    "object": r[1],
                    "context": r[2],
                    "reads": int(r[3] or 0),
                    "writes": int(r[4] or 0),
                    "extends": int(r[5] or 0),
                    "hits": int(r[6] or 0),
                    "evictions": int(r[7] or 0),
                    "fsyncs": int(r[8] or 0),
                }
                for r in cur.fetchall()
            ]
        except Exception:
            out["io"] = []

        try:
            cur.execute(
                """
                SELECT LEFT(query, 160), calls, ROUND(total_exec_time::numeric, 2),
                       ROUND(mean_exec_time::numeric, 3), rows, shared_blks_hit, shared_blks_read, wal_bytes
                FROM pg_stat_statements
                ORDER BY total_exec_time DESC
                LIMIT 15
                """
            )
            out["top_statements"] = [
                {
                    "query": r[0],
                    "calls": int(r[1] or 0),
                    "total_exec_ms": float(r[2] or 0.0),
                    "mean_exec_ms": float(r[3] or 0.0),
                    "rows": int(r[4] or 0),
                    "shared_blks_hit": int(r[5] or 0),
                    "shared_blks_read": int(r[6] or 0),
                    "wal_bytes": int(r[7] or 0),
                }
                for r in cur.fetchall()
            ]
        except Exception:
            out["top_statements"] = []

        cur.execute("SELECT pg_database_size(current_database())::bigint")
        out["database_size_bytes"] = int(cur.fetchone()[0])
    return out


def explain_analyze_query(conn: psycopg.Connection, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any]:
    """Run EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) and extract plan summary."""
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) {sql}", params)
        plan_json = cur.fetchone()[0]
    root = plan_json[0] if isinstance(plan_json, list) else plan_json
    plan = root.get("Plan", {})
    return {
        "execution_time_ms": float(root.get("Execution Time", 0.0)),
        "planning_time_ms": float(root.get("Planning Time", 0.0)),
        "node_type": plan.get("Node Type"),
        "shared_hit_blocks": int(plan.get("Shared Hit Blocks", 0)),
        "shared_read_blocks": int(plan.get("Shared Read Blocks", 0)),
        "wal_bytes": int(plan.get("WAL Bytes", 0)),
        "raw_plan": root,
    }
