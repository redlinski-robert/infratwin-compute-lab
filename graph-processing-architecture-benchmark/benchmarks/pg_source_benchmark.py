"""Stage II PostgreSQL 17 Source-of-Truth Graph Rebuild Benchmark.

Measures storing and restoring a graph from PostgreSQL 17 (matching InfraTwin Studio's
authoritative relational data store) into Python Native RAM, enabling a fair apples-to-apples
comparison alongside JSON Snapshot, Binary MessagePack+ZLib Snapshot, SQLite WAL, and Local Neo4j.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.graph_generator import SIZE_SPECS, generate_graph

_spec = importlib.util.spec_from_file_location("pg_py_native", ROOT / "implementations/python-native/engine.py")
_mod = importlib.util.module_from_spec(_spec)
assert _spec and _spec.loader
_spec.loader.exec_module(_mod)
PythonNativeGraphEngine = _mod.PythonNativeGraphEngine


def run_pg_restore_benchmark(dsn: str, sizes: list[str]) -> dict[str, Any]:
    results: dict[str, Any] = {}
    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS gb_projects (
                    project_id TEXT PRIMARY KEY,
                    version INT NOT NULL,
                    state_hash TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS gb_nodes (
                    project_id TEXT NOT NULL,
                    id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    type_key TEXT NOT NULL,
                    layer TEXT NOT NULL,
                    parent_id TEXT,
                    properties JSONB NOT NULL,
                    PRIMARY KEY (project_id, id)
                );
                CREATE TABLE IF NOT EXISTS gb_edges (
                    project_id TEXT NOT NULL,
                    id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    target TEXT NOT NULL,
                    rel_type TEXT NOT NULL,
                    propagates_availability BOOLEAN NOT NULL,
                    properties JSONB NOT NULL,
                    PRIMARY KEY (project_id, id)
                );
                """
            )
        conn.commit()

        for sz in sizes:
            n_nodes, n_edges = SIZE_SPECS[sz]
            g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=20261204, project_id=f"pg-stage2-{sz}")
            pid = g["project_id"]

            # Save into PostgreSQL (ACID transaction)
            t_save0 = time.perf_counter()
            with conn.cursor() as cur:
                cur.execute("DELETE FROM gb_edges WHERE project_id = %s", (pid,))
                cur.execute("DELETE FROM gb_nodes WHERE project_id = %s", (pid,))
                cur.execute(
                    "INSERT INTO gb_projects VALUES (%s, %s, %s) ON CONFLICT (project_id) DO UPDATE SET version=EXCLUDED.version, state_hash=EXCLUDED.state_hash",
                    (pid, 1, g["state_hash"]),
                )
                with cur.copy("COPY gb_nodes (project_id, id, name, type_key, layer, parent_id, properties) FROM STDIN") as copy:
                    for n in g["nodes"]:
                        copy.write_row((pid, n["id"], n["name"], n["type_key"], n["layer"], n["parent_id"], json.dumps(n["properties"])))
                with cur.copy("COPY gb_edges (project_id, id, source, target, rel_type, propagates_availability, properties) FROM STDIN") as copy:
                    for e in g["edges"]:
                        copy.write_row((pid, e["id"], e["source"], e["target"], e["rel_type"], e["propagates_availability"], json.dumps(e["properties"])))
            conn.commit()
            save_ms = (time.perf_counter() - t_save0) * 1000.0

            # Measure PostgreSQL relation footprint
            with conn.cursor() as cur:
                cur.execute("SELECT pg_total_relation_size('gb_nodes') + pg_total_relation_size('gb_edges')")
                pg_bytes = int(cur.fetchone()[0])

            # Restore from PostgreSQL into Python Native RAM (5 repeats)
            load_samples: list[float] = []
            hash_ok = True
            eng = PythonNativeGraphEngine(track="opt")
            for _ in range(5):
                t_l0 = time.perf_counter()
                with conn.cursor() as cur:
                    cur.execute("SELECT id, name, type_key, layer, parent_id, properties FROM gb_nodes WHERE project_id = %s", (pid,))
                    nodes = [
                        {"id": r[0], "name": r[1], "type_key": r[2], "layer": r[3], "parent_id": r[4], "properties": r[5]}
                        for r in cur.fetchall()
                    ]
                    cur.execute("SELECT id, source, target, rel_type, propagates_availability, properties FROM gb_edges WHERE project_id = %s", (pid,))
                    edges = [
                        {"id": r[0], "source": r[1], "target": r[2], "rel_type": r[3], "propagates_availability": r[4], "properties": r[5]}
                        for r in cur.fetchall()
                    ]
                bres = eng.build_graph(pid, nodes, edges, version=1)
                load_samples.append(round((time.perf_counter() - t_l0) * 1000.0, 4))
                if bres["state_hash"] != g["state_hash"]:
                    hash_ok = False

            load_samples.sort()
            results[sz] = {
                "nodes": n_nodes,
                "edges": len(g["edges"]),
                "save_pg_ms": round(save_ms, 4),
                "load_pg_to_ram_p50_ms": load_samples[len(load_samples) // 2],
                "load_pg_to_ram_samples_ms": load_samples,
                "pg_relation_bytes": pg_bytes,
                "durability_class": "D2_POSTGRESQL_ACID",
                "hash_match": hash_ok,
            }
    return results


if __name__ == "__main__":
    dsn = os.environ.get("GRAPH_PG_DSN", "postgresql://graphbench:graphbenchpass@postgres:5432/graphbench")
    sizes = sys.argv[1:] if len(sys.argv) > 1 else ["XS", "S", "M"]
    print(json.dumps(run_pg_restore_benchmark(dsn, sizes), indent=2))
