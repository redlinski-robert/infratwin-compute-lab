"""CLI local-engine benchmark runner for Python Native (A) & Python+Neo4j (C).

Mirrors implementations/csharp-native/Program.cs LocalBenchmarkCli exactly so Stage I
pure-engine measurements (cold vs warm, equiv vs opt, persistence JSON/binary/SQLite)
are strictly apples-to-apples between Python and C#.
"""
from __future__ import annotations

import importlib.util
import json
import os
import resource
import sys
import time
from pathlib import Path
from typing import Any

import psutil

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def _measure_once(fn) -> float:
    t0 = time.perf_counter()
    fn()
    return round((time.perf_counter() - t0) * 1000.0, 4)


def main() -> None:
    # Usage: local_bench_cli.py <dataset.json> <native|neo4j> <equiv|opt> <warmup> <repeats> [rule_dataset.json]
    ds_path = Path(sys.argv[1])
    eng_kind = sys.argv[2] if len(sys.argv) > 2 else "native"
    track = sys.argv[3] if len(sys.argv) > 3 else "equiv"
    warmup = int(sys.argv[4]) if len(sys.argv) > 4 else 2
    repeats = int(sys.argv[5]) if len(sys.argv) > 5 else 10
    rule_path = Path(sys.argv[6]) if len(sys.argv) > 6 and sys.argv[6] else None

    t_proc0 = time.perf_counter()
    ds = json.loads(ds_path.read_text(encoding="utf-8"))

    if eng_kind == "neo4j":
        mod = _load("py_neo4j_engine", "implementations/python-neo4j/engine.py")
        eng = mod.PythonNeo4jGraphEngine(track=track)
        rt_name = "python-neo4j"
    else:
        mod = _load("py_native_engine", "implementations/python-native/engine.py")
        eng = mod.PythonNativeGraphEngine(track=track)
        rt_name = "python-native"

    pid = ds["project_id"]
    nodes = ds["nodes"]
    edges = ds["edges"]
    qs = ds["query_samples"]
    point_id = qs["point_node_id"]
    hub_id = qs["hub_node_id"]
    path_src = qs["path_source_id"]
    path_tgt = qs["path_target_id"]
    sub_roots = qs["subgraph_roots"]

    cold: dict[str, float] = {}
    warm: dict[str, list[float]] = {}

    cold["build_graph"] = _measure_once(lambda: eng.build_graph(pid, nodes, edges, version=1))
    cold["get_node"] = _measure_once(lambda: eng.get_node(pid, point_id))
    cold["get_neighbors"] = _measure_once(lambda: eng.get_neighbors(pid, hub_id, "both", None))
    cold["get_dependencies"] = _measure_once(lambda: eng.get_dependencies(pid, point_id, 4, None, False))
    cold["get_reverse_dependencies"] = _measure_once(lambda: eng.get_reverse_dependencies(pid, hub_id, 4, None, True))
    cold["shortest_path"] = _measure_once(lambda: eng.find_shortest_path(pid, path_src, path_tgt, 8, None))
    cold["extract_subgraph"] = _measure_once(lambda: eng.extract_subgraph(pid, sub_roots, 2, "both", None))
    cold["filter_graph"] = _measure_once(lambda: eng.filter_graph(pid, node_type="app_basic", layer="application", property_filters={"zone": "dmz"}))
    cold["detect_cycles"] = _measure_once(lambda: eng.detect_cycles(pid, None))
    cold["get_graph"] = _measure_once(lambda: eng.get_graph(pid))

    if rule_path is not None and rule_path.exists():
        rds = json.loads(rule_path.read_text(encoding="utf-8"))
        cold["build_from_rules"] = _measure_once(
            lambda: eng.build_graph(rds["project_id"], rds["nodes"], None, rules=rds["rules"], version=1)
        )
        warm["build_from_rules"] = [
            _measure_once(lambda: eng.build_graph(rds["project_id"], rds["nodes"], None, rules=rds["rules"], version=1))
            for _ in range(min(repeats, 5))
        ]

    ops = [
        ("build_graph", lambda: eng.build_graph(pid, nodes, edges, version=1), min(repeats, 5)),
        ("get_node", lambda: eng.get_node(pid, point_id), repeats),
        ("get_neighbors", lambda: eng.get_neighbors(pid, hub_id, "both", None), repeats),
        ("get_dependencies", lambda: eng.get_dependencies(pid, point_id, 4, None, False), repeats),
        ("get_reverse_dependencies", lambda: eng.get_reverse_dependencies(pid, hub_id, 4, None, True), repeats),
        ("shortest_path", lambda: eng.find_shortest_path(pid, path_src, path_tgt, 8, None), repeats),
        ("extract_subgraph", lambda: eng.extract_subgraph(pid, sub_roots, 2, "both", None), repeats),
        ("filter_graph", lambda: eng.filter_graph(pid, node_type="app_basic", layer="application", property_filters={"zone": "dmz"}), repeats),
        ("detect_cycles", lambda: eng.detect_cycles(pid, None), min(repeats, 7)),
        ("get_graph", lambda: eng.get_graph(pid), min(repeats, 7)),
        ("update_properties", lambda: eng.update_properties(pid, "node", point_id, {"criticality": 4}), min(repeats, 7)),
    ]

    for name, fn, max_rep in ops:
        for _ in range(warmup):
            fn()
        warm[name] = [_measure_once(fn) for _ in range(max_rep)]

    persistence: dict[str, Any] = {}
    if eng_kind == "native":
        for fmt in ("json", "binary", "sqlite"):
            sres = eng.save_graph(pid, fmt=fmt)
            lres = eng.load_graph(pid, fmt=fmt)
            persistence[fmt] = {
                "save_ms": sres["engine_ms"],
                "load_ms": lres["load_total_ms"],
                "bytes": sres["bytes"],
                "durability_class": sres["durability_class"],
                "hash_match": sres["state_hash"] == lres["state_hash"],
            }

    proc = psutil.Process(os.getpid())
    rss_mib = round(proc.memory_info().rss / (1024 * 1024), 3)
    peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mib = round(peak_kb / 1024.0, 3)
    cpu_s = round(sum(proc.cpu_times()[:2]), 4)
    if eng_kind == "neo4j":
        eng.close()

    print(
        json.dumps(
            {
                "runtime": rt_name,
                "track": track,
                "nodes": len(nodes),
                "edges": len(edges),
                "cold_ms": cold,
                "warm_ms": warm,
                "persistence": persistence,
                "rss_mib": rss_mib,
                "peak_rss_mib": peak_mib,
                "cpu_time_s": cpu_s,
                "total_elapsed_s": round(time.perf_counter() - t_proc0, 4),
            }
        )
    )


if __name__ == "__main__":
    main()
