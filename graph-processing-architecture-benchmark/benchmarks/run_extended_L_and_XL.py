"""Extended L-scale (100k/300k, all 4 engines) and Compact-CSR XL (1M/3M) Runner.

Leverages ~4.6 GiB available Docker VM headroom safely:
1. Full standard-contract L (100k/300k) for:
   - L01 Python Native (equiv + opt, 3584m cap)
   - L02 C# Native (equiv + opt, 3584m cap, DOTNET_GCServer=0)
   - L03 Python + Neo4j (equiv, server heap 512m..1536m, pagecache 512m)
   - L04 C# + Neo4j (equiv, server heap 512m..1536m, pagecache 512m)
2. Full standard-contract M (10k/30k) for L03 & L04 against Neo4j 1.5g heap
   (contrasting with local 256m heap limit measured in Stage I).
3. Compact-CSR topology-only XL (1,000,000 nodes / 3,000,000 edges) Python vs C#
   (explicitly separated from full-property contract XL, which remains SKIPPED_MEMORY_GUARD).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "results" / "raw"


def _run_json(cmd: list[str], timeout: int = 360) -> dict[str, Any]:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "timeout_s": timeout}
    if p.returncode != 0:
        return {"status": "ERROR", "returncode": p.returncode, "stderr": p.stderr[-800:]}
    for line in reversed(p.stdout.strip().splitlines()):
        if line.startswith("{"):
            d = json.loads(line)
            d["status"] = "OK"
            return d
    return {"status": "PARSE_ERROR", "stdout": p.stdout[-400:]}


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    parser = argparse.ArgumentParser(description="Extended L-scale (100k/300k) and Compact-CSR XL (1M/3M) Runner")
    parser.add_argument("--raw-dir", default=str(RAW_DIR), help="Target raw directory (default: results/raw)")
    args = parser.parse_args()
    raw_dir = Path(args.raw_dir).resolve()
    raw_dir.mkdir(parents=True, exist_ok=True)

    out: dict[str, Any] = {"full_contract_L_3584m": {}, "neo4j_1536m_heap_M_and_L": {}, "compact_csr_XL_1M_3M": {}}

    # 1. Native L (100k/300k) in 3584m cap (Python & C#, equiv & opt)
    native_jobs = [
        ("L01_python_native_equiv", ["docker", "run", "--rm", "--cpus=2.0", "--memory=3584m", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-python:latest", "python3", "/app/implementations/python-native/local_bench_cli.py", "/app/datasets/infratwin_it_L.json", "native", "equiv", "1", "3"]),
        ("L01_python_native_opt", ["docker", "run", "--rm", "--cpus=2.0", "--memory=3584m", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-python:latest", "python3", "/app/implementations/python-native/local_bench_cli.py", "/app/datasets/infratwin_it_L.json", "native", "opt", "1", "3"]),
        ("L02_csharp_native_equiv", ["docker", "run", "--rm", "--cpus=2.0", "--memory=3584m", "-e", "DOTNET_GCServer=0", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-csharp:latest", "--bench-local", "/app/datasets/infratwin_it_L.json", "native", "equiv", "1", "3"]),
        ("L02_csharp_native_opt", ["docker", "run", "--rm", "--cpus=2.0", "--memory=3584m", "-e", "DOTNET_GCServer=0", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-csharp:latest", "--bench-local", "/app/datasets/infratwin_it_L.json", "native", "opt", "1", "3"]),
    ]
    for name, cmd in native_jobs:
        print(f"[EXT-L] Running {name}...")
        res = _run_json(cmd, timeout=360)
        out["full_contract_L_3584m"][name] = res
        print(f"  -> {name}: status={res.get('status')} peak_rss={res.get('peak_rss_mib')} MiB")

    # 2. Compact-CSR XL (1,000,000 nodes / 3,000,000 edges) Python vs C#
    print("[EXT-XL] Running compact-CSR XL (1M nodes / 3M edges) Python vs C#...")
    out["compact_csr_XL_1M_3M"]["python_compact_csr"] = _run_json(
        ["docker", "run", "--rm", "--cpus=2.0", "--memory=2048m", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-python:latest", "python3", "/app/benchmarks/xl_compact_probe.py", "1000000", "3000000"],
        timeout=300,
    )
    out["compact_csr_XL_1M_3M"]["csharp_compact_csr"] = _run_json(
        ["docker", "run", "--rm", "--cpus=2.0", "--memory=2048m", "-e", "DOTNET_GCServer=0", "-v", f"{ROOT}:/app:rw", "infratwin-graph-bench-csharp:latest", "--bench-xl-compact", "1000000", "3000000"],
        timeout=300,
    )
    print("  -> XL Compact results:", json.dumps({k: {"status": v.get("status"), "build_csr_ms": v.get("build_csr_ms"), "rev_d4_ms": v.get("rev_deps_d4_ms"), "reached": v.get("rev_deps_d4_reached"), "sp_len": v.get("shortest_path_len"), "peak_rss_mib": v.get("peak_rss_mib")} for k, v in out["compact_csr_XL_1M_3M"].items()}))

    # 3. Neo4j with 1536m server heap for M (10k/30k) and L (100k/300k)
    net_name = "infratwin-graph-bench-extnet"
    neo_name = "infratwin-graph-bench-neo4j-ext"
    subprocess.run(["docker", "rm", "-f", neo_name], capture_output=True)
    subprocess.run(["docker", "network", "rm", net_name], capture_output=True)
    subprocess.run(["docker", "network", "create", net_name], check=True, capture_output=True)
    try:
        subprocess.run([
            "docker", "run", "-d", "--name", neo_name, "--network", net_name, "--network-alias", "neo4j",
            "--cpus=2.0", "--memory=2560m",
            "-e", "NEO4J_AUTH=neo4j/graphbenchpass",
            "-e", "NEO4J_server_memory_heap_initial__size=512m",
            "-e", "NEO4J_server_memory_heap_max__size=1536m",
            "-e", "NEO4J_server_memory_pagecache_size=512m",
            "-e", "NEO4J_dbms_usage__report_enabled=false",
            "infratwin-graph-bench-neo4j:latest",
        ], check=True, capture_output=True)

        # Wait for Neo4j ready
        print("[EXT-NEO4J] Waiting for Neo4j (1536m heap) readiness...")
        for _ in range(60):
            chk = subprocess.run(["docker", "exec", neo_name, "cypher-shell", "-u", "neo4j", "-p", "graphbenchpass", "RETURN 1"], capture_output=True)
            if chk.returncode == 0:
                break
            time.sleep(1.5)

        for sz, w_cnt, r_cnt, to_s in [("M", "1", "5", 240), ("L", "1", "2", 360)]:
            print(f"[EXT-NEO4J] Running L03_python_neo4j size={sz} (1536m heap)...")
            res_py = _run_json([
                "docker", "run", "--rm", "--cpus=2.0", "--memory=1280m", "--network", net_name,
                "-e", "GRAPH_NEO4J_URI=bolt://neo4j:7687", "-e", "GRAPH_NEO4J_USER=neo4j", "-e", "GRAPH_NEO4J_PASSWORD=graphbenchpass",
                "-v", f"{ROOT}:/app:rw",
                "infratwin-graph-bench-python:latest", "python3", "/app/implementations/python-native/local_bench_cli.py",
                f"/app/datasets/infratwin_it_{sz}.json", "neo4j", "equiv", w_cnt, r_cnt,
            ], timeout=to_s)
            out["neo4j_1536m_heap_M_and_L"][f"L03_python_neo4j_{sz}"] = res_py
            print(f"  -> L03 {sz}: status={res_py.get('status')}")

            print(f"[EXT-NEO4J] Running L04_csharp_neo4j size={sz} (1536m heap)...")
            res_cs = _run_json([
                "docker", "run", "--rm", "--cpus=2.0", "--memory=1280m", "--network", net_name,
                "-e", "DOTNET_GCServer=0",
                "-e", "GRAPH_NEO4J_URI=bolt://neo4j:7687", "-e", "GRAPH_NEO4J_USER=neo4j", "-e", "GRAPH_NEO4J_PASSWORD=graphbenchpass",
                "-e", "GRAPH_CYPHER_SPEC=/app/contracts/cypher_queries.json",
                "-v", f"{ROOT}:/app:rw",
                "infratwin-graph-bench-csharp:latest", "--bench-local",
                f"/app/datasets/infratwin_it_{sz}.json", "neo4j", "equiv", w_cnt, r_cnt,
            ], timeout=to_s)
            out["neo4j_1536m_heap_M_and_L"][f"L04_csharp_neo4j_{sz}"] = res_cs
            print(f"  -> L04 {sz}: status={res_cs.get('status')}")
    finally:
        subprocess.run(["docker", "rm", "-f", neo_name], capture_output=True)
        subprocess.run(["docker", "network", "rm", net_name], capture_output=True)

    (raw_dir / "stage1_extended_L_and_XL.json").write_text(json.dumps(out, indent=2), encoding="utf-8")

    # Merge completed L-scale native measurements cleanly into stage1_local.json so charts reflect full XS..L curves
    s1_path = raw_dir / "stage1_local.json"
    if s1_path.exists():
        s1 = json.loads(s1_path.read_text(encoding="utf-8"))
        s1["extended_L_and_XL_run"] = out
        for track, py_k, cs_k in [("equiv", "L01_python_native_equiv", "L02_csharp_native_equiv"), ("opt", "L01_python_native_opt", "L02_csharp_native_opt")]:
            if out["full_contract_L_3584m"].get(py_k, {}).get("status") == "OK":
                s1["pure_engine"][track]["L"]["L01_python_native"] = out["full_contract_L_3584m"][py_k]
            if out["full_contract_L_3584m"].get(cs_k, {}).get("status") == "OK":
                s1["pure_engine"][track]["L"]["L02_csharp_native"] = out["full_contract_L_3584m"][cs_k]
        for sz in ("M", "L"):
            if out["neo4j_1536m_heap_M_and_L"].get(f"L03_python_neo4j_{sz}", {}).get("status") == "OK":
                s1["pure_engine"]["equiv"][sz]["L03_python_neo4j_server_heap_1536m"] = out["neo4j_1536m_heap_M_and_L"][f"L03_python_neo4j_{sz}"]
            if out["neo4j_1536m_heap_M_and_L"].get(f"L04_csharp_neo4j_{sz}", {}).get("status") == "OK":
                s1["pure_engine"]["equiv"][sz]["L04_csharp_neo4j_server_heap_1536m"] = out["neo4j_1536m_heap_M_and_L"][f"L04_csharp_neo4j_{sz}"]
        s1_path.write_text(json.dumps(s1, indent=2), encoding="utf-8")
    print(f"[EXT-DONE] Saved {raw_dir / 'stage1_extended_L_and_XL.json'} and merged into stage1_local.json!")


if __name__ == "__main__":
    main()
