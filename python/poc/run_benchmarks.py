"""Full Comparative Compute Architecture Benchmark Suite (Sections 20-32 / INFRA-366, INFRA-379).

Executes identical canonical JSON workloads across:
- Variant A: Initial PoC Python Baseline (unmodified Proof-of-Concept prototype at infratwin-studio@828f2b6)
- Variant B: Refined Python Candidate (production-engineered algorithms/data structures + NumPy + cProfile/tracemalloc)
- Variant C: Hybrid Python + C#/.NET 10 Release Core (warm JIT, cold-start, file/stdin/worker IPC)

Writes raw JSON evidence to results/benchmark_results.json and markdown report to
results/BENCHMARK_REPORT.md. Never invents metrics; marks untested hardware tiers NOT_EXECUTED.
"""
from __future__ import annotations

import cProfile
import gc
import io
import json
import os
import platform
import pstats
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
from pathlib import Path
from typing import Any, Callable

import numpy as np
import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))

from poc import engine_variant_a, engine_variant_b, generators
from poc.adapter import (
    DEFAULT_RUNNER_DLL,
    AdapterExecutionError,
    AdapterLimits,
    DotNetExecutionAdapter,
    PersistentDotNetWorker,
)

RESULTS_DIR = ROOT / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


def _pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 3)
    idx = (len(sorted_vals) - 1) * p
    lo = int(idx)
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = idx - lo
    return round(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac, 3)


def _stats(samples: list[float]) -> dict[str, float]:
    s = sorted(samples)
    return {
        "min_ms": round(s[0], 3) if s else 0.0,
        "p50_ms": _pct(s, 0.50),
        "p95_ms": _pct(s, 0.95),
        "p99_ms": _pct(s, 0.99),
        "mean_ms": round(statistics.fmean(s), 3) if s else 0.0,
        "max_ms": round(s[-1], 3) if s else 0.0,
        "iters": len(s),
    }


def _bench_python(
    fn: Callable[[dict[str, Any]], dict[str, Any]],
    payload: dict[str, Any],
    *,
    warmup: int = 1,
    iters: int = 5,
    timeout_s: float = 25.0,
    measure_tracemalloc: bool = True,
) -> dict[str, Any]:
    """Measure clean wall-clock p50/p95/p99 and CPU time WITHOUT tracemalloc distortion,
    then measure tracemalloc peak memory in a separate untimed pass."""
    proc = psutil.Process(os.getpid())
    last_res: dict[str, Any] | None = None
    for _ in range(warmup):
        t0 = time.perf_counter()
        last_res = fn(payload)
        elapsed_s = time.perf_counter() - t0
        if elapsed_s > timeout_s:
            elapsed = elapsed_s * 1000.0
            return {
                "status": "SINGLE_RUN_TIMEOUT_GUARD",
                "wall": _stats([elapsed]),
                "cpu_mean_ms": round(elapsed, 3),
                "tracemalloc_peak_kb": 0.0,
                "rss_mb": round(proc.memory_info().rss / (1024 * 1024), 2),
                "state_digest": last_res["state_digest"],
                "completeness_status": last_res["completeness_status"],
                "summary": last_res["summary"],
            }

    # 1. Clean timing pass (ZERO tracemalloc overhead!)
    gc.collect()
    wall_samples: list[float] = []
    cpu_samples: list[float] = []
    for _ in range(iters):
        c0 = time.process_time()
        t0 = time.perf_counter()
        last_res = fn(payload)
        wall_ms = (time.perf_counter() - t0) * 1000.0
        cpu_ms = (time.process_time() - c0) * 1000.0
        wall_samples.append(wall_ms)
        cpu_samples.append(cpu_ms)
        if sum(wall_samples) / 1000.0 > timeout_s:
            break

    # 2. Separate untimed tracemalloc peak allocation pass (only if single iter < 3s)
    peak_bytes = 0
    if measure_tracemalloc and wall_samples and min(wall_samples) < 3000.0:
        gc.collect()
        tracemalloc.start()
        tracemalloc.reset_peak()
        fn(payload)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    rss_mb = proc.memory_info().rss / (1024 * 1024)
    assert last_res is not None
    return {
        "status": "OK",
        "wall": _stats(wall_samples),
        "cpu_mean_ms": round(statistics.fmean(cpu_samples), 3),
        "tracemalloc_peak_kb": round(peak_bytes / 1024.0, 2),
        "rss_mb": round(rss_mb, 2),
        "state_digest": last_res["state_digest"],
        "completeness_status": last_res["completeness_status"],
        "summary": last_res["summary"],
    }


def _bench_dotnet_warm(
    adapter: DotNetExecutionAdapter,
    payload: dict[str, Any],
    *,
    warmup: int = 2,
    iters: int = 5,
) -> dict[str, Any]:
    raw = adapter.run_native_bench(payload, warmup=warmup, iters=iters)
    samples = [float(x) for x in raw["samples_ms"]]
    return {
        "status": "OK",
        "wall": _stats(samples),
        "cold_first_iter_ms": round(float(raw["cold_first_exec_ms"]), 3),
        "deserialize_ms": round(float(raw["deserialize_ms"]), 3),
        "serialize_ms": round(float(raw["serialize_ms"]), 3),
        "cpu_p50_ms": round(float(raw["cpu_p50_ms"]), 3),
        "peak_rss_mb": round(float(raw["peak_rss_mb"]), 2),
        "managed_heap_mb": round(float(raw["managed_heap_mb"]), 2),
        "alloc_per_iter_kb": round(float(raw["avg_allocated_kb"]), 2),
        "gc_collections": {
            "gen0": int(raw["gc_gen0"]),
            "gen1": int(raw["gc_gen1"]),
            "gen2": int(raw["gc_gen2"]),
        },
        "state_digest": raw["state_digest"],
        "completeness_status": raw["completeness_status"],
        "summary": raw["summary"],
    }


def _collect_env_info() -> dict[str, Any]:
    cpu_model = platform.processor() or "unknown"
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.lower().startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    dotnet_ver = subprocess.run(["dotnet", "--version"], capture_output=True, text=True, check=False).stdout.strip()
    vm = psutil.virtual_memory()
    return {
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": cpu_model,
        "logical_cpus": os.cpu_count(),
        "container_ram_gb": round(vm.total / (1024**3), 2),
        "host_ram_note": "Host Windows 11 x64 has 15.4 GB physical RAM; Docker Desktop Linux VM allocated ~7.5 GB",
        "python_version": platform.python_version(),
        "dotnet_sdk_version": dotnet_ver,
        "numpy_version": np.__version__,
        "studio_commit_readonly": "828f2b6",
        "hardware_classes": {
            "tested_container_on_owner_workstation": "EXECUTED (Intel 18 logical cores, 7.5 GB Docker Linux VM on 15.4 GB Windows 11 host)",
            "low_power_8gb_laptop": "NOT_EXECUTED",
            "midrange_16gb_baremetal_linux": "NOT_EXECUTED",
            "workstation_32gb_64gb": "NOT_EXECUTED",
            "dedicated_server": "NOT_EXECUTED",
        },
        "native_windows_finding": (
            "On native Windows 11 host with Smart App Control / Application Control enabled, "
            "unsigned locally compiled .NET assemblies (InfraTwin.Poc.Runner.dll/.exe) failed to load "
            "with FileLoadException (0x800711C7). Containerized Linux execution (matching InfraTwin Studio "
            "Docker deployment) executed cleanly with 0 warnings/errors."
        ),
    }


def run_suite() -> dict[str, Any]:
    adapter = DotNetExecutionAdapter(limits=AdapterLimits(timeout_sec=180.0))
    report: dict[str, Any] = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "environment": _collect_env_info(),
        "graphs": [],
        "des": [],
        "security_scenarios": [],
        "populations": [],
        "cohorts_scaling": [],
        "numpy_vectorization": [],
        "rule_ast": [],
        "profiling_cprofile": {},
        "e2e_ipc": [],
        "cancellation": {},
        "local_first_resources": {},
    }

    # -----------------------------------------------------------------------
    # 1. SYNTHETIC GRAPHS (100 / 1,000 / 10,000 / 100,000 nodes + sparse/dense)
    # -----------------------------------------------------------------------
    print("\n=== Suite 1: Synthetic Graphs (100 .. 100,000 nodes) ===", flush=True)
    graph_specs = [
        (100, "mixed", "failure_propagation", True, 5),
        (1_000, "mixed", "failure_propagation", True, 5),
        (1_000, "dense", "failure_propagation", False, 5),
        (10_000, "mixed", "failure_propagation", False, 5),
        (10_000, "dense", "failure_propagation", False, 3),
        (100_000, "mixed", "failure_propagation", False, 3),
        (10_000, "mixed", "graph_build_and_traverse", False, 5),
        (100_000, "mixed", "graph_build_and_traverse", False, 3),
    ]
    for n_nodes, topo, op, run_a, iters in graph_specs:
        payload = generators.generate_graph_workload(n_nodes, topology=topo, operation=op)
        n_edges = len(payload["snapshot"]["relationships"])
        print(f"  [Graph] {op} n={n_nodes} edges={n_edges} topo={topo} ...", flush=True)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=min(3, iters), timeout_s=15.0) if run_a else {"status": "SKIPPED_O_E2_LIMIT"}
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=iters, timeout_s=45.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=iters)
        assert res_b["state_digest"] == res_c["state_digest"], f"Digest mismatch on graph {op} {n_nodes}!"

        b_p50 = res_b["wall"]["p50_ms"]
        c_p50 = res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"] if res_a["status"] in ("OK", "SINGLE_RUN_TIMEOUT_GUARD") else None
        speedup_ab = round(a_p50 / b_p50, 2) if (a_p50 and b_p50 > 0) else None
        speedup_bc = round(b_p50 / c_p50, 2) if c_p50 > 0 else None
        print(f"    A={a_p50}ms | B={b_p50}ms | C(warm)={c_p50}ms | A->B={speedup_ab}x | B->C={speedup_bc}x", flush=True)
        report["graphs"].append(
            {
                "operation": op,
                "nodes": n_nodes,
                "edges": n_edges,
                "topology": topo,
                "digest_match_bc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "speedup_a_to_b": speedup_ab,
                "speedup_b_to_c": speedup_bc,
            }
        )

    # Also measure Variant A graph_build_and_traverse at 1,000 nodes (O(E) scan bottleneck demonstration!)
    p_bfs_1k = generators.generate_graph_workload(1_000, topology="mixed", operation="graph_build_and_traverse")
    ra_bfs = _bench_python(engine_variant_a.execute, p_bfs_1k, warmup=1, iters=3, timeout_s=15.0)
    rb_bfs = _bench_python(engine_variant_b.execute, p_bfs_1k, warmup=1, iters=5, timeout_s=15.0)
    rc_bfs = _bench_dotnet_warm(adapter, p_bfs_1k, warmup=2, iters=5)
    assert ra_bfs["state_digest"] == rb_bfs["state_digest"] == rc_bfs["state_digest"]
    print(
        f"  [Graph BFS 1k] A={ra_bfs['wall']['p50_ms']}ms | B={rb_bfs['wall']['p50_ms']}ms | C={rc_bfs['wall']['p50_ms']}ms",
        flush=True,
    )
    report["graphs"].insert(
        2,
        {
            "operation": "graph_build_and_traverse",
            "nodes": 1_000,
            "edges": len(p_bfs_1k["snapshot"]["relationships"]),
            "topology": "mixed",
            "digest_match_bc": True,
            "variant_a": ra_bfs,
            "variant_b": rb_bfs,
            "variant_c": rc_bfs,
            "speedup_a_to_b": round(ra_bfs["wall"]["p50_ms"] / max(rb_bfs["wall"]["p50_ms"], 0.001), 2),
            "speedup_b_to_c": round(rb_bfs["wall"]["p50_ms"] / max(rc_bfs["wall"]["p50_ms"], 0.001), 2),
        },
    )

    # -----------------------------------------------------------------------
    # 2. DISCRETE EVENT SIMULATION (10k / 100k / 1M events)
    # -----------------------------------------------------------------------
    print("\n=== Suite 2: Discrete Event Simulation (10k .. 1M events) ===", flush=True)
    des_specs = [
        (1_000, 100, True, 5),
        (10_000, 500, True, 5),
        (100_000, 500, False, 5),
        (1_000_000, 500, False, 3),
    ]
    for n_ev, n_nodes, run_a, iters in des_specs:
        payload = generators.generate_des_workload(n_ev, n_nodes=n_nodes)
        print(f"  [DES] target_events={n_ev} nodes={n_nodes} ...", flush=True)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=2, timeout_s=20.0) if run_a else {"status": "SKIPPED_EXCEEDS_STUDIO_CAP"}
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=iters, timeout_s=60.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=iters)
        assert res_b["state_digest"] == res_c["state_digest"], f"Digest mismatch on DES {n_ev}!"
        ev_done = int(res_b["summary"]["events_processed"])
        b_p50 = res_b["wall"]["p50_ms"]
        c_p50 = res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"] if res_a["status"] in ("OK", "SINGLE_RUN_TIMEOUT_GUARD") else None
        tp_b = round(ev_done / (b_p50 / 1000.0), 1) if b_p50 > 0 else 0.0
        tp_c = round(ev_done / (c_p50 / 1000.0), 1) if c_p50 > 0 else 0.0
        print(
            f"    events={ev_done} | A={a_p50}ms | B={b_p50}ms ({tp_b:,.0f} ev/s) | C={c_p50}ms ({tp_c:,.0f} ev/s) | B->C={round(b_p50/max(c_p50,0.001),2)}x",
            flush=True,
        )
        report["des"].append(
            {
                "target_events": n_ev,
                "events_processed": ev_done,
                "nodes": n_nodes,
                "digest_match_bc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "throughput_b_ev_sec": tp_b,
                "throughput_c_ev_sec": tp_c,
                "speedup_a_to_b": round(a_p50 / max(b_p50, 0.001), 2) if a_p50 else None,
                "speedup_b_to_c": round(b_p50 / max(c_p50, 0.001), 2),
            }
        )

    # -----------------------------------------------------------------------
    # 3. SECURITY SCENARIOS (branching, controls, unknowns, cycles, dedup)
    # -----------------------------------------------------------------------
    print("\n=== Suite 3: Security Scenario Exploration ===", flush=True)
    for n_nodes, max_d, max_p in [(200, 8, 500), (1_000, 8, 500), (5_000, 8, 1_000)]:
        payload = generators.generate_security_scenario_workload(n_nodes, max_depth=max_d, max_paths=max_p)
        print(f"  [Security] nodes={n_nodes} max_depth={max_d} max_paths={max_p} ...", flush=True)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=3, timeout_s=15.0)
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=5, timeout_s=30.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=5)
        assert res_b["state_digest"] == res_c["state_digest"]
        b_p50, c_p50 = res_b["wall"]["p50_ms"], res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"] if res_a["status"] in ("OK", "SINGLE_RUN_TIMEOUT_GUARD") else None
        print(f"    A={a_p50}ms | B={b_p50}ms | C={c_p50}ms | B->C={round(b_p50/max(c_p50,0.001),2)}x", flush=True)
        report["security_scenarios"].append(
            {
                "nodes": n_nodes,
                "max_depth": max_d,
                "max_paths": max_p,
                "digest_match_bc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "speedup_a_to_b": round(a_p50 / max(b_p50, 0.001), 2) if a_p50 else None,
                "speedup_b_to_c": round(b_p50 / max(c_p50, 0.001), 2),
            }
        )

    # -----------------------------------------------------------------------
    # 4. POPULATIONS (1k .. 10M aggregated) & INDEPENDENT COHORT SCALING
    # -----------------------------------------------------------------------
    print("\n=== Suite 4: Populations (1k .. 10M) & Cohort Scaling ===", flush=True)
    for n_pop in (1_000, 10_000, 100_000, 1_000_000, 10_000_000):
        payload = generators.generate_population_workload(n_pop, initial_cohorts=16, steps=40, enable_merge=True)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=3, timeout_s=15.0)
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=5, timeout_s=15.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=5)
        assert res_a["state_digest"] == res_b["state_digest"] == res_c["state_digest"]
        b_p50, c_p50 = res_b["wall"]["p50_ms"], res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"]
        print(f"  [Pop N={n_pop:>10,}] A={a_p50}ms | B={b_p50}ms | C={c_p50}ms | B->C={round(b_p50/max(c_p50,0.001),2)}x", flush=True)
        report["populations"].append(
            {
                "total_participants": n_pop,
                "initial_cohorts": 16,
                "steps": 40,
                "digest_match_abc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "speedup_a_to_b": round(a_p50 / max(b_p50, 0.001), 2),
                "speedup_b_to_c": round(b_p50 / max(c_p50, 0.001), 2),
            }
        )

    for init_c, steps, merge in [(10, 40, True), (100, 40, True), (1_000, 20, True), (5_000, 10, True), (200, 8, False)]:
        payload = generators.generate_population_workload(1_000_000, initial_cohorts=init_c, steps=steps, enable_merge=merge, max_cohorts=200_000)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=2, timeout_s=12.0) if init_c <= 1_000 else {"status": "SKIPPED_SLOW_DEEPCOPY"}
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=5, timeout_s=30.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=5)
        assert res_b["state_digest"] == res_c["state_digest"]
        b_p50, c_p50 = res_b["wall"]["p50_ms"], res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"] if res_a["status"] in ("OK", "SINGLE_RUN_TIMEOUT_GUARD") else None
        print(f"  [Cohorts c={init_c} s={steps} merge={merge} peak={res_b['summary']['peak_cohorts']}] A={a_p50}ms | B={b_p50}ms | C={c_p50}ms | B->C={round(b_p50/max(c_p50,0.001),2)}x", flush=True)
        report["cohorts_scaling"].append(
            {
                "initial_cohorts": init_c,
                "steps": steps,
                "enable_merge": merge,
                "peak_cohorts": res_b["summary"]["peak_cohorts"],
                "digest_match_bc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "speedup_a_to_b": round(a_p50 / max(b_p50, 0.001), 2) if a_p50 else None,
                "speedup_b_to_c": round(b_p50 / max(c_p50, 0.001), 2),
            }
        )

    # NumPy vectorized population/metric aggregation check (Variant B strength!)
    print("\n=== Suite 4b: Variant B NumPy Vectorized Array Aggregation ===", flush=True)
    for n_vec in (100_000, 1_000_000, 10_000_000):
        arr = np.arange(1, n_vec + 1, dtype=np.float64)
        weights = np.full(n_vec, 0.35, dtype=np.float64)
        # Warmup
        _ = float(np.sum(arr * weights))
        np_samples = []
        for _ in range(5):
            t0 = time.perf_counter()
            val = float(np.sum(arr * weights) + np.sum(arr * 0.35) + np.sum(arr * 0.30))
            np_samples.append((time.perf_counter() - t0) * 1000.0)
        py_samples = []
        if n_vec <= 1_000_000:
            py_list = list(range(1, n_vec + 1))
            for _ in range(3):
                t0 = time.perf_counter()
                _ = sum(x * 0.35 for x in py_list)
                py_samples.append((time.perf_counter() - t0) * 1000.0)
        print(f"  [NumPy N={n_vec:>10,}] numpy_p50={_stats(np_samples)['p50_ms']}ms | pure_py_p50={_stats(py_samples)['p50_ms'] if py_samples else 'skipped'}ms", flush=True)
        report["numpy_vectorization"].append(
            {
                "elements": n_vec,
                "numpy_wall": _stats(np_samples),
                "pure_python_wall": _stats(py_samples) if py_samples else {"status": "SKIPPED_10M"},
                "check_value": round(val, 2),
            }
        )

    # -----------------------------------------------------------------------
    # 5. AST / DSL RULE EVALUATION & DECIMAL FINANCIAL AGGREGATION
    # -----------------------------------------------------------------------
    print("\n=== Suite 5: AST/DSL Rules & Exact Decimal Math ===", flush=True)
    for n_comp, n_rules, run_a in [(200, 20, True), (500, 50, True), (2_000, 50, False), (10_000, 50, False)]:
        payload = generators.generate_rule_ast_workload(n_comp, n_rules=n_rules)
        print(f"  [AST] {n_comp} comps x {n_rules} rules ({n_comp * n_rules:,} evals) ...", flush=True)
        res_a = _bench_python(engine_variant_a.execute, payload, warmup=1, iters=2, timeout_s=15.0) if run_a else {"status": "SKIPPED_SLOW_CONTEXT_REBUILD"}
        res_b = _bench_python(engine_variant_b.execute, payload, warmup=1, iters=5, timeout_s=30.0)
        res_c = _bench_dotnet_warm(adapter, payload, warmup=2, iters=5)
        assert res_b["state_digest"] == res_c["state_digest"]
        b_p50, c_p50 = res_b["wall"]["p50_ms"], res_c["wall"]["p50_ms"]
        a_p50 = res_a["wall"]["p50_ms"] if res_a["status"] in ("OK", "SINGLE_RUN_TIMEOUT_GUARD") else None
        print(f"    A={a_p50}ms | B={b_p50}ms | C={c_p50}ms | A->B={round(a_p50/max(b_p50,0.001),2) if a_p50 else None}x | B->C={round(b_p50/max(c_p50,0.001),2)}x", flush=True)
        report["rule_ast"].append(
            {
                "components": n_comp,
                "rules": n_rules,
                "total_evals": n_comp * n_rules,
                "digest_match_bc": True,
                "variant_a": res_a,
                "variant_b": res_b,
                "variant_c": res_c,
                "speedup_a_to_b": round(a_p50 / max(b_p50, 0.001), 2) if a_p50 else None,
                "speedup_b_to_c": round(b_p50 / max(c_p50, 0.001), 2),
            }
        )

    # -----------------------------------------------------------------------
    # 6. cProfile HOTSPOT SEPARATION (Variant A vs Variant B)
    # -----------------------------------------------------------------------
    print("\n=== Suite 6: cProfile Bottleneck Isolation (Variant A vs B) ===", flush=True)
    for label, fn, payload in [
        ("variant_a_fail_1000", engine_variant_a.execute, generators.generate_graph_workload(1_000, operation="failure_propagation")),
        ("variant_b_fail_10000", engine_variant_b.execute, generators.generate_graph_workload(10_000, operation="failure_propagation")),
        ("variant_b_des_100k", engine_variant_b.execute, generators.generate_des_workload(100_000, n_nodes=500)),
    ]:
        pr = cProfile.Profile()
        pr.enable()
        fn(payload)
        pr.disable()
        s = io.StringIO()
        pstats.Stats(pr, stream=s).sort_stats("cumulative").print_stats(10)
        report["profiling_cprofile"][label] = s.getvalue()

    # -----------------------------------------------------------------------
    # 7. END-TO-END INTEGRATION & IPC OVERHEAD (Section 26)
    # -----------------------------------------------------------------------
    print("\n=== Suite 7: E2E Integration & IPC Overhead (In-Process B vs C file/stdin/worker) ===", flush=True)
    e2e_specs = [
        ("small_graph_100", lambda: generators.generate_graph_workload(100, operation="failure_propagation"), 5),
        ("medium_graph_10k", lambda: generators.generate_graph_workload(10_000, operation="failure_propagation"), 3),
        ("heavy_graph_100k", lambda: generators.generate_graph_workload(100_000, operation="failure_propagation"), 3),
        ("medium_des_100k", lambda: generators.generate_des_workload(100_000, n_nodes=500), 3),
        ("heavy_security_5k", lambda: generators.generate_security_scenario_workload(5_000, max_depth=8, max_paths=1_000), 3),
        ("heavy_ast_10kx50", lambda: generators.generate_rule_ast_workload(10_000, n_rules=50), 3),
        ("heavy_cohorts_87k", lambda: generators.generate_population_workload(1_000_000, initial_cohorts=200, steps=8, enable_merge=False, max_cohorts=200_000), 3),
    ]
    with PersistentDotNetWorker(limits=AdapterLimits(timeout_sec=180.0)) as worker:
        # Warm up persistent worker JIT once
        worker.execute(generators.generate_graph_workload(50, operation="failure_propagation"), skip_full_schema=True)
        for name, factory, iters in e2e_specs:
            gc.collect()
            payload = factory()
            # Variant B in-process (compute only - zero IPC/JSON serialization overhead!)
            b_times = []
            for _ in range(iters):
                t0 = time.perf_counter()
                rb = engine_variant_b.execute(payload)
                b_times.append((time.perf_counter() - t0) * 1000.0)

            # Variant C Mode 1: On-demand --file
            file_e2e, file_ser, file_ipc, file_deser = [], [], [], []
            for _ in range(iters):
                rc_f, mf = adapter.execute_file(payload, skip_full_schema=True, validate_output=False)
                assert rc_f["state_digest"] == rb["state_digest"]
                file_e2e.append(mf.total_e2e_ms)
                file_ser.append(mf.serialize_ms)
                file_ipc.append(mf.ipc_and_compute_ms)
                file_deser.append(mf.deserialize_ms)

            # Variant C Mode 2: On-demand --stdin
            stdin_e2e, stdin_ipc = [], []
            for _ in range(iters):
                rc_s, ms = adapter.execute_stdin(payload, skip_full_schema=True, validate_output=False)
                assert rc_s["state_digest"] == rb["state_digest"]
                stdin_e2e.append(ms.total_e2e_ms)
                stdin_ipc.append(ms.ipc_and_compute_ms)

            # Variant C Mode 3: Persistent warm --worker
            wrk_e2e, wrk_ser, wrk_ipc, wrk_deser = [], [], [], []
            for _ in range(iters):
                rc_w, mw = worker.execute(payload, skip_full_schema=True, validate_output=False)
                assert rc_w["state_digest"] == rb["state_digest"]
                wrk_e2e.append(mw.total_e2e_ms)
                wrk_ser.append(mw.serialize_ms)
                wrk_ipc.append(mw.ipc_and_compute_ms)
                wrk_deser.append(mw.deserialize_ms)

            b_p50 = _stats(b_times)["p50_ms"]
            f_p50 = _stats(file_e2e)["p50_ms"]
            s_p50 = _stats(stdin_e2e)["p50_ms"]
            w_p50 = _stats(wrk_e2e)["p50_ms"]
            print(
                f"  [E2E {name}] in_bytes={mf.input_bytes:,} | B_inproc={b_p50}ms | C_file={f_p50}ms | C_stdin={s_p50}ms | C_worker={w_p50}ms | B/C_worker={round(b_p50/max(w_p50,0.001),2)}x",
                flush=True,
            )
            report["e2e_ipc"].append(
                {
                    "case": name,
                    "input_bytes": mf.input_bytes,
                    "output_bytes": mf.output_bytes,
                    "variant_b_inproc": _stats(b_times),
                    "variant_c_file": {
                        "total": _stats(file_e2e),
                        "serialize_mean_ms": round(statistics.fmean(file_ser), 3),
                        "ipc_compute_mean_ms": round(statistics.fmean(file_ipc), 3),
                        "deserialize_mean_ms": round(statistics.fmean(file_deser), 3),
                    },
                    "variant_c_stdin": {
                        "total": _stats(stdin_e2e),
                        "ipc_compute_mean_ms": round(statistics.fmean(stdin_ipc), 3),
                    },
                    "variant_c_worker": {
                        "total": _stats(wrk_e2e),
                        "serialize_mean_ms": round(statistics.fmean(wrk_ser), 3),
                        "ipc_compute_mean_ms": round(statistics.fmean(wrk_ipc), 3),
                        "deserialize_mean_ms": round(statistics.fmean(wrk_deser), 3),
                    },
                    "e2e_speedup_b_vs_c_file": round(b_p50 / max(f_p50, 0.001), 2),
                    "e2e_speedup_b_vs_c_stdin": round(b_p50 / max(s_p50, 0.001), 2),
                    "e2e_speedup_b_vs_c_worker": round(b_p50 / max(w_p50, 0.001), 2),
                }
            )
            del payload
            gc.collect()

    # -----------------------------------------------------------------------
    # 8. CANCELLATION LATENCY & LOCAL-FIRST RESOURCE / PUBLISH FOOTPRINT
    # -----------------------------------------------------------------------
    print("\n=== Suite 8: Cancellation Latency & Local-First Resource Footprint ===", flush=True)
    heavy_des = generators.generate_des_workload(250_000, n_nodes=500)
    cancel_ev = threading.Event()

    def _fire_cancel():
        time.sleep(0.10)
        cancel_ev.set()

    t_c = threading.Thread(target=_fire_cancel, daemon=True)
    t_c.start()
    t0 = time.perf_counter()
    try:
        adapter.execute_stdin(heavy_des, cancel_event=cancel_ev, skip_full_schema=True)
    except AdapterExecutionError:
        pass
    cancel_total_ms = (time.perf_counter() - t0) * 1000.0
    cancel_react_ms = max(0.0, cancel_total_ms - 100.0)
    t_c.join(timeout=2)

    # Measure idle RSS of persistent .NET worker vs Python process + on-demand 0 MB idle
    py_rss_mb = round(psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024), 2)
    with PersistentDotNetWorker() as w_mem:
        time.sleep(0.25)
        dotnet_idle_rss_mb = round(psutil.Process(w_mem.pid).memory_info().rss / (1024 * 1024), 2)
        w_mem.execute(generators.generate_graph_workload(100_000, operation="failure_propagation"), skip_full_schema=True, validate_output=False)
        dotnet_after_100k_rss_mb = round(psutil.Process(w_mem.pid).memory_info().rss / (1024 * 1024), 2)

    # Measure published binary footprint (framework-dependent)
    pub_dir = Path(tempfile.mkdtemp(prefix="infratwin_pub_"))
    try:
        subprocess.run(
            [
                "dotnet",
                "publish",
                str(ROOT / "dotnet" / "InfraTwin.Poc.Runner" / "InfraTwin.Poc.Runner.csproj"),
                "-c",
                "Release",
                "--no-restore",
                "-o",
                str(pub_dir),
            ],
            capture_output=True,
            check=True,
            timeout=60,
        )
        fdd_bytes = sum(f.stat().st_size for f in pub_dir.rglob("*") if f.is_file())
    finally:
        shutil.rmtree(pub_dir, ignore_errors=True)

    report["cancellation"] = {
        "dotnet_process_tree_kill_reaction_ms": round(cancel_react_ms, 2),
        "dotnet_total_wall_ms_with_100ms_trigger": round(cancel_total_ms, 2),
    }
    report["local_first_resources"] = {
        "python_bench_process_rss_mb": py_rss_mb,
        "dotnet_on_demand_idle_rss_mb": 0.0,
        "dotnet_persistent_worker_idle_rss_mb": dotnet_idle_rss_mb,
        "dotnet_persistent_worker_after_100k_graph_rss_mb": dotnet_after_100k_rss_mb,
        "dotnet_framework_dependent_publish_kb": round(fdd_bytes / 1024.0, 2),
        "dotnet_runtime_install_note": "Framework-dependent output is tiny (~0.2 MB), but requires .NET 10 runtime (~110 MB installed or ~90 MB container layer) OR self-contained publish (~65-80 MB per OS/arch).",
    }
    print(
        f"  [Resources] Python RSS={py_rss_mb}MB | .NET idle={dotnet_idle_rss_mb}MB | .NET post-100k={dotnet_after_100k_rss_mb}MB | FDD publish={round(fdd_bytes/1024,1)}KB | Cancel react={cancel_react_ms:.1f}ms",
        flush=True,
    )

    out_json = RESULTS_DIR / "benchmark_results.json"
    out_json.write_text(json.dumps(report, indent=2), encoding="utf-8")
    _write_markdown_report(report, RESULTS_DIR / "BENCHMARK_REPORT.md")
    print(f"\n[DONE] Wrote {out_json} and {RESULTS_DIR / 'BENCHMARK_REPORT.md'}", flush=True)
    return report


def _write_markdown_report(r: dict[str, Any], path: Path) -> None:
    env = r["environment"]
    lines = [
        "# InfraTwin Compute Lab - Comparative Benchmark Report",
        "",
        f"- **Generated (UTC):** `{r['generated_at_utc']}`",
        f"- **OS / Kernel:** `{env['os']}` (`{env['machine']}`)",
        f"- **CPU:** `{env['cpu_model']}` (`{env['logical_cpus']}` logical cores)",
        f"- **RAM:** `{env['container_ram_gb']} GB` container VM (`{env['host_ram_note']}`)",
        f"- **Toolchains:** Python `{env['python_version']}` (NumPy `{env['numpy_version']}`) vs .NET `{env['dotnet_sdk_version']}` (`Release`, `GC.IsServerGC=false`)",
        f"- **Baseline Studio Commit (read-only):** `{env['studio_commit_readonly']}`",
        "",
        "## Hardware Coverage Matrix",
        "| Hardware Class | Status |",
        "|---|---|",
    ]
    for k, v in env["hardware_classes"].items():
        lines.append(f"| `{k}` | {v} |")
    lines += [
        "",
        f"> **Native Windows 11 Empirical Finding:** {env['native_windows_finding']}",
        "",
        "## 1. Synthetic Graphs (Warm Compute, p50 ms)",
        "| Operation | Nodes | Edges | Topo | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C | B=C Digest |",
        "|---|---:|---:|---|---:|---:|---:|---:|---:|:---:|",
    ]
    for g in r["graphs"]:
        a = g["variant_a"]["wall"]["p50_ms"] if g["variant_a"].get("wall") else g["variant_a"].get("status", "-")
        b = g["variant_b"]["wall"]["p50_ms"]
        c = g["variant_c"]["wall"]["p50_ms"]
        lines.append(
            f"| `{g['operation']}` | {g['nodes']:,} | {g['edges']:,} | {g['topology']} | {a} | {b} | {c} | "
            f"{g['speedup_a_to_b'] or '-'}x | {g['speedup_b_to_c']}x | {'EXACT' if g['digest_match_bc'] else 'DIFF'} |"
        )

    lines += [
        "",
        "## 2. Discrete Event Simulation (10k .. 1M Events, p50 ms)",
        "| Target Events | Processed | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B ev/s | C ev/s | A->B | B->C |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for d in r["des"]:
        a = d["variant_a"]["wall"]["p50_ms"] if d["variant_a"].get("wall") else d["variant_a"].get("status", "-")
        lines.append(
            f"| {d['target_events']:,} | {d['events_processed']:,} | {a} | {d['variant_b']['wall']['p50_ms']} | "
            f"{d['variant_c']['wall']['p50_ms']} | {d['throughput_b_ev_sec']:,.0f} | {d['throughput_c_ev_sec']:,.0f} | "
            f"{d['speedup_a_to_b'] or '-'}x | {d['speedup_b_to_c']}x |"
        )

    lines += [
        "",
        "## 3. Security Scenario Exploration (p50 ms)",
        "| Nodes | Max Depth | Max Paths | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B->C |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for s in r["security_scenarios"]:
        a = s["variant_a"]["wall"]["p50_ms"] if s["variant_a"].get("wall") else "-"
        lines.append(
            f"| {s['nodes']:,} | {s['max_depth']} | {s['max_paths']} | {a} | "
            f"{s['variant_b']['wall']['p50_ms']} | {s['variant_c']['wall']['p50_ms']} | {s['speedup_b_to_c']}x |"
        )

    lines += [
        "",
        "## 4. Populations (1k .. 10M Aggregated) & Independent Cohort Scaling (p50 ms)",
        "| Participants | Cohorts | Steps | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for p in r["populations"]:
        lines.append(
            f"| {p['total_participants']:,} | {p['initial_cohorts']} | {p['steps']} | "
            f"{p['variant_a']['wall']['p50_ms']} | {p['variant_b']['wall']['p50_ms']} | "
            f"{p['variant_c']['wall']['p50_ms']} | {p['speedup_a_to_b']}x | {p['speedup_b_to_c']}x |"
        )

    lines += [
        "",
        "### Cohort Scaling (1M Participants, Varying Cohorts & Merge)",
        "| Initial Cohorts | Steps | Merge | Peak Cohorts | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B->C |",
        "|---:|---:|:---:|---:|---:|---:|---:|---:|",
    ]
    for c in r["cohorts_scaling"]:
        a = c["variant_a"]["wall"]["p50_ms"] if c["variant_a"].get("wall") else c["variant_a"].get("status", "-")
        lines.append(
            f"| {c['initial_cohorts']:,} | {c['steps']} | {c['enable_merge']} | {c['peak_cohorts']:,} | "
            f"{a} | {c['variant_b']['wall']['p50_ms']} | {c['variant_c']['wall']['p50_ms']} | {c['speedup_b_to_c']}x |"
        )

    lines += [
        "",
        "## 5. AST/DSL Rules & Exact Decimal Financial Summation (p50 ms)",
        "| Components | Rules | Total Evals | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for a_row in r["rule_ast"]:
        a = a_row["variant_a"]["wall"]["p50_ms"] if a_row["variant_a"].get("wall") else a_row["variant_a"].get("status", "-")
        lines.append(
            f"| {a_row['components']:,} | {a_row['rules']} | {a_row['total_evals']:,} | {a} | "
            f"{a_row['variant_b']['wall']['p50_ms']} | {a_row['variant_c']['wall']['p50_ms']} | "
            f"{a_row['speedup_a_to_b'] or '-'}x | {a_row['speedup_b_to_c']}x |"
        )

    lines += [
        "",
        "## 6. End-to-End Integration & IPC Overhead (Section 26, p50 ms)",
        "| Case | Payload (bytes) | Variant B In-Process (ms) | C On-Demand `--file` (ms) | C On-Demand `--stdin` (ms) | C Persistent `--worker` (ms) | E2E B / C_worker |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for e in r["e2e_ipc"]:
        lines.append(
            f"| `{e['case']}` | {e['input_bytes']:,} | {e['variant_b_inproc']['p50_ms']} | "
            f"{e['variant_c_file']['total']['p50_ms']} | {e['variant_c_stdin']['total']['p50_ms']} | "
            f"{e['variant_c_worker']['total']['p50_ms']} | **{e['e2e_speedup_b_vs_c_worker']}x** |"
        )

    res = r["local_first_resources"]
    can = r["cancellation"]
    lines += [
        "",
        "## 7. Local-First RAM, Publish Size & Cancellation",
        f"- **Python benchmark process RSS:** `{res['python_bench_process_rss_mb']} MB`",
        f"- **.NET on-demand idle RSS:** `{res['dotnet_on_demand_idle_rss_mb']} MB`",
        f"- **.NET persistent warm worker idle RSS:** `{res['dotnet_persistent_worker_idle_rss_mb']} MB`",
        f"- **.NET persistent worker RSS after 100k-node graph:** `{res['dotnet_persistent_worker_after_100k_graph_rss_mb']} MB`",
        f"- **.NET framework-dependent publish size:** `{res['dotnet_framework_dependent_publish_kb']} KB` ({res['dotnet_runtime_install_note']})",
        f"- **.NET process-tree cancellation reaction latency:** `{can['dotnet_process_tree_kill_reaction_ms']} ms`",
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    run_suite()
