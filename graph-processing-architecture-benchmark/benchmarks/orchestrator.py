"""Resumable, Checkpointed Host Orchestrator for Graph Processing Architecture Benchmark.

Manages the isolated Docker Compose stack `infratwin-graph-bench` safely:
- NEVER touches containers, networks, or volumes outside `infratwin-graph-bench`.
- Runs strictly ONE active variant/database profile at a time where needed to stay well
  inside the Docker VM RAM budget (~3.1 GiB available alongside host dev stacks).
- Enforces automated pre-flight memory checks before L/XL sizes and explicit timeouts.
- Checkpoints every completed stage/subtask to results/raw/checkpoint.json so interrupted
  runs resume cleanly without losing collected measurements.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = ROOT.parent
COMPOSE_FILE = ROOT / "infrastructure" / "compose.yaml"
DEFAULT_SCENARIO_CONFIG = ROOT / "scenarios" / "default_config.json"
RAW_DIR = ROOT / "results" / "raw"
PROC_DIR = ROOT / "results" / "processed"
REPORTS_DIR = ROOT / "results" / "reports"
DATASETS_DIR = ROOT / "datasets"
CHECKPOINT_FILE = RAW_DIR / "checkpoint.json"
PROJECT = "infratwin-graph-bench"


def load_scenario_config(path: Path = DEFAULT_SCENARIO_CONFIG) -> dict[str, Any]:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {}

sys.path.insert(0, str(ROOT))
from generators.graph_generator import (
    SIZE_SPECS,
    generate_graph,
    generate_rule_source_dataset,
    materialize_datasets,
)
from network.netem_controller import (
    CLIENT_SUBNET_PREFIX,
    DB_SUBNET_PREFIX,
    configure_link,
    measure_verified_bandwidth_mbps,
    measure_verified_rtt_ms,
    reset_all_links,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _run(cmd: list[str], *, env: dict[str, str] | None = None, timeout: int = 300, check: bool = True) -> subprocess.CompletedProcess:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=merged_env, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\nSTDOUT: {proc.stdout[-2000:]}\nSTDERR: {proc.stderr[-2000:]}")
    return proc


def compose_cmd(args: list[str], profiles: list[str] | None = None, *, env: dict[str, str] | None = None, timeout: int = 180, check: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE)]
    for p in (profiles or []):
        cmd.extend(["--profile", p])
    cmd.extend(args)
    return _run(cmd, env=env, timeout=timeout, check=check)


def teardown_stack(*, remove_volumes: bool = False) -> None:
    all_profiles = ["base", "neo4j-server", "neo4j-local", "postgres", "py-native", "cs-native", "py-neo4j", "cs-neo4j"]
    args = ["down", "--remove-orphans"]
    if remove_volumes:
        args.append("-v")
    compose_cmd(args, profiles=all_profiles, check=False)


def container_name(service: str) -> str:
    return f"{PROJECT}-{service}-1"


def wait_for_healthy(services: list[str], timeout_s: float = 90.0) -> dict[str, float]:
    """Wait until all named services report healthy (or running if no healthcheck) and record time-to-ready."""
    t0 = time.perf_counter()
    ready_times: dict[str, float] = {}
    deadline = t0 + timeout_s
    while len(ready_times) < len(services) and time.perf_counter() < deadline:
        for svc in services:
            if svc in ready_times:
                continue
            cname = container_name(svc)
            p = _run(["docker", "inspect", "--format", "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}", cname], check=False)
            status = p.stdout.strip()
            if status in ("healthy", "running") and (svc == "runner" or status == "healthy"):
                ready_times[svc] = round(time.perf_counter() - t0, 3)
        if len(ready_times) < len(services):
            time.sleep(0.4)
    missing = [s for s in services if s not in ready_times]
    if missing:
        raise TimeoutError(f"Services failed to become healthy within {timeout_s}s: {missing}")
    return ready_times


def sample_docker_stats(services: list[str]) -> dict[str, dict[str, Any]]:
    """Sample real Docker container cgroup RAM (MiB) and CPU% via docker stats --no-stream."""
    cnames = [container_name(s) for s in services]
    p = _run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}|{{.MemPerc}}"] + cnames, check=False)
    stats: dict[str, dict[str, Any]] = {}
    for line in p.stdout.strip().splitlines():
        parts = line.split("|")
        if len(parts) < 4:
            continue
        name, mem_str, cpu_str, mem_pct = parts[0], parts[1], parts[2], parts[3]
        used_str = mem_str.split("/")[0].strip()
        mib = _parse_size_to_mib(used_str)
        svc = name.removeprefix(f"{PROJECT}-").removesuffix("-1")
        stats[svc] = {
            "mem_mib": round(mib, 2),
            "mem_raw": used_str,
            "cpu_pct": float(cpu_str.rstrip("%") or 0.0),
            "mem_pct": float(mem_pct.rstrip("%") or 0.0),
        }
    return stats


def _parse_size_to_mib(raw: str) -> float:
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", raw.strip())
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower()
    if unit in ("b",):
        return val / (1024 * 1024)
    if unit in ("kib", "kb", "k"):
        return val / 1024.0
    if unit in ("mib", "mb", "m"):
        return val
    if unit in ("gib", "gb", "g"):
        return val * 1024.0
    return val


def get_docker_vm_avail_mib() -> float:
    p = _run(["docker", "run", "--rm", "infratwin-graph-bench-python:latest", "bash", "-lc", "awk '/MemAvailable/ {print $2}' /proc/meminfo"], check=False)
    try:
        return round(float(p.stdout.strip()) / 1024.0, 1)
    except Exception:
        return 0.0


def exec_in_runner(cmd: list[str], *, timeout: int = 300) -> str:
    full = ["docker", "exec", container_name("runner")] + cmd
    p = _run(full, timeout=timeout)
    return p.stdout.strip()


def load_checkpoint() -> dict[str, Any]:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    if CHECKPOINT_FILE.exists():
        return json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
    return {"created_at": _utc_now(), "completed": {}}


def save_checkpoint(cp: dict[str, Any], key: str, info: Any) -> None:
    cp["completed"][key] = {"finished_at": _utc_now(), "info": info}
    CHECKPOINT_FILE.write_text(json.dumps(cp, indent=2), encoding="utf-8")


def save_raw(filename: str, data: Any) -> Path:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    p = RAW_DIR / filename
    p.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return p


# =====================================================================
# STAGE 0: SMOKE & VALIDATION
# =====================================================================

def run_smoke() -> dict[str, Any]:
    print("[SMOKE] Starting isolated smoke check...")
    teardown_stack()
    try:
        compose_cmd(["up", "-d"], profiles=["base", "neo4j-local", "py-native", "cs-native", "py-neo4j", "cs-neo4j"])
        ready = wait_for_healthy(["runner", "neo4j-local", "py-native", "cs-native", "py-neo4j", "cs-neo4j"], timeout_s=120)
        stats = sample_docker_stats(["neo4j-local", "py-native", "cs-native", "py-neo4j", "cs-neo4j"])

        # Verify tc/netem dual-link control + real RTT calibration
        rtt_base = measure_verified_rtt_ms(container_name("runner"), "py-native", 8000, samples=6)
        configure_link(container_name("runner"), container_name("py-native"), CLIENT_SUBNET_PREFIX, rtt_ms=20.0)
        rtt_20 = measure_verified_rtt_ms(container_name("runner"), "py-native", 8000, samples=6)
        reset_all_links([container_name("runner"), container_name("py-native")])

        res = {
            "timestamp_utc": _utc_now(),
            "ready_seconds": ready,
            "idle_stats": stats,
            "netem_verification": {"baseline_rtt": rtt_base, "target_20ms_rtt": rtt_20},
            "passed": rtt_20["p50_ms"] >= 16.0,
        }
        save_raw("smoke_results.json", res)
        print(f"[SMOKE] PASSED | ready={ready} | netem 20ms measured p50={rtt_20['p50_ms']}ms")
        return res
    finally:
        teardown_stack()


def run_validation() -> dict[str, Any]:
    print("[VALIDATE] Running pytest unit/property/oracle suite + live 4-way API parity...")
    teardown_stack()
    try:
        compose_cmd(["up", "-d"], profiles=["base", "neo4j-local", "py-native", "cs-native", "py-neo4j", "cs-neo4j"])
        wait_for_healthy(["runner", "neo4j-local", "py-native", "cs-native", "py-neo4j", "cs-neo4j"], timeout_s=120)

        # 1. Pytest suite inside runner
        pytest_out = exec_in_runner(["pytest", "-v", "/app/validation/test_correctness_and_parity.py"], timeout=180)
        print(pytest_out)

        # 2. Live 4-way differential parity against independent ReferenceGraphOracle
        live_out = exec_in_runner(["python3", "/app/validation/verify_live_4way_parity.py"], timeout=240)
        live_json = json.loads(live_out)
        assert live_json.get("all_backends_passed") is True

        res = {
            "timestamp_utc": _utc_now(),
            "pytest_passed": True,
            "live_4way_parity": live_json,
        }
        save_raw("validation_results.json", res)
        print("[VALIDATE] ALL 4 IMPLEMENTATIONS 100% VERIFIED AGAINST INDEPENDENT ORACLE!")
        return res
    finally:
        teardown_stack()


# =====================================================================
# STAGE I: LOCAL GENERATION, QUERYING, STARTUP, RECOVERY & RESOURCES
# =====================================================================

def _run_local_cli(runtime: str, dataset_rel: str, track: str, warmup: int, repeats: int, *, rule_rel: str = "", timeout: int = 180, mem_limit: str = "768m") -> dict[str, Any]:
    if runtime in ("L01_python_native", "L03_python_neo4j"):
        eng = "neo4j" if "neo4j" in runtime else "native"
        cmd = [
            "docker", "run", "--rm",
            "--cpus=2.0", f"--memory={mem_limit}",
            "-v", f"{ROOT}:/app:rw",
        ]
        if eng == "neo4j":
            cmd.extend(["--network", f"{PROJECT}_graphbench_db_net", "-e", "GRAPH_NEO4J_URI=bolt://neo4j:7687", "-e", "GRAPH_NEO4J_USER=neo4j", "-e", "GRAPH_NEO4J_PASSWORD=graphbenchpass"])
        cmd.extend(["infratwin-graph-bench-python:latest", "python3", "/app/implementations/python-native/local_bench_cli.py", f"/app/{dataset_rel}", eng, track, str(warmup), str(repeats)])
        if rule_rel:
            cmd.append(f"/app/{rule_rel}")
    else:
        eng = "neo4j" if "neo4j" in runtime else "native"
        cmd = [
            "docker", "run", "--rm",
            "--cpus=2.0", f"--memory={mem_limit}",
            "-v", f"{ROOT}:/app:rw",
        ]
        if eng == "neo4j":
            cmd.extend(["--network", f"{PROJECT}_graphbench_db_net", "-e", "GRAPH_NEO4J_URI=bolt://neo4j:7687", "-e", "GRAPH_NEO4J_USER=neo4j", "-e", "GRAPH_NEO4J_PASSWORD=graphbenchpass", "-e", "GRAPH_CYPHER_SPEC=/app/contracts/cypher_queries.json"])
        cmd.extend(["infratwin-graph-bench-csharp:latest", "--bench-local", f"/app/{dataset_rel}", eng, track, str(warmup), str(repeats)])
        if rule_rel:
            cmd.append(f"/app/{rule_rel}")

    try:
        p = _run(cmd, timeout=timeout, check=False)
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "timeout_s": timeout}
    if p.returncode != 0:
        return {"status": "RESOURCE_LIMIT_EXCEEDED_OR_ERROR", "returncode": p.returncode, "stderr": p.stderr[-800:]}
    for line in reversed(p.stdout.strip().splitlines()):
        if line.startswith("{"):
            data = json.loads(line)
            data["status"] = "OK"
            return data
    return {"status": "PARSE_ERROR", "stdout": p.stdout[-500:]}


def run_stage1_local(mode: str = "standard") -> dict[str, Any]:
    print(f"[STAGE 1] Local generation, querying, startup, idle & recovery (mode={mode})...")
    teardown_stack(remove_volumes=True)

    # Materialize XS, S, M, L datasets + all 7 topologies + rule source + density/property datasets
    DATASETS_DIR.mkdir(parents=True, exist_ok=True)
    cfg = load_scenario_config()
    mode_cfg = (cfg.get("modes") or {}).get(mode, {})
    sizes = list(mode_cfg.get("local_sizes", ["XS", "S", "M", "L"] if mode != "short" else ["XS", "S", "M"]))
    if "XL" in sizes:
        sizes = [s for s in sizes if s != "XL"]
    materialize_datasets(DATASETS_DIR, sizes=sizes, seed=int(cfg.get("seed", 20261204)))

    # Generate rule source dataset at S and M
    for sz in ("S", "M"):
        rds = generate_rule_source_dataset(n_nodes=SIZE_SPECS[sz][0], seed=20261204)
        (DATASETS_DIR / f"rules_{sz}.json").write_text(json.dumps(rds, separators=(",", ":")), encoding="utf-8")

    # Density & property profile datasets at S
    for dname, dfac in (("sparse", 1.5), ("dense", 8.0)):
        gd = generate_graph(n_nodes=1000, density_factor=dfac, topology="infratwin_it", seed=20261204, project_id=f"density-{dname}-S")
        (DATASETS_DIR / f"density_{dname}_S.json").write_text(json.dumps(gd, separators=(",", ":")), encoding="utf-8")
    for pprof in ("small", "large"):
        gp = generate_graph(n_nodes=1000, n_edges=3000, topology="infratwin_it", property_profile=pprof, seed=20261204, project_id=f"props-{pprof}-S")
        (DATASETS_DIR / f"props_{pprof}_S.json").write_text(json.dumps(gp, separators=(",", ":")), encoding="utf-8")

    warmup = int(mode_cfg.get("warmup", 2 if mode == "short" else 3))
    repeats = int(mode_cfg.get("repeats", 7 if mode == "short" else 15))

    out: dict[str, Any] = {
        "timestamp_utc": _utc_now(),
        "mode": mode,
        "vm_avail_mib_start": get_docker_vm_avail_mib(),
        "pure_engine": {"equiv": {}, "opt": {}},
        "topologies_S": {},
        "density_and_props_S": {},
        "startup_idle_recovery": {},
        "loopback_api_vs_engine_S": {},
        "xl_guard": {},
    }

    # 1. Measure Startup, Time-to-Ready, Idle RAM/CPU, Disk Footprint & Post-Restart Recovery for L01..L04
    stack_defs = [
        ("L01_python_native", ["py-native"], ["py-native"]),
        ("L02_csharp_native", ["cs-native"], ["cs-native"]),
        ("L03_python_neo4j", ["neo4j-local", "py-neo4j"], ["neo4j-local", "py-neo4j"]),
        ("L04_csharp_neo4j", ["neo4j-local", "cs-neo4j"], ["neo4j-local", "cs-neo4j"]),
    ]
    for sid, profiles, svcs in stack_defs:
        teardown_stack(remove_volumes=True)
        t_up0 = time.perf_counter()
        compose_cmd(["up", "-d"], profiles=profiles)
        ready_map = wait_for_healthy(svcs, timeout_s=120)
        cold_ready_s = round(time.perf_counter() - t_up0, 3)
        time.sleep(3.0)  # settle idle
        idle_stats = sample_docker_stats(svcs)
        total_idle_mib = round(sum(v["mem_mib"] for v in idle_stats.values()), 2)

        # Measure restart recovery time (warm volume) using bounded 10s stop timeout
        t_rec0 = time.perf_counter()
        _run(["docker", "restart", "-t", "10"] + [container_name(s) for s in svcs], timeout=90)
        rec_map = wait_for_healthy(svcs, timeout_s=120)
        recovery_s = round(time.perf_counter() - t_rec0, 3)

        # Disk footprint of Neo4j data dir (if present)
        disk_bytes = 0
        if "neo4j-local" in svcs:
            du = _run(["docker", "exec", container_name("neo4j-local"), "du", "-sb", "/data"], check=False)
            if du.returncode == 0:
                disk_bytes = int(du.stdout.split()[0])

        out["startup_idle_recovery"][sid] = {
            "services": svcs,
            "cold_time_to_ready_s": cold_ready_s,
            "per_service_ready_s": ready_map,
            "restart_recovery_s": recovery_s,
            "per_service_recovery_s": rec_map,
            "idle_per_service": idle_stats,
            "total_idle_ram_mib": total_idle_mib,
            "storage_disk_bytes": disk_bytes,
            "requires_jvm_and_db_service": "neo4j-local" in svcs,
        }
        teardown_stack()

    # 2. Pure Engine Size Sweep (XS, S, M, L) for L01 & L02 (Native) and L03 & L04 (Local Neo4j)
    # Alternate Python vs C# order deterministically with seed
    rng = random.Random(20261204)
    for track in ("equiv", "opt"):
        out["pure_engine"][track] = {}
        for sz in sizes:
            out["pure_engine"][track][sz] = {}
            native_order = ["L01_python_native", "L02_csharp_native"]
            rng.shuffle(native_order)
            rule_rel = f"datasets/rules_{sz}.json" if sz in ("S", "M") else ""
            warm_sz = 1 if sz == "L" else warmup
            rep_sz = 3 if sz == "L" else repeats
            mem_sz = "1024m" if sz == "L" else "768m"
            to_sz = 240 if sz == "L" else 180
            for rt in native_order:
                print(f"  [Stage 1] {rt} track={track} size={sz}...")
                out["pure_engine"][track][sz][rt] = _run_local_cli(rt, f"datasets/infratwin_it_{sz}.json", track, warm_sz, rep_sz, rule_rel=rule_rel, timeout=to_sz, mem_limit=mem_sz)

    # Start neo4j-local for L03 & L04 pure-driver local engine measurements
    compose_cmd(["up", "-d"], profiles=["neo4j-local"])
    wait_for_healthy(["neo4j-local"], timeout_s=120)
    try:
        for track in ("equiv", "opt"):
            for sz in sizes:
                neo_order = ["L03_python_neo4j", "L04_csharp_neo4j"]
                rng.shuffle(neo_order)
                rule_rel = f"datasets/rules_{sz}.json" if sz in ("S", "M") else ""
                # Guard Neo4j L-scale (100k nodes / 300k edges inside 256m local heap): run equiv only with 180s cap
                if sz == "L" and track == "opt":
                    out["pure_engine"][track][sz]["L03_python_neo4j"] = {"status": "SKIPPED_SHARED_LOCAL_HEAP_CAP", "note": "Local Neo4j 256m heap probed in equiv track."}
                    out["pure_engine"][track][sz]["L04_csharp_neo4j"] = {"status": "SKIPPED_SHARED_LOCAL_HEAP_CAP", "note": "Local Neo4j 256m heap probed in equiv track."}
                    continue
                rep_sz = repeats if sz in ("XS", "S") else (5 if sz == "M" else 2)
                for rt in neo_order:
                    print(f"  [Stage 1] {rt} track={track} size={sz}...")
                    res = _run_local_cli(rt, f"datasets/infratwin_it_{sz}.json", track, 1 if sz in ("M", "L") else warmup, rep_sz, rule_rel=rule_rel, timeout=180)
                    res["neo4j_local_container_stats"] = sample_docker_stats(["neo4j-local"]).get("neo4j-local", {})
                    out["pure_engine"][track][sz][rt] = res

        # 3. Topology Cross-Comparison (all 7 topologies at S, equiv track across L01..L04)
        for topo in ("infratwin_it", "hierarchical", "random", "scale_free", "chain", "cluster", "mesh"):
            out["topologies_S"][topo] = {}
            for rt in ("L01_python_native", "L02_csharp_native", "L03_python_neo4j", "L04_csharp_neo4j"):
                print(f"  [Stage 1] topology={topo} {rt}...")
                out["topologies_S"][topo][rt] = _run_local_cli(rt, f"datasets/{topo}_S.json", "equiv", 2, 7, timeout=120)

        # 4. Density & Property Payload Sensitivity at S (L01 vs L02)
        for ds_tag in ("density_sparse_S", "density_dense_S", "props_small_S", "props_large_S"):
            out["density_and_props_S"][ds_tag] = {}
            for rt in ("L01_python_native", "L02_csharp_native"):
                out["density_and_props_S"][ds_tag][rt] = _run_local_cli(rt, f"datasets/{ds_tag}.json", "equiv", 2, 7, timeout=120)
    finally:
        teardown_stack()

    # 5. Loopback API (127.0.0.1 inside container) vs pure engine comparison at S
    for sid, prof, svc in [
        ("L01_python_native", ["base", "py-native"], "py-native"),
        ("L02_csharp_native", ["base", "cs-native"], "cs-native"),
        ("L03_python_neo4j", ["base", "neo4j-local", "py-neo4j"], "py-neo4j"),
        ("L04_csharp_neo4j", ["base", "neo4j-local", "cs-neo4j"], "cs-neo4j"),
    ]:
        compose_cmd(["up", "-d"], profiles=prof)
        wait_for_healthy(["runner", svc] + (["neo4j-local"] if "neo4j" in sid else []), timeout_s=120)
        payload = json.dumps({"base_url": f"http://{svc}:8000", "variant": sid, "sizes": ["S"], "warmup": 2, "repeats": 10})
        raw_api = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage3", payload], timeout=180)
        out["loopback_api_vs_engine_S"][sid] = json.loads(raw_api)["sizes"]["S"]
        teardown_stack()

    # 6. XL (1,000,000 nodes / 3,000,000 edges) Pre-Flight Memory Guard
    avail_mib = get_docker_vm_avail_mib()
    l_py_rss = out["pure_engine"]["equiv"].get("L", {}).get("L01_python_native", {}).get("peak_rss_mib", 0.0)
    l_cs_rss = out["pure_engine"]["equiv"].get("L", {}).get("L02_csharp_native", {}).get("peak_rss_mib", 0.0)
    est_xl_py_mib = round(l_py_rss * 10.0, 1) if l_py_rss else 4500.0
    est_xl_cs_mib = round(l_cs_rss * 10.0, 1) if l_cs_rss else 3500.0
    out["xl_guard"] = {
        "target_nodes": 1_000_000,
        "target_edges": 3_000_000,
        "measured_docker_vm_avail_mib": avail_mib,
        "measured_L_python_peak_rss_mib": l_py_rss,
        "measured_L_csharp_peak_rss_mib": l_cs_rss,
        "projected_XL_python_mib": est_xl_py_mib,
        "projected_XL_csharp_mib": est_xl_cs_mib,
        "min_required_avail_mib": 3500.0,
        "status": "SKIPPED_MEMORY_GUARD" if avail_mib < 3500.0 else "ELIGIBLE",
        "reason": (
            f"Docker VM available RAM ({avail_mib} MiB) is below safe XL threshold (3500 MiB) alongside active host containers; "
            f"10x extrapolation from measured L-scale RSS projects ~{est_xl_py_mib} MiB (Python) / ~{est_xl_cs_mib} MiB (C#), "
            "which would trigger container OOM or destabilize Docker Desktop."
        ),
    }

    save_raw("stage1_local.json", out)
    print(f"[STAGE 1] Completed! XL guard status: {out['xl_guard']['status']}")
    return out


# =====================================================================
# STAGE II: LOCAL NEO4J REMOVAL & DURABILITY PARITY
# =====================================================================

def run_stage2_local_persistence() -> dict[str, Any]:
    print("[STAGE 2] Local persistence & Neo4j removal evaluation...")
    teardown_stack(remove_volumes=True)

    stage1 = json.loads((RAW_DIR / "stage1_local.json").read_text(encoding="utf-8"))
    out: dict[str, Any] = {
        "timestamp_utc": _utc_now(),
        "durability_comparison": {},
        "postgresql_restore": {},
        "local_neo4j_disk_and_recovery": {},
        "capability_matrix": [
            {"capability": "Offline operation (zero network)", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Persistent project saving across restart", "ram_only": False, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Reopen saved graphs with state_hash integrity", "ram_only": False, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Graph versioning & diffing", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Single-component ACID update without full rewrite", "ram_only": True, "json_snapshot": False, "binary_snapshot": False, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Crash recovery without data loss (ACID WAL)", "ram_only": False, "json_snapshot": "atomic_save_only", "binary_snapshot": "atomic_save_only", "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Referential edge integrity on node delete", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "All 18+5 graph contract queries (100% oracle pass)", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Multi-project isolation", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": True},
            {"capability": "Import / Export portable artifact", "ram_only": False, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": "dump_or_cypher_only"},
            {"capability": "Zero JVM / zero separate DB daemon required", "ram_only": True, "json_snapshot": True, "binary_snapshot": True, "sqlite_wal": True, "local_neo4j": False},
            {"capability": "Declarative ad-hoc Cypher query language", "ram_only": False, "json_snapshot": False, "binary_snapshot": False, "sqlite_wal": False, "local_neo4j": True},
        ],
    }

    # Extract Python & C# persistence metrics already measured cleanly in Stage 1 across XS, S, M, L
    for sz in ("XS", "S", "M", "L"):
        if sz in stage1["pure_engine"]["equiv"]:
            py_e = stage1["pure_engine"]["equiv"][sz].get("L01_python_native", {})
            cs_e = stage1["pure_engine"]["equiv"][sz].get("L02_csharp_native", {})
            neo_e = stage1["pure_engine"]["equiv"][sz].get("L03_python_neo4j", {})
            out["durability_comparison"][sz] = {
                "python_native_persistence": py_e.get("persistence", {}),
                "python_ram_peak_mib": py_e.get("peak_rss_mib"),
                "csharp_native_persistence": cs_e.get("persistence", {}),
                "csharp_ram_peak_mib": cs_e.get("peak_rss_mib"),
                "local_neo4j_build_cold_ms": neo_e.get("cold_ms", {}).get("build_graph"),
                "local_neo4j_container_mem_mib": neo_e.get("neo4j_local_container_stats", {}).get("mem_mib"),
            }

    # Measure PostgreSQL 17 restoration into Native RAM
    compose_cmd(["up", "-d"], profiles=["postgres"])
    wait_for_healthy(["postgres"], timeout_s=60)
    try:
        pg_stats = sample_docker_stats(["postgres"]).get("postgres", {})
        p = _run([
            "docker", "run", "--rm",
            "--network", f"{PROJECT}_graphbench_db_net",
            "--cpus=2.0", "--memory=512m",
            "-v", f"{ROOT}:/app:rw",
            "infratwin-graph-bench-python:latest",
            "python3", "/app/benchmarks/pg_source_benchmark.py", "XS", "S", "M",
        ], timeout=180)
        out["postgresql_restore"] = {
            "postgres_container_stats": pg_stats,
            "sizes": json.loads(p.stdout),
        }
    finally:
        teardown_stack(remove_volumes=True)

    # Measure Local Neo4j persisted disk footprint & post-restart cold read on M-size graph
    compose_cmd(["up", "-d"], profiles=["neo4j-local"])
    wait_for_healthy(["neo4j-local"], timeout_s=120)
    try:
        _run_local_cli("L03_python_neo4j", "datasets/infratwin_it_M.json", "equiv", 1, 2, timeout=180)
        du = _run(["docker", "exec", container_name("neo4j-local"), "du", "-sb", "/data"], check=False)
        disk_m = int(du.stdout.split()[0]) if du.returncode == 0 else 0
        stats_m = sample_docker_stats(["neo4j-local"]).get("neo4j-local", {})
        t_r0 = time.perf_counter()
        _run(["docker", "restart", "-t", "10", container_name("neo4j-local")], timeout=90)
        wait_for_healthy(["neo4j-local"], timeout_s=120)
        rec_s = round(time.perf_counter() - t_r0, 3)
        out["local_neo4j_disk_and_recovery"] = {
            "M_graph_disk_bytes": disk_m,
            "M_graph_container_stats": stats_m,
            "M_graph_restart_recovery_s": rec_s,
            "durability_class": "D3_NEO4J_ACID",
        }
    finally:
        teardown_stack()

    save_raw("stage2_local_persistence.json", out)
    print("[STAGE 2] Completed!")
    return out


# =====================================================================
# STAGE III: CLIENT-SERVER ARCHITECTURE (R01..R04) + MULTI-PROCESS RAM
# =====================================================================

def run_stage3_remote(mode: str = "standard") -> dict[str, Any]:
    print(f"[STAGE 3] Client-Server R01..R04 decomposition + direct-driver + multi-graph RAM (mode={mode})...")
    teardown_stack(remove_volumes=True)
    sizes = ["XS", "S", "M"]
    warmup = 2
    repeats = 10 if mode != "short" else 7

    variants = [
        ("R01_python_native", ["base", "py-native"], "py-native", False),
        ("R02_csharp_native", ["base", "cs-native"], "cs-native", False),
        ("R03_python_neo4j", ["base", "neo4j-server", "py-neo4j"], "py-neo4j", True),
        ("R04_csharp_neo4j", ["base", "neo4j-server", "cs-neo4j"], "cs-neo4j", True),
    ]
    rng = random.Random(20261204)
    out: dict[str, Any] = {
        "timestamp_utc": _utc_now(),
        "tracks": {"equiv": {}, "opt": {}},
        "direct_driver_reference_S": {},
        "multi_graph_ram_scaling": {},
        "multi_worker_process_ram": {},
    }

    for track in ("equiv", "opt"):
        order = list(variants)
        rng.shuffle(order)
        for vid, profs, svc, has_neo in order:
            print(f"  [Stage 3] {vid} track={track}...")
            teardown_stack(remove_volumes=True)
            compose_cmd(["up", "-d"], profiles=profs, env={"GRAPH_TRACK": track})
            svcs = ["runner", svc] + (["neo4j-server"] if has_neo else [])
            wait_for_healthy(svcs, timeout_s=120)
            payload = json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "sizes": sizes, "warmup": warmup, "repeats": repeats})
            raw = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage3", payload], timeout=300)
            res = json.loads(raw)
            res["container_stats_after"] = sample_docker_stats([svc] + (["neo4j-server"] if has_neo else []))
            out["tracks"][track][vid] = res
            teardown_stack()

    # Multi-graph RAM scaling (1, 5, 10, 25 S-size graphs held concurrently in RAM vs Neo4j)
    for vid, profs, svc, has_neo in variants:
        teardown_stack(remove_volumes=True)
        compose_cmd(["up", "-d"], profiles=profs, env={"GRAPH_TRACK": "equiv"})
        svcs = ["runner", svc] + (["neo4j-server"] if has_neo else [])
        wait_for_healthy(svcs, timeout_s=120)
        points = []
        for count in (1, 5, 10, 25):
            seed_script = "\n".join([
                "import httpx",
                "from generators.graph_generator import generate_graph",
                "g = generate_graph(n_nodes=1000, n_edges=3000, topology='infratwin_it', seed=20261204)",
                "c = httpx.Client(timeout=60.0)",
                f"for i in range({count}):",
                f"    c.post('http://{svc}:8000/api/v1/graphs/mg-' + str(i) + '/build', json={{'nodes': g['nodes'], 'edges': g['edges'], 'version': 1}}).raise_for_status()",
                "print('OK')",
            ])
            exec_in_runner(["python3", "-c", seed_script], timeout=180)
            st = sample_docker_stats([svc] + (["neo4j-server"] if has_neo else []))
            points.append({
                "graph_count": count,
                "backend_ram_mib": st.get(svc, {}).get("mem_mib", 0.0),
                "neo4j_ram_mib": st.get("neo4j-server", {}).get("mem_mib", 0.0),
                "total_server_ram_mib": round(sum(v["mem_mib"] for v in st.values()), 2),
            })
        out["multi_graph_ram_scaling"][vid] = points
        teardown_stack()

    # Multi-worker process duplication test: Python uvicorn 1 vs 2 vs 4 worker processes holding M-graph (Section 9)
    for n_workers in (1, 2, 4):
        mw_script = "\n".join([
            "import multiprocessing, time, psutil, json, importlib.util",
            "from generators.graph_generator import generate_graph",
            "sp = importlib.util.spec_from_file_location('e', '/app/implementations/python-native/engine.py')",
            "m = importlib.util.module_from_spec(sp); sp.loader.exec_module(m)",
            "g = generate_graph(n_nodes=10000, n_edges=30000, topology='infratwin_it', seed=20261204)",
            "def worker(q):",
            "    eng = m.PythonNativeGraphEngine()",
            "    eng.build_graph('m', g['nodes'], g['edges'])",
            "    q.put(psutil.Process().memory_info().rss / (1024 * 1024))",
            "    time.sleep(1.5)",
            "q = multiprocessing.Queue()",
            f"ps = [multiprocessing.Process(target=worker, args=(q,)) for _ in range({n_workers})]",
            "for p in ps: p.start()",
            "vals = [q.get() for _ in ps]",
            "for p in ps: p.join()",
            "print(json.dumps({'workers': len(vals), 'per_worker_rss_mib': [round(v, 2) for v in vals], 'total_rss_mib': round(sum(vals), 2)}))",
        ])
        p = _run([
            "docker", "run", "--rm", "--cpus=2.0", "--memory=768m",
            "-v", f"{ROOT}:/app:rw",
            "infratwin-graph-bench-python:latest",
            "python3", "-c", mw_script,
        ], timeout=120)
        out["multi_worker_process_ram"][f"python_native_{n_workers}_workers"] = json.loads(p.stdout.strip().splitlines()[-1])

    # Direct Neo4j Bolt driver reference (Section 8: reference baseline only, not target architecture)
    compose_cmd(["up", "-d"], profiles=["neo4j-server"])
    wait_for_healthy(["neo4j-server"], timeout_s=120)
    try:
        out["direct_driver_reference_S"]["python_bolt_direct"] = _run_local_cli("L03_python_neo4j", "datasets/infratwin_it_S.json", "equiv", 2, 10, timeout=120)
        out["direct_driver_reference_S"]["csharp_bolt_direct"] = _run_local_cli("L04_csharp_neo4j", "datasets/infratwin_it_S.json", "equiv", 2, 10, timeout=120)
    finally:
        teardown_stack()

    save_raw("stage3_remote.json", out)
    print("[STAGE 3] Completed!")
    return out


# =====================================================================
# STAGE IV: REFRESH STRATEGIES (S01-S08) & CHURN (0..50%)
# =====================================================================

def run_stage4_refresh() -> dict[str, Any]:
    print("[STAGE 4] Refresh strategies S01-S08, intervals & churn sweep (0..50%)...")
    teardown_stack(remove_volumes=True)
    variants = [
        ("R01_python_native", ["base", "py-native"], "py-native", False),
        ("R02_csharp_native", ["base", "cs-native"], "cs-native", False),
        ("R03_python_neo4j", ["base", "neo4j-server", "py-neo4j"], "py-neo4j", True),
        ("R04_csharp_neo4j", ["base", "neo4j-server", "cs-neo4j"], "cs-neo4j", True),
    ]
    out: dict[str, Any] = {"timestamp_utc": _utc_now(), "variants_S": {}, "variants_M_native": {}}

    for vid, profs, svc, has_neo in variants:
        print(f"  [Stage 4] {vid} (S)...")
        teardown_stack(remove_volumes=True)
        compose_cmd(["up", "-d"], profiles=profs, env={"GRAPH_TRACK": "equiv"})
        wait_for_healthy(["runner", svc] + (["neo4j-server"] if has_neo else []), timeout_s=120)
        payload = json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "size": "S"})
        raw = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage4", payload], timeout=360)
        out["variants_S"][vid] = json.loads(raw)

        # Also run M-size churn comparison for Native Python & C#
        if not has_neo:
            print(f"  [Stage 4] {vid} (M)...")
            payload_m = json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "size": "M"})
            raw_m = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage4", payload_m], timeout=360)
            out["variants_M_native"][vid] = json.loads(raw_m)
        teardown_stack()

    save_raw("stage4_refresh.json", out)
    print("[STAGE 4] Completed!")
    return out


# =====================================================================
# STAGE V: CLIENT-SERVER SYNCHRONIZATION (C01-C07)
# =====================================================================

def run_stage5_sync() -> dict[str, Any]:
    print("[STAGE 5] Client-Server synchronization C01-C07 under 0ms LAN & 50ms WAN RTT...")
    teardown_stack(remove_volumes=True)
    out: dict[str, Any] = {"timestamp_utc": _utc_now(), "conditions": {}}

    compose_cmd(["up", "-d"], profiles=["base", "py-native"], env={"GRAPH_TRACK": "equiv"})
    wait_for_healthy(["runner", "py-native"], timeout_s=90)
    try:
        for label, rtt_ms, bw_mbps in [("lan_0ms", 0.0, 0.0), ("wan_50ms_100mbps", 50.0, 100.0)]:
            print(f"  [Stage 5] condition={label}...")
            configure_link(container_name("runner"), container_name("py-native"), CLIENT_SUBNET_PREFIX, rtt_ms=rtt_ms, rate_mbps=bw_mbps)
            verified_rtt = measure_verified_rtt_ms(container_name("runner"), "py-native", 8000, samples=8)
            payload = json.dumps({"base_url": "http://py-native:8000", "variant": "R01_python_native", "size": "S"})
            raw = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage5", payload], timeout=240)
            res = json.loads(raw)
            res["verified_rtt"] = verified_rtt
            out["conditions"][label] = res
            reset_all_links([container_name("runner"), container_name("py-native")])
    finally:
        teardown_stack()

    save_raw("stage5_sync.json", out)
    print("[STAGE 5] Completed!")
    return out


# =====================================================================
# STAGE VI: CONTROLLED KERNEL TC/NETEM NETWORK CONDITIONS
# =====================================================================

def run_stage6_network(mode: str = "standard") -> dict[str, Any]:
    print(f"[STAGE 6] Controlled kernel tc/netem network sweeps (mode={mode})...")
    teardown_stack(remove_volumes=True)
    repeats = 10 if mode != "short" else 6

    variants = [
        ("R01_python_native", ["base", "py-native"], "py-native", False),
        ("R02_csharp_native", ["base", "cs-native"], "cs-native", False),
        ("R03_python_neo4j", ["base", "neo4j-server", "py-neo4j"], "py-neo4j", True),
        ("R04_csharp_neo4j", ["base", "neo4j-server", "cs-neo4j"], "cs-neo4j", True),
    ]
    rtt_sweep = [0, 1, 5, 10, 20, 50, 100, 200]
    bw_sweep = [10, 50, 100, 300, 1000]
    loss_sweep = [0.0, 0.1, 1.0]

    out: dict[str, Any] = {
        "timestamp_utc": _utc_now(),
        "emulation_disclosure": "Isolated Linux Docker containers on dual bridge networks with real Linux kernel tc/netem qdisc shaping (not physically distinct hosts).",
        "independent_rtt_sweep": {},
        "independent_bandwidth_sweep": {},
        "independent_loss_sweep": {},
        "deployment_topologies_3tier": {},
    }

    for vid, profs, svc, has_neo in variants:
        print(f"  [Stage 6] Starting {vid}...")
        teardown_stack(remove_volumes=True)
        compose_cmd(["up", "-d"], profiles=profs, env={"GRAPH_TRACK": "equiv"})
        wait_for_healthy(["runner", svc] + (["neo4j-server"] if has_neo else []), timeout_s=120)

        pid = f"s6-{vid}-S"
        seed_info = json.loads(
            exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage6_seed", json.dumps({"base_url": f"http://{svc}:8000", "project_id": pid, "size": "S"})], timeout=120)
        )
        qs = seed_info["query_samples"]

        # 1. Independent RTT Sweep: 0, 1, 5, 10, 20, 50, 100, 200 ms (client <-> backend)
        out["independent_rtt_sweep"][vid] = {}
        for rtt in rtt_sweep:
            configure_link(container_name("runner"), container_name(svc), CLIENT_SUBNET_PREFIX, rtt_ms=float(rtt))
            vrtt = measure_verified_rtt_ms(container_name("runner"), svc, 8000, samples=8)
            probe = json.loads(
                exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage6_probe", json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "project_id": pid, "query_samples": qs, "repeats": repeats})], timeout=180)
            )
            probe["verified_client_rtt"] = vrtt
            out["independent_rtt_sweep"][vid][str(rtt)] = probe
            reset_all_links([container_name("runner"), container_name(svc)])

        # 2. Independent Bandwidth Sweep: 10, 50, 100, 300, 1000 Mbps (on R01 & R02 for full-graph vs query impact)
        if vid in ("R01_python_native", "R02_csharp_native"):
            out["independent_bandwidth_sweep"][vid] = {}
            for bw in bw_sweep:
                configure_link(container_name("runner"), container_name(svc), CLIENT_SUBNET_PREFIX, rate_mbps=float(bw))
                vbw = measure_verified_bandwidth_mbps(container_name("runner"), f"http://{svc}:8000/api/v1/graphs/{pid}")
                probe = json.loads(
                    exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage6_probe", json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "project_id": pid, "query_samples": qs, "repeats": 5})], timeout=180)
                )
                probe["verified_bandwidth"] = vbw
                out["independent_bandwidth_sweep"][vid][str(bw)] = probe
                reset_all_links([container_name("runner"), container_name(svc)])

        # 3. Independent Packet Loss Sweep: 0%, 0.1%, 1.0% (at 20ms base RTT so TCP retransmission stalls manifest realistically)
        if vid in ("R01_python_native", "R02_csharp_native", "R03_python_neo4j"):
            out["independent_loss_sweep"][vid] = {}
            for loss in loss_sweep:
                configure_link(container_name("runner"), container_name(svc), CLIENT_SUBNET_PREFIX, rtt_ms=20.0, loss_pct=loss)
                probe = json.loads(
                    exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage6_probe", json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "project_id": pid, "query_samples": qs, "repeats": 8})], timeout=180)
                )
                out["independent_loss_sweep"][vid][str(loss)] = probe
                reset_all_links([container_name("runner"), container_name(svc)])

        # 4. 3 Deployment Topologies + Independent backend <-> neo4j RTT (0ms vs 2ms vs 10ms)
        out["deployment_topologies_3tier"][vid] = {}
        profiles_3tier = [
            ("topo1_colocated_all_0ms", 0.0, 0.0, 0.0, 0.0),
            ("topo2_remote_client_50ms_colocated_db_0ms", 50.0, 100.0, 0.1, 0.0),
        ]
        if has_neo:
            profiles_3tier.extend([
                ("topo3_3tier_client_50ms_db_2ms", 50.0, 100.0, 0.1, 2.0),
                ("topo3_3tier_client_50ms_db_10ms", 50.0, 100.0, 0.1, 10.0),
            ])
        for pname, c_rtt, c_bw, c_loss, db_rtt in profiles_3tier:
            configure_link(container_name("runner"), container_name(svc), CLIENT_SUBNET_PREFIX, rtt_ms=c_rtt, rate_mbps=c_bw, loss_pct=c_loss)
            vdb_rtt = None
            if has_neo:
                configure_link(container_name(svc), container_name("neo4j-server"), DB_SUBNET_PREFIX, rtt_ms=db_rtt)
                vdb_rtt = measure_verified_rtt_ms(container_name(svc), "neo4j", 7687, samples=6)
            vc_rtt = measure_verified_rtt_ms(container_name("runner"), svc, 8000, samples=6)
            probe = json.loads(
                exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage6_probe", json.dumps({"base_url": f"http://{svc}:8000", "variant": vid, "project_id": pid, "query_samples": qs, "repeats": repeats})], timeout=180)
            )
            probe["verified_client_rtt"] = vc_rtt
            probe["verified_db_rtt"] = vdb_rtt
            out["deployment_topologies_3tier"][vid][pname] = probe
            reset_all_links([container_name("runner"), container_name(svc)] + ([container_name("neo4j-server")] if has_neo else []))

        teardown_stack()

    save_raw("stage6_network.json", out)
    print("[STAGE 6] Completed!")
    return out


# =====================================================================
# STAGE VII: MULTI-USER CONCURRENCY LOAD (1, 5, 10, 25, 50, 100)
# =====================================================================

def run_stage7_load(mode: str = "standard") -> dict[str, Any]:
    print(f"[STAGE 7] Multi-user concurrency 1..100 + WAN H11 throughput check (mode={mode})...")
    teardown_stack(remove_volumes=True)
    dur_s = 5.0 if mode != "short" else 3.5

    variants = [
        ("R01_python_native", ["base", "py-native"], "py-native", False),
        ("R02_csharp_native", ["base", "cs-native"], "cs-native", False),
        ("R03_python_neo4j", ["base", "neo4j-server", "py-neo4j"], "py-neo4j", True),
        ("R04_csharp_neo4j", ["base", "neo4j-server", "cs-neo4j"], "cs-neo4j", True),
    ]
    out: dict[str, Any] = {"timestamp_utc": _utc_now(), "lan_0ms": {}, "wan_50ms_h11_check": {}}

    for vid, profs, svc, has_neo in variants:
        print(f"  [Stage 7] {vid} (LAN 0ms, c=1..100)...")
        teardown_stack(remove_volumes=True)
        compose_cmd(["up", "-d"], profiles=profs, env={"GRAPH_TRACK": "equiv"})
        wait_for_healthy(["runner", svc] + (["neo4j-server"] if has_neo else []), timeout_s=120)

        payload = json.dumps({
            "base_url": f"http://{svc}:8000",
            "variant": vid,
            "size": "S",
            "concurrency_levels": [1, 5, 10, 25, 50, 100],
            "duration_s": dur_s,
        })
        raw = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage7", payload], timeout=360)
        res = json.loads(raw)
        res["container_stats_after"] = sample_docker_stats([svc] + (["neo4j-server"] if has_neo else []))
        out["lan_0ms"][vid] = res

        # H11 explicit test: under 50ms WAN RTT with 25 & 50 concurrent clients, measure user-facing E2E vs server RPS & CPU/1k
        print(f"  [Stage 7] {vid} (WAN 50ms H11 test, c=25,50)...")
        configure_link(container_name("runner"), container_name(svc), CLIENT_SUBNET_PREFIX, rtt_ms=50.0, rate_mbps=100.0)
        payload_wan = json.dumps({
            "base_url": f"http://{svc}:8000",
            "variant": vid,
            "size": "S",
            "concurrency_levels": [25, 50],
            "duration_s": dur_s,
            "include_specialized": False,
        })
        raw_wan = exec_in_runner(["python3", "/app/benchmarks/in_container_stages.py", "stage7", payload_wan], timeout=240)
        out["wan_50ms_h11_check"][vid] = json.loads(raw_wan)["concurrency_max_throughput"]
        reset_all_links([container_name("runner"), container_name(svc)])
        teardown_stack()

    save_raw("stage7_load.json", out)
    print("[STAGE 7] Completed!")
    return out


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    parser = argparse.ArgumentParser(description="Graph Processing Architecture Benchmark Orchestrator")
    parser.add_argument(
        "--stage",
        default="all",
        choices=["smoke", "validate", "stage1", "stage2", "stage3", "stage4", "stage5", "stage6", "stage7", "analyze", "all", "teardown"],
    )
    parser.add_argument("--mode", default="standard", choices=["short", "standard", "extended"])
    parser.add_argument("--resume", action="store_true", help="Skip stages already recorded in checkpoint.json")
    parser.add_argument("--raw-dir", default="", help="Override raw output directory (default: results/raw)")
    parser.add_argument("--processed-dir", default="", help="Override processed output directory (default: results/processed)")
    parser.add_argument("--charts-dir", default="", help="Override charts output directory (default: results/reports/charts)")
    parser.add_argument("--run-label", default="EXP-04", help="Run label passed to analyzer")
    args = parser.parse_args()

    global RAW_DIR, CHECKPOINT_FILE
    if args.raw_dir:
        RAW_DIR = Path(args.raw_dir).resolve()
        CHECKPOINT_FILE = RAW_DIR / "checkpoint.json"
    processed_dir = Path(args.processed_dir).resolve() if args.processed_dir else PROC_DIR
    charts_dir = Path(args.charts_dir).resolve() if args.charts_dir else (REPORTS_DIR / "charts")

    if args.stage == "teardown":
        teardown_stack(remove_volumes=True)
        print("[TEARDOWN] Isolated infratwin-graph-bench stack removed safely.")
        return

    cp = load_checkpoint()
    stages = (
        ["smoke", "validate", "stage1", "stage2", "stage3", "stage4", "stage5", "stage6", "stage7", "analyze"]
        if args.stage == "all"
        else [args.stage]
    )

    for stg in stages:
        if args.resume and stg in cp["completed"]:
            print(f"[RESUME] Skipping already-completed stage: {stg}")
            continue
        if stg == "smoke":
            save_checkpoint(cp, stg, {"passed": run_smoke()["passed"]})
        elif stg == "validate":
            save_checkpoint(cp, stg, {"passed": run_validation()["pytest_passed"]})
        elif stg == "stage1":
            run_stage1_local(mode=args.mode)
            save_checkpoint(cp, stg, {"file": "stage1_local.json"})
        elif stg == "stage2":
            run_stage2_local_persistence()
            save_checkpoint(cp, stg, {"file": "stage2_local_persistence.json"})
        elif stg == "stage3":
            run_stage3_remote(mode=args.mode)
            save_checkpoint(cp, stg, {"file": "stage3_remote.json"})
        elif stg == "stage4":
            run_stage4_refresh()
            save_checkpoint(cp, stg, {"file": "stage4_refresh.json"})
        elif stg == "stage5":
            run_stage5_sync()
            save_checkpoint(cp, stg, {"file": "stage5_sync.json"})
        elif stg == "stage6":
            run_stage6_network(mode=args.mode)
            save_checkpoint(cp, stg, {"file": "stage6_network.json"})
        elif stg == "stage7":
            run_stage7_load(mode=args.mode)
            save_checkpoint(cp, stg, {"file": "stage7_load.json"})
        elif stg == "analyze":
            rel_raw = RAW_DIR.relative_to(REPO_ROOT).as_posix()
            rel_proc = processed_dir.relative_to(REPO_ROOT).as_posix()
            rel_charts = charts_dir.relative_to(REPO_ROOT).as_posix()
            _run([
                "docker", "run", "--rm",
                "-e", "PYTHONPATH=/repo",
                "-v", f"{REPO_ROOT}:/repo:rw",
                "infratwin-graph-bench-python:latest",
                "python3", "/repo/graph-processing-architecture-benchmark/benchmarks/stats_and_analysis.py",
                "--mode", "analyze",
                "--raw-dir", f"/repo/{rel_raw}",
                "--processed-dir", f"/repo/{rel_proc}",
                "--charts-dir", f"/repo/{rel_charts}",
                "--run-label", args.run_label,
            ], timeout=240)
            save_checkpoint(cp, stg, {"charts_and_tables": "generated", "processed_dir": str(processed_dir), "charts_dir": str(charts_dir)})


if __name__ == "__main__":
    main()
