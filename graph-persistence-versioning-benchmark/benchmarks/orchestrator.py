"""Resumable Host Orchestrator for GRAPH-BENCH-02 (`infratwin-graph-bench-02`).

Safely manages the isolated Docker Compose stack:
- NEVER touches any containers, networks, or volumes outside `infratwin-graph-bench-02`.
- Starts optional heavy profiles (`neo4j`, `object-storage`, `api`) ONLY for the stages that require them,
  then stops them cleanly to respect constrained Docker VM memory budgets.
- Samples live Docker cgroup RAM/CPU (`docker stats --no-stream`) per service.
- Executes real `pgbench`, real `docker restart` (PG/Neo4j/backend), real `pg_dump`/`pg_restore`,
  and real Linux kernel `tc/netem` impairments (reusing GRAPH-BENCH-01 `netem_controller.py`).
- Persists resumable state in `results/raw/manifest_<profile>.json`.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(BENCH01_ROOT), str(BENCH02_ROOT), str(REPO_ROOT)):
    if _p in sys.path:
        sys.path.remove(_p)
    sys.path.insert(0, _p)

from benchmarks.manifest import ExecutionManifest, RAW_DIR, detect_environment, load_profile, save_stage_json
from network.netem_controller import configure_link, measure_verified_rtt_ms, reset_all_links

COMPOSE_FILE = BENCH02_ROOT / "docker-compose.yml"
PROJECT = "infratwin-graph-bench-02"
CLIENT_SUBNET_PREFIX = "10.245.10."
DB_SUBNET_PREFIX = "10.245.20."

STAGE_ALIASES: dict[str, str] = {
    "stage1": "stage1_storage_scalability",
    "storage": "stage1_storage_scalability",
    "stage2": "stage2_snapshot_strategy",
    "snapshot": "stage2_snapshot_strategy",
    "stage3": "stage3_historical_reconstruction",
    "history": "stage3_historical_reconstruction",
    "stage4": "stage4_checkpoint_optimization",
    "checkpoint": "stage4_checkpoint_optimization",
    "stage5": "stage5_cache_scalability",
    "cache": "stage5_cache_scalability",
    "stage6": "stage6_concurrent_workload",
    "concurrent": "stage6_concurrent_workload",
    "stage7": "stage7_database_maintenance",
    "maintenance": "stage7_database_maintenance",
    "stage8": "stage8_durability_recovery",
    "durability": "stage8_durability_recovery",
    "stage9": "stage9_cold_storage",
    "cold": "stage9_cold_storage",
    "stage10": "stage10_local_vs_remote",
    "sync": "stage10_local_vs_remote",
    "stage11": "stage11_integration_validation",
    "integration": "stage11_integration_validation",
}

ALL_STAGE_KEYS: tuple[str, ...] = (
    "stage1_storage_scalability",
    "stage2_snapshot_strategy",
    "stage3_historical_reconstruction",
    "stage4_checkpoint_optimization",
    "stage5_cache_scalability",
    "stage6_concurrent_workload",
    "stage7_database_maintenance",
    "stage8_durability_recovery",
    "stage9_cold_storage",
    "stage10_local_vs_remote",
    "stage11_integration_validation",
)


def _run(cmd: list[str], *, env: dict[str, str] | None = None, timeout: int = 900, check: bool = True) -> subprocess.CompletedProcess:
    merged = os.environ.copy()
    if env:
        merged.update(env)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=merged, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(cmd)}\nSTDOUT: {proc.stdout[-2000:]}\nSTDERR: {proc.stderr[-2000:]}"
        )
    return proc


def compose(args: list[str], profiles: list[str] | None = None, *, env: dict[str, str] | None = None, timeout: int = 240, check: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE)]
    for p in (profiles or []):
        cmd.extend(["--profile", p])
    cmd.extend(args)
    return _run(cmd, env=env, timeout=timeout, check=check)


def cname(service: str) -> str:
    return f"{PROJECT}-{service}-1"


def wait_healthy(services: list[str], timeout_s: float = 120.0) -> dict[str, float]:
    t0 = time.perf_counter()
    ready: dict[str, float] = {}
    deadline = t0 + timeout_s
    while len(ready) < len(services) and time.perf_counter() < deadline:
        for svc in services:
            if svc in ready:
                continue
            p = _run(
                ["docker", "inspect", "--format", "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}", cname(svc)],
                check=False,
            )
            st = p.stdout.strip()
            if st == "healthy" or (svc == "gb02-runner" and st == "running"):
                ready[svc] = round(time.perf_counter() - t0, 3)
        if len(ready) < len(services):
            time.sleep(0.5)
    missing = [s for s in services if s not in ready]
    if missing:
        raise TimeoutError(f"Services failed healthcheck within {timeout_s}s: {missing}")
    return ready


def _parse_mib(raw: str) -> float:
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", raw.strip())
    if not m:
        return 0.0
    val = float(m.group(1))
    u = m.group(2).lower()
    if u == "b":
        return val / (1024 * 1024)
    if u in ("kib", "kb", "k"):
        return val / 1024.0
    if u in ("mib", "mb", "m"):
        return val
    if u in ("gib", "gb", "g"):
        return val * 1024.0
    return val


def sample_docker_stats(services: list[str]) -> dict[str, Any]:
    names = [cname(s) for s in services]
    p = _run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}|{{.BlockIO}}|{{.NetIO}}"] + names, check=False)
    out: dict[str, Any] = {}
    for line in p.stdout.strip().splitlines():
        parts = line.split("|")
        if len(parts) < 5:
            continue
        svc = parts[0].removeprefix(f"{PROJECT}-").removesuffix("-1")
        used = parts[1].split("/")[0].strip()
        out[svc] = {
            "mem_mib": round(_parse_mib(used), 2),
            "mem_raw": used,
            "cpu_pct": float(parts[2].rstrip("%") or 0.0),
            "block_io": parts[3].strip(),
            "net_io": parts[4].strip(),
        }
    return out


def exec_runner(py_args: list[str], *, timeout: int = 900) -> str:
    cmd = ["docker", "exec", cname("gb02-runner"), "python3"] + py_args
    proc = _run(cmd, timeout=timeout)
    return proc.stdout.strip()


def start_base() -> dict[str, float]:
    compose(["up", "-d"], profiles=["base"])
    return wait_healthy(["gb02-postgres", "gb02-runner"], timeout_s=90.0)


def start_profile(profile_name: str, service_name: str, *, env: dict[str, str] | None = None, timeout_s: float = 120.0) -> dict[str, float]:
    compose(["up", "-d", "--force-recreate", service_name], profiles=["base", profile_name], env=env)
    return wait_healthy([service_name], timeout_s=timeout_s)


def stop_service(service_name: str) -> None:
    _run(["docker", "rm", "-f", cname(service_name)], check=False)


def teardown_all(*, remove_volumes: bool = False) -> None:
    args = ["down", "--remove-orphans"]
    if remove_volumes:
        args.append("-v")
    compose(args, profiles=["base", "neo4j", "object-storage", "api"], check=False)


def detect_docker_env() -> dict[str, Any]:
    info = detect_environment()
    p = _run(["docker", "info", "--format", "{{.ServerVersion}}|{{.MemTotal}}|{{.NCPU}}"], check=False)
    if p.returncode == 0 and "|" in p.stdout:
        ver, mem, ncpu = p.stdout.strip().split("|")[:3]
        info["docker_version"] = ver
        info["docker_vm_ram_mib"] = round(int(mem) / (1024 * 1024), 1)
        info["docker_vm_ncpu"] = int(ncpu)
    # Query live PG and Neo4j versions if running
    pg_v = _run(["docker", "exec", cname("gb02-postgres"), "postgres", "--version"], check=False)
    if pg_v.returncode == 0:
        info["postgres_version"] = pg_v.stdout.strip()
    return info


def run_pgbench_baseline(seconds: int = 5) -> dict[str, Any]:
    """Execute real PostgreSQL `pgbench` inside `gb02-postgres` on isolated scratch DB `gb02_pgbench`."""
    pg_c = cname("gb02-postgres")
    _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS gb02_pgbench"], check=False)
    _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "CREATE DATABASE gb02_pgbench"], check=True)
    _run(["docker", "exec", pg_c, "pgbench", "-U", "gb02", "-i", "-s", "5", "gb02_pgbench"], timeout=120, check=True)

    results: dict[str, Any] = {}
    for label, extra in (("tpcb_rw_c10", ["-c", "10", "-j", "2", "-T", str(seconds)]), ("select_only_c25", ["-S", "-c", "25", "-j", "4", "-T", str(seconds)])):
        p = _run(["docker", "exec", pg_c, "pgbench", "-U", "gb02", *extra, "gb02_pgbench"], timeout=120, check=False)
        out_txt = p.stdout + "\n" + p.stderr
        tps_m = re.search(r"tps\s*=\s*([0-9.]+)", out_txt)
        lat_m = re.search(r"latency average\s*=\s*([0-9.]+)\s*ms", out_txt)
        results[label] = {
            "status": "MEASURED" if p.returncode == 0 else "FAILED",
            "tps": round(float(tps_m.group(1)), 2) if tps_m else None,
            "latency_avg_ms": round(float(lat_m.group(1)), 3) if lat_m else None,
        }
    _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS gb02_pgbench"], check=False)
    return results


def run_stage8_orchestrated(profile: str, profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage VIII: Real container restarts, RPO/RTO, pg_dump/pg_restore, and Neo4j rebuild."""
    cfg = profile_cfg["stages"]["stage8_durability_recovery"]
    seed_out = json.loads(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage8_seed", "--profile", profile]).splitlines()[-1])

    # 1. Real PostgreSQL container restart -> measure RTO & verify RPO=0
    pg_restart_rto_s = None
    pg_post_verify = {}
    if cfg.get("run_container_restarts", True):
        t0 = time.perf_counter()
        _run(["docker", "restart", cname("gb02-postgres")], timeout=90)
        wait_healthy(["gb02-postgres"], timeout_s=90.0)
        pg_restart_rto_s = round(time.perf_counter() - t0, 3)
        pg_post_verify = json.loads(
            exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage8_verify", "--profile", profile]).splitlines()[-1]
        )

    # 2. Real pg_dump + pg_restore into isolated scratch DB -> measure RTO & integrity
    backup_res: dict[str, Any] = {"status": "NOT_TESTED"}
    if cfg.get("run_pg_dump_restore", True):
        pg_c = cname("gb02-postgres")
        t_d0 = time.perf_counter()
        _run(["docker", "exec", pg_c, "pg_dump", "-U", "gb02", "-Fc", "-f", "/tmp/gb02_backup.dump", "gb02"], timeout=120)
        dump_s = round(time.perf_counter() - t_d0, 3)
        sz_p = _run(["docker", "exec", pg_c, "stat", "-c", "%s", "/tmp/gb02_backup.dump"], check=False)
        dump_bytes = int(sz_p.stdout.strip() or 0)

        _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS gb02_restore_test"], check=False)
        _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "CREATE DATABASE gb02_restore_test"], check=True)
        t_r0 = time.perf_counter()
        _run(["docker", "exec", pg_c, "pg_restore", "-U", "gb02", "-d", "gb02_restore_test", "--no-owner", "/tmp/gb02_backup.dump"], timeout=180, check=False)
        restore_s = round(time.perf_counter() - t_r0, 3)
        # Verify restored DB row counts match live DB
        cnt_live = _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "gb02", "-tAc", "SELECT count(*) FROM p07_revisions"]).stdout.strip()
        cnt_rest = _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "gb02_restore_test", "-tAc", "SELECT count(*) FROM p07_revisions"]).stdout.strip()
        _run(["docker", "exec", pg_c, "rm", "-f", "/tmp/gb02_backup.dump"], check=False)
        _run(["docker", "exec", pg_c, "psql", "-U", "gb02", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS gb02_restore_test"], check=False)
        backup_res = {
            "status": "MEASURED",
            "dump_s": dump_s,
            "dump_bytes": dump_bytes,
            "restore_rto_s": restore_s,
            "p07_rows_live": int(cnt_live or 0),
            "p07_rows_restored": int(cnt_rest or 0),
            "restore_row_parity": cnt_live == cnt_rest and int(cnt_live or 0) > 0,
        }

    # 3. Real Neo4j container restart & full projection wipe + rebuild from PostgreSQL
    neo_res: dict[str, Any] = {"status": "NOT_TESTED"}
    if cfg.get("run_neo4j_rebuild", True):
        neo_ready = start_profile("neo4j", "gb02-neo4j", timeout_s=120.0)
        t_nr0 = time.perf_counter()
        _run(["docker", "restart", cname("gb02-neo4j")], timeout=120)
        wait_healthy(["gb02-neo4j"], timeout_s=120.0)
        neo_restart_rto_s = round(time.perf_counter() - t_nr0, 3)
        rebuild = json.loads(
            exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage8_neo4j", "--profile", profile]).splitlines()[-1]
        )
        neo_stats = sample_docker_stats(["gb02-postgres", "gb02-neo4j"])
        stop_service("gb02-neo4j")
        neo_res = {
            "status": "MEASURED",
            "cold_start_s": neo_ready.get("gb02-neo4j"),
            "restart_rto_s": neo_restart_rto_s,
            "wipe_and_rebuild": rebuild,
            "container_stats": neo_stats,
        }

    # 4. Backend process restart RTO (cache loss + API ready)
    t_bk0 = time.perf_counter()
    start_profile("api", "gb02-backend", env={"GB02_API_MODE": "D_best_snapshot_cache", "GB02_STORAGE_VARIANT": "P07", "GB02_WORKERS": "1"}, timeout_s=60.0)
    bk_cold_s = round(time.perf_counter() - t_bk0, 3)
    t_bkr0 = time.perf_counter()
    _run(["docker", "restart", cname("gb02-backend")], timeout=60)
    wait_healthy(["gb02-backend"], timeout_s=60.0)
    bk_restart_rto_s = round(time.perf_counter() - t_bkr0, 3)
    stop_service("gb02-backend")

    return {
        "durability_settings": {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on", "wal_level": "replica"},
        "seed_and_atomicity": seed_out,
        "postgres_restart": {"rto_s": pg_restart_rto_s, "post_restart_verification": pg_post_verify},
        "pg_dump_restore": backup_res,
        "neo4j_recovery": neo_res,
        "backend_restart": {"cold_ready_s": bk_cold_s, "restart_rto_s": bk_restart_rto_s},
    }


def run_stage10_orchestrated(profile: str, profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage X: Real kernel tc/netem sweep comparing server-reconstruct vs local bundle reconstruct."""
    cfg = profile_cfg["stages"]["stage10_local_vs_remote"]
    start_profile("api", "gb02-backend", env={"GB02_API_MODE": "D_best_snapshot_cache", "GB02_STORAGE_VARIANT": "P07", "GB02_WORKERS": "1"}, timeout_s=60.0)
    runner_c = cname("gb02-runner")
    backend_c = cname("gb02-backend")

    probes: list[dict[str, Any]] = []
    # Sweep RTT at nominal 100 Mbps + sweep bandwidth at 50 ms RTT (OAT matrix, not full Cartesian!)
    pairs: list[tuple[float, float]] = [(float(rtt), 100.0) for rtt in cfg["rtt_ms_list"]]
    for bw in cfg["bw_mbps_list"]:
        if (50.0, float(bw)) not in pairs:
            pairs.append((50.0, float(bw)))

    try:
        for rtt, bw in pairs:
            configure_link(runner_c, backend_c, CLIENT_SUBNET_PREFIX, rtt_ms=rtt, rate_mbps=bw)
            verified_rtt = measure_verified_rtt_ms(runner_c, "backend", 8000, samples=6)
            out_s = exec_runner(
                [
                    "/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py",
                    "--stage",
                    "stage10_probe",
                    "--profile",
                    profile,
                    "--rtt-ms",
                    str(rtt),
                    "--bw-mbps",
                    str(bw),
                ],
                timeout=300,
            )
            res = json.loads(out_s.splitlines()[-1])
            res["verified_tcp_rtt"] = verified_rtt
            probes.append(res)
    finally:
        reset_all_links([runner_c, backend_c])
        stop_service("gb02-backend")

    return {"probes": probes}


def run_stage11_orchestrated(profile: str, profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Stage XI: Production-like FastAPI validation across modes A, B, C, D with live Docker RAM/CPU telemetry."""
    cfg = profile_cfg["stages"]["stage11_integration_validation"]
    modes = list(cfg["modes"])
    results: dict[str, Any] = {}

    for mode in modes:
        needs_neo = mode == "A_pg_neo4j"
        storage_v = "P10" if needs_neo else ("P01" if mode in ("B_pg_ondemand", "C_pg_rev_cache") else "P07")
        if needs_neo:
            start_profile("neo4j", "gb02-neo4j", timeout_s=120.0)
        start_profile(
            "api",
            "gb02-backend",
            env={"GB02_API_MODE": mode, "GB02_STORAGE_VARIANT": storage_v, "GB02_WORKERS": "1"},
            timeout_s=60.0,
        )
        try:
            out_s = exec_runner(
                [
                    "/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py",
                    "--stage",
                    "stage11_mode",
                    "--profile",
                    profile,
                    "--api-mode",
                    mode,
                    "--storage-variant",
                    storage_v,
                ],
                timeout=300,
            )
            res = json.loads(out_s.splitlines()[-1])
            svcs = ["gb02-postgres", "gb02-backend"] + (["gb02-neo4j"] if needs_neo else [])
            dstats = sample_docker_stats(svcs)
            res["container_stats"] = dstats
            res["combined_service_ram_mib"] = round(sum(v["mem_mib"] for v in dstats.values()), 2)
            results[mode] = res
        finally:
            stop_service("gb02-backend")
            if needs_neo:
                stop_service("gb02-neo4j")

    return {"modes": results}


def run_orchestrator(
    *,
    profile: str = "smoke",
    stage: str = "all",
    variants: list[str] | None = None,
    resume: bool = False,
    run_integration_tests: bool = False,
) -> None:
    profile_cfg = load_profile(profile)
    manifest = ExecutionManifest(profile)

    print(f"[GB02] Starting base stack (PostgreSQL 17 + Runner) for profile='{profile}'...")
    start_base()
    manifest.data["environment"] = detect_docker_env()
    manifest.save()

    if run_integration_tests:
        print("[GB02] Running live P01-P12 integration & oracle parity tests inside Docker...")
        start_profile("neo4j", "gb02-neo4j", timeout_s=120.0)
        try:
            p = _run(
                [
                    "docker",
                    "exec",
                    cname("gb02-runner"),
                    "pytest",
                    "-v",
                    "-o",
                    "cache_dir=/tmp/pytest_cache",
                    "/repo/graph-persistence-versioning-benchmark/tests/",
                ],
                timeout=600,
            )
            print(p.stdout)
        finally:
            stop_service("gb02-neo4j")
        if stage == "tests":
            return

    if stage == "all":
        selected_stages = list(ALL_STAGE_KEYS)
    else:
        key = STAGE_ALIASES.get(stage.lower(), stage)
        if key not in ALL_STAGE_KEYS:
            raise ValueError(f"Unknown stage '{stage}'. Valid: all, tests, {', '.join(ALL_STAGE_KEYS)}")
        selected_stages = [key]

    for skey in selected_stages:
        if resume and manifest.is_stage_done(skey):
            print(f"[GB02] Skipping already completed stage '{skey}' (--resume)")
            continue

        print(f"\n[GB02] === Running {skey} (profile={profile}) ===")
        t0 = time.perf_counter()
        try:
            if skey in ("stage1_storage_scalability", "stage2_snapshot_strategy", "stage3_historical_reconstruction"):
                needs_neo = (variants is None or "P10" in [v.upper() for v in variants])
                if needs_neo:
                    start_profile("neo4j", "gb02-neo4j", timeout_s=120.0)
                try:
                    short_s = skey.split("_")[0]
                    cmd = ["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_storage.py", "--stage", short_s, "--profile", profile]
                    if variants:
                        cmd.extend(["--variants", *variants])
                    print(exec_runner(cmd, timeout=1800))
                    # Attach live Docker cgroup RAM snapshot to stage JSON
                    out_p = RAW_DIR / f"{skey}.json"
                    if out_p.exists():
                        d = json.loads(out_p.read_text(encoding="utf-8"))
                        svcs = ["gb02-postgres", "gb02-runner"] + (["gb02-neo4j"] if needs_neo else [])
                        d["docker_stats"] = sample_docker_stats(svcs)
                        out_p.write_text(json.dumps(d, indent=2), encoding="utf-8")
                finally:
                    if needs_neo:
                        stop_service("gb02-neo4j")

            elif skey == "stage4_checkpoint_optimization":
                print(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_storage.py", "--stage", "stage4", "--profile", profile], timeout=1200))

            elif skey == "stage5_cache_scalability":
                print(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage5", "--profile", profile], timeout=900))

            elif skey == "stage6_concurrent_workload":
                print(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage6", "--profile", profile], timeout=900))
                if profile_cfg["stages"]["stage6_concurrent_workload"].get("run_pgbench", True):
                    pgb = run_pgbench_baseline(int(profile_cfg["stages"]["stage6_concurrent_workload"].get("pgbench_seconds", 5)))
                    out_p = RAW_DIR / f"{skey}.json"
                    d = json.loads(out_p.read_text(encoding="utf-8"))
                    d["pgbench"] = pgb
                    out_p.write_text(json.dumps(d, indent=2), encoding="utf-8")

            elif skey == "stage7_database_maintenance":
                print(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage7", "--profile", profile], timeout=900))

            elif skey == "stage8_durability_recovery":
                res8 = run_stage8_orchestrated(profile, profile_cfg)
                save_stage_json(skey, res8, profile)

            elif skey == "stage9_cold_storage":
                silo_started = False
                if profile_cfg["stages"]["stage9_cold_storage"].get("use_live_s3", True):
                    try:
                        start_profile("object-storage", "gb02-silo", timeout_s=60.0)
                        silo_started = True
                    except Exception as exc:
                        print(f"[GB02] WARN: gb02-silo unavailable ({exc}); continuing with local cold store.")
                try:
                    print(exec_runner(["/repo/graph-persistence-versioning-benchmark/benchmarks/stages_runtime.py", "--stage", "stage9", "--profile", profile], timeout=900))
                    out_p = RAW_DIR / f"{skey}.json"
                    if out_p.exists() and silo_started:
                        d = json.loads(out_p.read_text(encoding="utf-8"))
                        d["docker_stats"] = sample_docker_stats(["gb02-postgres", "gb02-silo"])
                        out_p.write_text(json.dumps(d, indent=2), encoding="utf-8")
                finally:
                    if silo_started:
                        stop_service("gb02-silo")

            elif skey == "stage10_local_vs_remote":
                res10 = run_stage10_orchestrated(profile, profile_cfg)
                save_stage_json(skey, res10, profile)

            elif skey == "stage11_integration_validation":
                res11 = run_stage11_orchestrated(profile, profile_cfg)
                save_stage_json(skey, res11, profile)

            dur = time.perf_counter() - t0
            manifest.mark_stage(skey, "COMPLETED", output_file=f"results/raw/{skey}.json", duration_s=dur)
            print(f"[GB02] Completed {skey} in {dur:.1f}s")
        except Exception as exc:
            dur = time.perf_counter() - t0
            manifest.mark_stage(skey, "FAILED", duration_s=dur, note=str(exc)[:500])
            print(f"[GB02] ERROR in {skey}: {exc}")
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GRAPH-BENCH-02 Resumable Host Orchestrator")
    parser.add_argument("--profile", default="smoke", choices=["smoke", "quick", "standard", "extended", "stress"])
    parser.add_argument("--stage", default="all")
    parser.add_argument("--variant", nargs="*", default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--tests", action="store_true")
    parser.add_argument("--teardown", action="store_true")
    parser.add_argument("--clean-volumes", action="store_true")
    args = parser.parse_args()

    if args.teardown or args.clean_volumes:
        teardown_all(remove_volumes=args.clean_volumes)
        print("[GB02] Stack stopped cleanly (only infratwin-graph-bench-02 touched).")
        sys.exit(0)

    run_orchestrator(
        profile=args.profile,
        stage=args.stage,
        variants=args.variant,
        resume=args.resume,
        run_integration_tests=args.tests,
    )
