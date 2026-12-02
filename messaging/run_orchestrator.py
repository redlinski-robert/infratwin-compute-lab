"""Reproducible Host Orchestrator for InfraTwin Messaging Benchmark (Variants A-G).

Guarantees strict operational isolation (Section 12 & 34):
- Uses dedicated Compose project `infratwin-msg-bench` with ZERO exposed host ports.
- Runs strictly ONE broker / variant stack at a time.
- Captures real Docker cgroup RAM/CPU telemetry (idle + peak), startup/shutdown times,
  persistent volume disk usage, Level 1, Level 2, Fault Injection (including real
  SIGKILL & broker restart), and Level 3 E2E results.
- Never touches containers, networks, or volumes outside `infratwin-msg-bench`.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MESSAGING_DIR = Path(__file__).resolve().parent
COMPOSE_FILE = MESSAGING_DIR / "compose.yaml"
RESULTS_DIR = MESSAGING_DIR / "results"
PROJECT = "infratwin-msg-bench"

VARIANT_SPECS: dict[str, dict[str, Any]] = {
    "variant_a": {
        "profile": "variant-a",
        "broker_service": "redis",
        "worker_services": ["worker-a"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_a_split": {
        "profile": "variant-a-split",
        "broker_service": "redis",
        "worker_services": ["worker-a-cpu", "worker-a-io"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_b": {
        "profile": "variant-b",
        "broker_service": "redis",
        "worker_services": ["worker-b-1", "worker-b-2"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_c": {
        "profile": "variant-c",
        "broker_service": "redis",
        "worker_services": ["worker-c"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_d": {
        "profile": "variant-d",
        "broker_service": "rabbitmq",
        "worker_services": ["worker-d"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_e": {
        "profile": "variant-e",
        "broker_service": "nats",
        "worker_services": ["worker-e"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_f": {
        "profile": "variant-f",
        "broker_service": None,
        "worker_services": ["worker-f"],
        "dramatiq_ns": "dramatiq",
    },
    "variant_g1": {
        "profile": "variant-g1",
        "broker_service": "redis",
        "worker_services": ["worker-g1-dramatiq", "worker-g1-taskiq"],
        "dramatiq_ns": "msgbench:dramatiq",
    },
    "variant_g2": {
        "profile": "variant-g2",
        "broker_service": "redis",
        "worker_services": ["worker-g2-dramatiq", "worker-g2-taskiq"],
        "dramatiq_ns": "msgbench:dramatiq",
    },
    "variant_g3": {
        "profile": "variant-g3",
        "broker_service": "redis",
        "worker_services": ["worker-g3-dramatiq", "worker-g3-taskiq"],
        "dramatiq_ns": "msgbench:dramatiq",
    },
}


def _run(cmd: list[str], *, env: dict[str, str] | None = None, check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess:
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=full_env, check=False, timeout=timeout)
    if check and proc.returncode != 0:
        print(f"[CMD FAILED rc={proc.returncode}]: {' '.join(cmd)}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}", flush=True)
        raise subprocess.CalledProcessError(proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr)
    return proc


def _compose(profiles: list[str], args: list[str], *, env: dict[str, str] | None = None, check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE)]
    for p in profiles:
        cmd.extend(["--profile", p])
    cmd.extend(args)
    return _run(cmd, env=env, check=check, timeout=timeout)


def teardown_all() -> float:
    all_profiles = [
        "base", "e2e", "broker-redis", "broker-rabbitmq", "broker-nats",
        "variant-a", "variant-a-split", "variant-b", "variant-c", "variant-d",
        "variant-e", "variant-f", "variant-g1", "variant-g2", "variant-g3",
    ]
    t0 = time.perf_counter()
    _compose(all_profiles, ["down", "-v", "--remove-orphans"], check=False, timeout=120)
    return round(time.perf_counter() - t0, 3)


def _parse_mem_mib(mem_str: str) -> float:
    # e.g. "42.5MiB / 512MiB" or "1.05GiB / 2GiB" or "950KiB / 256MiB"
    part = mem_str.split("/")[0].strip()
    m = re.match(r"^([0-9.]+)\s*([KMG]?i?B)$", part, re.I)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower()
    if unit in ("b",):
        return val / (1024 * 1024)
    if unit in ("kb", "kib"):
        return val / 1024.0
    if unit in ("mb", "mib"):
        return val
    if unit in ("gb", "gib"):
        return val * 1024.0
    return val


def _parse_cpu_pct(cpu_str: str) -> float:
    try:
        return float(cpu_str.strip().rstrip("%"))
    except ValueError:
        return 0.0


def sample_project_stats() -> dict[str, dict[str, float]]:
    """Sample RAM (MiB) and CPU (%) ONLY for containers belonging to infratwin-msg-bench."""
    ps = _run(["docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}"], check=False)
    names = [line.strip() for line in ps.stdout.splitlines() if line.strip()]
    if not names:
        return {}
    st = _run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}"] + names,
        check=False,
        timeout=30,
    )
    out: dict[str, dict[str, float]] = {}
    for line in st.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            cname = parts[0].strip()
            # Strip project prefix e.g. infratwin-msg-bench-redis-1 -> redis
            short = re.sub(rf"^{re.escape(PROJECT)}-", "", cname)
            short = re.sub(r"-\d+$", "", short)
            out[short] = {
                "ram_mib": round(_parse_mem_mib(parts[1]), 2),
                "cpu_pct": round(_parse_cpu_pct(parts[2]), 2),
            }
    return out


class StatsSampler:
    """Background Docker stats sampler recording peak RAM/CPU during benchmark runs."""

    def __init__(self, interval_s: float = 2.0) -> None:
        self.interval_s = interval_s
        self.samples: list[dict[str, dict[str, float]]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _loop(self) -> None:
        while not self._stop.is_set():
            snap = sample_project_stats()
            if snap:
                self.samples.append(snap)
            self._stop.wait(self.interval_s)

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        self._thread.join(timeout=10.0)
        peak_ram: dict[str, float] = {}
        avg_cpu: dict[str, float] = {}
        peak_cpu: dict[str, float] = {}
        by_svc_cpu: dict[str, list[float]] = {}
        for snap in self.samples:
            for svc, vals in snap.items():
                peak_ram[svc] = max(peak_ram.get(svc, 0.0), vals["ram_mib"])
                peak_cpu[svc] = max(peak_cpu.get(svc, 0.0), vals["cpu_pct"])
                by_svc_cpu.setdefault(svc, []).append(vals["cpu_pct"])
        for svc, cvals in by_svc_cpu.items():
            avg_cpu[svc] = round(sum(cvals) / len(cvals), 2)
        return {
            "sample_count": len(self.samples),
            "peak_ram_mib": peak_ram,
            "avg_cpu_pct": avg_cpu,
            "peak_cpu_pct": peak_cpu,
        }


def measure_idle_stats(rounds: int = 3, delay_s: float = 2.0) -> dict[str, dict[str, float]]:
    time.sleep(3.0)  # Stabilize after startup
    collected: dict[str, list[tuple[float, float]]] = {}
    for _ in range(rounds):
        snap = sample_project_stats()
        for svc, vals in snap.items():
            collected.setdefault(svc, []).append((vals["ram_mib"], vals["cpu_pct"]))
        time.sleep(delay_s)
    return {
        svc: {
            "ram_mib": round(sum(x[0] for x in pts) / len(pts), 2),
            "cpu_pct": round(sum(x[1] for x in pts) / len(pts), 2),
        }
        for svc, pts in collected.items()
    }


def measure_disk_bytes(profiles: list[str], broker_service: str | None) -> dict[str, int]:
    disk: dict[str, int] = {}
    paths = {"postgres": "/var/lib/postgresql/data"}
    if broker_service == "redis":
        paths["redis"] = "/data"
    elif broker_service == "rabbitmq":
        paths["rabbitmq"] = "/var/lib/rabbitmq"
    elif broker_service == "nats":
        paths["nats"] = "/data"
    for svc, path in paths.items():
        res = _compose(profiles, ["exec", "-T", svc, "du", "-sb", path], check=False, timeout=20)
        if res.returncode == 0 and res.stdout.strip():
            try:
                disk[svc] = int(res.stdout.strip().split()[0])
            except ValueError:
                pass
    return disk


def exec_runner(profiles: list[str], cmd: list[str], *, timeout: int = 300) -> subprocess.CompletedProcess:
    return _compose(profiles, ["exec", "-T", "runner"] + cmd, check=False, timeout=timeout)


def run_level1(only_brokers: list[str] | None = None) -> dict[str, Any]:
    existing_path = RESULTS_DIR / "level1_all.json"
    out_all: dict[str, Any] = json.loads(existing_path.read_text(encoding="utf-8")) if existing_path.exists() else {}
    broker_map = [
        ("redis", ["base", "broker-redis"]),
        ("rabbitmq", ["base", "broker-rabbitmq"]),
        ("nats", ["base", "broker-nats"]),
        ("postgres", ["base"]),
    ]
    for bname, profs in broker_map:
        if only_brokers and bname not in only_brokers:
            continue
        print(f"\n=== LEVEL 1 RAW BROKER BENCHMARK: {bname} ===", flush=True)
        teardown_all()
        t0 = time.perf_counter()
        _compose(profs, ["up", "-d", "--wait"], timeout=180)
        startup_s = round(time.perf_counter() - t0, 3)
        idle = measure_idle_stats(rounds=2, delay_s=1.5)
        out_rel = f"/app/messaging/results/level1_{bname}.json"
        res = exec_runner(profs, ["python3", "/app/messaging/brokers/level1_broker_bench.py", bname, out_rel], timeout=300)
        print(res.stdout, res.stderr, flush=True)
        disk = measure_disk_bytes(profs, bname if bname != "postgres" else None)
        shutdown_s = teardown_all()
        f = RESULTS_DIR / f"level1_{bname}.json"
        data = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {"error": res.stderr}
        data["startup_s"] = startup_s
        data["shutdown_s"] = shutdown_s
        data["idle_stats"] = idle
        data["disk_bytes"] = disk
        f.write_text(json.dumps(data, indent=2), encoding="utf-8")
        out_all[bname] = data
    (RESULTS_DIR / "level1_all.json").write_text(json.dumps(out_all, indent=2), encoding="utf-8")
    return out_all


def run_variant_level2_and_faults(variant: str, *, run_faults: bool = True) -> dict[str, Any]:
    spec = VARIANT_SPECS[variant]
    profs = ["base", spec["profile"]]
    print(f"\n=== LEVEL 2 + RESOURCES + FAULTS: {variant} ===", flush=True)
    teardown_all()

    # Cold start
    t0 = time.perf_counter()
    _compose(profs, ["up", "-d", "--wait"], timeout=180)
    # Give workers 3s to bind consumers/queues cleanly
    time.sleep(3.5)
    startup_s = round(time.perf_counter() - t0, 3)

    # Idle resource telemetry
    idle_stats = measure_idle_stats(rounds=3, delay_s=1.5)

    # Level 2 full benchmark with concurrent stats sampling
    sampler = StatsSampler(interval_s=2.0)
    sampler.start()
    l2_rel = f"/app/messaging/results/level2_{variant}.json"
    res_l2 = exec_runner(profs, ["python3", "/app/messaging/benchmarks/level2_framework_bench.py", variant, l2_rel], timeout=420)
    peak_stats = sampler.stop()
    print(res_l2.stdout, res_l2.stderr[-800:] if res_l2.stderr else "", flush=True)

    disk_after_l2 = measure_disk_bytes(profs, spec["broker_service"])

    fault_data: dict[str, Any] = {}
    container_faults: dict[str, Any] = {}
    if run_faults:
        # In-network fault injection (retry, permanent fail, dedup, poison pill, timeout, memory limit, cancel, self-crash)
        fi_rel = f"/app/messaging/results/faults_{variant}.json"
        res_fi = exec_runner(profs, ["python3", "/app/messaging/fault_injection/chaos_suite.py", variant, fi_rel], timeout=240)
        print(res_fi.stdout, res_fi.stderr[-500:] if res_fi.stderr else "", flush=True)
        fi_file = RESULTS_DIR / f"faults_{variant}.json"
        if fi_file.exists():
            fault_data = json.loads(fi_file.read_text(encoding="utf-8"))

        # Container-level Fault A: Broker Restart Durability Test (stop workers -> enqueue 20 durable tasks -> restart broker -> start workers -> verify 0 lost)
        broker_svc = spec["broker_service"]
        workers = spec["worker_services"]
        if broker_svc is not None:
            _compose(profs, ["stop"] + workers, check=False, timeout=60)
            enq = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "enqueue_durable", variant, "20", "/tmp/dur_state.json"], timeout=60)
            t_br = time.perf_counter()
            _compose(profs, ["restart", broker_svc], check=False, timeout=90)
            # Wait for broker healthcheck
            _compose(profs, ["up", "-d", "--wait", broker_svc], check=False, timeout=90)
            broker_restart_s = round(time.perf_counter() - t_br, 3)
            _compose(profs, ["start"] + workers, check=False, timeout=60)
            time.sleep(2.5)
            ver = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "verify_durable", "/tmp/dur_state.json", "45"], timeout=60)
            try:
                dur_res = json.loads(ver.stdout.strip().splitlines()[-1])
            except Exception:
                dur_res = {"passed": False, "error": ver.stdout + ver.stderr}
            dur_res["broker_restart_s"] = broker_restart_s
            container_faults["broker_restart_durability"] = dur_res
        else:
            # Variant F (PostgreSQL restart durability test)
            _compose(profs, ["stop"] + workers, check=False, timeout=60)
            exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "enqueue_durable", variant, "20", "/tmp/dur_state.json"], timeout=60)
            t_br = time.perf_counter()
            _compose(profs, ["restart", "postgres"], check=False, timeout=90)
            _compose(profs, ["up", "-d", "--wait", "postgres"], check=False, timeout=90)
            broker_restart_s = round(time.perf_counter() - t_br, 3)
            _compose(profs, ["start"] + workers, check=False, timeout=60)
            time.sleep(2.5)
            ver = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "verify_durable", "/tmp/dur_state.json", "45"], timeout=60)
            try:
                dur_res = json.loads(ver.stdout.strip().splitlines()[-1])
            except Exception:
                dur_res = {"passed": False, "error": ver.stdout + ver.stderr}
            dur_res["broker_restart_s"] = broker_restart_s
            container_faults["postgres_restart_durability"] = dur_res

        # Container-level Fault B: Real Docker SIGKILL Worker Mid-Task + Worker Restart Recovery
        sub = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "submit_probe", variant, "cancel_probe_cpu", "3.0", "/tmp/kill_state.json"], timeout=60)
        _compose(profs, ["kill", "-s", "SIGKILL", workers[0]], check=False, timeout=30)
        time.sleep(0.5)
        _compose(profs, ["up", "-d", workers[0]], check=False, timeout=60)
        time.sleep(2.5)
        rec = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "check_recovery", variant, "/tmp/kill_state.json", "25"], timeout=60)
        try:
            kill_res = json.loads(rec.stdout.strip().splitlines()[-1])
        except Exception:
            kill_res = {"passed": False, "error": rec.stdout + rec.stderr}
        container_faults["docker_sigkill_worker_mid_task"] = kill_res

        # Container-level Fault C (Variant G2 only): Stop Dramatiq while Taskiq runs I/O, and stop Taskiq while Dramatiq runs CPU
        if variant == "variant_g2":
            _compose(profs, ["stop", "worker-g2-dramatiq"], check=False, timeout=30)
            p_io = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "g_isolation", "vulnerability_fetch", "8"], timeout=45)
            _compose(profs, ["start", "worker-g2-dramatiq"], check=False, timeout=60)
            time.sleep(2.5)

            _compose(profs, ["stop", "worker-g2-taskiq"], check=False, timeout=30)
            p_cpu = exec_runner(profs, ["python3", "/app/messaging/fault_injection/container_faults.py", "g_isolation", "quick_analysis", "6"], timeout=45)
            _compose(profs, ["start", "worker-g2-taskiq"], check=False, timeout=60)
            try:
                io_iso = json.loads(p_io.stdout.strip().splitlines()[-1])
            except Exception:
                io_iso = {"passed": False, "error": p_io.stdout + p_io.stderr}
            try:
                cpu_iso = json.loads(p_cpu.stdout.strip().splitlines()[-1])
            except Exception:
                cpu_iso = {"passed": False, "error": p_cpu.stdout + p_cpu.stderr}
            container_faults["variant_g_taskiq_survives_dramatiq_crash"] = io_iso
            container_faults["variant_g_dramatiq_survives_taskiq_crash"] = cpu_iso

    shutdown_s = teardown_all()

    # Merge resource & container fault metrics into variant summary JSON
    l2_file = RESULTS_DIR / f"level2_{variant}.json"
    combined = json.loads(l2_file.read_text(encoding="utf-8")) if l2_file.exists() else {"variant": variant, "error": res_l2.stderr}
    combined["resources"] = {
        "startup_s": startup_s,
        "shutdown_s": shutdown_s,
        "idle_stats": idle_stats,
        "peak_stats": peak_stats,
        "disk_bytes": disk_after_l2,
    }
    combined["fault_injection"] = {
        "in_network": fault_data,
        "container_level": container_faults,
    }
    l2_file.write_text(json.dumps(combined, indent=2, default=str), encoding="utf-8")
    return combined


def run_variant_level3_e2e(variant: str) -> dict[str, Any]:
    spec = VARIANT_SPECS[variant]
    profs = ["base", spec["profile"], "e2e"]
    env = {
        "MSGBENCH_ACTIVE_VARIANT": variant,
        "MSGBENCH_DRAMATIQ_NAMESPACE": spec["dramatiq_ns"],
    }
    print(f"\n=== LEVEL 3 FULL-STACK E2E: {variant} ===", flush=True)
    teardown_all()
    t0 = time.perf_counter()
    _compose(profs, ["up", "-d", "--wait"], env=env, timeout=240)
    time.sleep(3.5)
    startup_s = round(time.perf_counter() - t0, 3)

    idle_stats = measure_idle_stats(rounds=2, delay_s=1.5)
    sampler = StatsSampler(interval_s=2.0)
    sampler.start()
    e2e_rel = f"/app/messaging/results/level3_{variant}.json"
    res = exec_runner(profs, ["python3", "/app/messaging/benchmarks/level3_e2e_bench.py", variant, e2e_rel], timeout=300)
    peak_stats = sampler.stop()
    print(res.stdout, res.stderr[-600:] if res.stderr else "", flush=True)
    shutdown_s = teardown_all()

    e2e_file = RESULTS_DIR / f"level3_{variant}.json"
    data = json.loads(e2e_file.read_text(encoding="utf-8")) if e2e_file.exists() else {"variant": variant, "error": res.stderr}
    data["full_stack_resources"] = {
        "startup_s": startup_s,
        "shutdown_s": shutdown_s,
        "idle_stats": idle_stats,
        "peak_stats": peak_stats,
    }
    e2e_file.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    return data


def main() -> None:
    parser = argparse.ArgumentParser(description="InfraTwin Messaging Benchmark Orchestrator")
    parser.add_argument(
        "--phase",
        choices=["level1", "level2", "level3", "all"],
        default="all",
    )
    parser.add_argument(
        "--variants",
        nargs="+",
        default=list(VARIANT_SPECS.keys()),
    )
    parser.add_argument("--no-faults", action="store_true")
    parser.add_argument("--level1-brokers", nargs="+", default=None)
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "phase": args.phase,
        "variants": args.variants,
    }
    print(f"Starting orchestrator: {json.dumps(meta)}", flush=True)

    try:
        if args.phase in ("level1", "all"):
            run_level1(only_brokers=args.level1_brokers)
        if args.phase in ("level2", "all"):
            for v in args.variants:
                # Run full fault injection on all primary variants A-F + G2 (skip redundant faults on G1/G3/A_split)
                do_faults = (not args.no_faults) and (v not in ("variant_g1", "variant_g3", "variant_a_split"))
                run_variant_level2_and_faults(v, run_faults=do_faults)
        if args.phase in ("level3", "all"):
            e2e_variants = [v for v in args.variants if v not in ("variant_g1", "variant_g3")]
            for v in e2e_variants:
                run_variant_level3_e2e(v)
    finally:
        teardown_all()
        print("\n[Orchestrator] Cleaned up all experiment containers and volumes.", flush=True)


if __name__ == "__main__":
    main()
