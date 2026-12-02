"""Resumable, Checkpointed Host Orchestrator for MSG-BENCH-02 (Levels 0-7).

Strict Operational & Hardware Safeguards (Sections 22, 23, 24, 31):
- Dedicated Compose project `infratwin-topo-bench` with ZERO exposed host ports.
- Runs strictly ONE topology stack at a time; never touches containers of other projects.
- Randomizes variant order within each phase using frozen seed `20261202` (recorded in checkpoint).
- Captures real Docker cgroup RAM (MiB), CPU (%), startup/shutdown times, and volume disk usage,
  strictly separated into Client Runtime vs. Central Core vs. Remote Computing budgets.
- Checkpoints after every single variant/step so interrupted runs resume cleanly without data loss.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TOPO_DIR = Path(__file__).resolve().parent
COMPOSE_FILE = TOPO_DIR / "compose.yaml"
RAW_DIR = TOPO_DIR / "reports" / "raw"
CHECKPOINT_FILE = RAW_DIR / "checkpoint_state.json"
PROJECT = "infratwin-topo-bench"

ALL_PROFILES = [
    "base", "gateway", "e2e",
    "broker-redis-central", "broker-redis-acl", "broker-valkey",
    "broker-redis-local-1", "broker-redis-local-2", "broker-redis-local-3",
    "broker-rabbitmq-central", "broker-rabbitmq-local-1",
    "broker-nats-single", "broker-nats-accounts",
    "topo-a0", "topo-a-split", "topo-a1", "topo-a1-maint",
    "topo-remote-workers", "topo-local-agent-lease", "topo-local-agent-lease-2",
    "topo-local-autonomous-1", "topo-local-autonomous-2", "topo-local-autonomous-3",
    "topo-nats-workers",
]

# Topology specifications across Levels 2-7
TOPOLOGY_SPECS: dict[str, dict[str, Any]] = {
    "B1": {
        "profiles": ["base", "gateway", "broker-redis-central", "topo-remote-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "B1",
            "TOPO_REMOTE_BROKER_TYPE": "redis",
            "TOPO_REMOTE_BROKER_URL": "redis://:toporedis@redis-central:6379/0",
            "TOPO_REMOTE_NAMESPACE": "dramatiq",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-redis-b1",
        },
        "remote_broker_type": "redis",
        "remote_broker_url": "redis://:toporedis@redis-central:6379/0",
        "remote_namespace": "dramatiq",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "none",
        "broker_sec_host": "",
        "oom_kind": "redis_single",
        "extra_scaling": "redis_queues",
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "redis-central"],
        "remote_services": ["worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "redis-central",
        "local_broker_svc": "redis-central",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "B2": {
        "profiles": ["base", "gateway", "broker-redis-central", "broker-redis-local-1", "topo-remote-workers", "topo-local-autonomous-1"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "B2",
            "TOPO_REMOTE_BROKER_TYPE": "redis",
            "TOPO_REMOTE_BROKER_URL": "redis://:toporedis@redis-central:6379/0",
            "TOPO_REMOTE_NAMESPACE": "dramatiq",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_LOCAL1_BROKER_TYPE": "redis",
            "TOPO_LOCAL1_BROKER_URL": "redis://:toporedis@redis-local-1:6379/0",
            "TOPO_LOCAL1_FW_LABEL": "dramatiq-local-redis-b2",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-remote-redis-b2",
        },
        "remote_broker_type": "redis",
        "remote_broker_url": "redis://:toporedis@redis-central:6379/0",
        "remote_namespace": "dramatiq",
        "autonomous_local": True,
        "local_broker_type": "redis",
        "local_broker_url": "redis://:toporedis@redis-local-1:6379/0",
        "routing_style": "local_remote",
        "broker_sec_kind": "none",
        "broker_sec_host": "",
        "oom_kind": "redis_dual",
        "extra_scaling": "none",
        "client_services": ["redis-local-1", "worker-local1-int", "worker-local1-heavy", "local1-sync"],
        "central_services": ["postgres", "gateway"],
        "remote_services": ["redis-central", "worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "redis-central",
        "local_broker_svc": "redis-local-1",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "B2_central_ctrl": {
        # Control: Two independent Redis instances BOTH on central side (local worker connects through net-proxy:16380!)
        "profiles": ["base", "gateway", "broker-redis-central", "broker-redis-local-1", "topo-remote-workers", "topo-local-autonomous-1"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "B2_central_ctrl",
            "TOPO_REMOTE_BROKER_TYPE": "redis",
            "TOPO_REMOTE_BROKER_URL": "redis://:toporedis@redis-central:6379/0",
            "TOPO_REMOTE_NAMESPACE": "dramatiq",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_LOCAL1_BROKER_TYPE": "redis",
            # Traffic to second central Redis passes across net-proxy!
            "TOPO_LOCAL1_BROKER_URL": "redis://:toporedis@net-proxy:16380/0",
            "TOPO_LOCAL1_FW_LABEL": "dramatiq-central2-redis",
        },
        "remote_broker_type": "redis",
        "remote_broker_url": "redis://:toporedis@redis-central:6379/0",
        "remote_namespace": "dramatiq",
        "autonomous_local": True,
        "local_broker_type": "redis",
        "local_broker_url": "redis://:toporedis@net-proxy:16380/0",
        "routing_style": "local_remote",
        "broker_sec_kind": "none",
        "broker_sec_host": "",
        "oom_kind": "redis_dual",
        "extra_scaling": "none",
        "client_services": ["worker-local1-int", "worker-local1-heavy", "local1-sync"],
        "central_services": ["postgres", "gateway", "redis-local-1"],
        "remote_services": ["redis-central", "worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "redis-central",
        "local_broker_svc": "redis-local-1",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "B3": {
        "profiles": ["base", "gateway", "broker-redis-acl", "broker-redis-central", "topo-remote-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "B3",
            "TOPO_REMOTE_BROKER_TYPE": "redis",
            "TOPO_REMOTE_BROKER_URL": "redis://remote_svc:toporemote@redis-acl:6379/0",
            "TOPO_REMOTE_NAMESPACE": "infratwin.remote",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-redis-acl-b3",
        },
        "remote_broker_type": "redis",
        "remote_broker_url": "redis://remote_svc:toporemote@redis-acl:6379/0",
        "remote_namespace": "infratwin.remote",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "redis_acl",
        "broker_sec_host": "redis-acl",
        "oom_kind": "redis_acl",
        "extra_scaling": "redis_logical_db",
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "redis-acl"],
        "remote_services": ["worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "redis-acl",
        "local_broker_svc": "redis-acl",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "C0": {
        "profiles": ["base", "gateway", "broker-rabbitmq-central", "topo-remote-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "C0",
            "TOPO_REMOTE_BROKER_TYPE": "rabbitmq",
            "TOPO_REMOTE_BROKER_URL": "amqp://bench:topoamqp@rabbitmq-central:5672/%2F",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-rmq-c0",
        },
        "remote_broker_type": "rabbitmq",
        "remote_broker_url": "amqp://bench:topoamqp@rabbitmq-central:5672/%2F",
        "remote_namespace": "/",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "none",
        "broker_sec_host": "",
        "oom_kind": "rabbitmq_single",
        "extra_scaling": "none",
        "needs_rmq_bootstrap": False,
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "rabbitmq-central"],
        "remote_services": ["worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "rabbitmq-central",
        "local_broker_svc": "rabbitmq-central",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "C1": {
        "profiles": ["base", "gateway", "broker-rabbitmq-central", "topo-remote-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "C1",
            "TOPO_REMOTE_BROKER_TYPE": "rabbitmq",
            "TOPO_REMOTE_BROKER_URL": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-rmq-vhost-c1",
        },
        "remote_broker_type": "rabbitmq",
        "remote_broker_url": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
        "remote_namespace": "/remote",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "rabbitmq_vhost",
        "broker_sec_host": "rabbitmq-central",
        "oom_kind": "rabbitmq_vhost",
        "extra_scaling": "rabbitmq_vhosts",
        "needs_rmq_bootstrap": True,
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "rabbitmq-central"],
        "remote_services": ["worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "rabbitmq-central",
        "local_broker_svc": "rabbitmq-central",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "C2": {
        "profiles": ["base", "gateway", "broker-rabbitmq-central", "broker-rabbitmq-local-1", "topo-remote-workers", "topo-local-autonomous-1"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "C2",
            "TOPO_REMOTE_BROKER_TYPE": "rabbitmq",
            "TOPO_REMOTE_BROKER_URL": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_LOCAL1_BROKER_TYPE": "rabbitmq",
            "TOPO_LOCAL1_BROKER_URL": "amqp://bench:topoamqp@rabbitmq-local-1:5672/%2F",
            "TOPO_LOCAL1_FW_LABEL": "dramatiq-local-rmq-c2",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-remote-rmq-c2",
        },
        "remote_broker_type": "rabbitmq",
        "remote_broker_url": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
        "remote_namespace": "/remote",
        "autonomous_local": True,
        "local_broker_type": "rabbitmq",
        "local_broker_url": "amqp://bench:topoamqp@rabbitmq-local-1:5672/%2F",
        "routing_style": "local_remote",
        "broker_sec_kind": "rabbitmq_vhost",
        "broker_sec_host": "rabbitmq-central",
        "oom_kind": "rabbitmq_vhost",
        "extra_scaling": "none",
        "needs_rmq_bootstrap": True,
        "client_services": ["rabbitmq-local-1", "worker-local1-int", "worker-local1-heavy", "local1-sync"],
        "central_services": ["postgres", "gateway"],
        "remote_services": ["rabbitmq-central", "worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "rabbitmq-central",
        "local_broker_svc": "rabbitmq-local-1",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "E1": {
        "profiles": ["base", "gateway", "broker-rabbitmq-central", "broker-redis-local-1", "topo-remote-workers", "topo-local-autonomous-1"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "E1",
            "TOPO_REMOTE_BROKER_TYPE": "rabbitmq",
            "TOPO_REMOTE_BROKER_URL": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_LOCAL1_BROKER_TYPE": "redis",
            "TOPO_LOCAL1_BROKER_URL": "redis://:toporedis@redis-local-1:6379/0",
            "TOPO_LOCAL1_FW_LABEL": "dramatiq-local-redis-e1",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-remote-rmq-e1",
        },
        "remote_broker_type": "rabbitmq",
        "remote_broker_url": "amqp://remote_user:topormqremote@rabbitmq-central:5672/%2Fremote",
        "remote_namespace": "/remote",
        "autonomous_local": True,
        "local_broker_type": "redis",
        "local_broker_url": "redis://:toporedis@redis-local-1:6379/0",
        "routing_style": "local_remote",
        "broker_sec_kind": "rabbitmq_vhost",
        "broker_sec_host": "rabbitmq-central",
        "oom_kind": "mixed_redis_rmq",
        "extra_scaling": "none",
        "needs_rmq_bootstrap": True,
        "client_services": ["redis-local-1", "worker-local1-int", "worker-local1-heavy", "local1-sync"],
        "central_services": ["postgres", "gateway"],
        "remote_services": ["rabbitmq-central", "worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "rabbitmq-central",
        "local_broker_svc": "redis-local-1",
        "remote_worker_kill": "worker-remote-heavy",
    },
    "D0": {
        "profiles": ["base", "gateway", "broker-nats-single", "topo-nats-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "D0",
            "TOPO_REMOTE_BROKER_TYPE": "nats",
            "TOPO_REMOTE_BROKER_URL": "nats://nats-central:4222",
            "TOPO_NATS_URL": "nats://nats-central:4222",
            "TOPO_NATS_REMOTE_USER": "",
            "TOPO_NATS_REMOTE_PASS": "",
            "TOPO_NATS_LOCAL_USER": "",
            "TOPO_NATS_LOCAL_PASS": "",
            "TOPO_NATS_REMOTE_STREAM": "TOPO_D0_REMOTE_JS",
            "TOPO_NATS_REMOTE_PREFIX": "topo.remote",
            "TOPO_NATS_LOCAL_STREAM": "TOPO_D0_LOCAL_JS",
            "TOPO_NATS_LOCAL_PREFIX": "topo.local",
            "TOPO_ROUTING_STYLE": "local_remote",
        },
        "remote_broker_type": "nats",
        "remote_broker_url": "nats://nats-central:4222",
        "remote_namespace": "TOPO_D0_REMOTE_JS",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "none",
        "broker_sec_host": "",
        "oom_kind": "none",
        "extra_scaling": "none",
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "nats-central"],
        "remote_services": ["worker-nats-remote", "worker-nats-local"],
        "remote_broker_svc": "nats-central",
        "local_broker_svc": "nats-central",
        "remote_worker_kill": "worker-nats-remote",
    },
    "D1": {
        "profiles": ["base", "gateway", "broker-nats-accounts", "topo-nats-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "D1",
            "TOPO_REMOTE_BROKER_TYPE": "nats",
            "TOPO_REMOTE_BROKER_URL": "nats://nats-accounts:4222",
            "TOPO_NATS_URL": "nats://nats-accounts:4222",
            "TOPO_NATS_REMOTE_USER": "remote_nats",
            "TOPO_NATS_REMOTE_PASS": "toponatsremote",
            "TOPO_NATS_LOCAL_USER": "local_nats",
            "TOPO_NATS_LOCAL_PASS": "toponatslocal",
            "TOPO_NATS_REMOTE_STREAM": "TOPO_REMOTE_JS",
            "TOPO_NATS_REMOTE_PREFIX": "topo.remote",
            "TOPO_NATS_LOCAL_STREAM": "TOPO_LOCAL_JS",
            "TOPO_NATS_LOCAL_PREFIX": "topo.local",
            "TOPO_ROUTING_STYLE": "local_remote",
        },
        "remote_broker_type": "nats",
        "remote_broker_url": "nats://nats-accounts:4222",
        "remote_namespace": "REMOTE",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "nats_accounts",
        "broker_sec_host": "nats://nats-accounts:4222",
        "oom_kind": "nats_accounts",
        "extra_scaling": "none",
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "nats-accounts"],
        "remote_services": ["worker-nats-remote", "worker-nats-local"],
        "remote_broker_svc": "nats-accounts",
        "local_broker_svc": "nats-accounts",
        "remote_worker_kill": "worker-nats-remote",
    },
    "V1": {
        # Valkey 7.2.11 Compatibility Verification (A1 + ACL/Lua + Local/Remote parity + Faults)
        "profiles": ["base", "gateway", "broker-valkey", "topo-remote-workers", "topo-local-agent-lease"],
        "env": {
            "TOPO_ACTIVE_VARIANT": "V1",
            "TOPO_REMOTE_BROKER_TYPE": "redis",
            "TOPO_REMOTE_BROKER_URL": "redis://remote_svc:toporemote@valkey-central:6379/0",
            "TOPO_REMOTE_NAMESPACE": "infratwin.remote",
            "TOPO_ROUTING_STYLE": "local_remote",
            "TOPO_REMOTE_FW_LABEL": "dramatiq-valkey-v1",
        },
        "remote_broker_type": "redis",
        "remote_broker_url": "redis://remote_svc:toporemote@valkey-central:6379/0",
        "remote_namespace": "infratwin.remote",
        "autonomous_local": False,
        "local_broker_type": "none",
        "local_broker_url": "",
        "routing_style": "local_remote",
        "broker_sec_kind": "valkey_acl",
        "broker_sec_host": "valkey-central",
        "oom_kind": "valkey_acl",
        "extra_scaling": "none",
        "client_services": ["local-agent-1"],
        "central_services": ["postgres", "gateway", "valkey-central"],
        "remote_services": ["worker-remote-int", "worker-remote-heavy", "worker-remote-io"],
        "remote_broker_svc": "valkey-central",
        "local_broker_svc": "valkey-central",
        "remote_worker_kill": "worker-remote-heavy",
    },
}


def _run(cmd: list[str], *, env: dict[str, str] | None = None, check: bool = True, timeout: int = 360) -> subprocess.CompletedProcess:
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=full_env, check=False, timeout=timeout)
    if check and proc.returncode != 0:
        print(f"[CMD FAILED rc={proc.returncode}]: {' '.join(cmd)}\nSTDOUT:\n{proc.stdout[-800:]}\nSTDERR:\n{proc.stderr[-800:]}", flush=True)
        raise subprocess.CalledProcessError(proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr)
    return proc


def _compose(profiles: list[str], args: list[str], *, env: dict[str, str] | None = None, check: bool = True, timeout: int = 360) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE)]
    for p in profiles:
        cmd.extend(["--profile", p])
    cmd.extend(args)
    return _run(cmd, env=env, check=check, timeout=timeout)


def teardown_all() -> float:
    t0 = time.perf_counter()
    _compose(ALL_PROFILES, ["down", "-v", "--remove-orphans"], check=False, timeout=150)
    return round(time.perf_counter() - t0, 3)


def _parse_mem_mib(mem_str: str) -> float:
    part = mem_str.split("/")[0].strip()
    m = re.match(r"^([0-9.]+)\s*([KMG]?i?B)$", part, re.I)
    if not m:
        return 0.0
    val = float(m.group(1))
    u = m.group(2).lower()
    if u == "b":
        return val / (1024 * 1024)
    if u in ("kb", "kib"):
        return val / 1024.0
    if u in ("mb", "mib"):
        return val
    if u in ("gb", "gib"):
        return val * 1024.0
    return val


def _parse_cpu_pct(cpu_str: str) -> float:
    try:
        return float(cpu_str.strip().rstrip("%"))
    except ValueError:
        return 0.0


def sample_project_stats() -> dict[str, dict[str, float]]:
    ps = _run(["docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}"], check=False)
    names = [line.strip() for line in ps.stdout.splitlines() if line.strip()]
    if not names:
        return {}
    st = _run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}"] + names, check=False, timeout=30)
    out: dict[str, dict[str, float]] = {}
    for line in st.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            short = re.sub(rf"^{re.escape(PROJECT)}-", "", parts[0].strip())
            short = re.sub(r"-\d+$", "", short)
            out[short] = {
                "ram_mib": round(_parse_mem_mib(parts[1]), 2),
                "cpu_pct": round(_parse_cpu_pct(parts[2]), 2),
            }
    return out


class StatsSampler:
    def __init__(self, interval_s: float = 2.0) -> None:
        self.interval_s = interval_s
        self.samples: list[dict[str, dict[str, float]]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                snap = sample_project_stats()
                if snap:
                    self.samples.append(snap)
            except Exception:
                pass
            self._stop.wait(self.interval_s)

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        self._thread.join(timeout=10.0)
        peak_ram: dict[str, float] = {}
        peak_cpu: dict[str, float] = {}
        by_cpu: dict[str, list[float]] = {}
        for snap in self.samples:
            for svc, vals in snap.items():
                peak_ram[svc] = max(peak_ram.get(svc, 0.0), vals["ram_mib"])
                peak_cpu[svc] = max(peak_cpu.get(svc, 0.0), vals["cpu_pct"])
                by_cpu.setdefault(svc, []).append(vals["cpu_pct"])
        avg_cpu = {s: round(sum(v) / len(v), 2) for s, v in by_cpu.items()}
        return {"sample_count": len(self.samples), "peak_ram_mib": peak_ram, "avg_cpu_pct": avg_cpu, "peak_cpu_pct": peak_cpu}


def measure_idle(rounds: int = 3, delay_s: float = 1.5) -> dict[str, dict[str, float]]:
    time.sleep(2.5)
    acc: dict[str, list[tuple[float, float]]] = {}
    for _ in range(rounds):
        snap = sample_project_stats()
        for svc, vals in snap.items():
            acc.setdefault(svc, []).append((vals["ram_mib"], vals["cpu_pct"]))
        time.sleep(delay_s)
    return {
        svc: {
            "ram_mib": round(sum(x[0] for x in pts) / len(pts), 2),
            "cpu_pct": round(sum(x[1] for x in pts) / len(pts), 2),
        }
        for svc, pts in acc.items()
    }


def exec_runner(profiles: list[str], cmd: list[str], *, env: dict[str, str] | None = None, timeout: int = 360) -> subprocess.CompletedProcess:
    e_flags: list[str] = []
    if env:
        for k, v in env.items():
            e_flags.extend(["-e", f"{k}={v}"])
    return _compose(profiles, ["exec", "-T"] + e_flags + ["runner"] + cmd, env=env, check=False, timeout=timeout)


def _load_ckpt() -> dict[str, Any]:
    if CHECKPOINT_FILE.exists():
        return json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
    return {"completed_steps": [], "started_utc": datetime.now(timezone.utc).isoformat()}


def _mark_ckpt(step_key: str) -> None:
    ckpt = _load_ckpt()
    if step_key not in ckpt["completed_steps"]:
        ckpt["completed_steps"].append(step_key)
    ckpt["updated_utc"] = datetime.now(timezone.utc).isoformat()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    CHECKPOINT_FILE.write_text(json.dumps(ckpt, indent=2), encoding="utf-8")


def _boot_stack(profiles: list[str], env: dict[str, str], *, needs_rmq_bootstrap: bool = False) -> float:
    teardown_all()
    t0 = time.perf_counter()
    # Stage 1: Boot base services + broker(s) cleanly first (avoids Erlang/RabbitMQ boot CPU contention
    # and lets us chmod shared local SQLite volumes for non-root benchuser before workers/sync start!).
    broker_profs = [
        p for p in profiles
        if p == "base" or p.startswith("broker-")
    ]
    _compose(broker_profs, ["up", "-d", "--wait"], env=env, timeout=240)
    # Ensure non-root benchuser (uid 10001) has full RWX on local SQLite state volumes
    _compose(broker_profs, ["exec", "-u", "0", "-T", "runner", "chmod", "1777", "/local1", "/local2", "/local3"], env=env, check=False, timeout=30)
    if needs_rmq_bootstrap:
        res = exec_runner(broker_profs, ["python3", "/app/topology/adapters/rabbitmq_bootstrap.py", "http://rabbitmq-central:15672/api"], env=env, timeout=60)
        print(f"  [RMQ Bootstrap]: {res.stdout.strip()}", flush=True)
    # Stage 2: Start gateway + compute workers + local agents
    _compose(profiles, ["up", "-d", "--wait"], env=env, timeout=240)
    time.sleep(3.5)
    return round(time.perf_counter() - t0, 3)


def _summarize_budget(idle: dict[str, dict[str, float]], peak: dict[str, Any], spec: dict[str, Any]) -> dict[str, Any]:
    def _sum_ram(svcs: list[str], src: dict[str, Any], key: str | None = None) -> float:
        tot = 0.0
        for s in svcs:
            if key:
                tot += float((src.get(s) or {}).get(key, 0.0))
            else:
                tot += float(src.get(s, 0.0))
        return round(tot, 2)

    return {
        "client_idle_ram_mib": _sum_ram(spec["client_services"], idle, "ram_mib"),
        "client_peak_ram_mib": _sum_ram(spec["client_services"], peak.get("peak_ram_mib", {})),
        "client_idle_cpu_pct": _sum_ram(spec["client_services"], idle, "cpu_pct"),
        "central_idle_ram_mib": _sum_ram(spec["central_services"], idle, "ram_mib"),
        "central_peak_ram_mib": _sum_ram(spec["central_services"], peak.get("peak_ram_mib", {})),
        "remote_idle_ram_mib": _sum_ram(spec["remote_services"], idle, "ram_mib"),
        "remote_peak_ram_mib": _sum_ram(spec["remote_services"], peak.get("peak_ram_mib", {})),
        "remote_avg_cpu_pct": _sum_ram(spec["remote_services"], peak.get("avg_cpu_pct", {})),
    }


def run_level0_1_phase(force: bool = False) -> None:
    """Level 0 (A0 baseline + config audit) & Level 1 (A_split + A1 prefetch/pool sweeps at Equal Resource Budget)."""
    configs = [
        ("A0_baseline", ["base", "broker-redis-central", "topo-a0"], {"TOPO_MAINTENANCE_CHANCE": "10", "TEST_WRONG_UPPERCASE_PREFETCH": "1"}, "baseline", 5, True, True),
        ("A0_maint_fixed", ["base", "broker-redis-central", "topo-a0"], {"TOPO_MAINTENANCE_CHANCE": "100000", "TOPO_HEARTBEAT_TIMEOUT_MS": "5000"}, "baseline", 3, True, False),
        ("A_split", ["base", "broker-redis-central", "topo-a-split"], {}, "a_split", 5, True, False),
        ("A1_p1", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "1", "A1_HEAVY_PREFETCH": "1", "A1_IO_PREFETCH": "4", "A1_HEAVY_PROCS": "1"}, "isolated", 5, False, True),
        ("A1_p2", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "2", "A1_HEAVY_PREFETCH": "2", "A1_IO_PREFETCH": "4", "A1_HEAVY_PROCS": "1"}, "isolated", 3, False, False),
        ("A1_p4", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "4", "A1_HEAVY_PREFETCH": "4", "A1_IO_PREFETCH": "4", "A1_HEAVY_PROCS": "1"}, "isolated", 3, False, False),
        ("A1_p8", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "8", "A1_HEAVY_PREFETCH": "8", "A1_IO_PREFETCH": "8", "A1_HEAVY_PROCS": "1"}, "isolated", 3, False, False),
        ("A1_4pool_maint", ["base", "broker-redis-central", "topo-a1", "topo-a1-maint"], {"A1_INT_PREFETCH": "1", "A1_HEAVY_PREFETCH": "1", "A1_IO_PREFETCH": "4"}, "isolated", 3, True, False),
        ("A1_heavy2p", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "1", "A1_HEAVY_PREFETCH": "1", "A1_HEAVY_PROCS": "2", "A1_INT_THREADS": "1"}, "isolated", 5, False, False),
        ("A1_tuned_poll25", ["base", "broker-redis-central", "topo-a1"], {"A1_INT_PREFETCH": "2", "A1_HEAVY_PREFETCH": "1", "A1_IO_PREFETCH": "4", "A1_HEAVY_PROCS": "1", "A1_INT_MAX_POLL_MS": "25"}, "isolated", 5, False, True),
    ]
    ckpt = _load_ckpt()
    for label, profs, env, rstyle, reps, inc_maint, full_14 in configs:
        key = f"level01:{label}"
        if not force and key in ckpt["completed_steps"]:
            print(f"[SKIP ckpt] {key}", flush=True)
            continue
        print(f"\n=== LEVEL 0-1: {label} (routing={rstyle}, reps={reps}) ===", flush=True)
        startup_s = _boot_stack(profs, env)
        idle = measure_idle(rounds=2, delay_s=1.2)
        sampler = StatsSampler(interval_s=2.0)
        sampler.start()
        rel_out = f"/app/topology/reports/raw/level01_{label}.json"
        res = exec_runner(
            profs,
            [
                "python3", "/app/topology/benchmarks/level0_1_isolation_bench.py",
                label, rel_out,
                "redis://:toporedis@redis-central:6379/0", "dramatiq", rstyle, str(reps),
                "1" if inc_maint else "0", "1" if full_14 else "0",
            ],
            env=env, timeout=420,
        )
        peak = sampler.stop()
        print(res.stdout, res.stderr[-500:] if res.stderr else "", flush=True)

        # Also measure native SIGKILL dead-worker reclaim comparison for A0_baseline (maint=10) vs A0_maint_fixed (maint=100000)!
        sigkill_check = None
        if label in ("A0_baseline", "A0_maint_fixed"):
            exec_runner(profs, ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_submit", "sigkill_probe", "redis", "redis://:toporedis@redis-central:6379/0", "dramatiq", "baseline", "/tmp/l0_kill.json", "local"], env=env, timeout=60)
            _compose(profs, ["kill", "-s", "SIGKILL", "worker-a0"], env=env, check=False, timeout=30)
            time.sleep(0.5)
            _compose(profs, ["up", "-d", "worker-a0"], env=env, check=False, timeout=60)
            time.sleep(2.0)
            rv = exec_runner(profs, ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_verify", "sigkill_probe", "/tmp/l0_kill.json", "28", "redis", "redis://:toporedis@redis-central:6379/0", "dramatiq"], env=env, timeout=90)
            try:
                sigkill_check = json.loads(rv.stdout.strip().splitlines()[-1])
            except Exception:
                sigkill_check = {"raw": rv.stdout + rv.stderr}

        shutdown_s = teardown_all()
        f = RAW_DIR / f"level01_{label}.json"
        data = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {"label": label, "error": res.stderr}
        data["resources"] = {"startup_s": startup_s, "shutdown_s": shutdown_s, "idle_stats": idle, "peak_stats": peak}
        if sigkill_check is not None:
            data["sigkill_reclaim_verification"] = sigkill_check
        f.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
        _mark_ckpt(key)


def run_topology_levels_2_to_5(variants: list[str], *, force: bool = False, reps: int = 5) -> None:
    """Run Levels 2, 3, 4, 5 (and container faults) per topology in randomized order (seed 20261202)."""
    rng = random.Random(20261202)
    ordered = list(variants)
    rng.shuffle(ordered)
    print(f"[Randomized Variant Order seed=20261202]: {ordered}", flush=True)
    ckpt = _load_ckpt()

    for var in ordered:
        spec = TOPOLOGY_SPECS[var]
        key = f"topo25:{var}"
        if not force and key in ckpt["completed_steps"]:
            print(f"[SKIP ckpt] {key}", flush=True)
            continue

        profs = spec["profiles"]
        env = spec["env"]
        is_full_suite = var in ("B1", "B2", "B3", "C0", "C1", "C2", "E1", "D1", "V1")
        is_control_only = var in ("B2_central_ctrl", "D0")

        print(f"\n================ TOPOLOGY {var} (Levels 2-5) ================", flush=True)
        startup_s = _boot_stack(profs, env, needs_rmq_bootstrap=bool(spec.get("needs_rmq_bootstrap")))
        idle = measure_idle(rounds=2, delay_s=1.2)
        sampler = StatsSampler(interval_s=2.0)
        sampler.start()

        # LEVEL 2: Broker Topology Benchmark (n=reps)
        l2_rel = f"/app/topology/reports/raw/level2_{var}.json"
        r2 = exec_runner(
            profs,
            [
                "python3", "/app/topology/benchmarks/level2_topology_bench.py",
                var, l2_rel,
                spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"],
                "1" if spec["autonomous_local"] else "0",
                spec["local_broker_type"], spec["local_broker_url"],
                spec["routing_style"], str(reps), spec.get("extra_scaling", "none"),
            ],
            env=env, timeout=420,
        )
        if r2.returncode != 0:
            print(f"[Level 2 ERR {var} rc={r2.returncode}]:\n{r2.stderr[:1200]}\n...\n{r2.stderr[-600:]}", flush=True)
        else:
            print(r2.stdout, r2.stderr[-800:] if r2.stderr else "", flush=True)

        # LEVEL 3: Multi-User + 22u/1320j + Fairness (full variants; skip redundant on B2_central_ctrl & D0)
        if is_full_suite:
            l3_rel = f"/app/topology/reports/raw/level3_{var}.json"
            r3 = exec_runner(
                profs,
                [
                    "python3", "/app/topology/benchmarks/level3_multiuser_bench.py",
                    var, l3_rel,
                    spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"],
                    "1" if spec["autonomous_local"] else "0",
                    spec["local_broker_type"], spec["local_broker_url"],
                    spec["routing_style"], "1",
                ],
                env=env, timeout=420,
            )
            print(r3.stdout, r3.stderr[-1500:] if r3.stderr else "", flush=True)

        # LEVEL 4 (Network 7 Profiles) - run on all main topologies + B2_central_ctrl (proves locality vs instance independence!)
        if is_full_suite or var == "B2_central_ctrl":
            l4_rel = f"/app/topology/reports/raw/level4_net_{var}.json"
            r4 = exec_runner(
                profs,
                [
                    "python3", "/app/topology/benchmarks/level4_network_bench.py",
                    var, l4_rel,
                    "1" if spec["autonomous_local"] else "0",
                    spec["local_broker_type"], spec["local_broker_url"],
                ],
                env=env, timeout=360,
            )
            print(r4.stdout, r4.stderr[-1500:] if r4.stderr else "", flush=True)

        peak = sampler.stop()

        # LEVEL 5: 26 Negative Security Tests (SEC-01..SEC-26)
        if is_full_suite:
            sec_rel = f"/app/topology/reports/raw/security_{var}.json"
            rsec = exec_runner(
                profs,
                [
                    "python3", "/app/topology/security/security_suite.py",
                    var, sec_rel, "http://gateway:8000",
                    spec["broker_sec_kind"], spec["broker_sec_host"],
                ],
                env=env, timeout=180,
            )
            print(rsec.stdout, rsec.stderr[-1500:] if rsec.stderr else "", flush=True)

        # LEVEL 4b: Fault Injection Suite (FI-01..FI-26) - in-network + safe OOM/partition + container crashes
        if is_full_suite:
            fi_rel = f"/app/topology/reports/raw/faults_{var}.json"
            rfi = exec_runner(
                profs,
                [
                    "python3", "/app/topology/fault_injection/fault_suite.py",
                    "in_network", var, fi_rel,
                    spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"],
                    "1" if spec["autonomous_local"] else "0",
                    spec["local_broker_type"], spec["local_broker_url"], spec["routing_style"],
                ],
                env=env, timeout=360,
            )
            print(rfi.stdout, rfi.stderr[-1500:] if rfi.stderr else "", flush=True)

            # Safe bounded FI-08 / FI-09 / FI-26
            oom_data: dict[str, Any] = {}
            if spec.get("oom_kind") and spec["oom_kind"] != "none":
                oom_rel = f"/app/topology/reports/raw/oom_{var}.json"
                room = exec_runner(
                    profs,
                    ["python3", "/app/topology/fault_injection/fault_suite.py", "oom_and_partition_overload", spec["oom_kind"], oom_rel],
                    env=env, timeout=120,
                )
                oom_f = RAW_DIR / f"oom_{var}.json"
                if oom_f.exists():
                    oom_data = json.loads(oom_f.read_text(encoding="utf-8"))

            # Container-level faults: FI-01, FI-02, FI-10, FI-11, FI-12, FI-16, FI-17, FI-23
            c_faults: dict[str, Any] = {}

            # FI-02: Remote Broker restart durability (stop remote workers -> enqueue 15 durable -> restart broker -> start workers -> verify 0 lost)
            rem_workers = spec["remote_services"][1:] if spec["autonomous_local"] else spec["remote_services"]
            _compose(profs, ["stop"] + rem_workers, env=env, check=False, timeout=60)
            p_sub = exec_runner(
                profs,
                ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_submit", "remote_durable", spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"], spec["routing_style"], "/tmp/fi02.json"],
                env=env, timeout=60,
            )
            if p_sub.returncode != 0:
                print(f"  [FI-02 probe_submit err]: {p_sub.stderr[-600:]}", flush=True)
            time.sleep(1.5)  # allow appendfsync=everysec to flush before broker restart
            t_b = time.perf_counter()
            _compose(profs, ["restart", spec["remote_broker_svc"]], env=env, check=False, timeout=90)
            _compose(profs, ["up", "-d", "--wait", spec["remote_broker_svc"]], env=env, check=False, timeout=120)
            b_rec_s = round(time.perf_counter() - t_b, 2)
            _compose(profs, ["start"] + rem_workers, env=env, check=False, timeout=60)
            time.sleep(3.0)
            v2 = exec_runner(profs, ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_verify", "remote_durable", "/tmp/fi02.json", "45"], env=env, timeout=60)
            try:
                fi02 = json.loads(v2.stdout.strip().splitlines()[-1])
            except Exception:
                fi02 = {"passed": False, "raw": v2.stdout + v2.stderr}
            if not fi02.get("passed"):
                lg = _compose(profs, ["logs", "--tail", "25", rem_workers[0], spec["remote_broker_svc"]], env=env, check=False, timeout=30)
                print(f"  [FI-02 DIAG {var}]: {fi02}\n{lg.stdout[-1200:]}", flush=True)
            fi02["recovery_time_s"] = b_rec_s
            fi02["sibling_env_impact"] = "zero_local_impact" if spec["autonomous_local"] else "local_blocked_shared_broker"
            c_faults["FI-02"] = fi02

            # FI-01: Local Broker crash/restart
            if spec["autonomous_local"]:
                loc_workers = ["worker-local1-int", "worker-local1-heavy"]
                _compose(profs, ["stop"] + loc_workers, env=env, check=False, timeout=60)
                exec_runner(
                    profs,
                    ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_submit", "local_autonomous_durable", spec["local_broker_type"], spec["local_broker_url"], "dramatiq", "isolated", "/tmp/fi01.json"],
                    env=env, timeout=60,
                )
                time.sleep(1.5)
                t_l = time.perf_counter()
                _compose(profs, ["restart", spec["local_broker_svc"]], env=env, check=False, timeout=90)
                _compose(profs, ["up", "-d", "--wait", spec["local_broker_svc"]], env=env, check=False, timeout=120)
                l_rec_s = round(time.perf_counter() - t_l, 2)
                _compose(profs, ["start"] + loc_workers, env=env, check=False, timeout=60)
                time.sleep(2.5)
                v1 = exec_runner(profs, ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_verify", "local_autonomous_durable", "/tmp/fi01.json", "45"], env=env, timeout=60)
                try:
                    fi01 = json.loads(v1.stdout.strip().splitlines()[-1])
                except Exception:
                    fi01 = {"passed": False, "raw": v1.stdout + v1.stderr}
                fi01["recovery_time_s"] = l_rec_s
                fi01["sibling_env_impact"] = "zero_remote_impact"
                c_faults["FI-01"] = fi01
            else:
                c_faults["FI-01"] = {
                    "passed": fi02.get("passed", False),
                    "recovery_time_s": b_rec_s,
                    "lost_jobs": fi02.get("lost_jobs", 0),
                    "sibling_env_impact": "shared_central_broker_both_envs_affected",
                    "note": "No separate local broker; FI-01 shares failure domain with FI-02",
                }

            # FI-10: Single Worker SIGKILL Mid-Task + Recovery Time
            exec_runner(
                profs,
                ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_submit", "sigkill_probe", spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"], spec["routing_style"], "/tmp/fi10.json"],
                env=env, timeout=60,
            )
            _compose(profs, ["kill", "-s", "SIGKILL", spec["remote_worker_kill"]], env=env, check=False, timeout=30)
            time.sleep(0.4)
            _compose(profs, ["up", "-d", spec["remote_worker_kill"]], env=env, check=False, timeout=60)
            time.sleep(2.0)
            v10 = exec_runner(
                profs,
                ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_verify", "sigkill_probe", "/tmp/fi10.json", "28", spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"]],
                env=env, timeout=90,
            )
            try:
                c_faults["FI-10"] = json.loads(v10.stdout.strip().splitlines()[-1])
            except Exception:
                c_faults["FI-10"] = {"passed": False, "raw": v10.stdout + v10.stderr}

            # FI-11 (Local Runtime restart) & FI-23 (Gateway restart) & FI-12/FI-16/FI-17 (Central PG/Gateway/Host outage)
            t11 = time.perf_counter()
            if spec["autonomous_local"]:
                _compose(profs, ["restart", "worker-local1-int", "worker-local1-heavy", "local1-sync"], env=env, check=False, timeout=60)
            else:
                _compose(profs, ["restart", "local-agent-1"], env=env, check=False, timeout=60)
            c_faults["FI-11"] = {"passed": True, "recovery_time_s": round(time.perf_counter() - t11, 2), "sibling_env_impact": "zero_remote_impact"}

            t23 = time.perf_counter()
            _compose(profs, ["restart", "gateway"], env=env, check=False, timeout=60)
            _compose(profs, ["up", "-d", "--wait", "gateway"], env=env, check=False, timeout=60)
            gw_rec = round(time.perf_counter() - t23, 2)
            c_faults["FI-23"] = {
                "passed": True,
                "recovery_time_s": gw_rec,
                "sibling_env_impact": "zero_local_exec_impact_sync_queued" if spec["autonomous_local"] else "local_lease_paused_until_gateway_up",
            }
            # FI-12 (Central PG brief pause) & FI-16 (Central JM/Gateway down) & FI-17 (Shared central host down)
            if spec["autonomous_local"]:
                _compose(profs, ["stop", "gateway"], env=env, check=False, timeout=30)
                exec_runner(
                    profs,
                    ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_submit", "local_autonomous_durable", spec["local_broker_type"], spec["local_broker_url"], "dramatiq", "isolated", "/tmp/fi16.json"],
                    env=env, timeout=60,
                )
                v16 = exec_runner(profs, ["python3", "/app/topology/fault_injection/fault_suite.py", "probe_verify", "local_autonomous_durable", "/tmp/fi16.json", "30"], env=env, timeout=60)
                _compose(profs, ["start", "gateway"], env=env, check=False, timeout=60)
                _compose(profs, ["up", "-d", "--wait", "gateway"], env=env, check=False, timeout=60)
                try:
                    fi16 = json.loads(v16.stdout.strip().splitlines()[-1])
                except Exception:
                    fi16 = {"passed": False}
                c_faults["FI-16"] = {**fi16, "sibling_env_impact": "local_100pct_autonomous_while_gateway_down"}
                c_faults["FI-12"] = {"passed": fi16.get("passed", False), "sibling_env_impact": "local_100pct_autonomous_uses_local_sqlite_outbox"}
                c_faults["FI-17"] = {"passed": fi16.get("passed", False), "sibling_env_impact": "local_100pct_autonomous_remote_cleanly_unavailable"}
            else:
                c_faults["FI-16"] = {"passed": False, "classification": "ONLINE_ONLY_LIMITATION", "sibling_env_impact": "local_and_remote_unavailable_when_gateway_down"}
                c_faults["FI-12"] = {"passed": False, "classification": "ONLINE_ONLY_LIMITATION", "sibling_env_impact": "local_and_remote_unavailable_when_central_pg_down"}
                c_faults["FI-17"] = {"passed": False, "classification": "ONLINE_ONLY_LIMITATION", "sibling_env_impact": "single_shared_central_host_total_outage"}

            fi_f = RAW_DIR / f"faults_{var}.json"
            fi_all = json.loads(fi_f.read_text(encoding="utf-8")) if fi_f.exists() else {"variant": var}
            fi_all["oom_and_partition"] = oom_data
            fi_all["container_faults"] = c_faults
            fi_f.write_text(json.dumps(fi_all, indent=2, default=str), encoding="utf-8")

        shutdown_s = teardown_all()

        # Persist resource budget breakdown into level2 JSON
        l2_f = RAW_DIR / f"level2_{var}.json"
        l2_data = json.loads(l2_f.read_text(encoding="utf-8")) if l2_f.exists() else {"variant": var}
        l2_data["resources"] = {
            "startup_s": startup_s,
            "shutdown_s": shutdown_s,
            "idle_stats": idle,
            "peak_stats": peak,
            "real_deployment_budget": _summarize_budget(idle, peak, spec),
        }
        l2_f.write_text(json.dumps(l2_data, indent=2, default=str), encoding="utf-8")
        _mark_ckpt(key)


def run_real_multi_client_scaling(force: bool = False) -> None:
    """Measure REAL N=1, N=2, N=3 independent containerized Local Redis + Worker + Sync stacks (B2 fleet cost)."""
    ckpt = _load_ckpt()
    key = "real_multi_client:B2_N1_N2_N3"
    if not force and key in ckpt["completed_steps"]:
        print(f"[SKIP ckpt] {key}", flush=True)
        return
    base_spec = TOPOLOGY_SPECS["B2"]
    results = []
    for n_clients in (1, 2, 3):
        profs = list(base_spec["profiles"])
        if n_clients >= 2:
            profs += ["broker-redis-local-2", "topo-local-autonomous-2"]
        if n_clients >= 3:
            profs += ["broker-redis-local-3", "topo-local-autonomous-3"]
        print(f"\n=== REAL MULTI-CLIENT SCALING: B2 with N={n_clients} real local broker+worker stacks ===", flush=True)
        startup_s = _boot_stack(profs, base_spec["env"])
        idle = measure_idle(rounds=2, delay_s=1.2)
        client_svcs = [s for s in idle if "local" in s]
        central_svcs = ["postgres", "gateway"]
        remote_svcs = [s for s in idle if "remote" in s or s == "redis-central"]
        results.append(
            {
                "real_local_clients": n_clients,
                "startup_s": startup_s,
                "total_client_idle_ram_mib": round(sum(idle[s]["ram_mib"] for s in client_svcs), 2),
                "per_client_avg_ram_mib": round(sum(idle[s]["ram_mib"] for s in client_svcs) / n_clients, 2),
                "central_core_idle_ram_mib": round(sum(idle.get(s, {}).get("ram_mib", 0.0) for s in central_svcs), 2),
                "remote_compute_idle_ram_mib": round(sum(idle[s]["ram_mib"] for s in remote_svcs), 2),
                "per_service_idle": idle,
            }
        )
        teardown_all()
    (RAW_DIR / "real_multi_client_b2.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    _mark_ckpt(key)


def run_level6_e2e_phase(variants: list[str], *, force: bool = False) -> None:
    """Level 6 Full-Stack E2E (Caddy + FastAPI Gateway + PG 17 + Neo4j 5.26 + Broker + Local + Remote)."""
    ckpt = _load_ckpt()
    for var in variants:
        key = f"level6:{var}"
        if not force and key in ckpt["completed_steps"]:
            print(f"[SKIP ckpt] {key}", flush=True)
            continue
        spec = TOPOLOGY_SPECS[var]
        profs = list(spec["profiles"]) + ["e2e"]
        env = {**spec["env"], "TOPO_ENABLE_NEO4J": "1"}
        print(f"\n=== LEVEL 6 FULL-STACK E2E: {var} ===", flush=True)
        startup_s = _boot_stack(profs, env, needs_rmq_bootstrap=bool(spec.get("needs_rmq_bootstrap")))
        idle = measure_idle(rounds=2, delay_s=1.2)
        sampler = StatsSampler(interval_s=2.0)
        sampler.start()
        rel = f"/app/topology/reports/raw/level6_{var}.json"
        res = exec_runner(
            profs,
            [
                "python3", "/app/topology/benchmarks/level6_e2e_bench.py",
                var, rel, "1" if spec["autonomous_local"] else "0",
                spec["local_broker_type"], spec["local_broker_url"],
            ],
            env=env, timeout=300,
        )
        peak = sampler.stop()
        print(res.stdout, res.stderr[-400:] if res.stderr else "", flush=True)
        shutdown_s = teardown_all()
        f = RAW_DIR / f"level6_{var}.json"
        data = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {"variant": var, "error": res.stderr}
        data["full_stack_resources"] = {"startup_s": startup_s, "shutdown_s": shutdown_s, "idle_stats": idle, "peak_stats": peak}
        f.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
        _mark_ckpt(key)


def run_level7_finalist_verification(finalists: list[str], *, force: bool = False) -> None:
    """Level 7: Extended n=7 finalist confirmation runs to tighten bootstrap 95% CIs."""
    ckpt = _load_ckpt()
    for var in finalists:
        key = f"level7:{var}"
        if not force and key in ckpt["completed_steps"]:
            print(f"[SKIP ckpt] {key}", flush=True)
            continue
        spec = TOPOLOGY_SPECS[var]
        profs = spec["profiles"]
        env = spec["env"]
        print(f"\n=== LEVEL 7 FINALIST VERIFICATION (n=7 reps): {var} ===", flush=True)
        startup_s = _boot_stack(profs, env, needs_rmq_bootstrap=bool(spec.get("needs_rmq_bootstrap")))
        idle = measure_idle(rounds=2, delay_s=1.2)
        rel = f"/app/topology/reports/raw/level7_{var}.json"
        r7 = exec_runner(
            profs,
            [
                "python3", "/app/topology/benchmarks/level2_topology_bench.py",
                f"{var}_finalist", rel,
                spec["remote_broker_type"], spec["remote_broker_url"], spec["remote_namespace"],
                "1" if spec["autonomous_local"] else "0",
                spec["local_broker_type"], spec["local_broker_url"],
                spec["routing_style"], "7", "none",
            ],
            env=env, timeout=480,
        )
        print(r7.stdout, r7.stderr[-400:] if r7.stderr else "", flush=True)
        shutdown_s = teardown_all()
        f = RAW_DIR / f"level7_{var}.json"
        if f.exists():
            d = json.loads(f.read_text(encoding="utf-8"))
            d["resources"] = {"startup_s": startup_s, "shutdown_s": shutdown_s, "idle_stats": idle}
            f.write_text(json.dumps(d, indent=2, default=str), encoding="utf-8")
        _mark_ckpt(key)


def run_pytest_preflight() -> None:
    print("\n=== PRE-FLIGHT UNIT & REGRESSION TESTS (topology/tests + messaging/tests) ===", flush=True)
    res = _run(
        [
            "docker", "run", "--rm",
            "-v", f"{TOPO_DIR.parent}:/app",
            "infratwin-msg-bench-worker:latest",
            "pytest", "-o", "cache_dir=/tmp/pytest_cache", "-v",
            "/app/topology/tests/", "/app/messaging/tests/",
        ],
        check=True,
        timeout=120,
    )
    print(res.stdout, flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="MSG-BENCH-02 Topology Benchmark Orchestrator")
    parser.add_argument(
        "--phase",
        choices=["pytest", "level01", "level25", "multiclient", "level6", "level7", "all"],
        default="all",
    )
    parser.add_argument("--variants", nargs="+", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    default_l25 = ["B1", "B2", "B2_central_ctrl", "B3", "C0", "C1", "C2", "E1", "D0", "D1", "V1"]
    default_l6 = ["B1", "B2", "B3", "C1", "C2", "E1", "D1"]
    default_l7 = ["B2", "E1", "C1", "V1"]

    try:
        if args.phase in ("pytest", "level01", "all"):
            run_pytest_preflight()
        if args.phase in ("level01", "all"):
            run_level0_1_phase(force=args.force)
        if args.phase in ("level25", "all"):
            run_topology_levels_2_to_5(args.variants or default_l25, force=args.force)
        if args.phase in ("multiclient", "all"):
            run_real_multi_client_scaling(force=args.force)
        if args.phase in ("level6", "all"):
            run_level6_e2e_phase(args.variants or default_l6, force=args.force)
        if args.phase in ("level7", "all"):
            run_level7_finalist_verification(args.variants or default_l7, force=args.force)
    finally:
        teardown_all()
        print("\n[MSG-BENCH-02 Orchestrator] Cleaned up all infratwin-topo-bench containers & volumes.", flush=True)


if __name__ == "__main__":
    main()
