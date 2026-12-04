"""Real Linux Kernel `tc/netem` Dual-Link Network Impairment Controller (Section 12).

Independently controls two separate Docker bridge network links:
- Link A (`client <-> backend`, subnet 172.31.10.0/24): egress on runner + egress on backend
- Link B (`backend <-> neo4j`, subnet 172.31.20.0/24): egress on backend + egress on neo4j

Key scientific invariants enforced:
1. NEVER injects sleep() into application code; all impairments run in the Linux kernel qdisc layer.
2. Explicitly distinguishes one-way delay from RTT: sets `delay = RTT / 2` on each direction's egress
   interface so true round-trip time equals RTT.
3. Verifies actual achieved RTT (TCP/ICMP probe) and achieved TCP bandwidth before measurements.
"""
from __future__ import annotations

import json
import statistics
import subprocess
import time
from typing import Any


CLIENT_SUBNET_PREFIX = "10.244.10."
DB_SUBNET_PREFIX = "10.244.20."


def _docker_exec(container: str, cmd: str, *, check: bool = True) -> str:
    proc = subprocess.run(
        ["docker", "exec", "-u", "0", container, "bash", "-lc", cmd],
        capture_output=True,
        text=True,
        timeout=20,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker exec failed on {container}: {proc.stderr.strip()} | {proc.stdout.strip()}")
    return proc.stdout.strip()


def detect_iface_for_subnet(container: str, subnet_prefix: str) -> str:
    """Resolve the exact Linux interface name (e.g. eth0 / eth1) bound to the target subnet."""
    out = _docker_exec(container, "ip -o -4 addr show")
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[3].startswith(subnet_prefix):
            return parts[1]
    raise RuntimeError(f"Could not find interface for subnet {subnet_prefix} in {container}. Output:\n{out}")


def clear_impairment(container: str, iface: str) -> None:
    _docker_exec(container, f"tc qdisc del dev {iface} root 2>/dev/null || true", check=False)


def apply_egress_netem(
    container: str,
    iface: str,
    *,
    one_way_ms: float = 0.0,
    jitter_ms: float = 0.0,
    loss_pct: float = 0.0,
    rate_mbps: float = 0.0,
) -> str:
    """Apply kernel netem delay/loss/rate to egress traffic on a single container interface."""
    if one_way_ms <= 0.0 and loss_pct <= 0.0 and rate_mbps <= 0.0:
        clear_impairment(container, iface)
        return "cleared"

    parts = [f"tc qdisc replace dev {iface} root netem"]
    if one_way_ms > 0.0:
        if jitter_ms > 0.0:
            parts.append(f"delay {one_way_ms:.3f}ms {jitter_ms:.3f}ms distribution normal")
        else:
            parts.append(f"delay {one_way_ms:.3f}ms")
    if loss_pct > 0.0:
        parts.append(f"loss {loss_pct:.3f}%")
    if rate_mbps > 0.0:
        parts.append(f"rate {rate_mbps:.2f}mbit")
    parts.append("limit 5000")
    cmd = " ".join(parts)
    _docker_exec(container, cmd)
    return _docker_exec(container, f"tc qdisc show dev {iface}")


def configure_link(
    container_a: str,
    container_b: str,
    subnet_prefix: str,
    *,
    rtt_ms: float = 0.0,
    jitter_ms: float = 0.0,
    loss_pct: float = 0.0,
    rate_mbps: float = 0.0,
) -> dict[str, Any]:
    """Configure symmetric bidirectional kernel tc/netem on one logical link (A <-> B)."""
    iface_a = detect_iface_for_subnet(container_a, subnet_prefix)
    iface_b = detect_iface_for_subnet(container_b, subnet_prefix)

    # One-way delay = RTT / 2; per-direction loss approximated so combined round-trip loss ~ loss_pct
    one_way = rtt_ms / 2.0
    one_way_jitter = jitter_ms / 2.0
    one_way_loss = loss_pct / 2.0

    q_a = apply_egress_netem(
        container_a, iface_a, one_way_ms=one_way, jitter_ms=one_way_jitter, loss_pct=one_way_loss, rate_mbps=rate_mbps
    )
    q_b = apply_egress_netem(
        container_b, iface_b, one_way_ms=one_way, jitter_ms=one_way_jitter, loss_pct=one_way_loss, rate_mbps=rate_mbps
    )
    return {
        "subnet": subnet_prefix,
        "a": {"container": container_a, "iface": iface_a, "qdisc": q_a},
        "b": {"container": container_b, "iface": iface_b, "qdisc": q_b},
        "target_rtt_ms": rtt_ms,
        "target_one_way_ms": one_way,
        "target_loss_pct": loss_pct,
        "target_rate_mbps": rate_mbps,
    }


def reset_all_links(containers: list[str]) -> None:
    for c in containers:
        for prefix in (CLIENT_SUBNET_PREFIX, DB_SUBNET_PREFIX):
            try:
                iface = detect_iface_for_subnet(c, prefix)
                clear_impairment(c, iface)
            except Exception:
                pass


def measure_verified_rtt_ms(from_container: str, target_host: str, target_port: int, samples: int = 12) -> dict[str, Any]:
    """Measure real TCP handshake RTT directly from inside `from_container`."""
    script = "\n".join([
        "import socket, time, json",
        "vals = []",
        f"for _ in range({samples}):",
        "    t0 = time.perf_counter()",
        f"    s = socket.create_connection(('{target_host}', {target_port}), timeout=5)",
        "    vals.append((time.perf_counter() - t0) * 1000.0)",
        "    s.close()",
        "print(json.dumps(vals))",
    ])
    proc = subprocess.run(
        ["docker", "exec", "-u", "0", from_container, "python3", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"RTT probe failed on {from_container}: {proc.stderr.strip()}")
    vals = [float(x) for x in json.loads(proc.stdout.strip())]
    s = sorted(vals)
    return {
        "samples": len(s),
        "p50_ms": round(statistics.median(s), 3),
        "mean_ms": round(statistics.mean(s), 3),
        "min_ms": round(s[0], 3),
        "max_ms": round(s[-1], 3),
    }


def measure_verified_bandwidth_mbps(from_container: str, target_url: str) -> dict[str, Any]:
    """Measure actual achieved HTTP payload transfer throughput (Mbps) under active netem rate."""
    script = "\n".join([
        "import urllib.request, time, json",
        "t0 = time.perf_counter()",
        f"raw = urllib.request.urlopen('{target_url}', timeout=30).read()",
        "dt = time.perf_counter() - t0",
        "mbps = (len(raw) * 8.0) / (dt * 1_000_000.0) if dt > 0 else 0.0",
        "print(json.dumps({'bytes': len(raw), 'elapsed_ms': round(dt*1000.0, 3), 'achieved_mbps': round(mbps, 2)}))",
    ])
    proc = subprocess.run(
        ["docker", "exec", "-u", "0", from_container, "python3", "-c", script],
        capture_output=True,
        text=True,
        timeout=45,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Bandwidth probe failed on {from_container}: {proc.stderr.strip()}")
    return json.loads(proc.stdout.strip())
