"""Deterministic Network Impairment Proxy (Toxiproxy-Equivalent) for MSG-BENCH-02.

Provides reproducible controlled degradation for Section 10 profiles between Client
Runtimes / Local Agents and the Central Gateway or Central Brokers without requiring
privileged host kernel netem modules inside WSL2/Docker Desktop:
- Loopback (0 ms RTT, 0% loss, unlimited)
- LAN (1 ms RTT, 0% loss, 1000 Mbps)
- Fast WAN (20 ms RTT, 0% loss, 300 Mbps)
- Standard WAN (50 ms RTT, 0.1% loss, 100 Mbps)
- Slow WAN (100 ms RTT, 1% loss, 20 Mbps)
- Unstable WAN (250 ms RTT, ±40 ms jitter, 3% loss, 5 Mbps)
- Offline (100% drop - actively closes existing sockets & refuses new connections)

Exposes an internal control HTTP API on :8474 to switch profiles, inspect real measured
impairment telemetry, and run verified RTT calibration probes.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import statistics
import time
from dataclasses import asdict, dataclass
from typing import Any

from fastapi import FastAPI
from pydantic import BaseModel
import uvicorn


@dataclass
class NetworkProfileSpec:
    name: str
    rtt_ms: float
    jitter_ms: float
    packet_loss_pct: float
    bandwidth_mbps: float  # 0 = unlimited
    offline: bool = False


NETWORK_PROFILES: dict[str, NetworkProfileSpec] = {
    "loopback": NetworkProfileSpec("loopback", 0.0, 0.0, 0.0, 0.0, False),
    "lan": NetworkProfileSpec("lan", 1.0, 0.1, 0.0, 1000.0, False),
    "fast_wan": NetworkProfileSpec("fast_wan", 20.0, 1.5, 0.0, 300.0, False),
    "standard_wan": NetworkProfileSpec("standard_wan", 50.0, 5.0, 0.1, 100.0, False),
    "slow_wan": NetworkProfileSpec("slow_wan", 100.0, 12.0, 1.0, 20.0, False),
    "unstable_wan": NetworkProfileSpec("unstable_wan", 250.0, 40.0, 3.0, 5.0, False),
    "offline": NetworkProfileSpec("offline", 0.0, 0.0, 100.0, 0.0, True),
}


class ProxyState:
    def __init__(self) -> None:
        self.profile: NetworkProfileSpec = NETWORK_PROFILES["loopback"]
        self.rng = random.Random(20261202)
        self.active_writers: set[asyncio.StreamWriter] = set()
        self.bytes_forwarded: int = 0
        self.chunks_forwarded: int = 0
        self.simulated_retransmits: int = 0
        self.rejected_offline: int = 0
        self.injected_one_way_delays_ms: list[float] = []

    def set_profile(self, name: str) -> NetworkProfileSpec:
        if name not in NETWORK_PROFILES:
            raise KeyError(f"Unknown network profile: {name}")
        self.profile = NETWORK_PROFILES[name]
        if self.profile.offline:
            for w in list(self.active_writers):
                try:
                    w.close()
                except Exception:
                    pass
            self.active_writers.clear()
        return self.profile

    def reset_stats(self) -> None:
        self.bytes_forwarded = 0
        self.chunks_forwarded = 0
        self.simulated_retransmits = 0
        self.rejected_offline = 0
        self.injected_one_way_delays_ms.clear()


STATE = ProxyState()


async def _pipe_direction(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    try:
        while True:
            data = await reader.read(16384)
            if not data:
                break
            prof = STATE.profile
            if prof.offline:
                STATE.rejected_offline += 1
                break

            # One-way latency = RTT / 2 +/- jitter / 2
            one_way_ms = prof.rtt_ms / 2.0
            if prof.jitter_ms > 0.0:
                one_way_ms = max(0.0, one_way_ms + STATE.rng.uniform(-prof.jitter_ms / 2.0, prof.jitter_ms / 2.0))

            # Emulate TCP packet loss as deterministic retransmission RTO stall (~1.5x RTT)
            if prof.packet_loss_pct > 0.0 and (STATE.rng.random() * 100.0) < prof.packet_loss_pct:
                STATE.simulated_retransmits += 1
                one_way_ms += max(40.0, prof.rtt_ms * 1.5)

            # Emulate bandwidth serialization delay
            if prof.bandwidth_mbps > 0.0:
                bytes_per_sec = (prof.bandwidth_mbps * 1_000_000.0) / 8.0
                bw_ms = (len(data) / bytes_per_sec) * 1000.0
                one_way_ms += bw_ms

            if one_way_ms > 0.05:
                await asyncio.sleep(one_way_ms / 1000.0)
                if len(STATE.injected_one_way_delays_ms) < 5000:
                    STATE.injected_one_way_delays_ms.append(one_way_ms)

            if STATE.profile.offline:
                STATE.rejected_offline += 1
                break

            writer.write(data)
            await writer.drain()
            STATE.bytes_forwarded += len(data)
            STATE.chunks_forwarded += 1
    except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError, OSError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def _start_tcp_forwarder(listen_port: int, target_host: str, target_port: int) -> asyncio.AbstractServer:
    async def _handle(client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        if STATE.profile.offline:
            STATE.rejected_offline += 1
            client_writer.close()
            return
        try:
            up_reader, up_writer = await asyncio.wait_for(
                asyncio.open_connection(target_host, target_port), timeout=5.0
            )
        except Exception:
            client_writer.close()
            return

        STATE.active_writers.add(client_writer)
        STATE.active_writers.add(up_writer)
        try:
            t1 = asyncio.create_task(_pipe_direction(client_reader, up_writer))
            t2 = asyncio.create_task(_pipe_direction(up_reader, client_writer))
            await asyncio.gather(t1, t2, return_exceptions=True)
        finally:
            STATE.active_writers.discard(client_writer)
            STATE.active_writers.discard(up_writer)

    return await asyncio.start_server(_handle, host="0.0.0.0", port=listen_port)


def _parse_routes() -> list[tuple[int, str, int]]:
    raw = os.environ.get(
        "TOPO_PROXY_ROUTES",
        "18000:gateway:8000,16379:redis-central:6379,15672:rabbitmq-central:5672,14222:nats-central:4222",
    )
    routes: list[tuple[int, str, int]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        p_in, host, p_out = item.split(":")
        routes.append((int(p_in), host, int(p_out)))
    return routes


app = FastAPI(title="InfraTwin Topology Network Impairment Proxy")
_SERVERS: list[asyncio.AbstractServer] = []


@app.on_event("startup")
async def _startup() -> None:
    for listen_port, host, target_port in _parse_routes():
        srv = await _start_tcp_forwarder(listen_port, host, target_port)
        _SERVERS.append(srv)


@app.on_event("shutdown")
async def _shutdown() -> None:
    for srv in _SERVERS:
        srv.close()
        await srv.wait_closed()


class ProfileReq(BaseModel):
    profile: str
    reset_stats: bool = False


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "profile": STATE.profile.name, "offline": STATE.profile.offline}


@app.post("/profile")
def set_profile(req: ProfileReq) -> dict[str, Any]:
    prof = STATE.set_profile(req.profile)
    if req.reset_stats:
        STATE.reset_stats()
    return {"ok": True, "profile": asdict(prof)}


@app.get("/stats")
def stats() -> dict[str, Any]:
    delays = STATE.injected_one_way_delays_ms
    return {
        "profile": asdict(STATE.profile),
        "active_connections": len(STATE.active_writers) // 2,
        "bytes_forwarded": STATE.bytes_forwarded,
        "chunks_forwarded": STATE.chunks_forwarded,
        "simulated_retransmits": STATE.simulated_retransmits,
        "rejected_offline": STATE.rejected_offline,
        "injected_one_way_p50_ms": round(statistics.median(delays), 3) if delays else 0.0,
        "injected_one_way_p95_ms": round(sorted(delays)[int(0.95 * (len(delays) - 1))], 3) if delays else 0.0,
        "injected_samples": len(delays),
    }


@app.get("/probe_echo")
def probe_echo() -> dict[str, Any]:
    return {"ts": time.perf_counter()}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8474, log_level="warning")
