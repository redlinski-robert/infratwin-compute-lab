"""Local deterministic synthetic external HTTP API for I/O-bound benchmarks.

Simulates NVD / OSV vulnerability feeds, catalog synchronization endpoints,
and external integration APIs entirely offline inside the isolated Docker network.
"""
from __future__ import annotations

import asyncio
import hashlib
from typing import Any

from fastapi import FastAPI, Query

app = FastAPI(title="InfraTwin Synthetic External API", version="1.0.0")


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/vulns")
async def get_vulns(
    batch: int = Query(default=1, ge=1, le=100000),
    count: int = Query(default=25, ge=1, le=500),
    delay_ms: int = Query(default=20, ge=0, le=5000),
) -> dict[str, Any]:
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000.0)
    severities = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
    items = [
        {
            "cve_id": f"SYNTH-2026-{batch:05d}-{i:03d}",
            "package": f"pkg-{(batch + i) % 40:02d}",
            "severity": severities[(batch + i) % 4],
            "cvss": round(4.0 + ((batch + i * 7) % 60) / 10.0, 1),
        }
        for i in range(count)
    ]
    digest = hashlib.sha256(f"vulns:{batch}:{count}".encode()).hexdigest()[:16]
    return {"batch": batch, "count": len(items), "digest": digest, "items": items}


@app.get("/api/v1/catalog/sync")
async def get_catalog_sync(
    page: int = Query(default=1, ge=1, le=100000),
    size: int = Query(default=50, ge=1, le=500),
    delay_ms: int = Query(default=25, ge=0, le=5000),
) -> dict[str, Any]:
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000.0)
    severities = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
    records = [
        {
            "item_key": f"cat-{page:05d}-{i:03d}",
            "source": "synth-nvd" if i % 2 == 0 else "synth-osv",
            "severity": severities[(page + i) % 4],
            "checksum": hashlib.sha256(f"cat:{page}:{i}".encode()).hexdigest()[:12],
        }
        for i in range(size)
    ]
    return {"page": page, "size": len(records), "records": records}
