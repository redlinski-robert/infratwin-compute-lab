"""RabbitMQ Virtual Hosts, Scoped Users, Permissions, Policies & Resource Limits Provisioner.

Uses RabbitMQ 3.13 Management HTTP API (`http://host:15672/api`) to provision C0/C1/C2/E1
deterministically and to run the Section 4 vhost scaling benchmark (1..50 vhosts).
"""
from __future__ import annotations

import sys
import time
import urllib.parse
from typing import Any

import httpx


def _enc(s: str) -> str:
    return urllib.parse.quote(s, safe="")


def provision_rabbitmq_vhosts(
    mgmt_url: str,
    *,
    admin_user: str = "bench",
    admin_pass: str = "topoamqp",
    vhosts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Idempotently provision vhosts, scoped users, permissions, policies, and vhost limits."""
    t0 = time.perf_counter()
    if vhosts is None:
        vhosts = [
            {
                "vhost": "/local",
                "user": "local_user",
                "pass": "topormqlocal",
                "max_connections": 64,
                "max_queues": 32,
                "max_length": 10000,
            },
            {
                "vhost": "/remote",
                "user": "remote_user",
                "pass": "topormqremote",
                "max_connections": 128,
                "max_queues": 64,
                "max_length": 20000,
            },
            {
                "vhost": "/remote/org-a",
                "user": "org_a_user",
                "pass": "topormqorga",
                "max_connections": 32,
                "max_queues": 16,
                "max_length": 5000,
            },
            {
                "vhost": "/remote/org-b",
                "user": "org_b_user",
                "pass": "topormqorgb",
                "max_connections": 32,
                "max_queues": 16,
                "max_length": 5000,
            },
        ]

    created: list[str] = []
    with httpx.Client(base_url=mgmt_url, auth=(admin_user, admin_pass), timeout=10.0) as client:
        for spec in vhosts:
            vh = spec["vhost"]
            evh = _enc(vh)
            r = client.put(f"/vhosts/{evh}", json={"description": f"InfraTwin isolated vhost {vh}"})
            r.raise_for_status()

            user = spec["user"]
            pwd = spec["pass"]
            r = client.put(f"/users/{_enc(user)}", json={"password": pwd, "tags": ""})
            r.raise_for_status()

            # Least-privilege permissions strictly scoped to this vhost ONLY
            r = client.put(
                f"/permissions/{evh}/{_enc(user)}",
                json={"configure": ".*", "write": ".*", "read": ".*"},
            )
            r.raise_for_status()
            # Also grant admin_user visibility for management metrics/inspection
            client.put(
                f"/permissions/{evh}/{_enc(admin_user)}",
                json={"configure": ".*", "write": ".*", "read": ".*"},
            )

            # VHost resource limits (connections & queues)
            if spec.get("max_connections"):
                client.put(f"/vhost-limits/{evh}/max-connections", json={"value": int(spec["max_connections"])})
            if spec.get("max_queues"):
                client.put(f"/vhost-limits/{evh}/max-queues", json={"value": int(spec["max_queues"])})

            # Queue policy: bounded length + reject-publish backpressure on overflow
            if spec.get("max_length"):
                client.put(
                    f"/policies/{evh}/topo-queue-guard",
                    json={
                        "pattern": ".*",
                        "definition": {
                            "max-length": int(spec["max_length"]),
                            "overflow": "reject-publish",
                        },
                        "priority": 1,
                        "apply-to": "queues",
                    },
                )
            created.append(vh)

    return {
        "ok": True,
        "vhosts_provisioned": len(created),
        "vhosts": created,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


def benchmark_vhost_scaling(
    mgmt_url: str,
    *,
    counts: tuple[int, ...] = (1, 5, 10, 20, 50),
    admin_user: str = "bench",
    admin_pass: str = "topoamqp",
) -> list[dict[str, Any]]:
    """Measure real administrative & RAM overhead of provisioning 1..50 RabbitMQ vhosts + users + queues."""
    results: list[dict[str, Any]] = []
    with httpx.Client(base_url=mgmt_url, auth=(admin_user, admin_pass), timeout=15.0) as client:
        for target_n in counts:
            t0 = time.perf_counter()
            for i in range(1, target_n + 1):
                vh = f"/scale-org-{i:03d}"
                evh = _enc(vh)
                u = f"scale_u_{i:03d}"
                client.put(f"/vhosts/{evh}", json={})
                client.put(f"/users/{u}", json={"password": f"pw_{i:03d}", "tags": ""})
                client.put(f"/permissions/{evh}/{u}", json={"configure": ".*", "write": ".*", "read": ".*"})
                client.put(f"/permissions/{evh}/{admin_user}", json={"configure": ".*", "write": ".*", "read": ".*"})
                client.put(f"/vhost-limits/{evh}/max-queues", json={"value": 16})
                # Declare 3 queues per tenant vhost (interactive, cpu.heavy, io)
                for q in ("interactive", "cpu.heavy", "io"):
                    client.put(f"/queues/{evh}/{_enc(q)}", json={"durable": True, "auto_delete": False})
            prov_ms = round((time.perf_counter() - t0) * 1000.0, 2)

            # Measure management overview & node memory via Erlang vm stats
            t_api = time.perf_counter()
            ov = client.get("/overview").json()
            nodes = client.get("/nodes").json()
            api_ms = round((time.perf_counter() - t_api) * 1000.0, 2)
            mem_bytes = int(nodes[0].get("mem_used", 0)) if nodes else 0
            fd_used = int(nodes[0].get("fd_used", 0)) if nodes else 0
            proc_used = int(nodes[0].get("proc_used", 0)) if nodes else 0
            results.append(
                {
                    "vhost_count": target_n,
                    "queues_created": target_n * 3,
                    "provision_ms": prov_ms,
                    "mgmt_api_ms": api_ms,
                    "erlang_mem_mib": round(mem_bytes / (1024 * 1024), 2),
                    "erlang_procs": proc_used,
                    "fd_used": fd_used,
                    "total_queues_reported": int(ov.get("object_totals", {}).get("queues", 0)),
                }
            )
        # Clean up scale vhosts & users
        for i in range(1, max(counts) + 1):
            client.delete(f"/vhosts/{_enc(f'/scale-org-{i:03d}')}")
            client.delete(f"/users/scale_u_{i:03d}")
    return results


if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else "http://rabbitmq-central:15672/api"
    print(provision_rabbitmq_vhosts(url))
