"""Deterministic realistic infrastructure graph generator for GRAPH-BENCH-02.

Reuses `Xoshiro256StarStar` PRNG and canonical contract/hashing from GRAPH-BENCH-01
while extending the component catalog and topologies to match real `infratwin-studio`
models (physical servers, hypervisors, VMs, containers, Kubernetes clusters,
microservices, databases, load balancers, network devices, monitoring, message brokers,
regions, environments, security zones, resource and cost properties).
"""
from __future__ import annotations

import hashlib
import importlib.util
import math
import sys
from pathlib import Path
from typing import Any

_BENCH02_ROOT = Path(__file__).resolve().parent.parent
_REPO_ROOT = _BENCH02_ROOT.parent
_BENCH01_ROOT = _REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(_REPO_ROOT), str(_BENCH01_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from contracts.canonical import (
    AVAILABILITY_PROPAGATING_REL_TYPES,
    compute_graph_state_hash,
    normalize_edge,
    normalize_node,
)

_prng_spec = importlib.util.spec_from_file_location("gb01_prng", _BENCH01_ROOT / "generators" / "prng.py")
assert _prng_spec and _prng_spec.loader
_prng_mod = importlib.util.module_from_spec(_prng_spec)
_prng_spec.loader.exec_module(_prng_mod)
Xoshiro256StarStar = _prng_mod.Xoshiro256StarStar

# Extended realistic InfraTwin Studio component catalog: (type_key, layer, default_cost_pln)
INFRA_COMPONENT_CATALOG: tuple[tuple[str, str, int], ...] = (
    ("region", "physical", 0),
    ("datacenter", "physical", 4500),
    ("physical_server", "physical", 1800),
    ("hypervisor_proxmox", "virtual", 400),
    ("vm", "virtual", 350),
    ("k8s_cluster", "virtual", 1200),
    ("container", "virtual", 80),
    ("load_balancer", "network", 420),
    ("network_switch", "network", 310),
    ("firewall", "security", 650),
    ("waf", "security", 520),
    ("vpn_gateway", "network", 280),
    ("app_service", "application", 260),
    ("microservice", "application", 140),
    ("database_pg", "data", 950),
    ("database_redis", "data", 380),
    ("message_broker_rabbitmq", "application", 410),
    ("message_broker_kafka", "data", 780),
    ("monitoring_prometheus", "observability", 290),
    ("monitor_agent", "observability", 25),
)

REL_TYPE_POOL: tuple[str, ...] = (
    "CONTAINS",
    "HOSTED_ON",
    "DEPLOYED_ON",
    "REQUIRES",
    "CALLS_API",
    "CONNECTS_TO",
    "ROUTES_TO",
    "READS_FROM",
    "WRITES_TO",
    "READS_WRITES",
    "AUTHENTICATES_VIA",
    "LOCATED_IN",
    "BELONGS_TO_ZONE",
    "MONITORED_BY",
    "BACKED_UP_BY",
    "PROTECTED_BY",
    "REPLICATES_TO",
    "FAILOVER_TO",
    "OPTIONAL",
)

ALL_TOPOLOGIES: tuple[str, ...] = (
    "multi_layer",
    "hierarchical",
    "random",
    "modular",
    "scale_free",
    "small_world",
    "cyclic",
    "high_degree_hub",
    "independent_subsystems",
)

ENVIRONMENTS = ("prod", "staging", "dev", "dr")
REGIONS = ("eu-central-1", "eu-west-1", "us-east-1", "onprem-waw-1")
SECURITY_ZONES = ("dmz", "app_internal", "data_restricted", "management", "pci_zone")
SLA_TIERS = ("platinum", "gold", "silver", "bronze")


def build_infra_properties(
    idx: int,
    type_key: str,
    layer: str,
    base_cost: int,
    profile: str,
    rng: Xoshiro256StarStar,
    *,
    env_override: str | None = None,
    region_override: str | None = None,
) -> dict[str, Any]:
    env = env_override or ENVIRONMENTS[idx % len(ENVIRONMENTS)]
    region = region_override or REGIONS[idx % len(REGIONS)]
    zone = SECURITY_ZONES[idx % len(SECURITY_ZONES)]
    props: dict[str, Any] = {
        "env": env,
        "region": region,
        "security_zone": zone,
        "criticality": int((idx % 5) + 1),
        "cpu_cores": int((idx % 32) + 1),
        "memory_gb": int(((idx % 16) + 1) * 4),
    }
    if profile in ("medium", "large"):
        props.update(
            {
                "storage_gb": int(((idx % 24) + 1) * 50),
                "monthly_cost_pln": int(base_cost + ((idx % 15) * 45)),
                "setup_cost_pln": int((base_cost // 2) + ((idx % 10) * 100)),
                "tls_enabled": bool(idx % 6 != 0),
                "mfa_enforced": bool(idx % 4 != 0),
                "backup_enabled": bool(idx % 3 != 0),
                "cisa_kev_exposed": bool(idx % 29 == 0),
                "encryption_at_rest": bool(idx % 5 != 0),
                "replica_count": int((idx % 3) + 1),
                "sla_tier": SLA_TIERS[idx % len(SLA_TIERS)],
                "owner_team": f"team-{idx % 16:02d}",
                "component_uid": f"uid-{idx:08x}-{rng.next_int(65536):04x}",
                "layout_x": int((idx % 40) * 180),
                "layout_y": int((idx // 40) * 140),
            }
        )
    if profile == "large":
        # Rich config blobs & audit metadata typical of large real-world IaC / CMDB objects (~2.5-4 KB/node)
        for k in range(32):
            props[f"config_attr_{k:02d}"] = (
                f"cfg-{type_key}-{layer}-{region}-{(idx * 31 + k * 17) % 9973}-{rng.next_int(100000):05d}"
            )
        props["compliance_controls"] = [f"CTRL-{((idx + j) % 45) + 1:03d}" for j in range(6)]
        props["annotations"] = {
            "iac_source": f"terraform://modules/{type_key}/main.tf",
            "cmdb_ci": f"CI-{idx:07d}",
            "cost_center": f"CC-{100 + (idx % 25)}",
            "notes": f"Managed {type_key} instance in {region}/{env} zone {zone}",
        }
    return props


def make_infra_edge(
    eid: str,
    src: str,
    tgt: str,
    rel_type: str,
    idx: int,
    profile: str,
) -> dict[str, Any]:
    props: dict[str, Any] = {
        "weight": int((idx % 10) + 1),
        "protocol": "https" if (idx % 2 == 0) else ("grpc" if idx % 3 == 0 else "tcp"),
    }
    if profile in ("medium", "large"):
        props.update(
            {
                "latency_budget_ms": int(5 + (idx % 120)),
                "encrypted": bool(idx % 5 != 0),
                "bandwidth_mbps": int(100 * ((idx % 10) + 1)),
                "failover_priority": int((idx % 3) + 1),
            }
        )
    if profile == "large":
        for k in range(10):
            props[f"edge_policy_{k:02d}"] = f"pol-{rel_type.lower()}-{(idx + k * 7) % 503}"
    return normalize_edge(
        {
            "id": eid,
            "source": src,
            "target": tgt,
            "rel_type": rel_type,
            "propagates_availability": rel_type in AVAILABILITY_PROPAGATING_REL_TYPES,
            "properties": props,
        }
    )


def generate_infra_graph(
    *,
    n_nodes: int,
    avg_edges_per_node: float = 3.0,
    topology: str = "multi_layer",
    property_profile: str = "medium",
    seed: int = 20261207,
    graph_id: str | None = None,
    org_id: str = "org-001",
    project_id: str = "proj-001",
) -> dict[str, Any]:
    """Generate a deterministic realistic infrastructure graph with canonical SHA-256 hash."""
    if topology not in ALL_TOPOLOGIES:
        raise ValueError(f"Unknown topology '{topology}'. Expected one of {ALL_TOPOLOGIES}")

    gid = graph_id or f"graph-{topology}-{n_nodes}-{seed}"
    target_edges = max(0, int(round(n_nodes * float(avg_edges_per_node))))
    stream_seed = int(
        hashlib.blake2b(
            f"{gid}:{topology}:{n_nodes}:{target_edges}:{property_profile}".encode("utf-8"),
            digest_size=8,
        ).hexdigest(),
        16,
    )
    rng = Xoshiro256StarStar(seed, stream_id=stream_seed)

    if n_nodes <= 0:
        return {
            "graph_id": gid,
            "org_id": org_id,
            "project_id": project_id,
            "topology": topology,
            "property_profile": property_profile,
            "seed": seed,
            "revision": 1,
            "nodes": [],
            "edges": [],
            "state_hash": compute_graph_state_hash([], []),
        }

    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    seen_edge_keys: set[tuple[str, str, str]] = set()
    eidx = 0

    def _add_edge(src: str, tgt: str, rel_type: str) -> bool:
        nonlocal eidx
        if eidx >= target_edges or src == tgt:
            return False
        k = (src, tgt, rel_type)
        if k in seen_edge_keys:
            # Allow multi-edges only when edge budget demands it; otherwise keep distinct triples
            return False
        seen_edge_keys.add(k)
        edges.append(make_infra_edge(f"e-{eidx:08d}", src, tgt, rel_type, eidx, property_profile))
        eidx += 1
        return True

    def _add_edge_allow_dup(src: str, tgt: str, rel_type: str) -> None:
        nonlocal eidx
        if eidx >= target_edges or src == tgt:
            return
        edges.append(make_infra_edge(f"e-{eidx:08d}", src, tgt, rel_type, eidx, property_profile))
        eidx += 1

    # 1. Construct nodes tailored to topology
    if topology == "multi_layer":
        tier_weights = [
            ("region", "physical", 0, max(1, min(4, n_nodes // 45))),
            ("datacenter", "physical", 4500, max(1, min(8, n_nodes // 25))),
            ("physical_server", "physical", 1800, max(1, int(n_nodes * 0.08))),
            ("hypervisor_proxmox", "virtual", 400, max(1, int(n_nodes * 0.06))),
            ("vm", "virtual", 350, max(1, int(n_nodes * 0.14))),
            ("k8s_cluster", "virtual", 1200, max(1, int(n_nodes * 0.04))),
            ("container", "virtual", 80, max(1, int(n_nodes * 0.16))),
            ("load_balancer", "network", 420, max(1, int(n_nodes * 0.04))),
            ("network_switch", "network", 310, max(1, int(n_nodes * 0.04))),
            ("firewall", "security", 650, max(1, int(n_nodes * 0.04))),
            ("database_pg", "data", 950, max(1, int(n_nodes * 0.07))),
            ("database_redis", "data", 380, max(1, int(n_nodes * 0.04))),
            ("message_broker_rabbitmq", "application", 410, max(1, int(n_nodes * 0.03))),
            ("monitoring_prometheus", "observability", 290, max(1, int(n_nodes * 0.03))),
        ]
        tiers: dict[str, list[str]] = {}
        idx = 0
        for tkey, layer, cost, count in tier_weights:
            tiers[tkey] = []
            for _ in range(count):
                if idx >= n_nodes:
                    break
                nid = f"n-{idx:07d}"
                parent_id = None
                if tkey == "datacenter" and tiers.get("region"):
                    parent_id = tiers["region"][idx % len(tiers["region"])]
                elif tkey == "physical_server" and tiers.get("datacenter"):
                    parent_id = tiers["datacenter"][idx % len(tiers["datacenter"])]
                elif tkey == "hypervisor_proxmox" and tiers.get("physical_server"):
                    parent_id = tiers["physical_server"][idx % len(tiers["physical_server"])]
                elif tkey == "vm" and tiers.get("hypervisor_proxmox"):
                    parent_id = tiers["hypervisor_proxmox"][idx % len(tiers["hypervisor_proxmox"])]
                elif tkey == "k8s_cluster" and tiers.get("vm"):
                    parent_id = tiers["vm"][idx % len(tiers["vm"])]
                elif tkey == "container" and tiers.get("k8s_cluster"):
                    parent_id = tiers["k8s_cluster"][idx % len(tiers["k8s_cluster"])]
                props = build_infra_properties(idx, tkey, layer, cost, property_profile, rng)
                nodes.append(
                    normalize_node(
                        {
                            "id": nid,
                            "name": f"{tkey}-{idx:07d}",
                            "type_key": tkey,
                            "layer": layer,
                            "parent_id": parent_id,
                            "properties": props,
                        }
                    )
                )
                tiers[tkey].append(nid)
                idx += 1

        tiers["microservice"] = []
        while idx < n_nodes:
            nid = f"n-{idx:07d}"
            parent_id = tiers["container"][idx % len(tiers["container"])] if tiers.get("container") else None
            tkey = "microservice" if idx % 2 == 0 else "app_service"
            props = build_infra_properties(idx, tkey, "application", 200, property_profile, rng)
            nodes.append(
                normalize_node(
                    {
                        "id": nid,
                        "name": f"{tkey}-{idx:07d}",
                        "type_key": tkey,
                        "layer": "application",
                        "parent_id": parent_id,
                        "properties": props,
                    }
                )
            )
            tiers["microservice"].append(nid)
            idx += 1

        # Structural containment + multi-layer functional wiring
        for n in nodes:
            if n["parent_id"]:
                _add_edge(n["parent_id"], n["id"], "CONTAINS")

        apps = tiers.get("microservice", [])
        lbs = tiers.get("load_balancer", [])
        fws = tiers.get("firewall", [])
        pgs = tiers.get("database_pg", [])
        rds = tiers.get("database_redis", [])
        mqs = tiers.get("message_broker_rabbitmq", [])
        mons = tiers.get("monitoring_prometheus", [])
        vms = tiers.get("vm", [])
        sws = tiers.get("network_switch", [])

        for i, app_id in enumerate(apps):
            if vms:
                _add_edge(app_id, vms[i % len(vms)], "DEPLOYED_ON")
            if lbs:
                _add_edge(lbs[i % len(lbs)], app_id, "ROUTES_TO")
            if pgs:
                _add_edge(app_id, pgs[i % len(pgs)], "READS_WRITES")
            if rds and i % 2 == 0:
                _add_edge(app_id, rds[i % len(rds)], "READS_FROM")
            if mqs and i % 3 == 0:
                _add_edge(app_id, mqs[i % len(mqs)], "CONNECTS_TO")
            if fws:
                _add_edge(app_id, fws[i % len(fws)], "PROTECTED_BY")
            if mons and i % 2 == 0:
                _add_edge(app_id, mons[i % len(mons)], "MONITORED_BY")
            if len(apps) > 1 and i % 2 == 0:
                _add_edge(app_id, apps[(i + 1) % len(apps)], "CALLS_API")
        for i, pg_id in enumerate(pgs):
            if len(pgs) > 1:
                _add_edge(pg_id, pgs[(i + 1) % len(pgs)], "REPLICATES_TO")
            if sws:
                _add_edge(pg_id, sws[i % len(sws)], "CONNECTS_TO")
    else:
        for i in range(n_nodes):
            tkey, layer, cost = INFRA_COMPONENT_CATALOG[i % len(INFRA_COMPONENT_CATALOG)]
            parent_id = f"n-{(i - 1) // 3:07d}" if (topology == "hierarchical" and i > 0) else None
            props = build_infra_properties(i, tkey, layer, cost, property_profile, rng)
            nodes.append(
                normalize_node(
                    {
                        "id": f"n-{i:07d}",
                        "name": f"{tkey}-{i:07d}",
                        "type_key": tkey,
                        "layer": layer,
                        "parent_id": parent_id,
                        "properties": props,
                    }
                )
            )

        if topology == "hierarchical":
            for i in range(1, n_nodes):
                p = (i - 1) // 3
                _add_edge(f"n-{p:07d}", f"n-{i:07d}", "CONTAINS")
                _add_edge(f"n-{i:07d}", f"n-{p:07d}", "HOSTED_ON")

        elif topology == "modular":
            n_mods = max(2, min(40, int(math.isqrt(n_nodes))))
            msize = max(1, n_nodes // n_mods)
            for i in range(n_nodes):
                mid = min(n_mods - 1, i // msize)
                mstart = mid * msize
                mend = min(n_nodes, mstart + msize)
                span = max(1, mend - mstart)
                for _ in range(2):
                    tgt = mstart + rng.next_int(span)
                    if tgt != i:
                        _add_edge(f"n-{i:07d}", f"n-{tgt:07d}", "CALLS_API")
                if i % 6 == 0 and n_mods > 1:
                    om = (mid + 1 + rng.next_int(n_mods - 1)) % n_mods
                    tgt = min(n_nodes - 1, om * msize + rng.next_int(msize))
                    _add_edge(f"n-{i:07d}", f"n-{tgt:07d}", "ROUTES_TO")

        elif topology == "scale_free":
            pool = [0, 1] if n_nodes > 1 else [0]
            if n_nodes > 1:
                _add_edge("n-0000001", "n-0000000", "REQUIRES")
            m = max(1, target_edges // max(1, n_nodes))
            for i in range(2, n_nodes):
                for _ in range(m):
                    if eidx >= target_edges:
                        break
                    tgt = pool[rng.next_int(len(pool))]
                    if tgt == i:
                        tgt = 0
                    if _add_edge(f"n-{i:07d}", f"n-{tgt:07d}", REL_TYPE_POOL[eidx % len(REL_TYPE_POOL)]):
                        pool.append(i)
                        pool.append(tgt)

        elif topology == "small_world":
            # Watts-Strogatz directed ring lattice + 12% shortcut rewiring
            k_half = max(1, min(4, int(round(avg_edges_per_node / 2.0))))
            for i in range(n_nodes):
                for step in range(1, k_half + 1):
                    if rng.next_int(100) < 12 and n_nodes > 2:
                        tgt = rng.next_int(n_nodes)
                    else:
                        tgt = (i + step) % n_nodes
                    _add_edge(f"n-{i:07d}", f"n-{tgt:07d}", "CONNECTS_TO")

        elif topology == "cyclic":
            # Explicit overlapping directed service cycles of length 3..8
            for i in range(n_nodes):
                _add_edge(f"n-{i:07d}", f"n-{(i + 1) % n_nodes:07d}", "CALLS_API")
                if i % 4 == 3:
                    _add_edge(f"n-{i:07d}", f"n-{i - 3:07d}", "REQUIRES")
                if i % 7 == 6:
                    _add_edge(f"n-{i:07d}", f"n-{i - 6:07d}", "READS_WRITES")

        elif topology == "high_degree_hub":
            # Core hubs (top 2% of nodes, min 1) with massive fan-in/fan-out
            n_hubs = max(1, min(10, n_nodes // 50))
            for i in range(n_hubs, n_nodes):
                hub = i % n_hubs
                _add_edge(f"n-{i:07d}", f"n-{hub:07d}", "REQUIRES")
                _add_edge(f"n-{hub:07d}", f"n-{i:07d}", "ROUTES_TO")

        elif topology == "independent_subsystems":
            # Strictly disconnected subsystems (ZERO edges across subsystems)
            n_subs = max(2, min(20, n_nodes // 15 if n_nodes >= 30 else 2))
            ssize = max(1, n_nodes // n_subs)
            attempts = 0
            max_attempts = max(100, target_edges * 6)
            while eidx < target_edges and attempts < max_attempts:
                attempts += 1
                sub = rng.next_int(n_subs)
                s_lo = sub * ssize
                s_hi = n_nodes if sub == n_subs - 1 else min(n_nodes, s_lo + ssize)
                span = s_hi - s_lo
                if span < 2:
                    continue
                u = s_lo + rng.next_int(span)
                v = s_lo + rng.next_int(span)
                if u == v:
                    v = s_lo + ((u - s_lo + 1) % span)
                _add_edge(f"n-{u:07d}", f"n-{v:07d}", REL_TYPE_POOL[eidx % len(REL_TYPE_POOL)])

    # Fill remaining edges deterministically (respecting subsystem isolation for independent_subsystems)
    if topology != "independent_subsystems" and n_nodes > 1:
        fill_attempts = 0
        max_fill = max(200, (target_edges - eidx) * 8)
        while eidx < target_edges and fill_attempts < max_fill:
            fill_attempts += 1
            u = rng.next_int(n_nodes)
            v = rng.next_int(n_nodes)
            if u == v:
                v = (u + 1) % n_nodes
            rel = REL_TYPE_POOL[eidx % len(REL_TYPE_POOL)]
            if not _add_edge(f"n-{u:07d}", f"n-{v:07d}", rel) and fill_attempts > (target_edges - eidx) * 3:
                _add_edge_allow_dup(f"n-{u:07d}", f"n-{v:07d}", rel)

    sh = compute_graph_state_hash(nodes, edges)
    return {
        "graph_id": gid,
        "org_id": org_id,
        "project_id": project_id,
        "topology": topology,
        "property_profile": property_profile,
        "seed": seed,
        "revision": 1,
        "nodes": nodes,
        "edges": edges,
        "state_hash": sh,
    }


def generate_multi_graph_corpus(
    *,
    n_graphs: int,
    nodes_per_graph: int = 100,
    avg_edges_per_node: float = 3.0,
    property_profile: str = "medium",
    seed: int = 20261207,
    n_orgs: int = 8,
    topologies: tuple[str, ...] = ("multi_layer", "hierarchical", "modular", "scale_free"),
) -> list[dict[str, Any]]:
    """Generate a deterministic corpus of N independent graphs across multiple orgs."""
    out: list[dict[str, Any]] = []
    for i in range(n_graphs):
        topo = topologies[i % len(topologies)]
        org_id = f"org-{i % max(1, n_orgs):03d}"
        proj_id = f"proj-{i % max(1, n_orgs * 4):04d}"
        gid = f"g-{i:07d}"
        out.append(
            generate_infra_graph(
                n_nodes=nodes_per_graph,
                avg_edges_per_node=avg_edges_per_node,
                topology=topo,
                property_profile=property_profile,
                seed=seed + i,
                graph_id=gid,
                org_id=org_id,
                project_id=proj_id,
            )
        )
    return out
