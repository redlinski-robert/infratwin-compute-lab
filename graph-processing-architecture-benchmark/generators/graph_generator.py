"""Deterministic graph, rule-source, edge-case, and versioned delta generators.

Supports:
- Sizes: XS (100/300), S (1k/3k), M (10k/30k), L (100k/300k), XL (1M/3M)
- Topologies: infratwin_it, hierarchical, random, scale_free, chain, cluster, mesh
- Densities: sparse (1.5x), standard (3.0x), dense (8.0x)
- Property payload profiles: small, medium, large
- Rule-based edge derivation datasets (nodes with rule attributes, no prebuilt edges)
- Deterministic versioned change streams (0%, 0.1%, 1%, 5%, 10%, 25%, 50%)
  strictly separating property_only, topology_only, and mixed mutations.
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any

from contracts.canonical import (
    AVAILABILITY_PROPAGATING_REL_TYPES,
    compute_graph_state_hash,
)
from generators.prng import Xoshiro256StarStar

SIZE_SPECS: dict[str, tuple[int, int]] = {
    "XS": (100, 300),
    "S": (1_000, 3_000),
    "M": (10_000, 30_000),
    "L": (100_000, 300_000),
    "XL": (1_000_000, 3_000_000),
}

INFRA_COMPONENT_SPECS: tuple[tuple[str, str], ...] = (
    ("region", "physical"),
    ("datacenter", "physical"),
    ("server_basic", "physical"),
    ("vm", "virtual"),
    ("container", "virtual"),
    ("proxy_basic", "network"),
    ("firewall_basic", "security"),
    ("waf_basic", "security"),
    ("vpn_basic", "network"),
    ("app_basic", "application"),
    ("database_basic", "data"),
    ("monitor_agent", "observability"),
)

STANDARD_REL_POOL: tuple[str, ...] = (
    "HOSTED_ON",
    "REQUIRES",
    "CALLS_API",
    "CONNECTS_TO",
    "ROUTES_TO",
    "READS_FROM",
    "WRITES_TO",
    "READS_WRITES",
    "CONTAINS",
    "AUTHENTICATES_VIA",
    "OPTIONAL",
    "MONITORED_BY",
    "BACKED_UP_BY",
    "PROTECTED_BY",
    "REPLICATES_TO",
    "FAILOVER_TO",
    "LOCATED_IN",
)


def _build_properties(
    idx: int,
    type_key: str,
    layer: str,
    profile: str,
    rng: Xoshiro256StarStar,
) -> dict[str, Any]:
    zones = ("dmz", "internal", "restricted", "management")
    envs = ("prod", "staging", "dev")
    props: dict[str, Any] = {
        "zone": zones[idx % len(zones)],
        "env": envs[idx % len(envs)],
        "criticality": int((idx % 5) + 1),
        "cpu_cores": int((idx % 32) + 1),
    }
    if profile in ("medium", "large"):
        props.update(
            {
                "memory_gb": int(((idx % 16) + 1) * 4),
                "storage_gb": int(((idx % 20) + 1) * 50),
                "monthly_cost_pln": int(((idx % 40) + 1) * 120),
                "tls_enabled": bool(idx % 5 != 0),
                "backup_enabled": bool(idx % 3 != 0),
                "replica_count": int((idx % 3) + 1),
                "sla_tier": "gold" if (idx % 4 == 0) else ("silver" if idx % 2 == 0 else "bronze"),
                "owner_team": f"team-{idx % 12:02d}",
            }
        )
    if profile == "large":
        for k in range(28):
            props[f"attr_{k:02d}"] = f"val-{type_key}-{layer}-{(idx + k * 13) % 997}-{rng.next_int(10000)}"
    return props


def _make_edge(
    eid: str,
    src: str,
    tgt: str,
    rel_type: str,
    idx: int,
    profile: str,
) -> dict[str, Any]:
    props: dict[str, Any] = {
        "weight": int((idx % 10) + 1),
        "protocol": "https" if (idx % 2 == 0) else ("tcp" if idx % 3 == 0 else "grpc"),
    }
    if profile in ("medium", "large"):
        props["latency_budget_ms"] = int(5 + (idx % 95))
        props["encrypted"] = bool(idx % 4 != 0)
    if profile == "large":
        for k in range(8):
            props[f"edge_meta_{k}"] = f"em-{(idx + k) % 251}"
    return {
        "id": eid,
        "source": src,
        "target": tgt,
        "rel_type": rel_type,
        "propagates_availability": rel_type in AVAILABILITY_PROPAGATING_REL_TYPES,
        "properties": props,
    }


def generate_graph(
    *,
    n_nodes: int,
    n_edges: int | None = None,
    topology: str = "infratwin_it",
    density_factor: float = 3.0,
    property_profile: str = "medium",
    seed: int = 20261204,
    project_id: str | None = None,
) -> dict[str, Any]:
    """Generate a deterministic graph conforming to contracts/graph_contract.schema.json."""
    target_edges = int(round(n_nodes * density_factor)) if n_edges is None else int(n_edges)
    stream_seed = int(hashlib.blake2b(f"{topology}:{n_nodes}:{target_edges}:{property_profile}".encode(), digest_size=8).hexdigest(), 16)
    rng = Xoshiro256StarStar(seed, stream_id=stream_seed)

    pid = project_id or f"proj-{topology}-{n_nodes}"
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []

    if n_nodes <= 0:
        return {
            "project_id": pid,
            "topology": topology,
            "seed": seed,
            "property_profile": property_profile,
            "nodes": [],
            "edges": [],
            "query_samples": {},
            "state_hash": compute_graph_state_hash([], []),
        }

    # 1. Build nodes (with realistic InfraTwin hierarchy for infratwin_it)
    if topology == "infratwin_it":
        n_regions = max(1, min(4, n_nodes // 40))
        n_dcs = max(1, min(8, n_nodes // 20))
        n_hosts = max(1, int(n_nodes * 0.12))
        n_vms = max(1, int(n_nodes * 0.18))
        n_containers = max(1, int(n_nodes * 0.22))
        n_network = max(1, int(n_nodes * 0.10))
        n_security = max(1, int(n_nodes * 0.08))
        n_dbs = max(1, int(n_nodes * 0.10))
        n_obs = max(1, int(n_nodes * 0.04))

        # Assign tier indices
        tier_bounds = [
            (n_regions, "region", "physical"),
            (n_dcs, "datacenter", "physical"),
            (n_hosts, "server_basic", "physical"),
            (n_vms, "vm", "virtual"),
            (n_containers, "container", "virtual"),
            (n_network, "proxy_basic", "network"),
            (n_security, "firewall_basic", "security"),
            (n_dbs, "database_basic", "data"),
            (n_obs, "monitor_agent", "observability"),
        ]
        idx = 0
        tier_ids: dict[str, list[str]] = {}
        for count, tkey, layer in tier_bounds:
            tier_ids[tkey] = []
            for _ in range(count):
                if idx >= n_nodes:
                    break
                nid = f"n-{idx:07d}"
                parent_id = None
                if tkey == "datacenter" and tier_ids.get("region"):
                    parent_id = tier_ids["region"][idx % len(tier_ids["region"])]
                elif tkey == "server_basic" and tier_ids.get("datacenter"):
                    parent_id = tier_ids["datacenter"][idx % len(tier_ids["datacenter"])]
                elif tkey == "vm" and tier_ids.get("server_basic"):
                    parent_id = tier_ids["server_basic"][idx % len(tier_ids["server_basic"])]
                elif tkey == "container" and tier_ids.get("vm"):
                    parent_id = tier_ids["vm"][idx % len(tier_ids["vm"])]
                props = _build_properties(idx, tkey, layer, property_profile, rng)
                if tier_ids.get("region"):
                    props["region_id"] = tier_ids["region"][idx % len(tier_ids["region"])]
                if tkey in ("vm", "container") and tier_ids.get("server_basic"):
                    props["host_id"] = tier_ids["server_basic"][idx % len(tier_ids["server_basic"])]
                if tkey == "database_basic":
                    props["service_tag"] = f"db-svc-{idx % max(1, min(16, n_dbs))}"
                nodes.append(
                    {
                        "id": nid,
                        "name": f"{tkey}-{idx:07d}",
                        "type_key": tkey,
                        "layer": layer,
                        "parent_id": parent_id,
                        "properties": props,
                    }
                )
                tier_ids[tkey].append(nid)
                idx += 1

        # Remaining nodes are application services
        tier_ids["app_basic"] = []
        while idx < n_nodes:
            nid = f"n-{idx:07d}"
            parent_id = tier_ids["container"][idx % len(tier_ids["container"])] if tier_ids.get("container") else None
            props = _build_properties(idx, "app_basic", "application", property_profile, rng)
            if tier_ids.get("vm"):
                props["host_id"] = tier_ids["vm"][idx % len(tier_ids["vm"])]
            if tier_ids.get("region"):
                props["region_id"] = tier_ids["region"][idx % len(tier_ids["region"])]
            if tier_ids.get("monitor_agent"):
                props["monitor_target_id"] = tier_ids["monitor_agent"][idx % len(tier_ids["monitor_agent"])]
            if tier_ids.get("database_basic"):
                props["calls_tag"] = f"db-svc-{idx % max(1, min(16, len(tier_ids['database_basic'])))}"
            nodes.append(
                {
                    "id": nid,
                    "name": f"app_basic-{idx:07d}",
                    "type_key": "app_basic",
                    "layer": "application",
                    "parent_id": parent_id,
                    "properties": props,
                }
            )
            tier_ids["app_basic"].append(nid)
            idx += 1

        # Build edges for infratwin_it: structural containment, hosting, app->db, proxy->app, sec->app, monitor, multi-edges
        eidx = 0
        for n in nodes:
            if eidx >= target_edges:
                break
            if n["parent_id"]:
                edges.append(_make_edge(f"e-{eidx:08d}", n["parent_id"], n["id"], "CONTAINS", eidx, property_profile))
                eidx += 1
        # Hosting & functional links
        apps = tier_ids.get("app_basic", [])
        dbs = tier_ids.get("database_basic", [])
        proxies = tier_ids.get("proxy_basic", [])
        fws = tier_ids.get("firewall_basic", [])
        vms = tier_ids.get("vm", [])
        obs = tier_ids.get("monitor_agent", [])

        for i, app_id in enumerate(apps):
            if eidx >= target_edges:
                break
            if vms:
                edges.append(_make_edge(f"e-{eidx:08d}", app_id, vms[i % len(vms)], "HOSTED_ON", eidx, property_profile))
                eidx += 1
            if dbs and eidx < target_edges:
                db_id = dbs[i % len(dbs)]
                edges.append(_make_edge(f"e-{eidx:08d}", app_id, db_id, "READS_WRITES", eidx, property_profile))
                eidx += 1
                # Intentional multi-edge (parallel CALLS_API + MONITORED_BY on a subset)
                if i % 10 == 0 and eidx < target_edges:
                    edges.append(_make_edge(f"e-{eidx:08d}", app_id, db_id, "REQUIRES", eidx, property_profile))
                    eidx += 1
            if proxies and eidx < target_edges:
                edges.append(_make_edge(f"e-{eidx:08d}", proxies[i % len(proxies)], app_id, "ROUTES_TO", eidx, property_profile))
                eidx += 1
            if fws and eidx < target_edges:
                edges.append(_make_edge(f"e-{eidx:08d}", app_id, fws[i % len(fws)], "PROTECTED_BY", eidx, property_profile))
                eidx += 1
            if obs and i % 3 == 0 and eidx < target_edges:
                edges.append(_make_edge(f"e-{eidx:08d}", app_id, obs[i % len(obs)], "MONITORED_BY", eidx, property_profile))
                eidx += 1

        # Fill remaining target_edges with cross-service calls & controlled functional cycles
        while eidx < target_edges and n_nodes > 1:
            u = rng.next_int(n_nodes)
            v = rng.next_int(n_nodes)
            if u == v:
                v = (u + 1) % n_nodes
            rel = STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)]
            edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", rel, eidx, property_profile))
            eidx += 1
    else:
        # Generic topologies (hierarchical, random, scale_free, chain, cluster, mesh)
        for i in range(n_nodes):
            tkey, layer = INFRA_COMPONENT_SPECS[i % len(INFRA_COMPONENT_SPECS)]
            parent_id = f"n-{(i - 1) // 3:07d}" if (topology == "hierarchical" and i > 0) else None
            props = _build_properties(i, tkey, layer, property_profile, rng)
            nodes.append(
                {
                    "id": f"n-{i:07d}",
                    "name": f"{tkey}-{i:07d}",
                    "type_key": tkey,
                    "layer": layer,
                    "parent_id": parent_id,
                    "properties": props,
                }
            )

        eidx = 0
        if topology == "hierarchical":
            for i in range(1, n_nodes):
                if eidx >= target_edges:
                    break
                p = (i - 1) // 3
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{p:07d}", f"n-{i:07d}", "CONTAINS", eidx, property_profile))
                eidx += 1
                if eidx < target_edges:
                    edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{p:07d}", "HOSTED_ON", eidx, property_profile))
                    eidx += 1
            while eidx < target_edges and n_nodes > 1:
                u = rng.next_int(n_nodes)
                v = max(0, u - 1 - rng.next_int(min(8, max(1, u))))
                if u == v:
                    v = (u + 1) % n_nodes
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)], eidx, property_profile))
                eidx += 1

        elif topology == "chain":
            for i in range(n_nodes - 1):
                if eidx >= target_edges:
                    break
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{i + 1:07d}", "CALLS_API", eidx, property_profile))
                eidx += 1
            step = 2
            while eidx < target_edges and n_nodes > 2:
                for i in range(n_nodes - step):
                    if eidx >= target_edges:
                        break
                    rel = "REQUIRES" if (eidx % 3 != 0) else "OPTIONAL"
                    edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{i + step:07d}", rel, eidx, property_profile))
                    eidx += 1
                step += 1
                if step >= n_nodes:
                    break

        elif topology == "mesh":
            side = max(2, int(math.isqrt(n_nodes)))
            for i in range(n_nodes):
                if eidx >= target_edges:
                    break
                r, c = divmod(i, side)
                for nr, nc in ((r, c + 1), (r + 1, c), (r + 1, c + 1)):
                    j = nr * side + nc
                    if j < n_nodes and j != i and eidx < target_edges:
                        edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{j:07d}", "CONNECTS_TO", eidx, property_profile))
                        eidx += 1
            while eidx < target_edges and n_nodes > 1:
                u = rng.next_int(n_nodes)
                v = (u + 1 + rng.next_int(min(side + 1, n_nodes - 1))) % n_nodes
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", "ROUTES_TO", eidx, property_profile))
                eidx += 1

        elif topology == "cluster":
            n_clusters = max(2, min(50, int(math.isqrt(n_nodes))))
            csize = max(1, n_nodes // n_clusters)
            for i in range(n_nodes):
                if eidx >= target_edges:
                    break
                cid = min(n_clusters - 1, i // csize)
                cstart = cid * csize
                cend = min(n_nodes, cstart + csize)
                span = max(1, cend - cstart)
                # Intra-cluster edges (85%) + inter-cluster bridge (15%)
                for _ in range(2):
                    if eidx >= target_edges:
                        break
                    tgt = cstart + rng.next_int(span)
                    if tgt == i:
                        tgt = cstart + ((i - cstart + 1) % span)
                    if tgt != i:
                        edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{tgt:07d}", "CALLS_API", eidx, property_profile))
                        eidx += 1
                if i % 5 == 0 and eidx < target_edges:
                    other_c = (cid + 1 + rng.next_int(max(1, n_clusters - 1))) % n_clusters
                    tgt = min(n_nodes - 1, other_c * csize + rng.next_int(csize))
                    if tgt != i:
                        edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{tgt:07d}", "ROUTES_TO", eidx, property_profile))
                        eidx += 1
            while eidx < target_edges and n_nodes > 1:
                u = rng.next_int(n_nodes)
                v = rng.next_int(n_nodes)
                if u == v:
                    v = (u + 1) % n_nodes
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)], eidx, property_profile))
                eidx += 1

        elif topology == "scale_free":
            # Fast Barabasi-Albert preferential attachment using repeated endpoint pool (O(E))
            degree_pool: list[int] = [0, 1] if n_nodes > 1 else [0]
            if n_nodes > 1 and target_edges > 0:
                edges.append(_make_edge(f"e-{eidx:08d}", "n-0000001", "n-0000000", "REQUIRES", eidx, property_profile))
                eidx += 1
            m_per_node = max(1, target_edges // max(1, n_nodes))
            for i in range(2, n_nodes):
                for _ in range(m_per_node):
                    if eidx >= target_edges:
                        break
                    tgt = degree_pool[rng.next_int(len(degree_pool))]
                    if tgt == i:
                        tgt = 0
                    rel = STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)]
                    edges.append(_make_edge(f"e-{eidx:08d}", f"n-{i:07d}", f"n-{tgt:07d}", rel, eidx, property_profile))
                    degree_pool.append(i)
                    degree_pool.append(tgt)
                    eidx += 1
            while eidx < target_edges and n_nodes > 1:
                u = rng.next_int(n_nodes)
                v = degree_pool[rng.next_int(len(degree_pool))]
                if u == v:
                    v = (u + 1) % n_nodes
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)], eidx, property_profile))
                eidx += 1

        else:
            # random (Erdos-Renyi directed)
            while eidx < target_edges and n_nodes > 1:
                u = rng.next_int(n_nodes)
                v = rng.next_int(n_nodes)
                if u == v:
                    v = (u + 1) % n_nodes
                rel = STANDARD_REL_POOL[eidx % len(STANDARD_REL_POOL)]
                edges.append(_make_edge(f"e-{eidx:08d}", f"n-{u:07d}", f"n-{v:07d}", rel, eidx, property_profile))
                eidx += 1

    # Select deterministic sample query nodes (hub, mid, leaf, path pairs)
    sample_node = nodes[min(len(nodes) - 1, max(0, len(nodes) // 4))]["id"]
    hub_node = nodes[0]["id"]
    tail_node = nodes[-1]["id"]
    mid_node = nodes[len(nodes) // 2]["id"]

    return {
        "project_id": pid,
        "topology": topology,
        "seed": seed,
        "property_profile": property_profile,
        "nodes": nodes,
        "edges": edges,
        "query_samples": {
            "point_node_id": sample_node,
            "hub_node_id": hub_node,
            "mid_node_id": mid_node,
            "tail_node_id": tail_node,
            "path_source_id": hub_node if topology == "chain" else mid_node,
            "path_target_id": nodes[min(len(nodes) - 1, 8)]["id"] if topology == "chain" else hub_node,
            "subgraph_roots": [hub_node, sample_node],
        },
        "state_hash": compute_graph_state_hash(nodes, edges),
    }


def generate_rule_source_dataset(
    *,
    n_nodes: int,
    property_profile: str = "medium",
    seed: int = 20261204,
) -> dict[str, Any]:
    """Generate nodes with rich rule-derivable attributes and NO explicit edge list."""
    base = generate_graph(
        n_nodes=n_nodes,
        n_edges=0,
        topology="infratwin_it",
        property_profile=property_profile,
        seed=seed,
        project_id=f"proj-rules-{n_nodes}",
    )
    rng = Xoshiro256StarStar(seed, stream_id=99000 + n_nodes)
    nodes = base["nodes"]
    n = len(nodes)
    for i, node in enumerate(nodes):
        props = node["properties"]
        if i >= 2:
            dep_a = nodes[rng.next_int(i)]["id"]
            dep_b = nodes[max(0, i - 1)]["id"]
            props["depends_on_ids"] = sorted({dep_a, dep_b})
        if i > 0 and i % 4 == 0:
            props["backup_target_id"] = nodes[i % max(1, min(10, n))]["id"]
    return {
        "project_id": base["project_id"],
        "seed": seed,
        "nodes": nodes,
        "rules": [
            {"kind": "CONTAINS", "enabled": True},
            {"kind": "HOSTED_ON", "enabled": True},
            {"kind": "LOCATED_IN", "enabled": True},
            {"kind": "MONITORED_BY", "enabled": True},
            {"kind": "BACKED_UP_BY", "enabled": True},
            {"kind": "REQUIRES", "enabled": True},
            {"kind": "CALLS_API", "enabled": True},
        ],
    }


def generate_change_stream(
    graph: dict[str, Any],
    *,
    intensity_pct: float,
    mutation_kind: str = "mixed",
    steps: int = 5,
    seed: int = 20261204,
) -> list[dict[str, Any]]:
    """Generate deterministic versioned deltas separating property_only vs topology_only vs mixed."""
    stream_id = int(hashlib.blake2b(f"{graph['project_id']}:{intensity_pct}:{mutation_kind}".encode(), digest_size=8).hexdigest(), 16)
    rng = Xoshiro256StarStar(seed, stream_id=stream_id)

    live_nodes = {n["id"]: dict(n) for n in graph["nodes"]}
    live_edges = {e["id"]: dict(e) for e in graph["edges"]}
    next_node_seq = len(live_nodes) + 1000
    next_edge_seq = len(live_edges) + 1000
    deltas: list[dict[str, Any]] = []

    for step in range(1, steps + 1):
        base_ver = step
        target_ver = step + 1
        ts_ms = 1_700_000_000_000 + step * 1000
        if intensity_pct <= 0.0 or not live_nodes:
            deltas.append(
                {
                    "delta_id": f"d-{step:04d}",
                    "base_version": base_ver,
                    "target_version": target_ver,
                    "mutation_kind": "none",
                    "timestamp_ms": ts_ms,
                    "added_nodes": [],
                    "removed_node_ids": [],
                    "updated_nodes": [],
                    "added_edges": [],
                    "removed_edge_ids": [],
                    "updated_edges": [],
                }
            )
            continue

        node_ids = sorted(live_nodes.keys())
        edge_ids = sorted(live_edges.keys())
        k_nodes = max(1, int(round(len(node_ids) * (intensity_pct / 100.0))))
        k_edges = max(1, int(round(max(1, len(edge_ids)) * (intensity_pct / 100.0))))

        added_nodes: list[dict[str, Any]] = []
        removed_node_ids: list[str] = []
        updated_nodes: list[dict[str, Any]] = []
        added_edges: list[dict[str, Any]] = []
        removed_edge_ids: list[str] = []
        updated_edges: list[dict[str, Any]] = []

        if mutation_kind in ("property_only", "mixed"):
            prop_n = k_nodes if mutation_kind == "property_only" else max(1, k_nodes // 2)
            picked = set()
            for _ in range(min(prop_n, len(node_ids))):
                nid = node_ids[rng.next_int(len(node_ids))]
                if nid in picked:
                    continue
                picked.add(nid)
                patch = {
                    "cpu_cores": int(1 + rng.next_int(64)),
                    "criticality": int(1 + rng.next_int(5)),
                    "rev_marker": f"v{target_ver}",
                }
                updated_nodes.append({"id": nid, "properties_patch": patch})
                live_nodes[nid]["properties"] = {**live_nodes[nid].get("properties", {}), **patch}

            prop_e = k_edges if mutation_kind == "property_only" else max(1, k_edges // 2)
            picked_e = set()
            for _ in range(min(prop_e, len(edge_ids))):
                eid = edge_ids[rng.next_int(len(edge_ids))]
                if eid in picked_e:
                    continue
                picked_e.add(eid)
                epatch = {"weight": int(1 + rng.next_int(20)), "rev_marker": f"v{target_ver}"}
                updated_edges.append({"id": eid, "properties_patch": epatch})
                live_edges[eid]["properties"] = {**live_edges[eid].get("properties", {}), **epatch}

        if mutation_kind in ("topology_only", "mixed"):
            topo_n = k_nodes if mutation_kind == "topology_only" else max(1, k_nodes // 2)
            n_add = max(1, topo_n // 2)
            n_rem = min(max(0, topo_n - n_add), max(0, len(node_ids) - 10))
            updated_node_set = {u["id"] for u in updated_nodes}

            # Remove nodes (avoiding already updated nodes to keep delta unambiguous)
            rem_set: set[str] = set()
            for _ in range(n_rem * 2):
                if len(rem_set) >= n_rem:
                    break
                cand = node_ids[rng.next_int(len(node_ids))]
                if cand in updated_node_set or cand in rem_set:
                    continue
                rem_set.add(cand)
            removed_node_ids = sorted(rem_set)
            for rid in removed_node_ids:
                live_nodes.pop(rid, None)
            # Clean incident edges from live_edges mirror
            incident_deleted = {eid for eid, ed in live_edges.items() if ed["source"] in rem_set or ed["target"] in rem_set}
            for eid in incident_deleted:
                live_edges.pop(eid, None)

            # Add new nodes
            for _ in range(n_add):
                nid = f"n-dyn-{next_node_seq:07d}"
                next_node_seq += 1
                tkey, layer = INFRA_COMPONENT_SPECS[next_node_seq % len(INFRA_COMPONENT_SPECS)]
                nobj = {
                    "id": nid,
                    "name": f"{tkey}-{nid}",
                    "type_key": tkey,
                    "layer": layer,
                    "parent_id": None,
                    "properties": _build_properties(next_node_seq, tkey, layer, "small", rng),
                }
                added_nodes.append(nobj)
                live_nodes[nid] = nobj

            # Remove & add edges
            cur_edge_ids = sorted(live_edges.keys())
            updated_edge_set = {u["id"] for u in updated_edges}
            topo_e = k_edges if mutation_kind == "topology_only" else max(1, k_edges // 2)
            e_add = max(1, topo_e // 2)
            e_rem = min(max(0, topo_e - e_add), max(0, len(cur_edge_ids) - 1))
            rem_e_set: set[str] = set()
            for _ in range(e_rem * 2):
                if len(rem_e_set) >= e_rem:
                    break
                cand = cur_edge_ids[rng.next_int(len(cur_edge_ids))]
                if cand in updated_edge_set or cand in rem_e_set:
                    continue
                rem_e_set.add(cand)
            removed_edge_ids = sorted(rem_e_set)
            for reid in removed_edge_ids:
                live_edges.pop(reid, None)

            cur_node_ids = sorted(live_nodes.keys())
            if len(cur_node_ids) >= 2:
                for _ in range(e_add):
                    u = cur_node_ids[rng.next_int(len(cur_node_ids))]
                    v = cur_node_ids[rng.next_int(len(cur_node_ids))]
                    if u == v:
                        v = cur_node_ids[(cur_node_ids.index(u) + 1) % len(cur_node_ids)]
                    eid = f"e-dyn-{next_edge_seq:08d}"
                    next_edge_seq += 1
                    rel = STANDARD_REL_POOL[next_edge_seq % len(STANDARD_REL_POOL)]
                    eobj = _make_edge(eid, u, v, rel, next_edge_seq, "small")
                    added_edges.append(eobj)
                    live_edges[eid] = eobj

        deltas.append(
            {
                "delta_id": f"d-{step:04d}",
                "base_version": base_ver,
                "target_version": target_ver,
                "mutation_kind": mutation_kind,
                "timestamp_ms": ts_ms,
                "added_nodes": added_nodes,
                "removed_node_ids": removed_node_ids,
                "updated_nodes": updated_nodes,
                "added_edges": added_edges,
                "removed_edge_ids": removed_edge_ids,
                "updated_edges": updated_edges,
            }
        )
    return deltas


def generate_edge_case_fixtures() -> dict[str, dict[str, Any]]:
    """Hand-verifiable boundary graphs for Section 17 correctness validation."""
    fixtures: dict[str, dict[str, Any]] = {}

    # 1. Empty graph
    fixtures["empty"] = {
        "project_id": "fixture-empty",
        "nodes": [],
        "edges": [],
        "state_hash": compute_graph_state_hash([], []),
    }

    # 2. Isolated & disconnected components
    iso_nodes = [
        {"id": "a", "name": "A", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "dmz", "criticality": 5}},
        {"id": "b", "name": "B", "type_key": "database_basic", "layer": "data", "parent_id": None, "properties": {"zone": "internal", "criticality": 5}},
        {"id": "c", "name": "C", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "internal", "criticality": 2}},
        {"id": "iso", "name": "ISO", "type_key": "server_basic", "layer": "physical", "parent_id": None, "properties": {"zone": "restricted", "criticality": 1}},
    ]
    iso_edges = [
        {"id": "e1", "source": "a", "target": "b", "rel_type": "READS_WRITES", "propagates_availability": True, "properties": {"weight": 1}},
    ]
    fixtures["disconnected_isolated"] = {
        "project_id": "fixture-disconnected",
        "nodes": iso_nodes,
        "edges": iso_edges,
        "state_hash": compute_graph_state_hash(iso_nodes, iso_edges),
    }

    # 3. Cyclic + self-loop + parallel multi-edges + equal-cost diamond shortest paths
    cyc_nodes = [
        {"id": "n0", "name": "Gateway", "type_key": "proxy_basic", "layer": "network", "parent_id": None, "properties": {"zone": "dmz", "criticality": 5}},
        {"id": "n1", "name": "App-Left", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "internal", "criticality": 4}},
        {"id": "n2", "name": "App-Right", "type_key": "app_basic", "layer": "application", "parent_id": None, "properties": {"zone": "internal", "criticality": 4}},
        {"id": "n3", "name": "DB-Primary", "type_key": "database_basic", "layer": "data", "parent_id": None, "properties": {"zone": "restricted", "criticality": 5}},
        {"id": "n4", "name": "Monitor", "type_key": "monitor_agent", "layer": "observability", "parent_id": None, "properties": {"zone": "management", "criticality": 2}},
    ]
    cyc_edges = [
        # Equal-cost diamond: n0 -> n1 -> n3 and n0 -> n2 -> n3
        {"id": "e01", "source": "n0", "target": "n1", "rel_type": "ROUTES_TO", "propagates_availability": True, "properties": {"weight": 1}},
        {"id": "e02", "source": "n0", "target": "n2", "rel_type": "ROUTES_TO", "propagates_availability": True, "properties": {"weight": 1}},
        {"id": "e13a", "source": "n1", "target": "n3", "rel_type": "READS_WRITES", "propagates_availability": True, "properties": {"weight": 1}},
        # Parallel multi-edge between n1 and n3!
        {"id": "e13b", "source": "n1", "target": "n3", "rel_type": "REQUIRES", "propagates_availability": True, "properties": {"weight": 2}},
        {"id": "e23", "source": "n2", "target": "n3", "rel_type": "CALLS_API", "propagates_availability": True, "properties": {"weight": 1}},
        # Cycle: n3 -> n1 (forms cycle n1 <-> n3) and self-loop n2 -> n2
        {"id": "e31", "source": "n3", "target": "n1", "rel_type": "CALLS_API", "propagates_availability": True, "properties": {"weight": 1}},
        {"id": "e22", "source": "n2", "target": "n2", "rel_type": "OPTIONAL", "propagates_availability": False, "properties": {"weight": 1}},
        # Non-propagating edge: n3 -> n4 MONITORED_BY
        {"id": "e34", "source": "n3", "target": "n4", "rel_type": "MONITORED_BY", "propagates_availability": False, "properties": {"weight": 1}},
    ]
    fixtures["cyclic_multiedge_diamond"] = {
        "project_id": "fixture-cyclic-diamond",
        "nodes": cyc_nodes,
        "edges": cyc_edges,
        "state_hash": compute_graph_state_hash(cyc_nodes, cyc_edges),
    }

    return fixtures


def materialize_datasets(output_dir: Path, sizes: list[str] | None = None, seed: int = 20261204) -> dict[str, Any]:
    """Generate and persist deterministic JSON datasets + manifest with SHA-256 checksums."""
    output_dir.mkdir(parents=True, exist_ok=True)
    selected_sizes = sizes or ["XS", "S", "M"]
    manifest: dict[str, Any] = {"seed": seed, "datasets": {}}

    # Core infratwin_it across selected sizes
    for sz in selected_sizes:
        n_nodes, n_edges = SIZE_SPECS[sz]
        g = generate_graph(n_nodes=n_nodes, n_edges=n_edges, topology="infratwin_it", seed=seed, project_id=f"infratwin-{sz}")
        fname = f"infratwin_it_{sz}.json"
        p = output_dir / fname
        raw = json.dumps(g, separators=(",", ":"))
        p.write_text(raw, encoding="utf-8")
        manifest["datasets"][f"infratwin_it_{sz}"] = {
            "file": fname,
            "nodes": len(g["nodes"]),
            "edges": len(g["edges"]),
            "bytes": len(raw.encode("utf-8")),
            "state_hash": g["state_hash"],
            "file_sha256": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
        }

    # All 7 topologies at S (1k/3k) for topology cross-comparison
    for topo in ("hierarchical", "random", "scale_free", "chain", "cluster", "mesh"):
        g = generate_graph(n_nodes=1000, n_edges=3000, topology=topo, seed=seed, project_id=f"topo-{topo}-S")
        fname = f"{topo}_S.json"
        p = output_dir / fname
        raw = json.dumps(g, separators=(",", ":"))
        p.write_text(raw, encoding="utf-8")
        manifest["datasets"][f"{topo}_S"] = {
            "file": fname,
            "nodes": len(g["nodes"]),
            "edges": len(g["edges"]),
            "bytes": len(raw.encode("utf-8")),
            "state_hash": g["state_hash"],
            "file_sha256": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
        }

    # Edge-case fixtures
    fixtures = generate_edge_case_fixtures()
    fp = output_dir / "edge_case_fixtures.json"
    raw_f = json.dumps(fixtures, indent=2)
    fp.write_text(raw_f, encoding="utf-8")
    manifest["fixtures_file"] = "edge_case_fixtures.json"

    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Generate deterministic benchmark datasets.")
    parser.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "datasets"))
    parser.add_argument("--sizes", nargs="+", default=["XS", "S", "M"])
    parser.add_argument("--seed", type=int, default=20261204)
    args = parser.parse_args()
    m = materialize_datasets(Path(args.out), sizes=args.sizes, seed=args.seed)
    print(json.dumps({k: v["nodes"] for k, v in m["datasets"].items()}, indent=2))
