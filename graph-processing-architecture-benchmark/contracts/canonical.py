"""Technology-neutral canonical graph contract, normalization, and state hashing.

All four implementations (Python Native, C# Native, Python+Neo4j, C#+Neo4j) and the
independent reference oracle compute byte-identical canonical representations and
SHA-256 state hashes using the exact rules specified here.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any

CONTRACT_VERSION = "1.0.0"

# Canonical InfraTwin relationship types aligned with infratwin-studio relationship_contracts.py
AVAILABILITY_PROPAGATING_REL_TYPES: frozenset[str] = frozenset({
    "CONTAINS",
    "PART_OF",
    "HOSTED_ON",
    "DEPLOYED_ON",
    "POWERED_BY",
    "COOLED_BY",
    "REQUIRES",
    "CALLS_API",
    "CONNECTS_TO",
    "ROUTES_TO",
    "READS_FROM",
    "WRITES_TO",
    "READS_WRITES",
    "AUTHENTICATES_VIA",
})

NON_PROPAGATING_REL_TYPES: frozenset[str] = frozenset({
    "LOCATED_IN",
    "BELONGS_TO_ZONE",
    "INSTANCE_OF",
    "OPTIONAL",
    "STARTS_AFTER",
    "SHARES_RESOURCE_WITH",
    "REPLICATES_TO",
    "FAILOVER_TO",
    "BACKED_UP_BY",
    "PROTECTED_BY",
    "MONITORED_BY",
    "MANAGED_BY",
})

ALL_REL_TYPES: tuple[str, ...] = tuple(sorted(AVAILABILITY_PROPAGATING_REL_TYPES | NON_PROPAGATING_REL_TYPES))

INFRA_LAYERS: tuple[str, ...] = (
    "physical",
    "virtual",
    "network",
    "application",
    "data",
    "security",
    "observability",
)


def canonical_json_bytes(obj: Any) -> bytes:
    """Serialize an arbitrary JSON-compatible structure into deterministic UTF-8 bytes."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def normalize_node(node: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(node["id"]),
        "name": str(node.get("name", node["id"])),
        "type_key": str(node.get("type_key", "generic")),
        "layer": str(node.get("layer", "application")),
        "parent_id": None if node.get("parent_id") is None else str(node["parent_id"]),
        "properties": dict(node.get("properties") or {}),
    }


def normalize_edge(edge: dict[str, Any]) -> dict[str, Any]:
    rel_type = str(edge["rel_type"])
    prop_avail = edge.get("propagates_availability")
    if prop_avail is None:
        prop_avail = rel_type in AVAILABILITY_PROPAGATING_REL_TYPES
    return {
        "id": str(edge["id"]),
        "source": str(edge["source"]),
        "target": str(edge["target"]),
        "rel_type": rel_type,
        "propagates_availability": bool(prop_avail),
        "properties": dict(edge.get("properties") or {}),
    }


def compute_graph_state_hash(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> str:
    """Compute a deterministic SHA-256 digest of graph topology and properties.

    Must match C# GraphContract.ComputeStateHash identically:
    sorted nodes by id (id|name|type_key|layer|parent_id|sorted_props_json)
    + sorted edges by id (id|source|target|rel_type|propagates|sorted_props_json).
    """
    h = hashlib.sha256()
    norm_nodes = sorted((normalize_node(n) for n in nodes), key=lambda x: x["id"])
    norm_edges = sorted((normalize_edge(e) for e in edges), key=lambda x: x["id"])
    h.update(f"N:{len(norm_nodes)}\n".encode("utf-8"))
    for n in norm_nodes:
        props_s = json.dumps(n["properties"], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        parent_s = "" if n["parent_id"] is None else n["parent_id"]
        line = f"{n['id']}|{n['name']}|{n['type_key']}|{n['layer']}|{parent_s}|{props_s}\n"
        h.update(line.encode("utf-8"))
    h.update(f"E:{len(norm_edges)}\n".encode("utf-8"))
    for e in norm_edges:
        props_s = json.dumps(e["properties"], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        pa = "1" if e["propagates_availability"] else "0"
        line = f"{e['id']}|{e['source']}|{e['target']}|{e['rel_type']}|{pa}|{props_s}\n"
        h.update(line.encode("utf-8"))
    return h.hexdigest()


def derive_edges_from_rules(nodes: list[dict[str, Any]], rules: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Derive deterministic edges strictly from node properties and declarative rules.

    Default InfraTwin rule set derives:
    1. CONTAINS: parent_id -> node.id
    2. HOSTED_ON: node.id -> properties['host_id']
    3. LOCATED_IN: node.id -> properties['region_id']
    4. MONITORED_BY: node.id -> properties['monitor_target_id']
    5. BACKED_UP_BY: node.id -> properties['backup_target_id']
    6. REQUIRES: node.id -> each id in properties['depends_on_ids']
    7. CALLS_API: node.id -> nodes whose properties['service_tag'] matches properties['calls_tag'] (capped)
    """
    node_ids = {str(n["id"]) for n in nodes}
    by_service_tag: dict[str, list[str]] = {}
    for n in sorted(nodes, key=lambda x: str(x["id"])):
        props = n.get("properties") or {}
        tag = props.get("service_tag")
        if isinstance(tag, str) and tag:
            by_service_tag.setdefault(tag, []).append(str(n["id"]))

    enabled = None
    if rules:
        enabled = {str(r.get("kind", "")).upper() for r in rules if r.get("enabled", True)}

    def _want(kind: str) -> bool:
        return enabled is None or kind in enabled

    derived: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str]] = set()

    def _add(src: str, tgt: str, rel_type: str, rule_name: str) -> None:
        if src == tgt or src not in node_ids or tgt not in node_ids:
            return
        k = (src, tgt, rel_type)
        if k in seen_keys:
            return
        seen_keys.add(k)
        eid = f"rule:{rel_type}:{src}->{tgt}"
        derived.append(
            {
                "id": eid,
                "source": src,
                "target": tgt,
                "rel_type": rel_type,
                "propagates_availability": rel_type in AVAILABILITY_PROPAGATING_REL_TYPES,
                "properties": {"derived_by": rule_name},
            }
        )

    for n in sorted(nodes, key=lambda x: str(x["id"])):
        nid = str(n["id"])
        props = n.get("properties") or {}
        parent_id = n.get("parent_id")
        if _want("CONTAINS") and isinstance(parent_id, str) and parent_id:
            _add(parent_id, nid, "CONTAINS", "parent_containment")
        host_id = props.get("host_id")
        if _want("HOSTED_ON") and isinstance(host_id, str) and host_id:
            _add(nid, host_id, "HOSTED_ON", "host_placement")
        region_id = props.get("region_id")
        if _want("LOCATED_IN") and isinstance(region_id, str) and region_id:
            _add(nid, region_id, "LOCATED_IN", "region_location")
        mon_id = props.get("monitor_target_id")
        if _want("MONITORED_BY") and isinstance(mon_id, str) and mon_id:
            _add(nid, mon_id, "MONITORED_BY", "monitoring_binding")
        bkp_id = props.get("backup_target_id")
        if _want("BACKED_UP_BY") and isinstance(bkp_id, str) and bkp_id:
            _add(nid, bkp_id, "BACKED_UP_BY", "backup_policy")
        dep_ids = props.get("depends_on_ids")
        if _want("REQUIRES") and isinstance(dep_ids, list):
            for did in dep_ids:
                if isinstance(did, str) and did:
                    _add(nid, did, "REQUIRES", "explicit_dependency")
        calls_tag = props.get("calls_tag")
        if _want("CALLS_API") and isinstance(calls_tag, str) and calls_tag:
            for tgt in by_service_tag.get(calls_tag, ())[:3]:
                _add(nid, tgt, "CALLS_API", "service_tag_match")

    derived.sort(key=lambda e: e["id"])
    return derived
