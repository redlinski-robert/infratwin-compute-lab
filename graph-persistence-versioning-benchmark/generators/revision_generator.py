"""Deterministic revision-history, state-delta, and domain-event generator for GRAPH-BENCH-02.

Supports all 11 realistic infrastructure evolution scenarios:
- add_components, remove_components, update_properties, change_dependencies,
  migrate_environment, update_resources, mass_refactor, gradual_growth,
  hot_element_churn, single_prop_large_object, noop_revision, and mixed_realistic.

Produces BOTH:
1. Canonical state-level deltas (for P04 differential, P05 incremental, P07/P08/P09/P12 checkpoints+deltas)
2. Explicit domain events (ADD_NODE, UPDATE_NODE, DELETE_NODE, ADD_EDGE, UPDATE_EDGE,
   DELETE_EDGE, UPDATE_PROPERTY) for P06 append-only event log (strictly separating
   state-based incremental snapshots from domain event sourcing).
"""
from __future__ import annotations

import copy
import hashlib
from dataclasses import dataclass
from typing import Any

from contracts.canonical import (
    compute_graph_state_hash,
    normalize_edge,
    normalize_node,
)
from generators.infra_generator import (
    ENVIRONMENTS,
    INFRA_COMPONENT_CATALOG,
    REGIONS,
    REL_TYPE_POOL,
    Xoshiro256StarStar,
    build_infra_properties,
    make_infra_edge,
)

CHANGE_SCENARIOS: tuple[str, ...] = (
    "mixed_realistic",
    "add_components",
    "remove_components",
    "update_properties",
    "change_dependencies",
    "migrate_environment",
    "update_resources",
    "mass_refactor",
    "gradual_growth",
    "hot_element_churn",
    "single_prop_large_object",
    "noop_revision",
)


@dataclass(frozen=True)
class RevisionStep:
    """Single deterministic transition from revision (r-1) to r."""

    revision: int
    base_revision: int
    scenario: str
    change_pct: float
    is_noop: bool
    timestamp_ms: int
    delta: dict[str, Any]
    events: list[dict[str, Any]]
    expected_state_hash: str
    node_count: int
    edge_count: int


def compute_state_delta(
    prev_nodes: dict[str, dict[str, Any]],
    prev_edges: dict[str, dict[str, Any]],
    next_nodes: dict[str, dict[str, Any]],
    next_edges: dict[str, dict[str, Any]],
    *,
    base_revision: int,
    target_revision: int,
) -> dict[str, Any]:
    """Compute minimal deterministic state diff between two canonical graph states."""
    prev_nids = set(prev_nodes.keys())
    next_nids = set(next_nodes.keys())
    removed_node_ids = sorted(prev_nids - next_nids)
    added_nodes = [copy.deepcopy(next_nodes[nid]) for nid in sorted(next_nids - prev_nids)]
    updated_nodes: list[dict[str, Any]] = []

    for nid in sorted(prev_nids & next_nids):
        pn = prev_nodes[nid]
        nn = next_nodes[nid]
        if pn == nn:
            continue
        rec: dict[str, Any] = {"id": nid}
        for field in ("name", "type_key", "layer", "parent_id"):
            if pn[field] != nn[field]:
                rec[field] = nn[field]
        p_props = pn["properties"]
        n_props = nn["properties"]
        if p_props != n_props:
            set_props = {k: n_props[k] for k in n_props if k not in p_props or p_props[k] != n_props[k]}
            del_props = sorted(k for k in p_props if k not in n_props)
            if set_props:
                rec["properties_set"] = copy.deepcopy(set_props)
            if del_props:
                rec["properties_unset"] = del_props
        updated_nodes.append(rec)

    prev_eids = set(prev_edges.keys())
    next_eids = set(next_edges.keys())
    removed_edge_ids = sorted(prev_eids - next_eids)
    added_edges = [copy.deepcopy(next_edges[eid]) for eid in sorted(next_eids - prev_eids)]
    updated_edges: list[dict[str, Any]] = []

    for eid in sorted(prev_eids & next_eids):
        pe = prev_edges[eid]
        ne = next_edges[eid]
        if pe == ne:
            continue
        rec = {"id": eid}
        for field in ("source", "target", "rel_type", "propagates_availability"):
            if pe[field] != ne[field]:
                rec[field] = ne[field]
        p_props = pe["properties"]
        n_props = ne["properties"]
        if p_props != n_props:
            set_props = {k: n_props[k] for k in n_props if k not in p_props or p_props[k] != n_props[k]}
            del_props = sorted(k for k in p_props if k not in n_props)
            if set_props:
                rec["properties_set"] = copy.deepcopy(set_props)
            if del_props:
                rec["properties_unset"] = del_props
        updated_edges.append(rec)

    is_noop = not (
        added_nodes or removed_node_ids or updated_nodes or added_edges or removed_edge_ids or updated_edges
    )
    return {
        "base_revision": base_revision,
        "target_revision": target_revision,
        "is_noop": is_noop,
        "added_nodes": added_nodes,
        "removed_node_ids": removed_node_ids,
        "updated_nodes": updated_nodes,
        "added_edges": added_edges,
        "removed_edge_ids": removed_edge_ids,
        "updated_edges": updated_edges,
    }


def apply_delta_to_state(
    nodes: dict[str, dict[str, Any]],
    edges: dict[str, dict[str, Any]],
    delta: dict[str, Any],
) -> None:
    """Apply a canonical state delta in-place onto `(nodes, edges)` maps.

    Ordering handles multi-step differential diffs safely: surviving edges rewired
    away from a deleted node onto a surviving/added node are updated BEFORE removed
    nodes cascade-delete any remaining incident edges.
    """
    if delta.get("is_noop"):
        return
    # 1. Remove explicitly deleted edges
    for eid in delta.get("removed_edge_ids") or ():
        edges.pop(eid, None)

    # 2. Add new nodes (disjoint from removed_node_ids)
    for raw_n in delta.get("added_nodes") or ():
        n = normalize_node(copy.deepcopy(raw_n))
        nodes[n["id"]] = n

    # 3. Update surviving nodes
    for upd in delta.get("updated_nodes") or ():
        nid = upd["id"]
        cur = nodes.get(nid)
        if cur is None:
            continue
        for field in ("name", "type_key", "layer", "parent_id"):
            if field in upd:
                cur[field] = upd[field]
        if "properties_set" in upd:
            cur["properties"].update(copy.deepcopy(upd["properties_set"]))
        if "properties_unset" in upd:
            for k in upd["properties_unset"]:
                cur["properties"].pop(k, None)

    # 4. Update surviving edges BEFORE node-removal cascade (preserves rewired edges whose old endpoint is deleted)
    for eupd in delta.get("updated_edges") or ():
        eid = eupd["id"]
        cur_e = edges.get(eid)
        if cur_e is None:
            continue
        for field in ("source", "target", "rel_type", "propagates_availability"):
            if field in eupd:
                cur_e[field] = eupd[field]
        if "properties_set" in eupd:
            cur_e["properties"].update(copy.deepcopy(eupd["properties_set"]))
        if "properties_unset" in eupd:
            for k in eupd["properties_unset"]:
                cur_e["properties"].pop(k, None)

    # 5. Remove deleted nodes and any remaining incident edges
    rem_nodes = set(delta.get("removed_node_ids") or ())
    if rem_nodes:
        for nid in rem_nodes:
            nodes.pop(nid, None)
        for eid in [eid for eid, e in edges.items() if e["source"] in rem_nodes or e["target"] in rem_nodes]:
            edges.pop(eid, None)

    # 6. Add new edges
    for raw_e in delta.get("added_edges") or ():
        e = normalize_edge(copy.deepcopy(raw_e))
        if e["source"] in nodes and e["target"] in nodes:
            edges[e["id"]] = e


def delta_to_domain_events(graph_id: str, revision: int, delta: dict[str, Any]) -> list[dict[str, Any]]:
    """Translate a canonical state delta into fine-grained append-only domain events."""
    events: list[dict[str, Any]] = []
    seq = 0

    def _emit(event_type: str, entity_kind: str, entity_id: str, payload: dict[str, Any]) -> None:
        nonlocal seq
        seq += 1
        events.append(
            {
                "event_id": f"{graph_id}:r{revision}:{seq:06d}",
                "event_order": seq,
                "event_type": event_type,
                "entity_kind": entity_kind,
                "entity_id": entity_id,
                "payload": payload,
            }
        )

    for eid in delta.get("removed_edge_ids") or ():
        _emit("DELETE_EDGE", "edge", eid, {"id": eid})
    for nid in delta.get("removed_node_ids") or ():
        _emit("DELETE_NODE", "node", nid, {"id": nid})
    for n in delta.get("added_nodes") or ():
        _emit("ADD_NODE", "node", n["id"], copy.deepcopy(n))
    for upd in delta.get("updated_nodes") or ():
        nid = upd["id"]
        structural = {k: upd[k] for k in ("name", "type_key", "layer", "parent_id") if k in upd}
        if structural:
            _emit("UPDATE_NODE", "node", nid, structural)
        for k, v in sorted((upd.get("properties_set") or {}).items()):
            _emit("UPDATE_PROPERTY", "node", nid, {"op": "set", "key": k, "value": copy.deepcopy(v)})
        for k in upd.get("properties_unset") or ():
            _emit("UPDATE_PROPERTY", "node", nid, {"op": "unset", "key": k})
    for e in delta.get("added_edges") or ():
        _emit("ADD_EDGE", "edge", e["id"], copy.deepcopy(e))
    for eupd in delta.get("updated_edges") or ():
        eid = eupd["id"]
        structural = {k: eupd[k] for k in ("source", "target", "rel_type", "propagates_availability") if k in eupd}
        if structural:
            _emit("UPDATE_EDGE", "edge", eid, structural)
        for k, v in sorted((eupd.get("properties_set") or {}).items()):
            _emit("UPDATE_PROPERTY", "edge", eid, {"op": "set", "key": k, "value": copy.deepcopy(v)})
        for k in eupd.get("properties_unset") or ():
            _emit("UPDATE_PROPERTY", "edge", eid, {"op": "unset", "key": k})
    return events


def apply_events_to_state(
    nodes: dict[str, dict[str, Any]],
    edges: dict[str, dict[str, Any]],
    events: list[dict[str, Any]],
) -> None:
    """Replay domain events sequentially onto `(nodes, edges)` maps."""
    for ev in events:
        et = ev["event_type"]
        kind = ev["entity_kind"]
        eid = ev["entity_id"]
        pl = ev["payload"]
        if et == "ADD_NODE":
            n = normalize_node(copy.deepcopy(pl))
            nodes[n["id"]] = n
        elif et == "UPDATE_NODE":
            cur = nodes.get(eid)
            if cur is not None:
                for f in ("name", "type_key", "layer", "parent_id"):
                    if f in pl:
                        cur[f] = pl[f]
        elif et == "DELETE_NODE":
            nodes.pop(eid, None)
            for edge_id in [k for k, e in edges.items() if e["source"] == eid or e["target"] == eid]:
                edges.pop(edge_id, None)
        elif et == "ADD_EDGE":
            e = normalize_edge(copy.deepcopy(pl))
            if e["source"] in nodes and e["target"] in nodes:
                edges[e["id"]] = e
        elif et == "UPDATE_EDGE":
            cur_e = edges.get(eid)
            if cur_e is not None:
                for f in ("source", "target", "rel_type", "propagates_availability"):
                    if f in pl:
                        cur_e[f] = pl[f]
        elif et == "DELETE_EDGE":
            edges.pop(eid, None)
        elif et == "UPDATE_PROPERTY":
            target_map = nodes if kind == "node" else edges
            cur_obj = target_map.get(eid)
            if cur_obj is not None:
                if pl.get("op") == "unset":
                    cur_obj["properties"].pop(pl["key"], None)
                else:
                    cur_obj["properties"][pl["key"]] = copy.deepcopy(pl["value"])


def generate_revision_history(
    initial_graph: dict[str, Any],
    *,
    num_revisions: int,
    change_pct: float = 5.0,
    scenario: str = "mixed_realistic",
    seed: int = 20261207,
    include_states: bool = False,
) -> tuple[list[RevisionStep], list[dict[str, Any]] | None]:
    """Generate `num_revisions - 1` deterministic transitions starting from revision 1.

    Returns `(steps, optional_full_states)` where revision 1 is `initial_graph` and
    steps cover revisions `2..num_revisions`.
    """
    if scenario not in CHANGE_SCENARIOS:
        raise ValueError(f"Unknown change scenario '{scenario}'. Valid: {CHANGE_SCENARIOS}")

    gid = initial_graph["graph_id"]
    prop_profile = initial_graph.get("property_profile", "medium")
    stream_seed = int(
        hashlib.blake2b(
            f"revhist:{gid}:{num_revisions}:{change_pct}:{scenario}".encode("utf-8"),
            digest_size=8,
        ).hexdigest(),
        16,
    )
    rng = Xoshiro256StarStar(seed, stream_id=stream_seed)

    live_nodes = {n["id"]: normalize_node(copy.deepcopy(n)) for n in initial_graph["nodes"]}
    live_edges = {e["id"]: normalize_edge(copy.deepcopy(e)) for e in initial_graph["edges"]}
    next_n_seq = len(live_nodes) + 1000
    next_e_seq = len(live_edges) + 1000

    # Hot subset for hot_element_churn (top 5% of initial nodes, min 3)
    initial_nids = sorted(live_nodes.keys())
    hot_pool = initial_nids[: max(1, min(len(initial_nids), max(3, len(initial_nids) // 20)))]

    steps: list[RevisionStep] = []
    full_states: list[dict[str, Any]] | None = None
    if include_states:
        full_states = [
            {
                "revision": 1,
                "nodes": [copy.deepcopy(n) for n in sorted(live_nodes.values(), key=lambda x: x["id"])],
                "edges": [copy.deepcopy(e) for e in sorted(live_edges.values(), key=lambda x: x["id"])],
                "state_hash": compute_graph_state_hash(list(live_nodes.values()), list(live_edges.values())),
            }
        ]

    base_ts_ms = 1_760_000_000_000  # deterministic synthetic epoch for point-in-time queries

    for rev in range(2, num_revisions + 1):
        ts_ms = base_ts_ms + (rev - 1) * 60_000  # 1 minute spacing
        prev_nodes = copy.deepcopy(live_nodes)
        prev_edges = copy.deepcopy(live_edges)

        # Pick effective scenario for this step
        step_scen = scenario
        if scenario == "mixed_realistic":
            if change_pct <= 0.0:
                step_scen = "noop_revision"
            else:
                r = rev % 12
                if r == 0:
                    step_scen = "noop_revision"
                elif r in (1, 2, 5, 8):
                    step_scen = "update_properties"
                elif r in (3, 9):
                    step_scen = "update_resources"
                elif r == 4:
                    step_scen = "add_components"
                elif r == 6:
                    step_scen = "change_dependencies"
                elif r == 7:
                    step_scen = "hot_element_churn"
                elif r == 10:
                    step_scen = "migrate_environment"
                else:
                    step_scen = "remove_components"

        nids = sorted(live_nodes.keys())
        eids = sorted(live_edges.keys())
        eff_pct = 0.0 if step_scen == "noop_revision" else max(0.0, float(change_pct))
        k_nodes = 0 if (eff_pct <= 0.0 or not nids) else max(1, int(round(len(nids) * (eff_pct / 100.0))))
        k_edges = 0 if (eff_pct <= 0.0 or not eids) else max(1, int(round(len(eids) * (eff_pct / 100.0))))

        if step_scen == "noop_revision" or (k_nodes == 0 and k_edges == 0):
            pass  # Zero semantic change!

        elif step_scen == "update_properties":
            for _ in range(k_nodes):
                nid = nids[rng.next_int(len(nids))]
                p = live_nodes[nid]["properties"]
                p["criticality"] = int((rng.next_int(5)) + 1)
                p["rev_tag"] = f"r{rev}"
            for _ in range(min(k_edges, len(eids))):
                eid = eids[rng.next_int(len(eids))]
                live_edges[eid]["properties"]["weight"] = int(1 + rng.next_int(20))

        elif step_scen == "single_prop_large_object":
            for _ in range(k_nodes):
                nid = nids[rng.next_int(len(nids))]
                live_nodes[nid]["properties"]["criticality"] = int((rng.next_int(5)) + 1)

        elif step_scen == "update_resources":
            for _ in range(k_nodes):
                nid = nids[rng.next_int(len(nids))]
                p = live_nodes[nid]["properties"]
                p["cpu_cores"] = int(2 + rng.next_int(64))
                p["memory_gb"] = int(4 * (1 + rng.next_int(32)))
                if "monthly_cost_pln" in p:
                    p["monthly_cost_pln"] = int(p["cpu_cores"] * 45 + p["memory_gb"] * 12)

        elif step_scen == "hot_element_churn":
            active_hot = [nid for nid in hot_pool if nid in live_nodes] or nids[: min(5, len(nids))]
            for _ in range(min(max(1, k_nodes), len(active_hot))):
                nid = active_hot[rng.next_int(len(active_hot))]
                live_nodes[nid]["properties"]["cpu_cores"] = int(1 + rng.next_int(64))
                live_nodes[nid]["properties"]["hot_rev"] = rev

        elif step_scen == "migrate_environment":
            target_env = ENVIRONMENTS[rev % len(ENVIRONMENTS)]
            target_reg = REGIONS[rev % len(REGIONS)]
            for _ in range(k_nodes):
                nid = nids[rng.next_int(len(nids))]
                live_nodes[nid]["properties"]["env"] = target_env
                live_nodes[nid]["properties"]["region"] = target_reg

        elif step_scen == "change_dependencies":
            if len(nids) >= 2:
                for _ in range(min(k_edges, len(eids))):
                    eid = eids[rng.next_int(len(eids))]
                    e = live_edges[eid]
                    new_tgt = nids[rng.next_int(len(nids))]
                    if new_tgt != e["source"]:
                        e["target"] = new_tgt
                        new_rt = REL_TYPE_POOL[rng.next_int(len(REL_TYPE_POOL))]
                        e["rel_type"] = new_rt
                        e["properties"]["rewired_at"] = rev

        elif step_scen in ("add_components", "gradual_growth"):
            add_n = max(1, k_nodes)
            new_nids: list[str] = []
            for _ in range(add_n):
                nid = f"n-add-{next_n_seq:07d}"
                next_n_seq += 1
                tkey, layer, cost = INFRA_COMPONENT_CATALOG[next_n_seq % len(INFRA_COMPONENT_CATALOG)]
                props = build_infra_properties(next_n_seq, tkey, layer, cost, prop_profile, rng)
                live_nodes[nid] = normalize_node(
                    {
                        "id": nid,
                        "name": f"{tkey}-{nid}",
                        "type_key": tkey,
                        "layer": layer,
                        "parent_id": None,
                        "properties": props,
                    }
                )
                new_nids.append(nid)
            all_nids = sorted(live_nodes.keys())
            if len(all_nids) >= 2:
                for nid in new_nids:
                    for _ in range(2):
                        tgt = all_nids[rng.next_int(len(all_nids))]
                        if tgt == nid:
                            tgt = all_nids[0] if all_nids[0] != nid else all_nids[-1]
                        eid = f"e-add-{next_e_seq:08d}"
                        next_e_seq += 1
                        live_edges[eid] = make_infra_edge(
                            eid, nid, tgt, REL_TYPE_POOL[next_e_seq % len(REL_TYPE_POOL)], next_e_seq, prop_profile
                        )

        elif step_scen == "remove_components":
            # Never shrink graph below 15 nodes so downstream queries remain valid
            max_rem = max(0, len(nids) - 15)
            n_rem = min(k_nodes, max_rem)
            rem_set: set[str] = set()
            for _ in range(n_rem * 3):
                if len(rem_set) >= n_rem:
                    break
                cand = nids[rng.next_int(len(nids))]
                rem_set.add(cand)
            for rid in rem_set:
                live_nodes.pop(rid, None)
            if rem_set:
                for eid in [k for k, e in live_edges.items() if e["source"] in rem_set or e["target"] in rem_set]:
                    live_edges.pop(eid, None)
                # Clear dangling parent_id pointers to preserve referential integrity
                for n in live_nodes.values():
                    if n["parent_id"] in rem_set:
                        n["parent_id"] = None

        elif step_scen == "mass_refactor":
            # Simultaneous bulk remove + add + property rewrite (25-50% subsystem rebuild)
            n_rem = min(max(1, k_nodes // 2), max(0, len(nids) - 15))
            rem_set = set()
            for _ in range(n_rem * 3):
                if len(rem_set) >= n_rem:
                    break
                rem_set.add(nids[rng.next_int(len(nids))])
            for rid in rem_set:
                live_nodes.pop(rid, None)
            for eid in [k for k, e in live_edges.items() if e["source"] in rem_set or e["target"] in rem_set]:
                live_edges.pop(eid, None)
            for n in live_nodes.values():
                if n["parent_id"] in rem_set:
                    n["parent_id"] = None
            for _ in range(max(1, k_nodes // 2)):
                nid = f"n-ref-{next_n_seq:07d}"
                next_n_seq += 1
                tkey, layer, cost = INFRA_COMPONENT_CATALOG[next_n_seq % len(INFRA_COMPONENT_CATALOG)]
                live_nodes[nid] = normalize_node(
                    {
                        "id": nid,
                        "name": f"{tkey}-{nid}",
                        "type_key": tkey,
                        "layer": layer,
                        "parent_id": None,
                        "properties": build_infra_properties(next_n_seq, tkey, layer, cost, prop_profile, rng),
                    }
                )
            cur_nids = sorted(live_nodes.keys())
            if len(cur_nids) >= 2:
                for _ in range(max(1, k_edges)):
                    u = cur_nids[rng.next_int(len(cur_nids))]
                    v = cur_nids[rng.next_int(len(cur_nids))]
                    if u == v:
                        v = cur_nids[(cur_nids.index(u) + 1) % len(cur_nids)]
                    eid = f"e-ref-{next_e_seq:08d}"
                    next_e_seq += 1
                    live_edges[eid] = make_infra_edge(
                        eid, u, v, REL_TYPE_POOL[next_e_seq % len(REL_TYPE_POOL)], next_e_seq, prop_profile
                    )
            for _ in range(max(1, k_nodes // 3)):
                nid = cur_nids[rng.next_int(len(cur_nids))]
                live_nodes[nid]["properties"]["refactored_rev"] = rev

        delta = compute_state_delta(
            prev_nodes, prev_edges, live_nodes, live_edges, base_revision=rev - 1, target_revision=rev
        )
        events = delta_to_domain_events(gid, rev, delta)
        sh = compute_graph_state_hash(list(live_nodes.values()), list(live_edges.values()))
        steps.append(
            RevisionStep(
                revision=rev,
                base_revision=rev - 1,
                scenario=step_scen,
                change_pct=eff_pct,
                is_noop=bool(delta["is_noop"]),
                timestamp_ms=ts_ms,
                delta=delta,
                events=events,
                expected_state_hash=sh,
                node_count=len(live_nodes),
                edge_count=len(live_edges),
            )
        )
        if full_states is not None:
            full_states.append(
                {
                    "revision": rev,
                    "nodes": [copy.deepcopy(n) for n in sorted(live_nodes.values(), key=lambda x: x["id"])],
                    "edges": [copy.deepcopy(e) for e in sorted(live_edges.values(), key=lambda x: x["id"])],
                    "state_hash": sh,
                }
            )

    return steps, full_states
