"""Variant A: Initial PoC Python Baseline (reads unmodified Proof-of-Concept prototype at infratwin-studio@828f2b6).

Directly invokes real `app.domain.sim_engine` classes (`SimulationWorldState`,
`PropagationEngine`, `SimulationEngine`, `DependencyGroupSpec`, `TransitionRule`,
`evaluate_condition`, `extract_bounded_attack_paths`) via read-only sys.path import
to measure the initial Proof-of-Concept baseline cost prior to algorithmic refinement on identical canonical JSON Schema inputs.
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import sys
from collections import defaultdict, deque
from decimal import Decimal
from pathlib import Path
from typing import Any

_DEFAULT_STUDIO_BACKEND = Path(__file__).resolve().parents[3] / "infratwin-studio" / "backend"
STUDIO_BACKEND = Path(os.environ.get("INFRATWIN_STUDIO_BACKEND", str(_DEFAULT_STUDIO_BACKEND)))
STUDIO_AVAILABLE = STUDIO_BACKEND.is_dir()

if STUDIO_AVAILABLE and str(STUDIO_BACKEND) not in sys.path:
    sys.path.insert(0, str(STUDIO_BACKEND))

if STUDIO_AVAILABLE:
    from app.domain.semantics.component_state import (  # type: ignore[import-not-found]
        AvailabilityState,
        ComponentState,
        SecurityState,
        StateDimension,
    )
    from app.domain.semantics.quantities import QuantityValue  # type: ignore[import-not-found]
    from app.domain.semantics.relationship_contracts import EventClass  # type: ignore[import-not-found]
    from app.domain.semantics.unknown_logic import TriState  # type: ignore[import-not-found]
    from app.domain.sim_engine.ast_dsl import (  # type: ignore[import-not-found]
        AllCondition,
        AnyCondition,
        ArithBinaryExpr,
        CompareCondition,
        ConstCondition,
        ControlActiveCondition,
        ControlRecord,
        FieldRefExpr,
        LiteralScalarExpr,
        NotCondition,
        evaluate_condition,
    )
    from app.domain.sim_engine.conflicts import ConflictPolicy  # type: ignore[import-not-found]
    from app.domain.sim_engine.effects import (  # type: ignore[import-not-found]
        ComponentSnapshot,
        RelationshipSnapshot,
        SetDimensionEffect,
        SimulationWorldState,
    )
    from app.domain.sim_engine.events import (  # type: ignore[import-not-found]
        SimulationEngine,
        SimulationEvent,
        SimulationMode,
    )
    from app.domain.sim_engine.propagation import (  # type: ignore[import-not-found]
        PropagationEngine,
        extract_bounded_attack_paths,
    )
    from app.domain.sim_engine.resilience import (  # type: ignore[import-not-found]
        DependencyGroupSpec,
        DependencyOperator,
    )
    from app.domain.sim_engine.rules import (  # type: ignore[import-not-found]
        RuleApplicability,
        SecondaryEventTemplate,
        TransitionRule,
    )

from poc.engine_variant_b import (
    AVAIL_RANK,
    NON_PROPAGATING_REL,
    SEC_RANK,
    _deterministic_split,
    _state_digest,
)

ENGINE_VERSION = "0.1.0-studio-828f2b6"
IMPL_ID = "python-current-sim-engine"

_AVAIL_TO_STUDIO = (
    {
        "OPERATIONAL": AvailabilityState.OPERATIONAL,
        "DEGRADED": AvailabilityState.DEGRADED,
        "UNAVAILABLE": AvailabilityState.UNAVAILABLE,
        "UNKNOWN": AvailabilityState.UNKNOWN,
    }
    if STUDIO_AVAILABLE
    else {}
)
_STUDIO_TO_AVAIL = (
    {
        AvailabilityState.OPERATIONAL: "OPERATIONAL",
        AvailabilityState.DEGRADED: "DEGRADED",
        AvailabilityState.UNAVAILABLE: "UNAVAILABLE",
        AvailabilityState.RECOVERING: "DEGRADED",
        AvailabilityState.UNKNOWN: "UNKNOWN",
        AvailabilityState.NOT_APPLICABLE: "OPERATIONAL",
    }
    if STUDIO_AVAILABLE
    else {}
)
_SEC_TO_STUDIO = (
    {
        "CLEAN": SecurityState.TRUSTED,
        "EXPOSED": SecurityState.POTENTIALLY_COMPROMISED,
        "COMPROMISED": SecurityState.COMPROMISED,
        "UNKNOWN": SecurityState.UNKNOWN,
    }
    if STUDIO_AVAILABLE
    else {}
)
_STUDIO_TO_SEC = (
    {
        SecurityState.TRUSTED: "CLEAN",
        SecurityState.POTENTIALLY_COMPROMISED: "EXPOSED",
        SecurityState.COMPROMISED: "COMPROMISED",
        SecurityState.ISOLATED: "CLEAN",
        SecurityState.UNKNOWN: "UNKNOWN",
        SecurityState.NOT_APPLICABLE: "CLEAN",
    }
    if STUDIO_AVAILABLE
    else {}
)
_OP_MAP = (
    {
        "AND": DependencyOperator.AND,
        "OR": DependencyOperator.OR,
        "K_OF_N": DependencyOperator.K_OF_N,
        "QUORUM": DependencyOperator.QUORUM,
    }
    if STUDIO_AVAILABLE
    else {}
)
_CMP_MAP = {"eq": "eq", "neq": "ne", "gt": "gt", "gte": "gte", "lt": "lt", "lte": "lte"}


def _canon_avail(st: AvailabilityState) -> str:
    return _STUDIO_TO_AVAIL.get(st, "UNKNOWN")


def _canon_sec(st: SecurityState) -> str:
    return _STUDIO_TO_SEC.get(st, "UNKNOWN")


def _to_studio_world(payload: dict[str, Any]) -> tuple[SimulationWorldState, list[DependencyGroupSpec]]:
    """Build real `infratwin-studio` Pydantic SimulationWorldState & DependencyGroupSpecs."""
    comp_snaps: dict[str, ComponentSnapshot] = {}
    for c in payload["snapshot"]["components"]:
        controls = {
            ctrl: ControlRecord(
                control_id=ctrl,
                active=TriState.TRUE,
                mode="block",
                scope="component",
            )
            for ctrl in c.get("blocking_controls", ())
        }
        st = ComponentState(
            component_uid=c["uid"],
            type_key=c["type_key"],
            availability=_AVAIL_TO_STUDIO[c["state"]["availability"]],
            security=_SEC_TO_STUDIO[c["state"]["security"]],
        )
        comp_snaps[c["uid"]] = ComponentSnapshot(
            state=st,
            properties=c.get("properties", {}),
            controls=controls,
        )

    rels: list[RelationshipSnapshot] = []
    dep_grp_map: dict[tuple[str, str], tuple[str, int | None, list[str]]] = {}
    for r in payload["snapshot"]["relationships"]:
        rels.append(
            RelationshipSnapshot(
                relationship_id=r["id"],
                source_uid=r["source_uid"],
                target_uid=r["target_uid"],
                type_key=r["type_key"],
                properties={},
            )
        )
        if r.get("dependency_group") and r["type_key"] not in NON_PROPAGATING_REL:
            k = (r["source_uid"], r["dependency_group"])
            if k not in dep_grp_map:
                dep_grp_map[k] = (r.get("dependency_op") or "AND", r.get("k_required"), [r["target_uid"]])
            else:
                dep_grp_map[k][2].append(r["target_uid"])

    world = SimulationWorldState(components=comp_snaps, relationships=tuple(rels))
    dep_specs: list[DependencyGroupSpec] = []
    for (src_uid, grp_id), (op_str, k_req, tgts) in sorted(dep_grp_map.items()):
        members = tuple(sorted(set(tgts)))
        op_enum = _OP_MAP.get(op_str, DependencyOperator.AND)
        if op_enum == DependencyOperator.K_OF_N:
            k_val = max(1, min(k_req or 1, len(members)))
            dep_specs.append(
                DependencyGroupSpec(
                    group_id=grp_id,
                    consumer_uid=src_uid,
                    operator=op_enum,
                    member_uids=members,
                    k=k_val,
                )
            )
        else:
            dep_specs.append(
                DependencyGroupSpec(
                    group_id=grp_id,
                    consumer_uid=src_uid,
                    operator=op_enum,
                    member_uids=members,
                )
            )
    return world, dep_specs


def _to_studio_val(expr: dict[str, Any]):
    op = expr["op"]
    if op == "const":
        val = expr["value"]
        if isinstance(val, str):
            try:
                return LiteralScalarExpr(value=Decimal(val), value_type="decimal")
            except Exception:
                return LiteralScalarExpr(value=val)
        return LiteralScalarExpr(value=val)
    if op in ("add", "sub", "mul", "div"):
        return ArithBinaryExpr(
            op=op,
            left=_to_studio_val(expr["left"]),
            right=_to_studio_val(expr["right"]),
        )
    if "path" in expr and expr["path"]:
        return FieldRefExpr(path=expr["path"])
    return LiteralScalarExpr(value=expr.get("value"))


def _normalize_studio_literal(path: str, val: Any) -> Any:
    if path == "component.state.availability" and isinstance(val, str) and val in _AVAIL_TO_STUDIO:
        return _AVAIL_TO_STUDIO[val].value
    if path == "component.state.security" and isinstance(val, str) and val in _SEC_TO_STUDIO:
        return _SEC_TO_STUDIO[val].value
    return val


def _to_studio_cond(expr: dict[str, Any]):
    op = expr["op"]
    if op == "const":
        v = expr["value"]
        if v is True:
            return ConstCondition(value=TriState.TRUE)
        if v is False:
            return ConstCondition(value=TriState.FALSE)
        return ConstCondition(value=TriState.UNKNOWN)
    if op == "has_control":
        return ControlActiveCondition(control_id=str(expr["value"]), required_mode="block")
    if op == "not":
        return NotCondition(child=_to_studio_cond(expr["left"]))
    if op == "and":
        return AllCondition(children=tuple(_to_studio_cond(a) for a in expr["args"]))
    if op == "or":
        return AnyCondition(children=tuple(_to_studio_cond(a) for a in expr["args"]))
    if op in _CMP_MAP:
        cmp_op = _CMP_MAP[op]
        if expr.get("path"):
            lit = _normalize_studio_literal(expr["path"], expr.get("value"))
            return CompareCondition(
                op=cmp_op,
                left=FieldRefExpr(path=expr["path"]),
                right=LiteralScalarExpr(value=lit),
            )
        return CompareCondition(
            op=cmp_op,
            left=_to_studio_val(expr["left"]),
            right=_to_studio_val(expr["right"]),
        )
    return ConstCondition(value=TriState.TRUE)


def _wrap(payload: dict[str, Any], *, completeness: str, state_digest: str, summary: dict[str, Any]) -> dict[str, Any]:
    snap = payload["snapshot"]
    cfg = payload["config"]
    return {
        "contract_version": payload["contract_version"],
        "engine_version": ENGINE_VERSION,
        "execution_implementation_id": IMPL_ID,
        "model_version": snap.get("model_version", "1.0.0"),
        "input_snapshot_id": snap["snapshot_id"],
        "rules_version": "1.0.0",
        "parameters": {p["name"]: p["value"] for p in payload.get("parameters", [])},
        "computation_method": f"studio_sim_engine_{payload['operation']}",
        "limits": cfg["limits"],
        "probabilistic_config": cfg.get("probabilistic_config", {"mode": "disabled"}),
        "completeness_status": completeness,
        "validation_info": {"schema_valid": True, "engine": IMPL_ID, "studio_commit": "828f2b6"},
        "state_digest": state_digest,
        "summary": summary,
        "trace": [],
        "errors": [],
    }


def _run_graph_build_and_traverse_studio(payload: dict[str, Any]) -> dict[str, Any]:
    world, _ = _to_studio_world(payload)
    # Uses real SimulationWorldState.outgoing_relationships() (O(E) scan per node!)
    uids = sorted(world.components.keys())
    entries = []
    for scn in payload.get("scenarios", []):
        entries.extend(u for u in scn.get("entry_uids", []) if u in world.components)
    if not entries and uids:
        entries = [uids[0]]
    entries = sorted(set(entries))

    visited: set[str] = set(entries)
    q = deque((e, 0) for e in entries)
    max_depth = 0
    edge_traversals = 0
    while q:
        cur, d = q.popleft()
        if d > max_depth:
            max_depth = d
        for rel in world.outgoing_relationships(cur):
            edge_traversals += 1
            if rel.target_uid not in visited:
                visited.add(rel.target_uid)
                q.append((rel.target_uid, d + 1))

    avail = [AVAIL_RANK[_canon_avail(world.components[u].state.availability)] for u in uids]
    sec = [SEC_RANK[_canon_sec(world.components[u].state.security)] for u in uids]
    return _wrap(
        payload,
        completeness="complete",
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "nodes": len(uids),
            "edges": len(world.relationships),
            "reached_count": len(visited),
            "max_bfs_depth": max_depth,
            "edge_traversals": edge_traversals,
        },
    )


def _run_failure_propagation_studio(payload: dict[str, Any]) -> dict[str, Any]:
    world, dep_specs = _to_studio_world(payload)
    triggers = [
        ev["target_uid"]
        for ev in payload.get("initial_events", [])
        if not ev.get("cancelled") and ev["event_type"] == "availability_loss" and ev["target_uid"] in world.components
    ]
    if triggers:
        seeded = {}
        for t_uid in triggers:
            snap = world.components[t_uid]
            new_st = snap.state.model_copy(update={"availability": AvailabilityState.UNAVAILABLE})
            seeded[t_uid] = snap.model_copy(update={"state": new_st})
        world = world.with_components(seeded)
    engine = PropagationEngine(
        max_steps=min(payload["config"]["limits"]["max_steps"], 500),
        max_events=min(payload["config"]["limits"]["max_events"], 100_000),
    )
    res = engine.propagate(
        world,
        event_class=EventClass.AVAILABILITY_LOSS,
        initial_trigger_uids=triggers,
        dependency_groups=dep_specs,
    )
    uids = sorted(res.final_world.components.keys())
    avail = [AVAIL_RANK[_canon_avail(res.final_world.components[u].state.availability)] for u in uids]
    sec = [SEC_RANK[_canon_sec(res.final_world.components[u].state.security)] for u in uids]
    term = res.termination_status.value
    comp_status = "complete" if term == "FIXED_POINT" else ("incomplete" if term == "OSCILLATION_DETECTED" else "limit_reached")
    return _wrap(
        payload,
        completeness=comp_status,
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "nodes": len(uids),
            "unavailable_count": sum(1 for v in avail if v == 2),
            "degraded_count": sum(1 for v in avail if v == 1),
            "operational_count": sum(1 for v in avail if v == 0),
            "steps_executed": res.steps_executed,
            "events_processed": res.events_processed,
            "termination_status": term,
        },
    )


def _run_des_events_studio(payload: dict[str, Any]) -> dict[str, Any]:
    world, _ = _to_studio_world(payload)
    rules: list[TransitionRule] = []
    for r in payload.get("rules", []):
        effects = []
        followups = []
        for eff in r["effects"]:
            if eff["dimension"] == "availability":
                effects.append(
                    SetDimensionEffect(
                        dimension=StateDimension.AVAILABILITY,
                        value=_AVAIL_TO_STUDIO[eff["value"]].value,
                    )
                )
            elif eff["dimension"] == "security":
                effects.append(
                    SetDimensionEffect(
                        dimension=StateDimension.SECURITY,
                        value=_SEC_TO_STUDIO[eff["value"]].value,
                    )
                )
            if eff.get("emit_event_type"):
                d_ms = eff.get("delay_ms", 0)
                followups.append(
                    SecondaryEventTemplate(
                        event_type=eff["emit_event_type"],
                        target_mode="same_component",
                        delay=QuantityValue(value=Decimal(d_ms), unit="ms") if d_ms else None,
                        priority=r["priority"],
                    )
                )
        app = RuleApplicability(type_keys=(r["target_type_key"],)) if r.get("target_type_key") else RuleApplicability()
        rules.append(
            TransitionRule(
                rule_id=r["rule_id"],
                version=r["version"],
                trigger_event_types=(r["event_type"],),
                applicability=app,
                priority=r["priority"],
                preconditions=_to_studio_cond(r["condition"]),
                direct_effects=tuple(effects),
                secondary_events=tuple(followups),
            )
        )

    events = [
        SimulationEvent(
            event_id=ev["event_id"],
            event_type=ev["event_type"],
            target_component_uid=ev["target_uid"],
            occurred_at_ms=Decimal(ev["occurred_at_ms"]),
            delay_ms=Decimal(ev.get("delay_ms", 0)),
            priority=ev["priority"],
        )
        for ev in payload.get("initial_events", [])
        if not ev.get("cancelled")
    ]
    lim = payload["config"]["limits"]
    eng = SimulationEngine(
        conflict_policy=ConflictPolicy.MOST_SEVERE_WINS,
        max_events=min(lim["max_events"], 100_000),
    )
    res = eng.run(world, rules, events, mode=SimulationMode.DISCRETE_TIME)
    uids = sorted(res.final_world.components.keys())
    avail = [AVAIL_RANK[_canon_avail(res.final_world.components[u].state.availability)] for u in uids]
    sec = [SEC_RANK[_canon_sec(res.final_world.components[u].state.security)] for u in uids]
    return _wrap(
        payload,
        completeness="complete",
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "events_processed": res.processed_event_count,
            "waves_executed": len(res.trace),
            "unavailable_final": sum(1 for v in avail if v == 2),
            "degraded_final": sum(1 for v in avail if v == 1),
        },
    )


def _run_security_scenarios_studio(payload: dict[str, Any]) -> dict[str, Any]:
    world, _ = _to_studio_world(payload)
    scn = payload["scenarios"][0]
    lim = payload["config"]["limits"]
    adj: dict[str, list[tuple[str, str, str, dict[str, Any]]]] = defaultdict(list)
    for rel in world.relationships:
        adj[rel.source_uid].append((rel.target_uid, rel.relationship_id, rel.type_key, rel.properties))
    paths = extract_bounded_attack_paths(
        entries=scn.get("entry_uids", []),
        crown_jewels=set(scn.get("target_uids", [])),
        adjacency=adj,
        max_depth=lim["max_depth"],
        max_paths=lim["max_paths"],
        max_expansions=lim["max_steps"],
    )
    uids = sorted(world.components.keys())
    avail = [AVAIL_RANK[_canon_avail(world.components[u].state.availability)] for u in uids]
    sec = [SEC_RANK[_canon_sec(world.components[u].state.security)] for u in uids]
    return _wrap(
        payload,
        completeness="complete",
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "paths_found": len(paths),
            "nodes": len(uids),
        },
    )


def _run_rule_ast_studio(payload: dict[str, Any]) -> dict[str, Any]:
    world, _ = _to_studio_world(payload)
    conds = [(r["rule_id"], _to_studio_cond(r["condition"])) for r in payload.get("rules", [])]
    t_cnt = f_cnt = u_cnt = 0
    for uid in sorted(world.components.keys()):
        # Mirrors actual sim_engine behavior: build_eval_context() called per rule evaluation!
        for _, cond in conds:
            ctx = world.build_eval_context(uid)
            ev = evaluate_condition(cond, ctx)
            if ev.truth == TriState.TRUE:
                t_cnt += 1
            elif ev.truth == TriState.FALSE:
                f_cnt += 1
            else:
                u_cnt += 1
    uids = sorted(world.components.keys())
    avail = [AVAIL_RANK[_canon_avail(world.components[u].state.availability)] for u in uids]
    sec = [SEC_RANK[_canon_sec(world.components[u].state.security)] for u in uids]
    return _wrap(
        payload,
        completeness="complete",
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "components_evaluated": len(uids),
            "rules_evaluated": len(conds),
            "true_count": t_cnt,
            "false_count": f_cnt,
            "unknown_count": u_cnt,
        },
    )


def _run_population_baseline_python(payload: dict[str, Any]) -> dict[str, Any]:
    """Unoptimized Pydantic/deepcopy-style Python baseline for cohort sim (not yet in studio)."""
    pop = payload["populations"][0]
    ratios = [Decimal(s["ratio_decimal"]) for s in pop["split_ratios"]]
    cohorts = [copy.deepcopy(c) for c in sorted(pop["cohorts"], key=lambda x: x["cohort_id"]) if c["size"] > 0]
    max_cohorts = payload["config"]["limits"]["max_cohorts"]
    peak = len(cohorts)
    completeness = "complete"
    steps_done = 0
    for _ in range(pop["steps"]):
        if len(cohorts) > max_cohorts:
            completeness = "limit_reached"
            break
        steps_done += 1
        nxt = []
        for c in cohorts:
            if c["state"] in ("ABANDONED", "INACTIVE") or c["retry_count"] >= 5:
                nxt.append(copy.deepcopy(c))
                continue
            parts = _deterministic_split(c["size"], ratios)
            for idx, ps in enumerate(parts):
                if ps == 0:
                    continue
                sp = pop["split_ratios"][idx]
                nc = copy.deepcopy(c)
                nc["state"] = sp["next_state"]
                nc["retry_count"] += sp.get("delta_retry", 0)
                nc["wait_ms"] += sp.get("delta_wait_ms", 0)
                nc["size"] = ps
                nxt.append(nc)
        if pop.get("enable_merge", True):
            merged: dict[str, dict[str, Any]] = {}
            for c in nxt:
                k = json.dumps(
                    {"p": c["profile_id"], "s": c["state"], "r": c["retry_count"], "w": c["wait_ms"]},
                    sort_keys=True,
                )
                if k in merged:
                    merged[k]["size"] += c["size"]
                else:
                    merged[k] = copy.deepcopy(c)
            cohorts = sorted(
                merged.values(),
                key=lambda x: (x["profile_id"], x["state"], x["retry_count"], x["wait_ms"]),
            )
        else:
            cohorts = nxt
        peak = max(peak, len(cohorts))
        if len(cohorts) > max_cohorts:
            completeness = "limit_reached"
            break

    h = hashlib.sha256()
    state_totals: dict[str, int] = defaultdict(int)
    final_sum = 0
    for c in cohorts:
        state_totals[c["state"]] += c["size"]
        final_sum += c["size"]
        h.update(f"{c['profile_id']}:{c['state']}:{c['retry_count']}:{c['wait_ms']}:{c['size']};".encode("utf-8"))

    return _wrap(
        payload,
        completeness=completeness,
        state_digest=h.hexdigest(),
        summary={
            "total_participants": final_sum,
            "conservation_ok": final_sum == pop["total_count"],
            "steps_executed": steps_done,
            "final_cohorts": len(cohorts),
            "peak_cohorts": peak,
            "state_totals": dict(sorted(state_totals.items())),
        },
    )


def execute(payload: dict[str, Any]) -> dict[str, Any]:
    op = payload["operation"]
    if op == "population_cohorts":
        return _run_population_baseline_python(payload)
    if not STUDIO_AVAILABLE:
        raise RuntimeError(
            f"infratwin-studio backend not found at '{STUDIO_BACKEND}'. "
            "Mount infratwin-studio/backend read-only and set INFRATWIN_STUDIO_BACKEND to benchmark Variant A."
        )
    if op == "graph_build_and_traverse":
        return _run_graph_build_and_traverse_studio(payload)
    if op == "failure_propagation":
        return _run_failure_propagation_studio(payload)
    if op == "des_events":
        return _run_des_events_studio(payload)
    if op == "security_scenarios":
        return _run_security_scenarios_studio(payload)
    if op == "rule_ast_eval":
        return _run_rule_ast_studio(payload)
    raise ValueError(f"Unsupported Variant A operation: {op!r}")
