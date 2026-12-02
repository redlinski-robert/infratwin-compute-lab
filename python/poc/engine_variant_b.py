"""Variant B: Refined Python Candidate (INFRA-362 / SIM-PERF-01).

Production-engineered Python candidate replacing the initial PoC prototype's unindexed structures:
- Integer-indexed CSR/adjacency lists (zero O(E) relationship scans)
- Flat mutable working state arrays with delta rollback (zero deepcopy / Pydantic churn)
- Event-type & target-type rule indexing + pre-compiled safe AST closures (zero eval/exec)
- Incremental 64-bit SplitMix64 Zobrist state digest + exact vector confirmation for cycles/oscillation
- Exact Decimal arithmetic (ROUND_HALF_EVEN) and Kleene 3-valued logic (TRUE/FALSE/UNKNOWN)
- Deterministic cohort split with largest-remainder conservation & strict equivalence-key merge
"""
from __future__ import annotations

import hashlib
import heapq
import time
from collections import defaultdict, deque
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
from typing import Any, Callable

ENGINE_VERSION = "1.0.0-poc"
IMPL_ID = "python-optimized"

AVAIL_RANK = {"OPERATIONAL": 0, "DEGRADED": 1, "UNAVAILABLE": 2, "UNKNOWN": 3}
AVAIL_NAME = ("OPERATIONAL", "DEGRADED", "UNAVAILABLE", "UNKNOWN")
SEC_RANK = {"CLEAN": 0, "EXPOSED": 1, "COMPROMISED": 2, "UNKNOWN": 3}
SEC_NAME = ("CLEAN", "EXPOSED", "COMPROMISED", "UNKNOWN")

KIND_RANK = {"revert_effects": 0, "apply_delayed_effects": 1, "domain": 2}
NON_PROPAGATING_REL = frozenset({"MONITORED_BY", "BELONGS_TO_ZONE", "PROTECTED_BY", "BACKED_UP_BY", "OPTIONAL"})

MASK64 = (1 << 64) - 1


def _mix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & MASK64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & MASK64
    return (x ^ (x >> 31)) & MASK64


def _tri_and(a: str, b: str) -> str:
    if a == "FALSE" or b == "FALSE":
        return "FALSE"
    if a == "TRUE" and b == "TRUE":
        return "TRUE"
    return "UNKNOWN"


def _tri_or(a: str, b: str) -> str:
    if a == "TRUE" or b == "TRUE":
        return "TRUE"
    if a == "FALSE" and b == "FALSE":
        return "FALSE"
    return "UNKNOWN"


def _tri_not(a: str) -> str:
    if a == "TRUE":
        return "FALSE"
    if a == "FALSE":
        return "TRUE"
    return "UNKNOWN"


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        d = Decimal(str(val))
    except (InvalidOperation, ValueError):
        return None
    if not d.is_finite():
        raise ValueError(f"Non-finite numeric value rejected: {val!r}")
    return d


def _resolve_path(comp: dict[str, Any], avail_name: str, sec_name: str, path: str) -> Any:
    if path == "component.state.availability":
        return avail_name
    if path == "component.state.security":
        return sec_name
    if path == "component.type_key":
        return comp["type_key"]
    if path == "component.uid":
        return comp["uid"]
    if path.startswith("component.properties."):
        return comp.get("properties", {}).get(path[21:])
    if path.startswith("component.quantities."):
        q = comp.get("quantities", {}).get(path[21:])
        if not q or q.get("presence") in ("unknown", "null", "not_applicable", "not_calculated", "disabled"):
            return None
        return q.get("decimal_value")
    return None


def _eval_value(expr: dict[str, Any], comp: dict[str, Any], avail_name: str, sec_name: str, depth: int = 0) -> Any:
    if depth > 12:
        raise ValueError("AST depth limit exceeded (max 12)")
    op = expr["op"]
    if op == "const":
        return expr.get("value")
    if op in ("add", "sub", "mul", "div"):
        lv = _to_decimal(_eval_value(expr["left"], comp, avail_name, sec_name, depth + 1))
        rv = _to_decimal(_eval_value(expr["right"], comp, avail_name, sec_name, depth + 1))
        if lv is None or rv is None:
            return None
        if op == "add":
            return (lv + rv).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
        if op == "sub":
            return (lv - rv).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
        if op == "mul":
            return (lv * rv).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
        if rv == 0:
            raise ValueError("Division by zero in AST expression")
        return (lv / rv).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
    raise ValueError(f"Unsupported value AST op: {op!r}")


def _compile_condition(expr: dict[str, Any], depth: int = 0) -> Callable[[dict[str, Any], str, str, frozenset[str]], str]:
    """Compile declarative AST into safe closure (zero eval/exec, static depth <= 12, zero input mutation)."""
    if depth > 12:
        raise ValueError("AST depth limit exceeded (max 12)")
    op = expr["op"]
    if op == "const":
        val = expr.get("value")
        tri = "TRUE" if val is True else ("FALSE" if val is False else "UNKNOWN")
        return lambda c, a, s, cs: tri
    if op == "has_control":
        ctrl = str(expr["value"])
        return lambda c, a, s, cs: "TRUE" if ctrl in cs else "FALSE"
    if op == "not":
        sub = _compile_condition(expr["left"], depth + 1)
        return lambda c, a, s, cs: _tri_not(sub(c, a, s, cs))
    if op == "and":
        subs = tuple(_compile_condition(arg, depth + 1) for arg in expr.get("args", []))
        def _eval_and(c: dict[str, Any], a: str, s: str, cs: frozenset[str]) -> str:
            acc = "TRUE"
            for fn in subs:
                acc = _tri_and(acc, fn(c, a, s, cs))
                if acc == "FALSE":
                    return "FALSE"
            return acc
        return _eval_and
    if op == "or":
        subs = tuple(_compile_condition(arg, depth + 1) for arg in expr.get("args", []))
        def _eval_or(c: dict[str, Any], a: str, s: str, cs: frozenset[str]) -> str:
            acc = "FALSE"
            for fn in subs:
                acc = _tri_or(acc, fn(c, a, s, cs))
                if acc == "TRUE":
                    return "TRUE"
            return acc
        return _eval_or
    if op in ("eq", "neq", "gt", "gte", "lt", "lte", "in"):
        has_path = "path" in expr and expr["path"] is not None
        path = expr.get("path")
        raw_val = expr.get("value")
        left_expr = expr.get("left")
        right_expr = expr.get("right")
        # Pre-compute constant decimal when possible
        rhs_dec = _to_decimal(raw_val) if (has_path and op in ("gt", "gte", "lt", "lte")) else None

        def _eval_cmp(c: dict[str, Any], a: str, s: str, cs: frozenset[str]) -> str:
            if has_path:
                lv = _resolve_path(c, a, s, path)
                rv = raw_val
            else:
                lv = _eval_value(left_expr, c, a, s, depth + 1)
                rv = _eval_value(right_expr, c, a, s, depth + 1)
            if lv is None or rv is None:
                return "UNKNOWN"
            if op == "eq":
                return "TRUE" if str(lv) == str(rv) else "FALSE"
            if op == "neq":
                return "TRUE" if str(lv) != str(rv) else "FALSE"
            if op == "in":
                return "TRUE" if lv in rv else "FALSE"
            ld = _to_decimal(lv)
            rd = rhs_dec if (has_path and rhs_dec is not None) else _to_decimal(rv)
            if ld is None or rd is None:
                return "UNKNOWN"
            if op == "gt":
                return "TRUE" if ld > rd else "FALSE"
            if op == "gte":
                return "TRUE" if ld >= rd else "FALSE"
            if op == "lt":
                return "TRUE" if ld < rd else "FALSE"
            return "TRUE" if ld <= rd else "FALSE"

        return _eval_cmp
    raise ValueError(f"Unsupported AST operator: {op!r}")


def _state_digest(uids: list[str], avail: list[int], sec: list[int]) -> str:
    """Canonical SHA-256 digest of sorted (uid, avail_code, sec_code) - bit-exact in Python & C#."""
    h = hashlib.sha256()
    for i, uid in enumerate(uids):
        h.update(f"{uid}:{avail[i]}:{sec[i]};".encode("utf-8"))
    return h.hexdigest()


def _wrap_result(
    payload: dict[str, Any],
    *,
    completeness: str,
    state_digest: str,
    summary: dict[str, Any],
    trace: list[dict[str, Any]] | None = None,
    errors: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    snap = payload["snapshot"]
    cfg = payload["config"]
    mdl = payload.get("model") or {"model_id": "unknown", "version": "1.0.0", "method": "deterministic"}
    return {
        "contract_version": payload["contract_version"],
        "engine_version": ENGINE_VERSION,
        "execution_implementation_id": IMPL_ID,
        "model_version": snap.get("model_version", "1.0.0"),
        "input_snapshot_id": snap["snapshot_id"],
        "rules_version": "1.0.0",
        "parameters": {p["name"]: p["value"] for p in payload.get("parameters", [])},
        "computation_method": f"deterministic_{payload['operation']}",
        "limits": cfg["limits"],
        "probabilistic_config": cfg.get("probabilistic_config", {"mode": "disabled"}),
        "completeness_status": completeness,
        "validation_info": {"schema_valid": True, "engine": IMPL_ID},
        "state_digest": state_digest,
        "summary": summary,
        "trace": trace or [],
        "errors": errors or [],
    }


def _build_indexed_graph(payload: dict[str, Any]):
    comps_sorted = sorted(payload["snapshot"]["components"], key=lambda c: c["uid"])
    n = len(comps_sorted)
    uids = [c["uid"] for c in comps_sorted]
    uid_to_idx = {uid: i for i, uid in enumerate(uids)}
    avail = [AVAIL_RANK[c["state"]["availability"]] for c in comps_sorted]
    sec = [SEC_RANK[c["state"]["security"]] for c in comps_sorted]

    out_adj: list[list[int]] = [[] for _ in range(n)]
    rev_avail_dependents: list[list[int]] = [[] for _ in range(n)]
    # Per dependent node: list of (op, k_req, tuple_of_target_indices)
    dep_groups_raw: list[dict[str, tuple[str, int, list[int]]]] = [{} for _ in range(n)]
    and_targets: list[list[int]] = [[] for _ in range(n)]
    lat_adj: list[list[int]] = [[] for _ in range(n)]

    rels_sorted = sorted(
        payload["snapshot"]["relationships"],
        key=lambda r: (r["source_uid"], r["target_uid"], r["type_key"], r["id"]),
    )
    for r in rels_sorted:
        su = uid_to_idx.get(r["source_uid"])
        tu = uid_to_idx.get(r["target_uid"])
        if su is None or tu is None:
            continue
        out_adj[su].append(tu)
        tkey = r["type_key"]
        prop_avail = r.get("propagates_availability")
        if prop_avail is None:
            prop_avail = tkey not in NON_PROPAGATING_REL
        if prop_avail and tkey not in NON_PROPAGATING_REL:
            rev_avail_dependents[tu].append(su)
            grp = r.get("dependency_group")
            op = r.get("dependency_op") or "AND"
            if grp:
                entry = dep_groups_raw[su].get(grp)
                if entry is None:
                    dep_groups_raw[su][grp] = (op, r.get("k_required") or 1, [tu])
                else:
                    entry[2].append(tu)
            else:
                and_targets[su].append(tu)

        prop_lat = r.get("propagates_lateral")
        if prop_lat is None:
            prop_lat = tkey not in NON_PROPAGATING_REL
        if prop_lat and tkey not in NON_PROPAGATING_REL:
            lat_adj[su].append(tu)

    # Deduplicate & keep canonical sorted order
    for i in range(n):
        if len(out_adj[i]) > 1:
            out_adj[i] = sorted(set(out_adj[i]))
        if len(rev_avail_dependents[i]) > 1:
            rev_avail_dependents[i] = sorted(set(rev_avail_dependents[i]))
        if len(and_targets[i]) > 1:
            and_targets[i] = sorted(set(and_targets[i]))
        if len(lat_adj[i]) > 1:
            lat_adj[i] = sorted(set(lat_adj[i]))

    dep_groups: list[list[tuple[str, int, list[int]]]] = [
        [(op, k, sorted(set(tgts))) for _, (op, k, tgts) in sorted(g.items())]
        for g in dep_groups_raw
    ]
    return comps_sorted, uids, uid_to_idx, avail, sec, out_adj, rev_avail_dependents, and_targets, dep_groups, lat_adj


def _run_graph_build_and_traverse(payload: dict[str, Any]) -> dict[str, Any]:
    comps, uids, uid_to_idx, avail, sec, out_adj, _, _, _, _ = _build_indexed_graph(payload)
    n = len(uids)
    # Canonical BFS from entry_uids
    entries = []
    for scn in payload.get("scenarios", []):
        for u in scn.get("entry_uids", []):
            if u in uid_to_idx:
                entries.append(uid_to_idx[u])
    if not entries and n > 0:
        entries = [0]
    entries = sorted(set(entries))

    visited = bytearray(n)
    q = deque()
    max_depth = 0
    edge_traversals = 0
    for e in entries:
        visited[e] = 1
        q.append((e, 0))
    reached = 0
    while q:
        cur, d = q.popleft()
        reached += 1
        if d > max_depth:
            max_depth = d
        for nxt in out_adj[cur]:
            edge_traversals += 1
            if not visited[nxt]:
                visited[nxt] = 1
                q.append((nxt, d + 1))

    digest = _state_digest(uids, avail, sec)
    return _wrap_result(
        payload,
        completeness="complete",
        state_digest=digest,
        summary={
            "nodes": n,
            "edges": len(payload["snapshot"]["relationships"]),
            "reached_count": reached,
            "max_bfs_depth": max_depth,
            "edge_traversals": edge_traversals,
        },
    )


def _run_failure_propagation(payload: dict[str, Any]) -> dict[str, Any]:
    _, uids, uid_to_idx, avail, sec, _, rev_deps, and_targets, dep_groups, _ = _build_indexed_graph(payload)
    n = len(uids)
    limits = payload["config"]["limits"]
    max_steps = limits["max_steps"]

    # Seed initial availability_loss events
    frontier: set[int] = set()
    for ev in sorted(payload.get("initial_events", []), key=lambda e: (e["occurred_at_ms"], e["event_id"])):
        if ev.get("cancelled"):
            continue
        idx = uid_to_idx.get(ev["target_uid"])
        if idx is not None and ev["event_type"] == "availability_loss":
            avail[idx] = 2  # UNAVAILABLE
            frontier.add(idx)

    # Incremental Zobrist hash over (idx, avail_val) for O(changed) oscillation check
    zobrist = 0
    for i in range(n):
        zobrist ^= _mix64((i << 3) | avail[i])
    seen_hashes: dict[int, list[tuple[int, ...]]] = {zobrist: [tuple(avail)]}

    steps = 0
    events_processed = len(frontier)
    termination = "FIXED_POINT"
    completeness = "complete"

    while frontier:
        if steps >= max_steps:
            termination = "STEP_LIMIT_REACHED"
            completeness = "limit_reached"
            break
        steps += 1
        # Candidate dependents of nodes that changed in the previous wave
        candidates: set[int] = set()
        for src in frontier:
            for dep in rev_deps[src]:
                candidates.add(dep)

        next_frontier: set[int] = set()
        for u in sorted(candidates):
            old_val = avail[u]
            if old_val == 2:  # already UNAVAILABLE
                continue
            new_val = old_val
            # 1. Plain AND targets: any UNAVAILABLE target -> UNAVAILABLE; any DEGRADED -> DEGRADED
            for t in and_targets[u]:
                tv = avail[t]
                if tv == 2:
                    new_val = 2
                    break
                if tv == 1 and new_val < 1:
                    new_val = 1
            # 2. Redundancy groups (OR, K_OF_N, QUORUM)
            if new_val < 2 and dep_groups[u]:
                for op, k_req, tgts in dep_groups[u]:
                    total = len(tgts)
                    op_cnt = 0
                    deg_cnt = 0
                    for t in tgts:
                        tv = avail[t]
                        if tv == 0:
                            op_cnt += 1
                        elif tv == 1:
                            deg_cnt += 1
                    alive = op_cnt + deg_cnt
                    if op == "OR":
                        if alive == 0:
                            new_val = 2
                            break
                        if op_cnt == 0 and deg_cnt > 0 and new_val < 1:
                            new_val = 1
                    elif op == "QUORUM":
                        need = (total // 2) + 1
                        if alive < need:
                            new_val = 2
                            break
                        if op_cnt < need and new_val < 1:
                            new_val = 1
                    elif op == "K_OF_N":
                        if alive < k_req:
                            new_val = 2
                            break
                        if op_cnt < k_req and new_val < 1:
                            new_val = 1
                    else:  # AND group
                        if alive < total:
                            new_val = 2
                            break
                        if op_cnt < total and new_val < 1:
                            new_val = 1

            if new_val != old_val:
                zobrist ^= _mix64((u << 3) | old_val)
                zobrist ^= _mix64((u << 3) | new_val)
                avail[u] = new_val
                next_frontier.add(u)
                events_processed += 1

        if not next_frontier:
            termination = "FIXED_POINT"
            break

        # Exact collision-safe oscillation check
        bucket = seen_hashes.get(zobrist)
        if bucket is not None:
            vec = tuple(avail)
            if vec in bucket:
                termination = "OSCILLATION_DETECTED"
                completeness = "incomplete"
                break
            bucket.append(vec)
        else:
            seen_hashes[zobrist] = [tuple(avail)]

        frontier = next_frontier

    unavail_cnt = sum(1 for v in avail if v == 2)
    deg_cnt = sum(1 for v in avail if v == 1)
    digest = _state_digest(uids, avail, sec)
    return _wrap_result(
        payload,
        completeness=completeness,
        state_digest=digest,
        summary={
            "nodes": n,
            "unavailable_count": unavail_cnt,
            "degraded_count": deg_cnt,
            "operational_count": n - unavail_cnt - deg_cnt,
            "steps_executed": steps,
            "events_processed": events_processed,
            "termination_status": termination,
        },
    )


def _run_des_events(payload: dict[str, Any], *, cancel_check: Callable[[], bool] | None = None) -> dict[str, Any]:
    comps, uids, uid_to_idx, avail, sec, _, _, _, _, _ = _build_indexed_graph(payload)
    ctrl_sets = [frozenset(c.get("blocking_controls", ())) for c in comps]

    limits = payload["config"]["limits"]
    max_events = limits["max_events"]
    conflict_policy = payload["config"].get("conflict_policy", "MOST_SEVERE_WINS")

    # Index rules by (event_type, target_type_key or None)
    rules_by_etype: dict[str, list[tuple[int, str, str | None, Callable, list[dict[str, Any]]]]] = defaultdict(list)
    for r in sorted(payload.get("rules", []), key=lambda x: (-x["priority"], x["rule_id"])):
        fn = _compile_condition(r["condition"])
        rules_by_etype[r["event_type"]].append((r["priority"], r["rule_id"], r.get("target_type_key"), fn, r["effects"]))

    # Min-heap keyed by canonical 8-tuple
    heap: list[tuple[int, int, int, str, str, str, str, str, int, dict[str, Any]]] = []
    for ev in payload.get("initial_events", []):
        if ev.get("cancelled"):
            continue
        t_ms = ev["occurred_at_ms"] + ev.get("delay_ms", 0)
        t_uid = ev["target_uid"]
        idx = uid_to_idx.get(t_uid)
        if idx is None:
            continue
        k_rank = KIND_RANK.get(ev.get("internal_kind", "domain"), 2)
        heapq.heappush(
            heap,
            (
                t_ms,
                -ev["priority"],
                k_rank,
                t_uid,
                ev.get("rule_id") or "",
                ev["event_type"],
                ev.get("source_uid") or "",
                ev["event_id"],
                idx,
                ev,
            ),
        )

    processed = 0
    waves = 0
    state_changes = 0
    conflicts_count = 0
    spawned = 0
    completeness = "complete"
    termination = "QUEUE_EMPTY"
    t_start = time.perf_counter()
    time_limit_s = limits["time_limit_ms"] / 1000.0

    while heap:
        if cancel_check is not None and (processed & 0x3FF) == 0 and cancel_check():
            completeness = "incomplete"
            termination = "CANCELLED"
            break
        if (processed & 0xFFF) == 0 and (time.perf_counter() - t_start) > time_limit_s:
            completeness = "limit_reached"
            termination = "TIME_LIMIT_REACHED"
            break
        if processed >= max_events:
            completeness = "limit_reached"
            termination = "EVENT_LIMIT_REACHED"
            break

        wave_time = heap[0][0]
        waves += 1
        # Collect all simultaneous events at wave_time
        # Map (idx, dim) -> list of (prio, rule_id, new_rank)
        writes: dict[tuple[int, str], list[tuple[int, str, int]]] = {}
        followups: list[tuple[int, int, str, str, str, int]] = []

        while heap and heap[0][0] == wave_time:
            if processed >= max_events:
                completeness = "limit_reached"
                termination = "EVENT_LIMIT_REACHED"
                break
            _, neg_prio, _, t_uid, _, etype, _, eid, idx, _ = heapq.heappop(heap)
            processed += 1
            comp = comps[idx]
            a_name = AVAIL_NAME[avail[idx]]
            s_name = SEC_NAME[sec[idx]]
            cand_rules = rules_by_etype.get(etype)
            if not cand_rules:
                continue
            ctype = comp["type_key"]
            for r_prio, r_id, r_tkey, cond_fn, effects in cand_rules:
                if r_tkey is not None and r_tkey != ctype:
                    continue
                if cond_fn(comp, a_name, s_name, ctrl_sets[idx]) == "TRUE":
                    for eff in effects:
                        dim = eff["dimension"]
                        if dim == "availability":
                            val_rank = AVAIL_RANK[eff["value"]]
                        elif dim == "security":
                            val_rank = SEC_RANK[eff["value"]]
                        else:
                            continue
                        key = (idx, dim)
                        lst = writes.get(key)
                        if lst is None:
                            writes[key] = [(r_prio, r_id, val_rank)]
                        else:
                            lst.append((r_prio, r_id, val_rank))
                        emit_type = eff.get("emit_event_type")
                        if emit_type:
                            followups.append((wave_time + eff.get("delay_ms", 0), r_prio, r_id, emit_type, t_uid, idx))

        # Resolve simultaneous writes per ConflictPolicy
        for (idx, dim), candidates in sorted(writes.items()):
            distinct_vals = {v for _, _, v in candidates}
            if len(distinct_vals) == 1:
                chosen = candidates[0][2]
            else:
                conflicts_count += 1
                if conflict_policy == "PRIORITY_WINS":
                    candidates.sort(key=lambda x: (-x[0], x[1]))
                    chosen = candidates[0][2]
                elif conflict_policy == "MARK_INDETERMINATE":
                    chosen = 3  # UNKNOWN
                else:  # MOST_SEVERE_WINS
                    chosen = max(distinct_vals)
            if dim == "availability":
                if avail[idx] != chosen:
                    avail[idx] = chosen
                    state_changes += 1
            elif dim == "security":
                if sec[idx] != chosen:
                    sec[idx] = chosen
                    state_changes += 1

        # Enqueue follow-up events deterministically
        for f_time, f_prio, f_rid, f_etype, f_uid, f_idx in followups:
            spawned += 1
            feid = f"f-{spawned:08d}"
            heapq.heappush(
                heap,
                (f_time, -f_prio, 2, f_uid, f_rid, f_etype, f_uid, feid, f_idx, {}),
            )

    digest = _state_digest(uids, avail, sec)
    return _wrap_result(
        payload,
        completeness=completeness,
        state_digest=digest,
        summary={
            "events_processed": processed,
            "waves_executed": waves,
            "state_changes": state_changes,
            "conflicts_resolved": conflicts_count,
            "followups_spawned": spawned,
            "termination_status": termination,
            "unavailable_final": sum(1 for v in avail if v == 2),
            "degraded_final": sum(1 for v in avail if v == 1),
        },
    )


def _run_security_scenarios(payload: dict[str, Any]) -> dict[str, Any]:
    comps, uids, uid_to_idx, avail, sec, _, _, _, _, lat_adj = _build_indexed_graph(payload)
    n = len(uids)
    limits = payload["config"]["limits"]
    max_depth = limits["max_depth"]
    max_paths = limits["max_paths"]
    max_expansions = limits["max_steps"]

    scn = payload["scenarios"][0]
    req_ctrl = scn.get("required_control")
    entries = sorted({uid_to_idx[u] for u in scn.get("entry_uids", []) if u in uid_to_idx})
    targets = {uid_to_idx[u] for u in scn.get("target_uids", []) if u in uid_to_idx}

    # Precompute blocking & unknown flags per node
    blocked_node = bytearray(n)
    unknown_node = bytearray(n)
    for i, c in enumerate(comps):
        if req_ctrl and req_ctrl in c.get("blocking_controls", ()):
            blocked_node[i] = 1
        if c.get("properties", {}).get("patched") is None:
            unknown_node[i] = 1

    # Bounded deterministic iterative DFS/BFS with cycle avoidance, path dedup & caps
    reachable_nodes: set[int] = set()
    blocked_hits = 0
    indeterminate_paths = 0
    confirmed_paths = 0
    unique_path_hashes: set[str] = set()
    expansions = 0
    completeness = "complete"
    termination = "EXHAUSTED"

    # Canonical BFS queue of (node, depth, has_unknown, path_tuple)
    queue: deque[tuple[int, int, bool, tuple[int, ...]]] = deque()
    for e in entries:
        if blocked_node[e]:
            blocked_hits += 1
            continue
        reachable_nodes.add(e)
        sec[e] = 1  # EXPOSED
        queue.append((e, 0, bool(unknown_node[e]), (e,)))

    while queue:
        if expansions >= max_expansions or (confirmed_paths + indeterminate_paths) >= max_paths:
            completeness = "limit_reached"
            termination = "EXPLORATION_LIMIT_REACHED"
            break
        cur, depth, has_unk, path = queue.popleft()
        expansions += 1

        if cur in targets and depth > 0:
            key = ",".join(uids[p] for p in path)
            if key not in unique_path_hashes:
                unique_path_hashes.add(key)
                if has_unk:
                    indeterminate_paths += 1
                else:
                    confirmed_paths += 1
                    sec[cur] = 2  # COMPROMISED
            continue

        if depth >= max_depth:
            continue

        for nxt in lat_adj[cur]:
            if nxt in path:
                continue  # cycle avoided
            if blocked_node[nxt]:
                blocked_hits += 1
                continue
            reachable_nodes.add(nxt)
            if sec[nxt] < 1:
                sec[nxt] = 1
            queue.append((nxt, depth + 1, has_unk or bool(unknown_node[nxt]), path + (nxt,)))

    digest = _state_digest(uids, avail, sec)
    return _wrap_result(
        payload,
        completeness=completeness,
        state_digest=digest,
        summary={
            "reachable_nodes": len(reachable_nodes),
            "confirmed_paths": confirmed_paths,
            "indeterminate_paths": indeterminate_paths,
            "blocked_transitions": blocked_hits,
            "expansions": expansions,
            "unique_scenarios": len(unique_path_hashes),
            "termination_status": termination,
        },
    )


def _deterministic_split(size: int, ratios: list[Decimal]) -> list[int]:
    """Largest-remainder deterministic integer split preserving sum == size (zero loss/drift)."""
    if size == 0:
        return [0] * len(ratios)
    exact = [Decimal(size) * r for r in ratios]
    floors = [int(x) for x in exact]
    rem = size - sum(floors)
    if rem > 0:
        # Tie-break strictly by lowest index (canonical order)
        fracs = sorted(range(len(ratios)), key=lambda i: (-(exact[i] - floors[i]), i))
        for i in range(rem):
            floors[fracs[i]] += 1
    return floors


def _run_population_cohorts(payload: dict[str, Any]) -> dict[str, Any]:
    pop = payload["populations"][0]
    total_expected = pop["total_count"]
    steps = pop["steps"]
    enable_merge = pop.get("enable_merge", True)
    max_cohorts = payload["config"]["limits"]["max_cohorts"]
    split_specs = pop["split_ratios"]
    ratios = [Decimal(s["ratio_decimal"]) for s in split_specs]
    ratio_sum = sum(ratios, Decimal("0"))
    if ratio_sum != Decimal("1"):
        raise ValueError(f"Split ratios must sum to 1, got {ratio_sum}")

    # Working cohorts: list of (profile_id, state, retry_count, wait_ms, size)
    cohorts: list[tuple[str, str, int, int, int]] = [
        (c["profile_id"], c["state"], c["retry_count"], c["wait_ms"], c["size"])
        for c in sorted(pop["cohorts"], key=lambda x: x["cohort_id"])
        if c["size"] > 0
    ]

    peak_cohorts = len(cohorts)
    completeness = "complete"
    steps_done = 0

    for _ in range(steps):
        if len(cohorts) > max_cohorts:
            completeness = "limit_reached"
            break
        steps_done += 1
        next_cohorts: list[tuple[str, str, int, int, int]] = []
        for prof, st, retry, wait_ms, sz in cohorts:
            if st in ("ABANDONED", "INACTIVE") or retry >= 5:
                next_cohorts.append((prof, st, retry, wait_ms, sz))
                continue
            parts = _deterministic_split(sz, ratios)
            for idx, part_sz in enumerate(parts):
                if part_sz == 0:
                    continue
                sp = split_specs[idx]
                next_cohorts.append(
                    (
                        prof,
                        sp["next_state"],
                        retry + sp.get("delta_retry", 0),
                        wait_ms + sp.get("delta_wait_ms", 0),
                        part_sz,
                    )
                )

        if enable_merge:
            # Strict equivalence key: NEVER merges distinct (profile_id, state, retry_count, wait_ms)!
            merged: dict[tuple[str, str, int, int], int] = {}
            for prof, st, retry, wait_ms, sz in next_cohorts:
                key = (prof, st, retry, wait_ms)
                merged[key] = merged.get(key, 0) + sz
            cohorts = [(k[0], k[1], k[2], k[3], v) for k, v in sorted(merged.items())]
        else:
            cohorts = sorted(next_cohorts)

        if len(cohorts) > peak_cohorts:
            peak_cohorts = len(cohorts)
        if len(cohorts) > max_cohorts:
            completeness = "limit_reached"
            break

    state_totals: dict[str, int] = defaultdict(int)
    final_sum = 0
    h = hashlib.sha256()
    for prof, st, retry, wait_ms, sz in cohorts:
        state_totals[st] += sz
        final_sum += sz
        h.update(f"{prof}:{st}:{retry}:{wait_ms}:{sz};".encode("utf-8"))

    if final_sum != total_expected:
        raise AssertionError(f"Population conservation violated: {final_sum} != {total_expected}")

    return _wrap_result(
        payload,
        completeness=completeness,
        state_digest=h.hexdigest(),
        summary={
            "total_participants": final_sum,
            "conservation_ok": (final_sum == total_expected),
            "steps_executed": steps_done,
            "final_cohorts": len(cohorts),
            "peak_cohorts": peak_cohorts,
            "state_totals": dict(sorted(state_totals.items())),
        },
    )


def _run_rule_ast_eval(payload: dict[str, Any]) -> dict[str, Any]:
    comps = sorted(payload["snapshot"]["components"], key=lambda c: c["uid"])
    ctrl_sets = [frozenset(c.get("blocking_controls", ())) for c in comps]

    compiled = [(r["rule_id"], _compile_condition(r["condition"])) for r in sorted(payload.get("rules", []), key=lambda x: x["rule_id"])]
    true_cnt = 0
    false_cnt = 0
    unk_cnt = 0
    h = hashlib.sha256()

    for idx, c in enumerate(comps):
        a_name = c["state"]["availability"]
        s_name = c["state"]["security"]
        c_ctrls = ctrl_sets[idx]
        row_bits = []
        for _, fn in compiled:
            res = fn(c, a_name, s_name, c_ctrls)
            if res == "TRUE":
                true_cnt += 1
                row_bits.append("T")
            elif res == "FALSE":
                false_cnt += 1
                row_bits.append("F")
            else:
                unk_cnt += 1
                row_bits.append("U")
        h.update(f"{c['uid']}:{''.join(row_bits)};".encode("utf-8"))

    # Also compute exact Decimal financial sum for Oracle #13 verification
    total_cost = Decimal("0.00")
    for c in comps:
        q = c.get("quantities", {}).get("cost_monthly")
        if q and q.get("decimal_value") is not None:
            total_cost += Decimal(q["decimal_value"])
    total_cost = total_cost.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)

    return _wrap_result(
        payload,
        completeness="complete",
        state_digest=h.hexdigest(),
        summary={
            "components_evaluated": len(comps),
            "rules_evaluated": len(compiled),
            "total_evaluations": true_cnt + false_cnt + unk_cnt,
            "true_count": true_cnt,
            "false_count": false_cnt,
            "unknown_count": unk_cnt,
            "total_cost_decimal": str(total_cost),
        },
    )


def _run_state_dedup(payload: dict[str, Any]) -> dict[str, Any]:
    """Generate alternative branch states via copy-on-write deltas and deduplicate canonically."""
    _, uids, _, avail, sec, _, _, _, _, _ = _build_indexed_graph(payload)
    n = len(uids)
    n_branches = min(500, max(20, payload["config"]["limits"]["max_paths"]))
    unique_digests: set[str] = set()
    # Deterministic branch permutations with intentional duplicates (every 3rd mirrors earlier)
    for b in range(n_branches):
        target = (b // 3) % max(1, n)
        old = avail[target]
        avail[target] = 2 if (b % 2 == 0) else 1
        d = _state_digest(uids, avail, sec)
        unique_digests.add(d)
        avail[target] = old

    return _wrap_result(
        payload,
        completeness="complete",
        state_digest=_state_digest(uids, avail, sec),
        summary={
            "branches_explored": n_branches,
            "unique_states": len(unique_digests),
            "dedup_ratio": round(1.0 - (len(unique_digests) / max(1, n_branches)), 6),
        },
    )


def execute(payload: dict[str, Any], *, cancel_check: Callable[[], bool] | None = None) -> dict[str, Any]:
    op = payload["operation"]
    if op == "graph_build_and_traverse":
        return _run_graph_build_and_traverse(payload)
    if op == "failure_propagation":
        return _run_failure_propagation(payload)
    if op == "des_events":
        return _run_des_events(payload, cancel_check=cancel_check)
    if op == "security_scenarios":
        return _run_security_scenarios(payload)
    if op == "population_cohorts":
        return _run_population_cohorts(payload)
    if op == "rule_ast_eval":
        return _run_rule_ast_eval(payload)
    if op == "state_dedup":
        return _run_state_dedup(payload)
    raise ValueError(f"Unsupported operation: {op!r}")
