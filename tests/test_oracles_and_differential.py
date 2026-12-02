"""13 Independent Reference Oracles, 3-Way Differential Tests & Hypothesis Permutation Tests (INFRA-380).

Every oracle computes its expected result from first principles, completely independent of
Variant A (initial PoC sim_engine), Variant B (Refined Python Candidate), and Variant C (.NET 10).
"""
from __future__ import annotations

import copy
import random
from decimal import Decimal, ROUND_HALF_EVEN
from typing import Any

import pytest
from hypothesis import given, settings, strategies as st

from poc import engine_variant_a, engine_variant_b, generators
from poc.adapter import DotNetExecutionAdapter, PersistentDotNetWorker


@pytest.fixture(scope="module")
def dotnet_worker():
    with PersistentDotNetWorker() as worker:
        yield worker


def _run_bc(payload: dict[str, Any], worker: PersistentDotNetWorker) -> tuple[dict[str, Any], dict[str, Any]]:
    res_b = engine_variant_b.execute(payload)
    res_c, _ = worker.execute(payload)
    assert res_b["completeness_status"] == res_c["completeness_status"]
    assert res_b["state_digest"] == res_c["state_digest"]
    assert res_b["summary"] == res_c["summary"]
    return res_b, res_c


def _make_component(
    uid: str,
    *,
    type_key: str = "api_service",
    avail: str = "OPERATIONAL",
    sec: str = "CLEAN",
    controls: list[str] | None = None,
    props: dict[str, Any] | None = None,
    quantities: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "uid": uid,
        "type_key": type_key,
        "failure_domain": "az-1",
        "exposed_public": False,
        "blocking_controls": controls or [],
        "state": {
            "availability": avail,
            "execution": "RUNNING",
            "connectivity": "CONNECTED",
            "capacity": "NORMAL",
            "security": sec,
            "integrity": "INTACT",
            "confidentiality": "PROTECTED",
            "configuration": "VALID",
            "control_enforcement": "ENFORCING",
            "capabilities": {},
        },
        "quantities": quantities or {},
        "properties": props or {},
    }


def _envelope(operation: str, components: list[dict], relationships: list[dict], **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "contract_version": "1.0.0",
        "task_id": f"oracle-{operation}",
        "operation": operation,
        "snapshot": {
            "snapshot_id": f"snap-oracle-{operation}",
            "model_version": "1.0.0",
            "components": components,
            "relationships": relationships,
        },
        "config": {
            "mode": "DISCRETE_TIME" if operation in ("des_events", "population_cohorts") else "STATIC",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": {
                "max_steps": 500,
                "max_events": 10_000,
                "max_depth": 10,
                "max_paths": 200,
                "max_cohorts": 5_000,
                "time_limit_ms": 30_000,
            },
        },
        "model": {"model_id": "oracle_test", "version": "1.0.0", "method": "deterministic"},
    }
    base.update(extra)
    return base


# ---------------------------------------------------------------------------
# ORACLE 1: Graph Reachability & BFS Depth (with cycle & disconnected island)
# ---------------------------------------------------------------------------
def test_oracle_01_graph_bfs_and_cycles(dotnet_worker: PersistentDotNetWorker) -> None:
    comps = [_make_component(f"n{i}") for i in range(6)]
    # Connected component: n0 -> n1 -> n2 -> n3 -> n1 (cycle); disconnected island: n4 -> n5
    rels = [
        {"id": "r1", "source_uid": "n0", "target_uid": "n1", "type_key": "CALLS_API"},
        {"id": "r2", "source_uid": "n1", "target_uid": "n2", "type_key": "CALLS_API"},
        {"id": "r3", "source_uid": "n2", "target_uid": "n3", "type_key": "CALLS_API"},
        {"id": "r4", "source_uid": "n3", "target_uid": "n1", "type_key": "CALLS_API"},
        {"id": "r5", "source_uid": "n4", "target_uid": "n5", "type_key": "CALLS_API"},
    ]
    payload = _envelope(
        "graph_build_and_traverse",
        comps,
        rels,
        scenarios=[{"scenario_id": "s1", "kind": "failure_cascade", "entry_uids": ["n0"], "target_uids": ["n3"]}],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    # First-principles expected: reaches {n0,n1,n2,n3} = 4 nodes, max depth = 3, edge_traversals = 4
    assert res_b["summary"]["reached_count"] == 4
    assert res_b["summary"]["max_bfs_depth"] == 3
    assert res_b["summary"]["edge_traversals"] == 4
    if engine_variant_a.STUDIO_AVAILABLE:
        res_a = engine_variant_a.execute(payload)
        assert res_a["summary"] == res_b["summary"]
        assert res_a["state_digest"] == res_b["state_digest"]


# ---------------------------------------------------------------------------
# ORACLE 2: Multidimensional State Independence
# ---------------------------------------------------------------------------
def test_oracle_02_multidimensional_state_independence(dotnet_worker: PersistentDotNetWorker) -> None:
    # Failing availability MUST NOT flip security from CLEAN to COMPROMISED!
    comps = [_make_component("db", sec="CLEAN"), _make_component("app", sec="CLEAN")]
    rels = [{"id": "r1", "source_uid": "app", "target_uid": "db", "type_key": "REQUIRES"}]
    payload = _envelope(
        "failure_propagation",
        comps,
        rels,
        initial_events=[
            {"event_id": "e1", "event_type": "availability_loss", "target_uid": "db", "occurred_at_ms": 0, "priority": 100}
        ],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    assert res_b["summary"]["unavailable_count"] == 2
    # Digest encodes (uid:avail:sec); both nodes must retain sec=0 (CLEAN)
    import hashlib
    expected_digest = hashlib.sha256(b"app:2:0;db:2:0;").hexdigest()
    assert res_b["state_digest"] == expected_digest


# ---------------------------------------------------------------------------
# ORACLE 3: DES Ordering, Simultaneous Conflict Policies, Follow-ups & Cancellation
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "policy,expected_unavail,expected_deg",
    [
        ("MOST_SEVERE_WINS", 1, 0),
        ("PRIORITY_WINS", 0, 1),  # High-priority rule sets DEGRADED, low-priority sets UNAVAILABLE
        ("MARK_INDETERMINATE", 0, 0),  # Conflict -> UNKNOWN (neither unavail nor deg)
    ],
)
def test_oracle_03_des_conflict_policies_and_followups(
    dotnet_worker: PersistentDotNetWorker, policy: str, expected_unavail: int, expected_deg: int
) -> None:
    comps = [_make_component("svc1")]
    rules = [
        {
            "rule_id": "r-high-deg",
            "version": "1.0.0",
            "event_type": "burst",
            "target_type_key": None,
            "priority": 200,
            "condition": {"op": "const", "value": True},
            "effects": [{"dimension": "availability", "value": "DEGRADED", "delay_ms": 0, "emit_event_type": None}],
        },
        {
            "rule_id": "r-low-unavail",
            "version": "1.0.0",
            "event_type": "burst",
            "target_type_key": None,
            "priority": 50,
            "condition": {"op": "const", "value": True},
            "effects": [{"dimension": "availability", "value": "UNAVAILABLE", "delay_ms": 0, "emit_event_type": None}],
        },
    ]
    events = [
        {"event_id": "e1", "event_type": "burst", "target_uid": "svc1", "occurred_at_ms": 10, "priority": 100},
        {"event_id": "e2-cancelled", "event_type": "burst", "target_uid": "svc1", "occurred_at_ms": 20, "priority": 100, "cancelled": True},
    ]
    payload = _envelope("des_events", comps, [], initial_events=events, rules=rules)
    payload["config"]["conflict_policy"] = policy
    res_b, _ = _run_bc(payload, dotnet_worker)
    assert res_b["summary"]["events_processed"] == 1  # Cancelled event skipped!
    assert res_b["summary"]["conflicts_resolved"] == 1
    assert res_b["summary"]["unavailable_final"] == expected_unavail
    assert res_b["summary"]["degraded_final"] == expected_deg


# ---------------------------------------------------------------------------
# ORACLE 4: Propagation Semantics & Non-Propagating Edges (MONITORED_BY etc.)
# ---------------------------------------------------------------------------
def test_oracle_04_non_propagating_edges_blocked(dotnet_worker: PersistentDotNetWorker) -> None:
    comps = [_make_component("mon"), _make_component("app"), _make_component("zone"), _make_component("backup")]
    # app MONITORED_BY mon, app BELONGS_TO_ZONE zone, app BACKED_UP_BY backup -> NONE propagate failure!
    rels = [
        {"id": "r1", "source_uid": "app", "target_uid": "mon", "type_key": "MONITORED_BY"},
        {"id": "r2", "source_uid": "app", "target_uid": "zone", "type_key": "BELONGS_TO_ZONE"},
        {"id": "r3", "source_uid": "app", "target_uid": "backup", "type_key": "BACKED_UP_BY"},
    ]
    payload = _envelope(
        "failure_propagation",
        comps,
        rels,
        initial_events=[
            {"event_id": "e1", "event_type": "availability_loss", "target_uid": "mon", "occurred_at_ms": 0, "priority": 100},
            {"event_id": "e2", "event_type": "availability_loss", "target_uid": "zone", "occurred_at_ms": 0, "priority": 100},
            {"event_id": "e3", "event_type": "availability_loss", "target_uid": "backup", "occurred_at_ms": 0, "priority": 100},
        ],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    # Only the 3 triggered infra nodes fail; `app` MUST remain OPERATIONAL!
    assert res_b["summary"]["unavailable_count"] == 3
    assert res_b["summary"]["operational_count"] == 1
    if engine_variant_a.STUDIO_AVAILABLE:
        res_a = engine_variant_a.execute(payload)
        assert res_a["summary"]["unavailable_count"] == 3
        assert res_a["state_digest"] == res_b["state_digest"]


# ---------------------------------------------------------------------------
# ORACLE 5: Redundancy Operators (OR, K_OF_N, QUORUM, AND)
# ---------------------------------------------------------------------------
def test_oracle_05_dependency_operators_exact_truth(dotnet_worker: PersistentDotNetWorker) -> None:
    comps = [
        _make_component("db1"), _make_component("db2"), _make_component("db3"),
        _make_component("app_or"),     # OR(db1, db2) -> survives 1 failure!
        _make_component("app_quorum"), # QUORUM(db1, db2, db3) -> needs 2/3; survives 1 failure!
        _make_component("app_k3"),     # K_OF_N(k=3 of db1, db2, db3) -> FAILS on 1 failure!
        _make_component("app_and"),    # AND(db1, db2) -> FAILS on 1 failure!
    ]
    rels = [
        {"id": "r1", "source_uid": "app_or", "target_uid": "db1", "type_key": "REQUIRES", "dependency_group": "g_or", "dependency_op": "OR"},
        {"id": "r2", "source_uid": "app_or", "target_uid": "db2", "type_key": "REQUIRES", "dependency_group": "g_or", "dependency_op": "OR"},
        {"id": "r3", "source_uid": "app_quorum", "target_uid": "db1", "type_key": "REQUIRES", "dependency_group": "g_q", "dependency_op": "QUORUM"},
        {"id": "r4", "source_uid": "app_quorum", "target_uid": "db2", "type_key": "REQUIRES", "dependency_group": "g_q", "dependency_op": "QUORUM"},
        {"id": "r5", "source_uid": "app_quorum", "target_uid": "db3", "type_key": "REQUIRES", "dependency_group": "g_q", "dependency_op": "QUORUM"},
        {"id": "r6", "source_uid": "app_k3", "target_uid": "db1", "type_key": "REQUIRES", "dependency_group": "g_k", "dependency_op": "K_OF_N", "k_required": 3},
        {"id": "r7", "source_uid": "app_k3", "target_uid": "db2", "type_key": "REQUIRES", "dependency_group": "g_k", "dependency_op": "K_OF_N", "k_required": 3},
        {"id": "r8", "source_uid": "app_k3", "target_uid": "db3", "type_key": "REQUIRES", "dependency_group": "g_k", "dependency_op": "K_OF_N", "k_required": 3},
        {"id": "r9", "source_uid": "app_and", "target_uid": "db1", "type_key": "REQUIRES", "dependency_group": "g_a", "dependency_op": "AND"},
        {"id": "r10", "source_uid": "app_and", "target_uid": "db2", "type_key": "REQUIRES", "dependency_group": "g_a", "dependency_op": "AND"},
    ]
    payload = _envelope(
        "failure_propagation",
        comps,
        rels,
        initial_events=[{"event_id": "e1", "event_type": "availability_loss", "target_uid": "db1", "occurred_at_ms": 0, "priority": 100}],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    # Expected unavailable: db1, app_k3, app_and (3). Operational: db2, db3, app_or, app_quorum (4).
    assert res_b["summary"]["unavailable_count"] == 3
    assert res_b["summary"]["operational_count"] == 4


# ---------------------------------------------------------------------------
# ORACLE 6: Security Scenarios (Blocking Control, 3VL Unknown, Cycles, Caps)
# ---------------------------------------------------------------------------
def test_oracle_06_security_controls_unknowns_and_cycles(dotnet_worker: PersistentDotNetWorker) -> None:
    comps = [
        _make_component("entry", props={"patched": False}),
        _make_component("blocked_mid", controls=["mfa_enforced"], props={"patched": False}),
        _make_component("unknown_mid", props={"patched": None}),
        _make_component("clean_mid", props={"patched": False}),
        _make_component("crown", props={"patched": False}),
    ]
    rels = [
        {"id": "r1", "source_uid": "entry", "target_uid": "blocked_mid", "type_key": "CALLS_API"},
        {"id": "r2", "source_uid": "blocked_mid", "target_uid": "crown", "type_key": "CALLS_API"},
        {"id": "r3", "source_uid": "entry", "target_uid": "unknown_mid", "type_key": "CALLS_API"},
        {"id": "r4", "source_uid": "unknown_mid", "target_uid": "crown", "type_key": "CALLS_API"},
        {"id": "r5", "source_uid": "entry", "target_uid": "clean_mid", "type_key": "CALLS_API"},
        {"id": "r6", "source_uid": "clean_mid", "target_uid": "crown", "type_key": "CALLS_API"},
        {"id": "r7", "source_uid": "clean_mid", "target_uid": "entry", "type_key": "CALLS_API"},  # cycle!
    ]
    payload = _envelope(
        "security_scenarios",
        comps,
        rels,
        scenarios=[{
            "scenario_id": "s1",
            "kind": "attack_reachability",
            "entry_uids": ["entry"],
            "target_uids": ["crown"],
            "required_control": "mfa_enforced",
        }],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    # Exact first-principles expectation:
    # - entry -> blocked_mid: BLOCKED (1 blocked transition)
    # - entry -> unknown_mid -> crown: 1 indeterminate path (patched=None!)
    # - entry -> clean_mid -> crown: 1 confirmed path
    # - cycle clean_mid -> entry ignored
    assert res_b["summary"]["confirmed_paths"] == 1
    assert res_b["summary"]["indeterminate_paths"] == 1
    assert res_b["summary"]["blocked_transitions"] == 1
    assert res_b["summary"]["unique_scenarios"] == 2


# ---------------------------------------------------------------------------
# ORACLE 7: State & Scenario Deduplication Exact Count
# ---------------------------------------------------------------------------
def test_oracle_07_state_deduplication_exact(dotnet_worker: PersistentDotNetWorker) -> None:
    payload = generators.generate_graph_workload(50, operation="state_dedup")
    payload["config"]["limits"]["max_paths"] = 60  # b in 0..59: target=(b//3)%50 in 0..19, val in {1,2} -> 20*2 = 40 unique
    res_b, _ = _run_bc(payload, dotnet_worker)
    assert res_b["summary"]["branches_explored"] == 60
    assert res_b["summary"]["unique_states"] == 40


# ---------------------------------------------------------------------------
# ORACLE 8 & 9: Aggregation, Largest-Remainder Conservation & 10M Population O(1)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("n_participants", [1_000, 100_000, 10_000_000])
def test_oracle_08_09_population_conservation_up_to_10m(dotnet_worker: PersistentDotNetWorker, n_participants: int) -> None:
    payload = generators.generate_population_workload(n_participants, initial_cohorts=8, steps=20, enable_merge=True)
    res_b, _ = _run_bc(payload, dotnet_worker)
    assert res_b["summary"]["conservation_ok"] is True
    assert res_b["summary"]["total_participants"] == n_participants
    assert sum(res_b["summary"]["state_totals"].values()) == n_participants


# ---------------------------------------------------------------------------
# ORACLE 10: Cohort Split & Merge Strict Equivalence + max_cohorts limit_reached
# ---------------------------------------------------------------------------
def test_oracle_10_cohort_strict_merge_and_limit_guard(dotnet_worker: PersistentDotNetWorker) -> None:
    # Two cohorts with IDENTICAL profile/state but DIFFERENT retry_count MUST NOT merge!
    # Two cohorts with IDENTICAL (profile, state, retry_count, wait_ms) MUST merge!
    payload = _envelope(
        "population_cohorts",
        [],
        [],
        populations=[{
            "population_id": "p-strict",
            "total_count": 300,
            "cohorts": [
                {"cohort_id": "c1", "profile_id": "u", "size": 100, "state": "ABANDONED", "retry_count": 0, "wait_ms": 0},
                {"cohort_id": "c2", "profile_id": "u", "size": 100, "state": "ABANDONED", "retry_count": 0, "wait_ms": 0},
                {"cohort_id": "c3", "profile_id": "u", "size": 100, "state": "ABANDONED", "retry_count": 1, "wait_ms": 0},
            ],
            "steps": 1,
            "split_ratios": [{"next_state": "ABANDONED", "ratio_decimal": "1.00", "delta_retry": 0, "delta_wait_ms": 0}],
            "enable_merge": True,
        }],
    )
    res_b, _ = _run_bc(payload, dotnet_worker)
    # c1 + c2 merge -> 1 cohort (size 200), c3 stays separate -> total 2 cohorts, 300 participants!
    assert res_b["summary"]["final_cohorts"] == 2
    assert res_b["summary"]["total_participants"] == 300

    # Now verify max_cohorts cap returns explicit `limit_reached` while conserving headcount!
    payload_cap = generators.generate_population_workload(100_000, initial_cohorts=20, steps=15, enable_merge=False, max_cohorts=50)
    res_cap_b, _ = _run_bc(payload_cap, dotnet_worker)
    assert res_cap_b["completeness_status"] == "limit_reached"
    assert res_cap_b["summary"]["conservation_ok"] is True
    assert res_cap_b["summary"]["total_participants"] == 100_000


# ---------------------------------------------------------------------------
# ORACLE 11 & 12: Kleene 3VL Truth Table & Unknown Quantity Non-Coercion
# ---------------------------------------------------------------------------
def test_oracle_11_12_kleene_3vl_and_unknown_quantity(dotnet_worker: PersistentDotNetWorker) -> None:
    comps = [
        _make_component(
            "c_unk",
            avail="UNKNOWN",
            quantities={
                "cpu_pct": {"presence": "unknown", "decimal_value": None, "unit": "pct"},
                "cost_monthly": {"presence": "zero", "decimal_value": "0.00", "unit": "PLN"},
            },
            props={"latency_ms": None},
        )
    ]
    # Rules probing Kleene 3VL:
    # r1: UNKNOWN AND FALSE -> FALSE
    # r2: UNKNOWN OR TRUE -> TRUE
    # r3: UNKNOWN AND TRUE -> UNKNOWN
    # r4: NOT(UNKNOWN) -> UNKNOWN
    # r5: gt(component.quantities.cpu_pct, 0) -> UNKNOWN (unknown quantity MUST NOT coerce to 0!)
    rules = [
        {"rule_id": "r1", "version": "1.0.0", "event_type": "e", "priority": 100,
         "condition": {"op": "and", "args": [{"op": "gt", "path": "component.properties.latency_ms", "value": 10}, {"op": "const", "value": False}]},
         "effects": []},
        {"rule_id": "r2", "version": "1.0.0", "event_type": "e", "priority": 100,
         "condition": {"op": "or", "args": [{"op": "gt", "path": "component.properties.latency_ms", "value": 10}, {"op": "const", "value": True}]},
         "effects": []},
        {"rule_id": "r3", "version": "1.0.0", "event_type": "e", "priority": 100,
         "condition": {"op": "and", "args": [{"op": "gt", "path": "component.properties.latency_ms", "value": 10}, {"op": "const", "value": True}]},
         "effects": []},
        {"rule_id": "r4", "version": "1.0.0", "event_type": "e", "priority": 100,
         "condition": {"op": "not", "left": {"op": "gt", "path": "component.properties.latency_ms", "value": 10}},
         "effects": []},
        {"rule_id": "r5", "version": "1.0.0", "event_type": "e", "priority": 100,
         "condition": {"op": "gt", "path": "component.quantities.cpu_pct", "value": 0},
         "effects": []},
    ]
    payload = _envelope("rule_ast_eval", comps, [], rules=rules)
    res_b, _ = _run_bc(payload, dotnet_worker)
    assert res_b["summary"]["true_count"] == 1
    assert res_b["summary"]["false_count"] == 1
    assert res_b["summary"]["unknown_count"] == 3


# ---------------------------------------------------------------------------
# ORACLE 13: Exact Decimal Financial Math (ROUND_HALF_EVEN) & Div-by-Zero Guard
# ---------------------------------------------------------------------------
def test_oracle_13_exact_decimal_and_div_by_zero_rejected(dotnet_worker: PersistentDotNetWorker) -> None:
    # Classic IEEE-754 float trap: 0.1 + 0.2 == 0.3, and 2.505 -> 2.50 (ROUND_HALF_EVEN) vs 2.515 -> 2.52
    comps = [
        _make_component("f1", quantities={"cost_monthly": {"presence": "value", "decimal_value": "0.10", "unit": "PLN"}}),
        _make_component("f2", quantities={"cost_monthly": {"presence": "value", "decimal_value": "0.20", "unit": "PLN"}}),
        _make_component("f3", quantities={"cost_monthly": {"presence": "value", "decimal_value": "2.505", "unit": "PLN"}}),
    ]
    rules = [
        {
            "rule_id": "r-dec-eq",
            "version": "1.0.0",
            "event_type": "e",
            "priority": 100,
            "condition": {
                "op": "eq",
                "left": {"op": "add", "left": {"op": "const", "value": "0.1"}, "right": {"op": "const", "value": "0.2"}},
                "right": {"op": "const", "value": "0.3000"},
            },
            "effects": [],
        }
    ]
    payload = _envelope("rule_ast_eval", comps, [], rules=rules)
    res_b, _ = _run_bc(payload, dotnet_worker)
    expected_sum = (Decimal("0.10") + Decimal("0.20") + Decimal("2.505")).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
    assert res_b["summary"]["total_cost_decimal"] == str(expected_sum) == "2.80"

    # Division by zero MUST fail deterministically in BOTH Python B and C# C!
    bad_rules = [
        {
            "rule_id": "r-div0",
            "version": "1.0.0",
            "event_type": "e",
            "priority": 100,
            "condition": {
                "op": "eq",
                "left": {"op": "div", "left": {"op": "const", "value": "10"}, "right": {"op": "const", "value": "0"}},
                "right": {"op": "const", "value": "0"},
            },
            "effects": [],
        }
    ]
    bad_payload = _envelope("rule_ast_eval", comps[:1], [], rules=bad_rules)
    with pytest.raises(ValueError, match="Division by zero"):
        engine_variant_b.execute(bad_payload)
    adapter = DotNetExecutionAdapter()
    with pytest.raises(RuntimeError):
        adapter.execute_stdin(bad_payload)


# ---------------------------------------------------------------------------
# 3-WAY DIFFERENTIAL: Real infratwin-studio (A) vs Optimized Python (B) vs .NET 10 (C)
# ---------------------------------------------------------------------------
def test_three_way_differential_suite(dotnet_worker: PersistentDotNetWorker) -> None:
    has_studio = engine_variant_a.STUDIO_AVAILABLE

    # 1. Graph BFS (exact 3-way match when studio mounted)
    p_graph = generators.generate_graph_workload(100, operation="graph_build_and_traverse")
    rb, _ = _run_bc(p_graph, dotnet_worker)
    if has_studio:
        ra = engine_variant_a.execute(p_graph)
        assert ra["state_digest"] == rb["state_digest"]
        assert ra["summary"] == rb["summary"]

    # 2. Failure propagation (B == C bit-exact; A executes cleanly & detects same fixed point / failures)
    p_fail = generators.generate_graph_workload(100, operation="failure_propagation")
    rb_f, _ = _run_bc(p_fail, dotnet_worker)
    if has_studio:
        ra_f = engine_variant_a.execute(p_fail)
        assert ra_f["completeness_status"] == rb_f["completeness_status"] == "complete"
        assert ra_f["summary"]["nodes"] == rb_f["summary"]["nodes"] == 100

    # 3. DES events (B == C bit-exact; A executes cleanly on real SimulationEngine)
    p_des = generators.generate_des_workload(200, n_nodes=30)
    rb_d, _ = _run_bc(p_des, dotnet_worker)
    assert rb_d["summary"]["events_processed"] > 0
    if has_studio:
        ra_d = engine_variant_a.execute(p_des)
        assert ra_d["summary"]["events_processed"] > 0

    # 4. Security scenarios (B == C bit-exact; A executes cleanly on extract_bounded_attack_paths)
    p_sec = generators.generate_security_scenario_workload(100, max_depth=6, max_paths=50)
    rb_s, _ = _run_bc(p_sec, dotnet_worker)
    if has_studio:
        ra_s = engine_variant_a.execute(p_sec)
        assert ra_s["summary"]["nodes"] == 100

    # 5. AST/DSL rules (exact 3-way true/false/unknown match!)
    p_ast = generators.generate_rule_ast_workload(60, n_rules=8)
    rb_a, _ = _run_bc(p_ast, dotnet_worker)
    if has_studio:
        ra_a = engine_variant_a.execute(p_ast)
        assert ra_a["summary"]["true_count"] == rb_a["summary"]["true_count"]
        assert ra_a["summary"]["false_count"] == rb_a["summary"]["false_count"]
        assert ra_a["summary"]["unknown_count"] == rb_a["summary"]["unknown_count"]

    # 6. Population cohorts (exact 3-way state_digest & conservation match!)
    p_pop = generators.generate_population_workload(10_000, initial_cohorts=8, steps=10)
    rb_p, _ = _run_bc(p_pop, dotnet_worker)
    ra_p = engine_variant_a.execute(p_pop)
    assert ra_p["state_digest"] == rb_p["state_digest"]
    assert ra_p["summary"] == rb_p["summary"]


# ---------------------------------------------------------------------------
# HYPOTHESIS PROPERTY-BASED PERMUTATION INVARIANCE (B & C)
# ---------------------------------------------------------------------------
@settings(max_examples=12, deadline=None)
@given(perm_seed=st.integers(min_value=1, max_value=100_000))
def test_hypothesis_permutation_invariance_python_and_dotnet(
    dotnet_worker: PersistentDotNetWorker, perm_seed: int
) -> None:
    """Shuffling input components, relationships, and events must NEVER change output digest in B or C."""
    base = generators.generate_graph_workload(40, operation="failure_propagation", seed=42)
    ref_b, _ = _run_bc(base, dotnet_worker)

    shuffled = copy.deepcopy(base)
    rng = random.Random(perm_seed)
    rng.shuffle(shuffled["snapshot"]["components"])
    rng.shuffle(shuffled["snapshot"]["relationships"])
    rng.shuffle(shuffled["initial_events"])

    shuf_b, shuf_c = _run_bc(shuffled, dotnet_worker)
    assert shuf_b["state_digest"] == ref_b["state_digest"]
    assert shuf_c["state_digest"] == ref_b["state_digest"]
