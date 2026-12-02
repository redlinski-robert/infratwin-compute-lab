"""Deterministic synthetic workload generators for Sections 21-25 benchmarks.

All generated payloads strictly conform to contracts/schemas/compute_envelope.schema.json
so Variant A (Initial PoC Python), Variant B (Refined Python Candidate), and Variant C (C#/.NET 10 Candidate)
consume byte-for-byte identical canonical inputs.
"""
from __future__ import annotations

from typing import Any

from poc.prng import Xoshiro256StarStar

CONTRACT_VERSION = "1.0.0"


def _default_limits(**overrides: int) -> dict[str, int]:
    base = {
        "max_steps": 500,
        "max_events": 1_500_000,
        "max_depth": 12,
        "max_paths": 500,
        "max_cohorts": 50_000,
        "time_limit_ms": 60_000,
    }
    base.update(overrides)
    return base


def _base_state(avail: str = "OPERATIONAL", sec: str = "CLEAN") -> dict[str, Any]:
    return {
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
    }


def generate_graph_workload(
    n_nodes: int,
    *,
    topology: str = "mixed",
    seed: int = 42,
    operation: str = "failure_propagation",
) -> dict[str, Any]:
    """Generate synthetic infrastructure graphs (100 / 1k / 10k / 100k nodes).

    Includes hierarchical tiers, sparse/dense cross-links, functional cycles,
    AND/OR/K_OF_N/QUORUM redundancy groups, shared hosts, non-propagating
    MONITORED_BY edges, and failure domains.
    """
    rng = Xoshiro256StarStar(seed, stream_id=n_nodes)
    types = ["load_balancer", "api_service", "worker", "database", "cache", "vm_host", "monitor"]
    components: list[dict[str, Any]] = []
    relationships: list[dict[str, Any]] = []

    n_domains = max(2, min(16, n_nodes // 25))
    for i in range(n_nodes):
        uid = f"cmp-{i:06d}"
        tkey = types[i % len(types)]
        components.append(
            {
                "uid": uid,
                "type_key": tkey,
                "failure_domain": f"az-{i % n_domains}",
                "exposed_public": (i < max(2, n_nodes // 50)),
                "blocking_controls": ["waf_block"] if (i % 17 == 3) else [],
                "state": _base_state(),
                "quantities": {
                    "cpu_cores": {"presence": "value", "decimal_value": f"{(i % 16) + 2}.0000", "unit": "cores"},
                    "cost_monthly": {"presence": "value", "decimal_value": f"{((i % 20) + 1) * 50}.00", "unit": "PLN"},
                },
                "properties": {
                    "tier": i % 4,
                    "replicas": 2 if (i % 5 == 0) else 1,
                    "tls_enabled": (i % 3 != 0) if (i % 11 != 0) else None,
                    "latency_ms": 10 + (i % 90),
                },
            }
        )

    rel_idx = 0
    # 1. Hierarchical / tiered dependencies + redundancy groups
    for i in range(1, n_nodes):
        parent = (i - 1) // 3
        if i % 9 == 0 and i >= 9:
            # Redundant OR group: node i depends on parent OR parent-1
            grp = f"grp-or-{i}"
            for tgt in (parent, max(0, parent - 1)):
                relationships.append(
                    {
                        "id": f"rel-{rel_idx:07d}",
                        "source_uid": f"cmp-{i:06d}",
                        "target_uid": f"cmp-{tgt:06d}",
                        "type_key": "REQUIRES",
                        "dependency_group": grp,
                        "dependency_op": "OR",
                        "k_required": None,
                        "propagates_availability": True,
                        "propagates_lateral": True,
                    }
                )
                rel_idx += 1
        elif i % 13 == 0 and i >= 13:
            # K_OF_N (2 of 3) quorum group
            grp = f"grp-q-{i}"
            targets = sorted({parent, max(0, parent - 1), max(0, parent - 2)})
            for tgt in targets:
                relationships.append(
                    {
                        "id": f"rel-{rel_idx:07d}",
                        "source_uid": f"cmp-{i:06d}",
                        "target_uid": f"cmp-{tgt:06d}",
                        "type_key": "REQUIRES",
                        "dependency_group": grp,
                        "dependency_op": "QUORUM",
                        "k_required": None,
                        "propagates_availability": True,
                        "propagates_lateral": True,
                    }
                )
                rel_idx += 1
        else:
            # Standard AND dependency / hosting / API edge
            rel_kind = "HOSTED_ON" if (i % 5 == 0) else ("CALLS_API" if (i % 4 == 0) else "REQUIRES")
            relationships.append(
                {
                    "id": f"rel-{rel_idx:07d}",
                    "source_uid": f"cmp-{i:06d}",
                    "target_uid": f"cmp-{parent:06d}",
                    "type_key": rel_kind,
                    "dependency_group": None,
                    "dependency_op": "AND",
                    "k_required": None,
                    "propagates_availability": True,
                    "propagates_lateral": True,
                }
            )
            rel_idx += 1

        # Non-propagating MONITORED_BY edge (MUST NOT propagate availability!)
        if i % 7 == 0:
            mon_target = n_nodes - 1 - (i % max(1, min(10, n_nodes)))
            if mon_target != i:
                relationships.append(
                    {
                        "id": f"rel-{rel_idx:07d}",
                        "source_uid": f"cmp-{i:06d}",
                        "target_uid": f"cmp-{mon_target:06d}",
                        "type_key": "MONITORED_BY",
                        "dependency_group": None,
                        "dependency_op": None,
                        "k_required": None,
                        "propagates_availability": False,
                        "propagates_lateral": False,
                    }
                )
                rel_idx += 1

    # 2. Controlled functional cycles & dense cross-links
    extra_edges = n_nodes // 4 if topology == "mixed" else (n_nodes * 2 if topology == "dense" else n_nodes // 10)
    for _ in range(extra_edges):
        u = rng.next_u64() % n_nodes
        v = rng.next_u64() % n_nodes
        if u == v:
            continue
        relationships.append(
            {
                "id": f"rel-{rel_idx:07d}",
                "source_uid": f"cmp-{u:06d}",
                "target_uid": f"cmp-{v:06d}",
                "type_key": "CONNECTS_TO" if (rel_idx % 2 == 0) else "ROUTES_TO",
                "dependency_group": None,
                "dependency_op": "AND",
                "k_required": None,
                "propagates_availability": (rel_idx % 2 == 1),
                "propagates_lateral": True,
            }
        )
        rel_idx += 1

    # Seed initial outage at root node cmp-000000
    initial_events = [
        {
            "event_id": "evt-init-000000",
            "event_type": "availability_loss",
            "target_uid": "cmp-000000",
            "source_uid": None,
            "rule_id": None,
            "occurred_at_ms": 0,
            "delay_ms": 0,
            "duration_ms": None,
            "priority": 100,
            "internal_kind": "domain",
            "cancelled": False,
            "payload": {"reason": "root_outage"},
        }
    ]

    return {
        "contract_version": CONTRACT_VERSION,
        "task_id": f"graph-{topology}-{n_nodes}",
        "operation": operation,
        "snapshot": {
            "snapshot_id": f"snap-graph-{topology}-{n_nodes}",
            "model_version": "1.0.0",
            "components": components,
            "relationships": relationships,
        },
        "config": {
            "mode": "STATIC",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": _default_limits(max_steps=500, max_events=max(50_000, n_nodes * 5)),
        },
        "model": {"model_id": "poc_graph_failure", "version": "1.0.0", "method": "deterministic"},
        "initial_events": initial_events,
        "rules": [],
        "scenarios": [
            {
                "scenario_id": f"scn-graph-{n_nodes}",
                "kind": "failure_cascade",
                "entry_uids": ["cmp-000000"],
                "target_uids": [f"cmp-{n_nodes - 1:06d}"],
                "required_control": None,
            }
        ],
    }


def generate_des_workload(n_events: int, *, n_nodes: int = 500, seed: int = 101) -> dict[str, Any]:
    """Generate Discrete-Event Simulation workload (10k / 100k / 1M events) per Section 22."""
    rng = Xoshiro256StarStar(seed, stream_id=n_events)
    components = [
        {
            "uid": f"node-{i:05d}",
            "type_key": "api_service" if (i % 2 == 0) else "database",
            "failure_domain": f"az-{i % 4}",
            "exposed_public": (i % 20 == 0),
            "blocking_controls": ["rate_limiter"] if (i % 15 == 0) else [],
            "state": _base_state(),
            "quantities": {},
            "properties": {"load": i % 100, "critical": (i % 5 == 0)},
        }
        for i in range(n_nodes)
    ]

    # Schedule initial events across simultaneous waves, priorities, follow-ups, and cancellations
    # ~70% initial scheduled events + ~30% dynamically spawned follow-ups -> total processed ~ n_events
    n_initial = int(n_events * 0.72)
    initial_events: list[dict[str, Any]] = []
    event_types = ("traffic_spike", "degrade_check", "recover_probe", "config_drift")
    for i in range(n_initial):
        t_ms = int((rng.next_u64() % 5000) * 10)  # dense simultaneous waves every 10ms
        prio = int(rng.next_u64() % 200)
        node_idx = int(rng.next_u64() % n_nodes)
        etype = event_types[i % len(event_types)]
        cancelled = (i % 19 == 0)
        initial_events.append(
            {
                "event_id": f"e-{i:07d}",
                "event_type": etype,
                "target_uid": f"node-{node_idx:05d}",
                "source_uid": None,
                "rule_id": None,
                "occurred_at_ms": t_ms,
                "delay_ms": 0,
                "duration_ms": None,
                "priority": prio,
                "internal_kind": "domain",
                "cancelled": cancelled,
                "payload": {"intensity": int(rng.next_u64() % 100)},
            }
        )

    rules = [
        {
            "rule_id": "rule-spike-degrade",
            "version": "1.0.0",
            "event_type": "traffic_spike",
            "target_type_key": "api_service",
            "priority": 150,
            "condition": {
                "op": "and",
                "args": [
                    {"op": "gte", "path": "component.properties.load", "value": 40},
                    {"op": "not", "left": {"op": "has_control", "value": "rate_limiter"}},
                ],
            },
            "effects": [
                {"dimension": "availability", "value": "DEGRADED", "delay_ms": 20, "emit_event_type": "degrade_check"}
            ],
        },
        {
            "rule_id": "rule-degrade-outage",
            "version": "1.0.0",
            "event_type": "degrade_check",
            "target_type_key": None,
            "priority": 120,
            "condition": {"op": "eq", "path": "component.state.availability", "value": "DEGRADED"},
            "effects": [
                {"dimension": "availability", "value": "UNAVAILABLE", "delay_ms": 30, "emit_event_type": "recover_probe"}
            ],
        },
        {
            "rule_id": "rule-recover-op",
            "version": "1.0.0",
            "event_type": "recover_probe",
            "target_type_key": None,
            "priority": 80,
            "condition": {"op": "eq", "path": "component.state.availability", "value": "UNAVAILABLE"},
            "effects": [
                {"dimension": "availability", "value": "OPERATIONAL", "delay_ms": 0, "emit_event_type": None}
            ],
        },
    ]

    return {
        "contract_version": CONTRACT_VERSION,
        "task_id": f"des-{n_events}",
        "operation": "des_events",
        "snapshot": {
            "snapshot_id": f"snap-des-{n_events}",
            "model_version": "1.0.0",
            "components": components,
            "relationships": [],
        },
        "config": {
            "mode": "DISCRETE_TIME",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": _default_limits(max_events=n_events, max_steps=n_events, time_limit_ms=120_000),
        },
        "model": {"model_id": "poc_des_events", "version": "1.0.0", "method": "deterministic"},
        "initial_events": initial_events,
        "rules": rules,
    }


def generate_security_scenario_workload(n_nodes: int = 500, *, max_depth: int = 8, max_paths: int = 500, seed: int = 202) -> dict[str, Any]:
    """Generate abstract branching security exploration scenario (Section 23).

    Strictly defensive/abstract graph reachability with blocking controls, unknown 3VL
    properties, cycles, state deduplication, and explicit exploration caps.
    """
    rng = Xoshiro256StarStar(seed, stream_id=n_nodes)
    components: list[dict[str, Any]] = []
    relationships: list[dict[str, Any]] = []

    for i in range(n_nodes):
        tier = i % 6
        # Inject blocking controls on ~15%, unknown properties on ~15%, exposed entries on tier 0
        blocks = ["mfa_enforced"] if (i % 7 == 2 and i > 5) else []
        patched: bool | None = None if (i % 9 == 4) else (i % 3 == 0)
        components.append(
            {
                "uid": f"sec-{i:05d}",
                "type_key": "gateway" if tier == 0 else ("db_crown" if tier == 5 else "app_node"),
                "failure_domain": f"zone-{tier}",
                "exposed_public": (i < 4),
                "blocking_controls": blocks,
                "state": _base_state(),
                "quantities": {},
                "properties": {"patched": patched, "tier": tier, "segment_isolated": (i % 11 == 0)},
            }
        )

    rel_idx = 0
    for i in range(n_nodes):
        # Forward branching (3 outgoing edges per node) + occasional cycle back-edges
        for step in (1, 2, 5):
            tgt = i + step
            if tgt < n_nodes:
                relationships.append(
                    {
                        "id": f"srel-{rel_idx:06d}",
                        "source_uid": f"sec-{i:05d}",
                        "target_uid": f"sec-{tgt:05d}",
                        "type_key": "CALLS_API" if (step != 5) else "CONNECTS_TO",
                        "dependency_group": None,
                        "dependency_op": None,
                        "k_required": None,
                        "propagates_availability": False,
                        "propagates_lateral": True,
                    }
                )
                rel_idx += 1
        # Cycle edge
        if i >= 6 and i % 8 == 0:
            relationships.append(
                {
                    "id": f"srel-{rel_idx:06d}",
                    "source_uid": f"sec-{i:05d}",
                    "target_uid": f"sec-{i - 4:05d}",
                    "type_key": "ROUTES_TO",
                    "dependency_group": None,
                    "dependency_op": None,
                    "k_required": None,
                    "propagates_availability": False,
                    "propagates_lateral": True,
                }
            )
            rel_idx += 1
        # Random lateral cross-edge
        if i % 4 == 0:
            tgt = int(rng.next_u64() % n_nodes)
            if tgt != i:
                relationships.append(
                    {
                        "id": f"srel-{rel_idx:06d}",
                        "source_uid": f"sec-{i:05d}",
                        "target_uid": f"sec-{tgt:05d}",
                        "type_key": "CONNECTS_TO",
                        "dependency_group": None,
                        "dependency_op": None,
                        "k_required": None,
                        "propagates_availability": False,
                        "propagates_lateral": True,
                    }
                )
                rel_idx += 1

    targets = [f"sec-{i:05d}" for i in range(n_nodes - 10, n_nodes)]
    return {
        "contract_version": CONTRACT_VERSION,
        "task_id": f"security-scenarios-{n_nodes}",
        "operation": "security_scenarios",
        "snapshot": {
            "snapshot_id": f"snap-sec-{n_nodes}",
            "model_version": "1.0.0",
            "components": components,
            "relationships": relationships,
        },
        "config": {
            "mode": "STATIC",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": _default_limits(max_depth=max_depth, max_paths=max_paths, max_steps=20000),
        },
        "model": {"model_id": "poc_security_scenarios", "version": "1.0.0", "method": "deterministic"},
        "scenarios": [
            {
                "scenario_id": f"scn-sec-{n_nodes}",
                "kind": "attack_reachability",
                "entry_uids": [f"sec-{i:05d}" for i in range(min(4, n_nodes))],
                "target_uids": targets,
                "required_control": "mfa_enforced",
            }
        ],
    }


def generate_population_workload(
    total_participants: int,
    *,
    initial_cohorts: int = 10,
    steps: int = 60,
    enable_merge: bool = True,
    max_cohorts: int = 20_000,
) -> dict[str, Any]:
    """Generate aggregated & cohort-based population simulation workload (Section 24).

    Supports 1k / 10k / 100k / 1M / 10M participants WITHOUT per-person objects,
    plus independent control of cohort count and split/merge frequency.
    """
    base_size = total_participants // initial_cohorts
    rem = total_participants - base_size * initial_cohorts
    cohorts = []
    profiles = ["retail_user", "power_user", "mobile_client", "api_partner"]
    for i in range(initial_cohorts):
        sz = base_size + (1 if i < rem else 0)
        cohorts.append(
            {
                "cohort_id": f"coh-{i:05d}",
                "profile_id": profiles[i % len(profiles)],
                "size": sz,
                "state": "ACTIVE",
                "retry_count": 0,
                "wait_ms": 0,
            }
        )

    return {
        "contract_version": CONTRACT_VERSION,
        "task_id": f"pop-{total_participants}-c{initial_cohorts}-s{steps}",
        "operation": "population_cohorts",
        "snapshot": {
            "snapshot_id": f"snap-pop-{total_participants}",
            "model_version": "1.0.0",
            "components": [],
            "relationships": [],
        },
        "config": {
            "mode": "DISCRETE_TIME",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": _default_limits(max_cohorts=max_cohorts, max_steps=steps),
        },
        "model": {"model_id": "poc_population_cohorts", "version": "1.0.0", "method": "deterministic"},
        "populations": [
            {
                "population_id": "pop-main",
                "total_count": total_participants,
                "cohorts": cohorts,
                "steps": steps,
                "split_ratios": [
                    {"next_state": "RETRYING", "ratio_decimal": "0.35", "delta_retry": 1, "delta_wait_ms": 5000},
                    {"next_state": "WAITING", "ratio_decimal": "0.35", "delta_retry": 0, "delta_wait_ms": 10000},
                    {"next_state": "ABANDONED", "ratio_decimal": "0.30", "delta_retry": 0, "delta_wait_ms": 0},
                ],
                "enable_merge": enable_merge,
            }
        ],
    }


def generate_rule_ast_workload(n_components: int = 2000, n_rules: int = 50) -> dict[str, Any]:
    """Generate safe declarative AST/DSL expression & constraint workload (Section 25)."""
    components = [
        {
            "uid": f"ast-{i:05d}",
            "type_key": "api_service" if (i % 2 == 0) else "database",
            "failure_domain": f"az-{i % 4}",
            "exposed_public": (i % 5 == 0),
            "blocking_controls": ["waf", "mfa"] if (i % 6 == 0) else (["waf"] if (i % 3 == 0) else []),
            "state": _base_state(
                avail="DEGRADED" if (i % 7 == 0) else ("UNKNOWN" if (i % 13 == 0) else "OPERATIONAL"),
                sec="EXPOSED" if (i % 11 == 0) else "CLEAN",
            ),
            "quantities": {
                "cpu_pct": {
                    "presence": "unknown" if (i % 17 == 0) else "value",
                    "decimal_value": None if (i % 17 == 0) else f"{(i * 17) % 100}.5000",
                    "unit": "pct",
                },
                "cost_monthly": {
                    "presence": "value",
                    "decimal_value": f"{100 + (i % 50) * 12}.25",
                    "unit": "PLN",
                },
            },
            "properties": {
                "latency_ms": None if (i % 19 == 0) else (20 + (i * 7) % 400),
                "replicas": (i % 5) + 1,
                "tier": i % 4,
            },
        }
        for i in range(n_components)
    ]

    rules = []
    for r in range(n_rules):
        threshold = 50 + (r * 7) % 300
        rules.append(
            {
                "rule_id": f"ast-rule-{r:03d}",
                "version": "1.0.0",
                "event_type": "evaluate",
                "target_type_key": None,
                "priority": 100 + r,
                "condition": {
                    "op": "and",
                    "args": [
                        {
                            "op": "or",
                            "args": [
                                {"op": "gt", "path": "component.properties.latency_ms", "value": threshold},
                                {"op": "eq", "path": "component.state.availability", "value": "DEGRADED"},
                            ],
                        },
                        {
                            "op": "not",
                            "left": {"op": "has_control", "value": "mfa"},
                        },
                        {
                            "op": "lte",
                            "left": {
                                "op": "mul",
                                "left": {"op": "const", "value": "1.25"},
                                "right": {"op": "const", "value": str(10 + (r % 20))},
                            },
                            "right": {"op": "const", "value": "100.00"},
                        },
                    ],
                },
                "effects": [{"dimension": "security", "value": "EXPOSED", "delay_ms": 0, "emit_event_type": None}],
            }
        )

    return {
        "contract_version": CONTRACT_VERSION,
        "task_id": f"ast-eval-{n_components}x{n_rules}",
        "operation": "rule_ast_eval",
        "snapshot": {
            "snapshot_id": f"snap-ast-{n_components}",
            "model_version": "1.0.0",
            "components": components,
            "relationships": [],
        },
        "config": {
            "mode": "STATIC",
            "unknown_data_policy": "CONSERVATIVE_INDETERMINATE",
            "conflict_policy": "MOST_SEVERE_WINS",
            "probabilistic_config": {"mode": "disabled", "prng_algorithm": "none", "seed": None},
            "limits": _default_limits(),
        },
        "model": {"model_id": "poc_ast_rules", "version": "1.0.0", "method": "deterministic"},
        "rules": rules,
    }
