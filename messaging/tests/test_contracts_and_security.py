"""Unit, Contract Schema, Security Boundary, Cache & Router Tests (Sections 6, 28, 29)."""
from __future__ import annotations

import json
import pickle
from pathlib import Path

import jsonschema
import pytest
import yaml
from rq.serializers import JSONSerializer

from messaging.contracts.models import (
    CONTRACT_VERSION,
    MAX_ENVELOPE_BYTES,
    ErrorClass,
    JobEnvelope,
    JobStatus,
    ResourceLimits,
    TransientJobError,
    ValidationJobError,
    WorkloadClass,
    classify_exception,
    deserialize_envelope,
    serialize_envelope,
)
from messaging.job_manager.router import JobRouter, STATIC_ROUTE_TABLE
from messaging.oracles.reference_oracles import compute_expected_digest
from messaging.workloads.cache import PreparedModelCache

MESSAGING_DIR = Path(__file__).resolve().parents[1]
SCHEMA_PATH = MESSAGING_DIR / "contracts" / "job_envelope.schema.json"
COMPOSE_PATH = MESSAGING_DIR / "compose.yaml"


def test_envelope_conforms_to_draft_2020_12_schema():
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    env = JobEnvelope.make(
        "failure_propagation",
        project_id="proj-sec-01",
        snapshot_id="snap-01",
        priority=8,
        execution_parameters={"n_nodes": 500, "seed": 42},
        deadline_s=30.0,
    )
    data = json.loads(serialize_envelope(env))
    jsonschema.validate(instance=data, schema=schema)
    restored = deserialize_envelope(json.dumps(data))
    assert restored.job_id == env.job_id
    assert restored.contract_version == CONTRACT_VERSION
    assert restored.idempotency_key == env.idempotency_key


def test_thin_message_rejects_embedded_graphs_and_oversized_payloads():
    with pytest.raises(ValueError, match="Thin-message violation"):
        JobEnvelope.make(
            "failure_propagation",
            execution_parameters={"components": [{"uid": "c1"}], "relationships": []},
        )

    huge_env = JobEnvelope.make(
        "empty_task",
        execution_parameters={"pad": "x" * (MAX_ENVELOPE_BYTES + 1024)},
    )
    with pytest.raises(ValidationJobError, match="exceeds hard cap"):
        serialize_envelope(huge_env)


def test_security_rejects_secrets_unsafe_ids_and_deep_nesting():
    for bad_key in ("password", "api_key", "access_token", "my_secret_value", "private_key"):
        with pytest.raises(ValueError, match="Secret-bearing key forbidden"):
            JobEnvelope.make("empty_task", execution_parameters={bad_key: "top-secret"})

    for bad_id in ("job; rm -rf /", "../etc/passwd", "job$(whoami)", "job with spaces"):
        with pytest.raises(ValueError, match="Unsafe or malformed identifier"):
            JobEnvelope.make("empty_task", job_id=bad_id)

    nested: dict = {}
    cur = nested
    for _ in range(20):
        cur["a"] = {}
        cur = cur["a"]
    with pytest.raises(ValueError, match="depth exceeds limit"):
        JobEnvelope.make("empty_task", execution_parameters=nested)


def test_security_rejects_malformed_json_and_pickle_bytes():
    class Exploit:
        def __reduce__(self):
            return (eval, ("1+1",))

    pickled = pickle.dumps(Exploit())
    with pytest.raises(Exception):
        deserialize_envelope(pickled)
    with pytest.raises(Exception):
        JSONSerializer.loads(pickled)
    with pytest.raises(ValidationJobError):
        deserialize_envelope("{not-valid-json")


def test_security_compose_exposes_zero_public_host_ports():
    cfg = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    for svc_name, svc_def in cfg.get("services", {}).items():
        assert "ports" not in svc_def, f"Service {svc_name} must NOT expose host ports!"


def test_error_classification_and_all_9_job_statuses():
    assert len(JobStatus) == 9
    assert classify_exception(TransientJobError("net blip")) == ErrorClass.TRANSIENT
    assert classify_exception(ValidationJobError("bad model")) == ErrorClass.VALIDATION
    assert classify_exception(ConnectionError("dropped")) == ErrorClass.TRANSIENT
    assert classify_exception(ValueError("bad value")) == ErrorClass.VALIDATION
    assert classify_exception(MemoryError("oom")) == ErrorClass.LIMIT_EXCEEDED


def test_static_router_prevents_unregistered_jobs_and_routes_variant_g():
    r_basic = JobRouter(mode="basic")
    r_g = JobRouter(mode="variant_g")

    cpu_env = JobEnvelope.make("failure_propagation")
    cpu_routed, dec_cpu = r_g.apply(cpu_env)
    assert dec_cpu.workload_class == WorkloadClass.CPU_BOUND
    assert cpu_routed.execution_framework == "dramatiq"
    assert cpu_routed.queue == "cpu.simulation"

    io_env = JobEnvelope.make("vulnerability_fetch")
    io_routed, dec_io = r_g.apply(io_env)
    assert dec_io.workload_class == WorkloadClass.IO_BOUND
    assert io_routed.execution_framework == "taskiq"
    assert io_routed.queue == "io.integrations"

    basic_routed, _ = r_basic.apply(io_env)
    assert basic_routed.queue == "io"

    with pytest.raises(ValidationJobError, match="Unregistered job_type"):
        r_g.resolve("nonexistent_malicious_task")

    assert len(STATIC_ROUTE_TABLE) >= 16


def test_prepared_model_cache_reuse_invalidation_and_oracle_parity():
    cache = PreparedModelCache(max_entries=2)
    e1, hit1 = cache.get_or_prepare("snap-test-1", n_nodes=100, seed=42)
    e2, hit2 = cache.get_or_prepare("snap-test-1", n_nodes=100, seed=42)
    assert hit1 is False
    assert hit2 is True
    assert e1.digest == e2.digest

    # Verify cached failure propagation matches independent Compute Lab oracle bit-for-bit
    from messaging.workloads.catalog import _run_cached_failure_propagation

    res = _run_cached_failure_propagation(e2)
    env = JobEnvelope.make("failure_propagation", execution_parameters={"n_nodes": 100, "seed": 42})
    assert res["state_digest"] == compute_expected_digest(env)

    removed = cache.invalidate("snap-test-1")
    assert removed == 1
    _, hit3 = cache.get_or_prepare("snap-test-1", n_nodes=100, seed=42)
    assert hit3 is False


def test_all_reference_oracles_and_published_artifacts_integrity():
    # Verify deterministic oracle generation for every core workload type
    oracle_cases = [
        JobEnvelope.make("empty_task", execution_parameters={"pad": "abc"}),
        JobEnvelope.make("quick_analysis", execution_parameters={"n_nodes": 100, "seed": 42}),
        JobEnvelope.make("graph_analysis", execution_parameters={"n_nodes": 200, "seed": 42}),
        JobEnvelope.make("failure_propagation", execution_parameters={"n_nodes": 200, "seed": 42}),
        JobEnvelope.make("discrete_event_sim", execution_parameters={"n_events": 1000, "n_nodes": 100, "seed": 101}),
        JobEnvelope.make("rule_evaluation", execution_parameters={"n_components": 100, "n_rules": 10}),
        JobEnvelope.make("population_simulation", execution_parameters={"total_population": 10000, "initial_cohorts": 8, "steps": 5}),
        JobEnvelope.make("vulnerability_fetch", execution_parameters={"batch": 1, "count": 10}),
        JobEnvelope.make("data_sync", execution_parameters={"page": 1, "size": 20}),
    ]
    for env in oracle_cases:
        d1 = compute_expected_digest(env)
        d2 = compute_expected_digest(env)
        assert d1 is not None and len(d1) >= 12 and d1 == d2

    # Verify all generated benchmark, sensitivity, CSV, and chart artifacts exist and parse cleanly
    res_dir = MESSAGING_DIR / "results"
    charts_dir = MESSAGING_DIR / "reports" / "charts"
    bench_json = json.loads((res_dir / "benchmark_results.json").read_text(encoding="utf-8"))
    sens_json = json.loads((res_dir / "sensitivity_analysis.json").read_text(encoding="utf-8"))
    assert len(bench_json["variant_metrics"]) == 10
    assert abs(sum(sens_json["frozen_weights_pct"].values()) - 100.0) < 1e-9
    for csv_name in (
        "level1_broker_summary.csv",
        "level2_framework_summary.csv",
        "level2_mixed_7profiles.csv",
        "level2_prepared_cache.csv",
        "decision_matrix_scores.csv",
    ):
        assert (res_dir / csv_name).stat().st_size > 100
    assert len(list(charts_dir.glob("*.png"))) == 6

    # Verify public English documentation hygiene (no internal Plane IDs or secrets leaked)
    for doc in ("README.md", "PRE_REGISTERED_CRITERIA.md", "BENCHMARK_REPORT.md", "ADR-MESSAGING-ARCHITECTURE.md"):
        text = (MESSAGING_DIR / doc).read_text(encoding="utf-8")
        assert "INFRA-" not in text, f"Internal Plane identifier found in public doc {doc}"
        assert "benchredis" not in text and "benchpass" not in text and "benchamqp" not in text

