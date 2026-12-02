"""Contract schema, codegen drift, 8-state preservation, Decimal & PRNG bit-exactness tests (INFRA-378, INFRA-380)."""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import jsonschema
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "contracts" / "generated"))

import contracts as gen_py  # type: ignore[import-not-found]
from poc import engine_variant_b, generators
from poc.adapter import DEFAULT_RUNNER_DLL, DotNetExecutionAdapter, _runner_cmd_prefix
from poc.prng import Xoshiro256StarStar

SCHEMA_PATH = ROOT / "contracts" / "schemas" / "compute_envelope.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
IN_VALIDATOR = jsonschema.Draft202012Validator(SCHEMA)
OUT_VALIDATOR = jsonschema.Draft202012Validator(
    {"$schema": SCHEMA["$schema"], "$defs": SCHEMA["$defs"], "$ref": "#/$defs/ComputeResult"}
)


def test_codegen_zero_drift_across_python_ts_and_csharp() -> None:
    """Single canonical JSON Schema hash must match generated Python, TS, and C# artifacts."""
    actual_sha = hashlib.sha256(SCHEMA_PATH.read_bytes()).hexdigest()
    assert gen_py.SCHEMA_SHA256 == actual_sha
    assert gen_py.CONTRACT_VERSION == "1.0.0"

    ts_text = (ROOT / "contracts" / "generated" / "contracts.d.ts").read_text(encoding="utf-8")
    cs_text = (ROOT / "dotnet" / "InfraTwin.Poc.Core" / "GeneratedContracts.cs").read_text(encoding="utf-8")
    assert actual_sha in ts_text, "TypeScript bindings drifted from canonical JSON Schema!"
    assert actual_sha in cs_text, "C# bindings drifted from canonical JSON Schema!"


def test_all_generated_workloads_conform_to_canonical_schema() -> None:
    workloads = [
        generators.generate_graph_workload(100, operation="graph_build_and_traverse"),
        generators.generate_graph_workload(100, operation="failure_propagation"),
        generators.generate_graph_workload(100, operation="state_dedup"),
        generators.generate_des_workload(500, n_nodes=50),
        generators.generate_security_scenario_workload(100, max_depth=6, max_paths=50),
        generators.generate_population_workload(10_000, initial_cohorts=10, steps=10),
        generators.generate_rule_ast_workload(100, n_rules=10),
    ]
    for payload in workloads:
        errors = list(IN_VALIDATOR.iter_errors(payload))
        assert not errors, f"Schema validation failed for {payload['task_id']}: {errors[0].message}"


def test_eight_data_states_and_12_versioning_fields_lossless_roundtrip() -> None:
    """All 8 special data states plus 'value' survive JSON -> Python -> .NET 10 -> JSON without coercion."""
    all_states = [
        ("p_value", {"presence": "value", "decimal_value": "42.1250", "unit": "ms"}),
        ("p_zero", {"presence": "zero", "decimal_value": "0", "unit": "ms"}),
        ("p_null", {"presence": "null", "decimal_value": None, "unit": None}),
        ("p_unknown", {"presence": "unknown", "decimal_value": None, "unit": "ms"}),
        ("p_na", {"presence": "not_applicable", "decimal_value": None, "unit": None}),
        ("p_nc", {"presence": "not_calculated", "decimal_value": None, "unit": None}),
        ("p_dis", {"presence": "disabled", "decimal_value": None, "unit": None}),
        ("p_inc", {"presence": "incomplete", "decimal_value": "12.50", "unit": "PLN"}),
        ("p_lim", {"presence": "limit_reached", "decimal_value": "100.00", "unit": "count"}),
    ]
    payload = generators.generate_graph_workload(20, operation="graph_build_and_traverse")
    payload["parameters"] = [{"name": k, "value": v} for k, v in all_states]

    res_b = engine_variant_b.execute(payload)
    adapter = DotNetExecutionAdapter()
    res_c, _ = adapter.execute_stdin(payload)

    for res in (res_b, res_c):
        assert not list(OUT_VALIDATOR.iter_errors(res))
        for req_field in gen_py.RESULT_REQUIRED_FIELDS:
            assert req_field in res
        for k, expected in all_states:
            assert res["parameters"][k]["presence"] == expected["presence"]
            assert res["parameters"][k]["decimal_value"] == expected["decimal_value"]
            assert res["parameters"][k]["unit"] == expected["unit"]

    assert res_b["state_digest"] == res_c["state_digest"]


@pytest.mark.parametrize("seed,stream_id", [(42, 0), (42, 7), (1337, 99), (0, 1), (999999999, 12345)])
def test_cross_language_prng_bit_exact(seed: int, stream_id: int) -> None:
    """SplitMix64 + Xoshiro256** must generate bit-for-bit identical u64 & f64 streams in Python & C#."""
    cmd = _runner_cmd_prefix(DEFAULT_RUNNER_DLL) + ["--prng-check", str(seed), str(stream_id), "100"]
    proc = subprocess.run(cmd, capture_output=True, check=True, timeout=20)
    cs_out = json.loads(proc.stdout.decode("utf-8"))

    rng_u = Xoshiro256StarStar(seed, stream_id=stream_id)
    py_u64 = [rng_u.next_u64() for _ in range(100)]
    rng_f = Xoshiro256StarStar(seed, stream_id=stream_id)
    py_f64 = [rng_f.next_f64() for _ in range(100)]

    assert cs_out["u64"] == py_u64
    assert cs_out["f64"] == py_f64
