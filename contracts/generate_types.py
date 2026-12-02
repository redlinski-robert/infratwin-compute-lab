"""Single-source-of-truth contract codegen from compute_envelope.schema.json (INFRA-378).

Generates synchronized enum/constants/type definitions for:
- Python: contracts/generated/contracts.py
- TypeScript: contracts/generated/contracts.d.ts
- C#: dotnet/InfraTwin.Poc.Core/GeneratedContracts.cs
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCHEMA_PATH = ROOT / "contracts" / "schemas" / "compute_envelope.schema.json"


def generate_all() -> dict[str, str]:
    raw_bytes = SCHEMA_PATH.read_bytes()
    schema_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    schema = json.loads(raw_bytes.decode("utf-8"))
    defs = schema["$defs"]

    contract_version = schema["properties"]["contract_version"]["const"]
    data_states = defs["DataPresenceState"]["enum"]
    tri_states = defs["TriState"]["enum"]
    operations = schema["properties"]["operation"]["enum"]
    rel_types = defs["Relationship"]["properties"]["type_key"]["enum"]
    avail_states = defs["ComponentState"]["properties"]["availability"]["enum"]
    sec_states = defs["ComponentState"]["properties"]["security"]["enum"]
    ast_ops = defs["ConditionExpr"]["properties"]["op"]["enum"]
    completeness = defs["ComputeResult"]["properties"]["completeness_status"]["enum"]
    result_required = defs["ComputeResult"]["required"]

    # 1. Python generated bindings
    py_out = ROOT / "contracts" / "generated" / "contracts.py"
    py_out.parent.mkdir(parents=True, exist_ok=True)
    py_src = f'''"""AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY."""
from __future__ import annotations

from enum import Enum

CONTRACT_VERSION = {contract_version!r}
SCHEMA_SHA256 = {schema_sha256!r}


class DataPresenceState(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in data_states) + '''

class TriState(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in tri_states) + '''

class OperationKind(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in operations) + '''

class AvailabilityState(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in avail_states) + '''

class SecurityState(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in sec_states) + '''

class CompletenessStatus(str, Enum):
''' + "".join(f'    {s.upper()} = {s!r}\n' for s in completeness) + f'''

RELATIONSHIP_TYPES: tuple[str, ...] = {tuple(rel_types)!r}
AST_OPERATORS: tuple[str, ...] = {tuple(ast_ops)!r}
RESULT_REQUIRED_FIELDS: tuple[str, ...] = {tuple(result_required)!r}
'''
    py_out.write_text(py_src, encoding="utf-8", newline="\n")

    # 2. TypeScript generated bindings
    ts_out = ROOT / "contracts" / "generated" / "contracts.d.ts"
    ts_union = lambda vals: " | ".join(json.dumps(v) for v in vals)
    ts_src = f'''// AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY.
export const CONTRACT_VERSION = {json.dumps(contract_version)};
export const SCHEMA_SHA256 = {json.dumps(schema_sha256)};

export type DataPresenceState = {ts_union(data_states)};
export type TriState = {ts_union(tri_states)};
export type OperationKind = {ts_union(operations)};
export type RelationshipType = {ts_union(rel_types)};
export type AvailabilityState = {ts_union(avail_states)};
export type SecurityState = {ts_union(sec_states)};
export type AstOperator = {ts_union(ast_ops)};
export type CompletenessStatus = {ts_union(completeness)};

export interface OptionalNumericValue {{
  presence: DataPresenceState;
  decimal_value?: string | null;
  unit?: string | null;
}}

export interface ResultVersioningMetadata {{
  contract_version: typeof CONTRACT_VERSION;
  engine_version: string;
  execution_implementation_id: string;
  model_version: string;
  input_snapshot_id: string;
  rules_version: string;
  parameters: Record<string, unknown>;
  computation_method: string;
  limits: Record<string, number>;
  probabilistic_config: Record<string, unknown>;
  completeness_status: CompletenessStatus;
  validation_info: Record<string, unknown>;
}}
'''
    ts_out.write_text(ts_src, encoding="utf-8", newline="\n")

    # 3. C# generated bindings
    cs_out = ROOT / "dotnet" / "InfraTwin.Poc.Core" / "GeneratedContracts.cs"
    cs_out.parent.mkdir(parents=True, exist_ok=True)
    cs_arr = lambda vals: ", ".join(json.dumps(v) for v in vals)
    cs_src = f'''// AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY.
#nullable enable
using System;
using System.Collections.Generic;

namespace InfraTwin.Poc.Core;

public static class CanonicalContracts
{{
    public const string ContractVersion = {json.dumps(contract_version)};
    public const string SchemaSha256 = {json.dumps(schema_sha256)};

    public static readonly string[] DataPresenceStates = new[] {{ {cs_arr(data_states)} }};
    public static readonly string[] TriStates = new[] {{ {cs_arr(tri_states)} }};
    public static readonly string[] Operations = new[] {{ {cs_arr(operations)} }};
    public static readonly string[] RelationshipTypes = new[] {{ {cs_arr(rel_types)} }};
    public static readonly string[] AvailabilityStates = new[] {{ {cs_arr(avail_states)} }};
    public static readonly string[] SecurityStates = new[] {{ {cs_arr(sec_states)} }};
    public static readonly string[] AstOperators = new[] {{ {cs_arr(ast_ops)} }};
    public static readonly string[] CompletenessStatuses = new[] {{ {cs_arr(completeness)} }};
    public static readonly string[] ResultRequiredFields = new[] {{ {cs_arr(result_required)} }};
}}
'''
    cs_out.write_text(cs_src, encoding="utf-8", newline="\n")

    return {
        "schema_sha256": schema_sha256,
        "python": str(py_out),
        "typescript": str(ts_out),
        "csharp": str(cs_out),
    }


if __name__ == "__main__":
    print(json.dumps(generate_all(), indent=2))
