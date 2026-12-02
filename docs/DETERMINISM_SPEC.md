# Cross-Language Compute Contracts & Determinism Specification (INFRA-378)

- **Contract Version:** `1.0.0`
- **Canonical Source of Truth:** `contracts/schemas/compute_envelope.schema.json` (JSON Schema Draft 2020-12)
- **Generated Language Bindings:** Python (`contracts/generated/contracts.py`), TypeScript (`contracts/generated/contracts.d.ts`), C# (`dotnet/InfraTwin.Poc.Core/GeneratedContracts.cs`) - generated deterministically by `contracts/generate_types.py`. Manual divergent edits are forbidden and caught by drift tests.

---

## 1. Eight Disjoint Data Presence / Value States (Section 12)

Every optional or computed value in compute contracts MUST distinguish:

| State | Meaning | Coerced to 0? |
|---|---|---|
| `zero` | Measured/computed exact numeric zero (`0`, `Decimal("0")`) | Exact 0 |
| `null` | Explicitly absent field / intentionally unset | NEVER |
| `unknown` | Missing input or unresolved 3-valued Kleene logic (`TriState.UNKNOWN`) | NEVER |
| `not_applicable` | Dimension/metric does not apply to this component/scenario | NEVER |
| `not_calculated` | Optional subsystem disabled or skipped by scope | NEVER |
| `disabled` | Feature/control/probability mode explicitly turned off | NEVER |
| `incomplete` | Execution stopped before fixed point/end (cancelled/oscillation/partial) | NEVER |
| `limit_reached` | Hard cap triggered (`max_events`, `max_steps`, `max_cohorts`, `max_paths`, `time_limit_ms`) | NEVER |

---

## 2. Numeric Types, Units & Financial Precision

- **Integers:** Signed 64-bit (`int64`), bounded by `[-10^15, 10^15]` to preserve lossless JSON interoperability across Python, TypeScript (IEEE-754 safe int up to `2^53 - 1`), and C# (`long`).
- **Logical Time:** Exact non-negative `int64` milliseconds (`occurred_at_ms`, `delay_ms`, `duration_ms`). Zero reliance on wall-clock time or floating-point drift.
- **Exact Decimals (Financial & Unit Quantities):** Serialized in JSON as canonical base-10 strings (e.g. `"1234.5600"`) and processed via Python `decimal.Decimal` and C# `decimal` (128-bit base-10, 28-29 significant digits). Explicit rounding policy: **`ROUND_HALF_EVEN` (banker's rounding)** to declared `scale` (default `4` decimal places for intermediate quantities, `2` for currency totals). `NaN`, `Infinity`, `-Infinity`, and division by zero are strictly rejected.
- **Floating-Point Metrics:** IEEE-754 `float64` (`double`), permitted ONLY for explicitly marked non-financial metrics where tolerances apply.

---

## 3. Canonical Ordering & Cross-Language Equivalence Rules (Section 13)

1. **Event Queue Tie-Breaking Key:**
   `(occurred_at_ms ASC, -priority ASC, internal_kind_rank ASC, target_uid ASC [ordinal UTF-8], rule_id ASC, event_type ASC, source_uid ASC, event_id ASC)`
   where `internal_kind_rank`: `revert_effects=0`, `apply_delayed_effects=1`, `domain=2`.
   **Ordinal UTF-8 (`StringComparison.Ordinal` in C#, default code-point `<` in Python)** is MANDATORY everywhere - locale/culture-sensitive sorting is strictly forbidden!
2. **Simultaneous Effects Resolution:** All events sharing `occurred_at_ms` execute in a canonical wave; conflicting writes to the same `(component_uid, dimension/slot)` are resolved deterministically via `ConflictPolicy` (`ERROR_ON_CONFLICT`, `MARK_INDETERMINATE`, `PRIORITY_WINS`, `MOST_SEVERE_WINS`).
3. **Graph & Collection Iteration:** Adjacency lists, component lists, rule lists, and cohort lists are sorted by canonical ordinal IDs at load time before traversal. Hash-table iteration order (`dict`/`HashSet`/`Dictionary`) NEVER affects output or traversal order.
4. **Canonical State Vector Hash (Deduplication & Oscillation Detection):**
   - Sorted component UIDs (ordinal UTF-8); per component: 9 dimension integer codes + sorted capability statuses + sorted exact quantity strings.
   - Hash algorithm: SHA-256 over canonical UTF-8 byte encoding (or incremental 64-bit SplitMix64-mixed Zobrist XOR digest for fast oscillation pre-check backed by exact vector confirmation to prevent hash collision false positives).
5. **Exact Bit-for-Bit vs Tolerated Numeric Equivalence Matrix:**

| Output Category | Equivalence Requirement | Allowed Tolerance |
|---|---|---|
| Discrete 9D `ComponentState`, capabilities, `TriState` (3VL) | **Exact match** | `0` |
| Event processing order, `SimulationTrace` sequence, causal paths | **Exact match** | `0` |
| Affected component UID sets, deduplicated scenario sets, attack paths | **Exact match** | `0` |
| Termination & completeness status (`FIXED_POINT`, `OSCILLATION_DETECTED`, `limit_reached`, etc.) | **Exact match** | `0` |
| Population / cohort integer headcount conservation & split remainders (largest-remainder deterministic tie-break by ordinal cohort key) | **Exact match** | `0` |
| Financial & unit `Decimal` outputs (with `ROUND_HALF_EVEN`) | **Exact match** | `0` (exact to declared scale) |
| Floating-point aggregate rates / throughput / continuous metrics | **Documented tolerance** | `abs <= 1e-9` or `rel <= 1e-9` |
| Probabilistic / Monte Carlo empirical quantiles (when enabled in future) | **Exact stream replay** using shared PRNG algorithm below | `0` (with identical PRNG) / statistical CI otherwise |

6. **Cross-Language Reproducible PRNG Standard (Future Probabilistic / Monte Carlo):**
   - Passing the same integer seed to Python `random.Random` (Mersenne Twister) vs `numpy.random` (PCG64) vs C# `System.Random` (Xoshiro256**) produces **completely different** sequences.
   - Therefore, any cross-language probabilistic mode MUST implement the explicit, self-contained **SplitMix64-seeded Xoshiro256\*\*** algorithm over unsigned 64-bit integers (`uint64`) with explicit `stream_id` and `step` indexing, verified by shared golden test vectors across Python and C#.

---

## 4. Result & Cache 12-Field Versioning Metadata (Section 14)

Every simulation result envelope and `SimulationCache` compatibility key MUST carry:
1. `engine_version`
2. `execution_implementation_id` (e.g. `python-current-sim-engine`, `python-optimized`, `dotnet-10-poc`)
3. `contract_version` (`1.0.0`)
4. `model_version`
5. `input_snapshot_id`
6. `rules_version`
7. `parameters`
8. `computation_method` (`deterministic_static`, `deterministic_des`, `cohort_deterministic`, etc.)
9. `limits` (`max_steps`, `max_events`, `max_paths`, `max_cohorts`, `time_limit_ms`)
10. `probabilistic_config` (`{"mode": "disabled"}` by default)
11. `completeness_status` (`complete`, `incomplete`, `limit_reached`)
12. `validation_info` (`schema_valid`, `oracle_checked`, `warnings`)
