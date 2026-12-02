# InfraTwin Compute Lab

Isolated compute architecture laboratory, canonical contract specification, cross-language QA/oracle test harness, and comparative benchmark suite for **InfraTwin Studio**.

This repository empirically evaluates four compute architecture variants - **Variant A (Initial PoC Python prototype, `sim_engine`)**, **Variant B (Refined Python candidate + optional NumPy)**, **Variant C (Hybrid Python + C#/.NET 10 Release Core)**, and **Variant D (Full .NET - reference only)** - before making production architecture decisions.

> **PoC Baseline vs. Refined Candidate:** `Variant A` (`infratwin-studio@828f2b6`) is an **early Proof-of-Concept (PoC) prototype** built for rapid domain and semantic validation prior to performance engineering. To ensure a fair, apples-to-apples language comparison rather than benchmarking an unoptimized PoC against compiled C#, **Variant B** establishes the refined, algorithmically engineered Python candidate that is evaluated head-to-head against **Variant C (.NET 10)**.

> **Strict Isolation:** This lab never modifies `infratwin-studio`. When evaluating the Variant A initial PoC baseline, `infratwin-studio/backend` is mounted strictly read-only (`:ro`).

---

## Executive Summary of Findings

Full evidence-backed ADR: [`docs/ADR-COMPUTE-ARCHITECTURE.md`](docs/ADR-COMPUTE-ARCHITECTURE.md)
Full benchmark report: [`results/BENCHMARK_REPORT.md`](results/BENCHMARK_REPORT.md)

| Architectural Finding | Measured Evidence |
|---|---|
| **1. Initial PoC overhead was 85% algorithmic, NOT Python** | `cProfile` on the early PoC prototype (`infratwin-studio@828f2b6`, 1,000-node failure propagation) showed **56.5%** spent recomputing `derive_failure_domains()` (187 calls) and **28.3%** in 44,383 inner-loop Pydantic validations. Moving from the unoptimized PoC to the **refined Python candidate (Variant A → Variant B)** yielded **13.9×-90.9× speedup** (1k graph: `250.1 ms → 3.63 ms`; 10k DES: `1,112.7 ms → 12.25 ms`; 25k AST evals: `2,700.9 ms → 45.60 ms`; 10M aggregated population: `89.95 ms → 4.75 ms`). |
| **2. `.NET 10 Release` wins pure warm compute on heavy workloads…** | Warm in-memory C# beat the refined Python candidate (`Variant B`) by **2.25×-5.15×** on 10k-100k graphs, **8.78×** on 1M DES events (`672.9 ms` vs `5,906.7 ms`, **1.15M events/s**), **7.25×** on 5k branching security scenarios, and **9.44×** on 500k AST rule evals. |
| **3. …but E2E JSON/IPC serialization erases gains on 5 of 7 cases** | End-to-End (including serialization + IPC + validation), in-process **Variant B** beat **Variant C** (even with a persistent warm `.NET --worker`) on `100`-node (`0.35 ms` vs `4.08 ms`), `10k`-node (`109.7 ms` vs `295.8 ms`), `100k`-node (`1,441.6 ms` vs `3,339.0 ms`), `100k` DES (`337.5 ms` vs `414.4 ms`), and `5k` security (`80.4 ms` vs `172.2 ms`). Variant C won E2E only on compact compute-dense payloads with a persistent worker (`10k×50` AST: **2.85×**; `87k` cohorts: **1.26×**). |
| **4. Local-first RAM & Windows 11 distribution** | On 100k-node graphs, `.NET` peak RSS reached `969 MB` (and a persistent `.NET` worker retained **`1,435 MB`**) vs `431 MB` process RSS (`66.8 MB` traced working peak) for Variant B. Natively on Windows 11 with Smart App Control, unsigned local `.NET` assemblies hit `FileLoadException (0x800711C7)` (requiring Authenticode code signing outside Docker). |
| **5. Pre-registered weighted ADR score (12 frozen criteria)** | **Variant B: `4.353`** > Variant A: `3.485` > Variant D (ref): `3.444` > **Variant C: `3.003`**. Across 24 one-at-a-time ±20% perturbations and **10,000 Monte Carlo** simultaneous ±20% weight perturbations, **Variant B won 100.0%** (`min margin +0.7505`). |

---

## Repository Structure

```text
infratwin-compute-lab/
├── Dockerfile.bench                      # Reproducible Linux container (.NET 10 SDK + Python 3.12)
├── contracts/
│   ├── schemas/
│   │   └── compute_envelope.schema.json  # Canonical Draft 2020-12 JSON Schema (19 compute domains, 8 data states)
│   ├── generate_types.py                 # Single-source codegen for Python, TypeScript, and C#
│   └── generated/
│       ├── contracts.py                  # Auto-generated Python contract bindings
│       └── contracts.d.ts                # Auto-generated TypeScript contract bindings
├── dotnet/
│   ├── NuGet.Config                      # Offline zero-dependency NuGet config
│   ├── InfraTwin.Poc.Core/               # Minimal pure-BCL .NET 10 core (9 algorithms, Xoshiro256**, exact decimal)
│   └── InfraTwin.Poc.Runner/             # Cross-platform CLI (--file, --stdin, --worker, --bench, --prng-check)
├── python/poc/
│   ├── engine_variant_a.py               # Variant A adapter (optional read-only import of initial PoC sim_engine)
│   ├── engine_variant_b.py               # Variant B (Refined Python candidate: CSR adjacency, Zobrist hash, compiled safe AST)
│   ├── adapter.py                        # Secure Python <-> .NET ExecutionAdapter (schema, caps, scrubbed env, kill tree)
│   ├── generators.py                     # Deterministic synthetic workload generators (100..100k graphs, 10k..1M DES, 10M pop)
│   ├── prng.py                           # Cross-language bit-exact SplitMix64 + Xoshiro256** PRNG
│   ├── run_benchmarks.py                 # Full 8-suite comparative + E2E IPC + local-first resource benchmark runner
│   └── sensitivity_analysis.py           # Pre-registered 12-criteria weighted matrix + ±20% Monte Carlo sensitivity check
├── tests/
│   ├── test_contracts.py                 # Schema compliance, 0-drift codegen, 8-state roundtrip, cross-language PRNG
│   ├── test_oracles_and_differential.py  # 13 independent reference oracles, 3-way differential, Hypothesis permutation tests
│   └── test_concurrency_and_security.py  # Multithread/multiprocess isolation, cancellation, injection/traversal/limits/env scrub
├── docs/
│   ├── PRE_REGISTERED_CRITERIA.md        # Audit taxonomy, 6 hypotheses (H1-H6), and frozen 12-criteria weights
│   ├── DETERMINISM_SPEC.md               # Canonical ordering, 8 data states, ROUND_HALF_EVEN Decimal, PRNG & versioning spec
│   └── ADR-COMPUTE-ARCHITECTURE.md       # Evidence-backed ADR & proposed Decision B (with future P2/P3 re-evaluation triggers)
└── results/
    ├── BENCHMARK_REPORT.md               # Human-readable comparative benchmark report
    ├── benchmark_results.json            # Full raw JSON benchmark telemetry & cProfile captures
    └── sensitivity_analysis.json         # Decision matrix & 10,000-iteration ±20% sensitivity output
```

---

## Quickstart: Reproducing QA Tests & Benchmarks

The recommended and fully reproducible way to run both the `.NET 10` Release binary and `Python 3.12` on the exact same OS/kernel/allocator is via `Dockerfile.bench`.

### 1. Build the reproducible lab image

```bash
docker build -t infratwin-compute-lab-bench -f Dockerfile.bench .
```

### 2. Build `.NET 10` Release & run the full 38-test QA / Oracle / Security suite

**Standalone mode** (runs all contract, PRNG, 13 reference oracles, Variant B vs C differential, Hypothesis permutation, concurrency, and security boundary tests - Variant A checks gracefully skip if `infratwin-studio` is not mounted):

```bash
docker run --rm \
  -v "$(pwd):/poc" \
  infratwin-compute-lab-bench \
  bash -lc "dotnet restore /poc/dotnet/InfraTwin.Poc.Runner/InfraTwin.Poc.Runner.csproj --configfile /poc/dotnet/NuGet.Config && dotnet build /poc/dotnet/InfraTwin.Poc.Runner/InfraTwin.Poc.Runner.csproj -c Release --no-restore && pytest -v"
```

**Full 3-way mode (with read-only `infratwin-studio` initial PoC baseline mounted):**

```bash
docker run --rm \
  -v "$(pwd):/poc" \
  -v "/path/to/infratwin-studio/backend:/studio_backend:ro" \
  -e INFRATWIN_STUDIO_BACKEND=/studio_backend \
  infratwin-compute-lab-bench \
  bash -lc "dotnet restore /poc/dotnet/InfraTwin.Poc.Runner/InfraTwin.Poc.Runner.csproj --configfile /poc/dotnet/NuGet.Config && dotnet build /poc/dotnet/InfraTwin.Poc.Runner/InfraTwin.Poc.Runner.csproj -c Release --no-restore && pytest -v"
```

### 3. Run the full 8-suite comparative & E2E IPC benchmark suite

```bash
docker run --rm \
  -v "$(pwd):/poc" \
  -v "/path/to/infratwin-studio/backend:/studio_backend:ro" \
  -e INFRATWIN_STUDIO_BACKEND=/studio_backend \
  infratwin-compute-lab-bench \
  python3 /poc/python/poc/run_benchmarks.py
```

Outputs are written to `results/benchmark_results.json` and `results/BENCHMARK_REPORT.md`.

### 4. Re-run contract codegen drift check & ADR sensitivity analysis

```bash
python3 contracts/generate_types.py
python3 python/poc/sensitivity_analysis.py
```

---

## Security & Determinism Guarantees Tested

- **Zero arbitrary code execution:** Strict declarative AST/DSL (`max_depth <= 12`, allowlisted operators only) - no `eval`, `exec`, or Roslyn Scripting.
- **Process boundary hardening (`python/poc/adapter.py`):** `shell=False` always, safe `task_id` allowlist, path-traversal guards, input/output byte caps, JSON depth caps, scrubbed minimal subprocess environment (zero host secrets leaked), isolated per-job temp directories with `finally` cleanup, and full process-tree termination on cancel/timeout.
- **Bit-exact cross-language determinism:** Canonical 8-tuple event ordering, `ROUND_HALF_EVEN` exact `Decimal` arithmetic, lossless preservation of all 8 special data states (`zero`, `null`, `unknown`, `not_applicable`, `not_calculated`, `disabled`, `incomplete`, `limit_reached`), and bit-exact `SplitMix64 + Xoshiro256**` PRNG streams across Python and .NET 10.

---

## Local-First Message Broker & Task Execution Lab (`messaging/`)

In addition to the Python vs C#/.NET compute core benchmark, this repository hosts a full reproducible benchmark suite under [`messaging/`](messaging/README.md) evaluating **7 message broker & task execution stacks (Variants A-G)** plus a single-framework split-pool control (`A_split`) and hybrid sizing profiles (`G1`-`G3`):

- **Variants Evaluated:** Redis + Dramatiq (`A` & `A_split`), Redis + RQ (`B`), Redis Streams + Taskiq (`C`), RabbitMQ + Dramatiq (`D`), NATS JetStream + Taskiq (`E`), PostgreSQL + Procrastinate (`F`), and Redis + Dramatiq + Taskiq (`G1`/`G2`/`G3`).
- **Pre-Registered Criteria:** [`messaging/PRE_REGISTERED_CRITERIA.md`](messaging/PRE_REGISTERED_CRITERIA.md)
- **Full Benchmark Report (Level 1 / Level 2 / Fault Injection / Level 3 E2E / Sensitivity):** [`messaging/BENCHMARK_REPORT.md`](messaging/BENCHMARK_REPORT.md)
- **Proposed ADR (Status: `PROPOSED`):** [`messaging/ADR-MESSAGING-ARCHITECTURE.md`](messaging/ADR-MESSAGING-ARCHITECTURE.md)
