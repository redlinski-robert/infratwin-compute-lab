# Pre-Registered Compute Architecture Audit & Decision Criteria (INFRA-377)

- **Date Frozen (BEFORE benchmark execution):** 2026-12-02
- **Pinned Initial PoC Baseline:** `infratwin-studio` @ `828f2b6` (early Proof-of-Concept prototype, read-only)
- **Target Workstation (Actual Owner Hardware):** Windows 11 x64, Intel 18 logical processors, 15.4 GB RAM (tight memory budget under local-first stack: OS + browser + frontend + FastAPI + PG 17 + Neo4j 5.26 + Redis + Dramatiq)

---

> **Methodological Note (Initial PoC Baseline vs. Refined Candidate):** `Variant A` (`infratwin-studio@828f2b6`) is an **early Proof-of-Concept (PoC) prototype** built intentionally to validate domain semantics and simulation contracts before performance engineering. Comparing an unoptimized PoC directly against compiled `.NET 10` would conflate prototype algorithmic shortcuts with language runtime limits. This study therefore first establishes **Variant B (Refined Python Candidate)** using standard data-structure and algorithmic engineering in Python, and evaluates **Variant B** apples-to-apples against **Variant C (Hybrid Python + .NET 10)**.

## 1. Verified Initial PoC Bottleneck Taxonomy (Separating Algorithm/DB/Architecture vs Language)

| Class | Verified Findings in Initial PoC Prototype (`infratwin-studio@828f2b6`) | Requires C#? |
|---|---|---|
| **Algorithmic / Data Structures** | Missing adjacency index on `SimulationWorldState` (`sim_engine/effects.py:258-262`, $O(E)$ scan); $O(E^2)$ control check in `propagation.py:250`; unindexed rule scan per event (`events.py:571-588`); $O(V+E)$ `build_eval_context()` per rule eval; repeated `derive_failure_domains()` in `resilience.py`; full $O(V)$ JSON+SHA-256 hash per step (`propagation.py:156-186`); uncached `Draft202012Validator` (`validation.py:166`); quadratic fixed-point loops in `attack_sim.py` and `failure_sim.py`. | **NO** - addressed in the Refined Python Candidate (`Variant B`) before evaluating C#. |
| **Database / I/O** | N+1 `ensure_diagram_code()` in `threat_engine.py`; N+1 `get_misconfig_by_code_db()` in `vulnerabilities.py:2938`; uncached catalog queries; full delete+reinsert in `repository.py`; per-request Neo4j driver creation (`neo4j_graph.py:155,226`); PG `FOR UPDATE` held across Neo4j rebuild. | **NO** - pure SQL/ORM/driver fixes in Python. |
| **Architectural / Concurrency** | Single-process sync Uvicorn; blocking HTTP simulations (`api/v1/simulations.py`); no Redis/Dramatiq queue yet; formal `sim_engine` not yet wired to HTTP API. | **NO** - solved by `INFRA-358`/`INFRA-359` (Job Manager + Redis/Dramatiq). |
| **CPython Runtime / Language** | Pydantic `model_dump`/`model_validate` + `copy.deepcopy` churn in hot loops; dynamic recursive AST tree-walk interpreter; `Decimal`/`Fraction` object allocations; high per-object memory footprint; GIL for multi-threaded single-simulation execution on future heavy workloads (100k graphs, 1M DES events, multi-cohort/population, state-space exploration, Monte Carlo). | **EVALUATE EMPIRICALLY** (Variant B vs Variant C). |

---

## 2. Four Compared Architecture Variants

- **Variant A - Initial PoC Python Baseline:** Early Proof-of-Concept prototype from `infratwin-studio@828f2b6` (`sim_engine` + legacy engines), built for rapid domain/semantic validation prior to performance engineering. Included as the unmodified PoC starting point to separate algorithmic gains from language gains.
- **Variant B - Refined Python Candidate (`INFRA-362`):** Production-engineered Python candidate retaining the single-language stack while applying standard algorithmic and data-structure refinements (CSR/adjacency index, integer-indexed working state, rule indexing, incremental Zobrist/component hashing, compiled AST closures, NumPy where helpful, multiprocessing for independent jobs). Primary Python candidate compared apples-to-apples against Variant C.
- **Variant C - Hybrid Python + C# Architecture:** Retain Python/FastAPI for API, auth/RBAC, CRUD, PG/Neo4j, Redis/Dramatiq, Git/IaC/Ansible, reporting, statistics/econometrics/ML; isolate selected heavy deterministic compute core to a local cross-platform .NET 10 runner invoked via `ExecutionAdapter`.
- **Variant D - Full .NET Architecture (Reference Only):** Full backend + engine rewrite to ASP.NET Core / .NET 10. Included solely as a cost/architecture reference point; NOT planned without explicit separate owner approval.

---

## 3. Pre-Registered Acceptance Hypotheses (NOT Automatic Triggers)

For Variant C (Hybrid Python + C#) to justify the dual-ecosystem cost over Variant B (Optimized Python), empirical evidence should demonstrate across representative **heavy** workloads (NOT microbenchmarks alone):

1. **H1 (Heavy Compute Speedup):** >= **2.0x** wall-clock speedup of Variant C over **Variant B (Refined Python Candidate)** on representative heavy workloads (10k-100k graphs, 100k-1M DES events, branching security exploration, cohort/population aggregation, AST rule batches).
2. **H2 (Memory Efficiency):** >= **30%** lower peak RSS on large graphs/event queues/cohorts under the 15.4 GB local-first constraint.
3. **H3 (Capacity Headroom):** Ability to complete larger models (e.g. 100k nodes / 1M events / high-cohort runs) cleanly inside the local memory/time budget where Variant B degrades or OOMs.
4. **H4 (End-to-End Net Gain):** Positive net E2E speedup INCLUDING JSON/IPC serialization, process spawn, .NET cold start (or bounded pool), and result validation - verifying that short tasks (100-node quick analyses) do not suffer unacceptable latency regression.
5. **H5 (Full-Stack Local-First Compatibility):** Total local-first RAM overhead (idle + active simulation) stays safe on the 15.4 GB host, preferring on-demand execution (0 MB idle overhead) over an always-on .NET daemon.
6. **H6 (Correctness & Security Parity):** 100% pass rate on all 13 independent reference oracles, 0 undocumented differential discrepancies, and 100% pass rate on boundary security tests.

---

## 4. Frozen 12-Criteria Decision Matrix Weights (Sum = 100%)

*Frozen strictly prior to running benchmarks (Section 33: weights MUST NOT be adjusted ex-post). Sensitivity analysis in ADR will perturb each weight by +/-20% (renormalized) to test winner stability.*

| # | Criterion | Weight (%) | Rationale (1-person + AI agents, local-first 16 GB desktop, open-source) |
|---|---|---|---|
| 1 | **Compute Performance (Heavy Workloads & E2E)** | **16%** | Core reason for evaluating C#/.NET on future DES/population/security scale. |
| 2 | **Memory Footprint & Large-Model Headroom** | **12%** | Critical on 15.4 GB RAM desktop sharing OS, browser, PG, Neo4j, Redis, renderer. |
| 3 | **Local-First Compatibility & Packaging Simplicity** | **12%** | Single-machine offline install, Windows/Linux/macOS portability, Docker/artifact size. |
| 4 | **Total Maintenance Cost (1 vs 2 Ecosystems)** | **12%** | Solo developer + AI agents; dual CI, dual tooling, dual debugging & dependency audits. |
| 5 | **Development Velocity & Feature Ease** | **10%** | Speed of shipping rich domain features (Population, Mitigation, Procedural, Economics). |
| 6 | **Integration & Serialization Overhead** | **8%** | Process supervision, IPC latency on short tasks, contract sync, cancellation handling. |
| 7 | **Migration Cost & Timeline Risk** | **7%** | Effort to build adapter + migrate engines without stalling P1/MVP. |
| 8 | **Determinism, Type Safety & Correctness** | **7%** | Strict typing, exact Decimal arithmetic, reproducible ordering & cross-language parity. |
| 9 | **Security & Process Boundary Surface** | **5%** | Safe AST/DSL, zero RCE, isolated execution boundary, dependency/license hygiene. |
| 10 | **Regression & Operational Risk** | **4%** | Risk of subtle semantic divergence or dual-implementation drift. |
| 11 | **Library Ecosystem Fit (Stats/Opt/ML/Sim)** | **4%** | Quality of scientific, optimization, econometrics, and graph libraries. |
| 12 | **Deployment Complexity & Open-Source DX** | **3%** | Contributor onboarding friction for a polyglot vs single-language OSS project. |
| | **TOTAL** | **100%** | |

Scoring scale per criterion: **1** (very poor) to **5** (excellent), grounded in measured benchmark data and factual engineering evidence.
