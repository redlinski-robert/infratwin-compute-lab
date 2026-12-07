# InfraTwin Compute Lab

Isolated empirical architecture laboratory, canonical contract specifications, independent reference oracles, and reproducible comparative benchmark suites for **InfraTwin Studio**.

> **Strict Isolation:** This laboratory never modifies `infratwin-studio`. Baseline comparisons mount `infratwin-studio/backend` strictly read-only (`:ro`), and all messaging benchmarks run inside an isolated Docker Compose network with zero exposed host ports.

---

## Experiments Index

| # | Experiment | Git Milestone Tag | Scope & Variants | Key Result & Proposed Decision | Primary Artifacts |
|---|---|---|---|---|---|
| **01** | **Compute Engine Architecture** *(Python vs .NET 10)* | `exp-01-compute-engine` | 4 variants: Initial PoC Python (`A`), Refined Python Candidate (`B`), Hybrid Python + .NET 10 (`C`), Full .NET (`D` ref) | **Variant B (`4.353`) won 100% of 10k Monte Carlo perturbations** (`13.9×-90.9×` gain from initial PoC to refined Python; IPC/JSON erased .NET gains E2E on 5/7 cases). **Proposed:** Adopt refined Python core first. | [Report](results/BENCHMARK_REPORT.md) · [ADR](docs/ADR-COMPUTE-ARCHITECTURE.md) · [Criteria](docs/PRE_REGISTERED_CRITERIA.md) · [Raw JSON](results/benchmark_results.json) |
| **02** | **Local-First Message Broker & Task Execution** *(Variants A-G)* | `exp-02-messaging-brokers` | 7 stacks + `A_split` control + `G1`/`G2`/`G3`: Redis+Dramatiq (`A`), Redis+RQ (`B`), Redis Streams+Taskiq (`C`), RabbitMQ+Dramatiq (`D`), NATS JetStream+Taskiq (`E`), PostgreSQL+Procrastinate (`F`), Hybrid Redis+Dramatiq+Taskiq (`G`) | **Statistical tie at top:** `E` (`4.208`) ≈ `A` (`4.183`, #1 Minimal Desktop `+0.147`, `-90 MiB` RAM, #1 CPU & Cache) ≈ `C` (`4.167`). `G2` (`3.839`, 0% MC wins) lost to single-framework `A` & `A_split` (`3.951`). `B` & `F` failed cancel gate `G-06`. **Proposed (`PROPOSED`):** Retain hardened **Variant A** (BSD-3-Clause Redis 7.2 / Valkey 8 + Dramatiq); keep **Variant E** as P2/P3 Shared Workspace / `.NET` path. | [Guide](messaging/README.md) · [Report](messaging/BENCHMARK_REPORT.md) · [ADR](messaging/ADR-MESSAGING-ARCHITECTURE.md) · [Criteria](messaging/PRE_REGISTERED_CRITERIA.md) · [Raw JSON](messaging/results/benchmark_results.json) |
| **03** | **Local & Remote Broker Topology, Queue Isolation & Multi-Tenant Execution** *(MSG-BENCH-02)* | `exp-03-compute-topology` | 10 Level 0-1 isolation configs (`A0`, `A_split`, `A1` sweeps + `A1_tuned_poll25`) + 11 Level 2-7 topologies (`B1`, `B2`, `B2_central_ctrl`, `B3`, `B3_db`, `C0`, `C1`, `C2`, `D0`, `D1`, `E1`, `V1` Valkey `7.2.11`) across Levels 0-7, 26 FI, 26 SEC & 12 oracles | **`A1_tuned_poll25` cut interactive p95 `-97.1%`** (`1,590.0 → 46.85 ms`, `< 100 ms` target met). **`B2` (`4.598`) won #1 overall, 11/11 stakeholder profiles, `0` OAT flips & `100.0%` of 10k MC draws** (`26/26` SEC, `26/26` FI, `5/5` offline, `-79.5%` central messages, `184.5 MiB` client RAM). **`E1` (`4.448`)** ranked #2 as clean enterprise/remote-vhost + `.NET` upgrade path. Valkey `7.2.11` (`V1`) verified as BSD-3-Clause drop-in. **Proposed (`PROPOSED`):** **Topology `B2`** (Valkey/Redis + isolated Dramatiq pools) for P1; **`E1`** behind `BrokerAdapter` for enterprise multi-org / `.NET` remote. | [Guide](topology/README.md) · [Report](topology/TOPOLOGY_BENCHMARK_REPORT.md) · [ADR](topology/ADR-COMPUTE-TOPOLOGY.md) · [Criteria](topology/PRE_REGISTERED_CRITERIA.md) · [Consolidated JSON](topology/reports/raw/consolidated_topology_analysis.json) |
| **04** | **Local & Distributed Graph Processing Architectures with Periodic Synchronization** *(GRAPH-BENCH-01)* | `exp-04-graph-processing` | 4 implementations (`A: Python Native`, `B: C#/.NET 10 Native`, `C: Python+Neo4j 5.26`, `D: C#+Neo4j 5.26`, `equiv` & `opt`), Stages I-VII (`L01-L04`, `R01-R04`, `S01-S08`, `C01-C07`), 7 topologies, kernel `tc/netem` (`0-200 ms` RTT, `10-1000 Mb/s`, `0-1%` loss), `1-100` clients, `ARCH-A..ARCH-I`, shared `analysis/` package (MC-01..MC-05, Dirichlet, OAT crossovers, 11D/4D/2D Pareto, Cliff's Delta) | **Local Neo4j removal confirmed:** `-91%` to `-93%` idle RAM (`43.7` vs `472.7 MiB`), `-86%` startup (`3.41` vs `24.89 s`), `978x` faster blast-radius queries on `S`. **C# advantage attenuates in WAN/Neo4j:** `< 1%` E2E gap at `100-200 ms` RTT (`Cliff's Delta = +0.08..+0.10`), comparable LAN/WAN RPS at `c=25..100` (`96.8` vs `95.8`), while C# keeps `-38%` to `-41%` server CPU/1k req and `29.5x` faster compact-CSR `XL` build (`107.1 ms`, `117.6 MiB`). **Delta sync `C05`:** `-82.0%` transfer, `0.018 ms` local queries (`>= 4` query break-even). **`ARCH-I` (`4.5175`) ranked #1 across `6/6` profiles, 3 normalizations, `100%` `MC-03 ±25%`, and `99.32%` `MC-03 Dir(25)`** (all 9 Pareto-optimal in 11D; `ARCH-A`/`ARCH-B`/`ARCH-I` in 4D macro; nearest OAT flip `freshness @30.32% -> ARCH-B`). **Proposed (`Proposed`):** Adopt **`ARCH-I`** with documented freshness/correlation caveats. | [Guide](graph-processing-architecture-benchmark/README.md) · [Report](graph-processing-architecture-benchmark/results/reports/BENCHMARK_REPORT.md) · [ADR](graph-processing-architecture-benchmark/results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md) · [Methodology](graph-processing-architecture-benchmark/PRE_REGISTERED_METHODOLOGY.md) · [Consolidated JSON](graph-processing-architecture-benchmark/results/processed/consolidated_analysis.json) |
| **05** | **Graph Persistence, Versioning & Snapshot Scalability** *(GRAPH-BENCH-02)* | `exp-05-graph-persistence` | 12 storage variants (`P01` JSONB, `P02` Binary, `P03` Temporal SCD-2, `P04` Diff, `P05` Incr, `P06` Event Log, `P07` Ckpt+Delta, `P08` Partitioned, `P09` S3 Cold Tier, `P10` PG+Neo4j 5.26 InfraTwin ref, `P11` CAS Dedup, `P12` Adaptive), Stages I-XI (Case A up to `10k` graphs, Case B up to `50k` nodes, `250-500` revs, `1-100` clients, `pgbench`, `fsync=on` crash/backup RTO, live Silo S3, kernel `tc/netem`, FastAPI E2E), Economic TCO (1m-5y), Dual Monte Carlo (A Growth + B MCDA), OAT & Pareto | **12/12 variants passed `Q-01` Oracle parity & `Q-02` `RPO=0` durability.** **`P07` (`4.6880`) won #1** (`98.99%` `MC-03 ±25%`, `91.49%` `MC-03 Dir(25)`, 4D Pareto-optimal with `P12` `4.5933`, `P08` `4.4751`, `P05` `4.2495`), cutting disk growth **`-95.4%`** (`3.7` vs `79.4 KiB/rev` `P01`) and WAL **`-96.4%`** (`2.2` vs `60.3 KiB/rev` `P01`, `997.9 KiB/rev` `P10`). **Live FastAPI Stage XI (`P07`+rev-cache vs `P10` PG+Neo4j):** **`-74.1%` RAM** (`214.7` vs `829.3 MiB`), `3.0×` faster `GET /graph` (`51.34` vs `155.83 ms`), `4.9×` faster `PUT /model` (`80.77` vs `395.03 ms`). Live S3 cold tier (`P09`) saved `65.1%` PG disk (`100%` SHA-256 verified) and became cheapest above `50k-100k` graphs. **Proposed (`Proposed`):** Remove Neo4j from desktop & standard server deployments; adopt **`P07`** (`k=25`) + revision-keyed single-flight cache, upgrading to **`P08` + `P09` + `P12`** at `>500 GB / >50k-100k` graphs. | [Guide](graph-persistence-versioning-benchmark/README.md) · [Executive Summary](graph-persistence-versioning-benchmark/results/reports/EXECUTIVE_SUMMARY.md) · [Report](graph-persistence-versioning-benchmark/results/reports/BENCHMARK_REPORT.md) · [ADR](graph-persistence-versioning-benchmark/results/reports/ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md) · [Design](graph-persistence-versioning-benchmark/EXPERIMENT_DESIGN.md) |

---

## Experiment 05 - Graph Persistence, Versioning & Snapshot Scalability (`graph-persistence-versioning-benchmark/`, `GRAPH-BENCH-02`)

Full lab guide: [`graph-persistence-versioning-benchmark/README.md`](graph-persistence-versioning-benchmark/README.md)  
Executive Summary & Full Empirical Report (Stages I-XI, 27 PNG+SVG charts, 12 specialist reports, Economic TCO, Dual Monte Carlo, OAT & Pareto): [`graph-persistence-versioning-benchmark/results/reports/BENCHMARK_REPORT.md`](graph-persistence-versioning-benchmark/results/reports/BENCHMARK_REPORT.md)  
Proposed ADR answering all 20 architectural questions across 5 deployment tiers (Status: `Proposed`): [`graph-persistence-versioning-benchmark/results/reports/ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md`](graph-persistence-versioning-benchmark/results/reports/ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md)

![Experiment 05 Multi-Criteria Architecture Ranking across P01-P12](graph-persistence-versioning-benchmark/results/charts/27_architecture_ranking.png)

*All 27 charts (PNG + SVG) are published in [`graph-persistence-versioning-benchmark/results/charts/`](graph-persistence-versioning-benchmark/results/charts/), alongside raw JSON measurements ([`results/raw/`](graph-persistence-versioning-benchmark/results/raw/), including `smoke`, `quick`, and `standard` profiles), processed outputs ([`results/processed/`](graph-persistence-versioning-benchmark/results/processed/)), and 12 markdown reports ([`results/reports/`](graph-persistence-versioning-benchmark/results/reports/)).*

---

## Experiment 04 - Local & Distributed Graph Processing Architectures (`graph-processing-architecture-benchmark/`, `GRAPH-BENCH-01`)

Full lab guide: [`graph-processing-architecture-benchmark/README.md`](graph-processing-architecture-benchmark/README.md)  
Full empirical report (Stages I-VII, 15 PNG+SVG charts, MC-01..MC-05, OAT crossovers & 11D/4D/2D Pareto): [`graph-processing-architecture-benchmark/results/reports/BENCHMARK_REPORT.md`](graph-processing-architecture-benchmark/results/reports/BENCHMARK_REPORT.md)  
Proposed ADR (Status: `Proposed`): [`graph-processing-architecture-benchmark/results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md`](graph-processing-architecture-benchmark/results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md)

![Experiment 04 Winner Stability Heatmap across Scenarios and Profiles](graph-processing-architecture-benchmark/results/reports/charts/12_ranking_stability_heatmap.png)

*All 15 charts (PNG + SVG) are published in [`graph-processing-architecture-benchmark/results/reports/charts/`](graph-processing-architecture-benchmark/results/reports/charts/), alongside raw JSON measurements ([`results/raw/`](graph-processing-architecture-benchmark/results/raw/)) and 7 processed CSV tables ([`results/processed/`](graph-processing-architecture-benchmark/results/processed/)).*

---

## Experiment 03 - Local & Remote Broker Topology, Queue Isolation & Multi-Tenant Execution (`topology/`)

Full lab guide: [`topology/README.md`](topology/README.md)  
Full empirical report (Levels 0-7, 16 charts, Cost Model, Pareto & 10k MC Sensitivity): [`topology/TOPOLOGY_BENCHMARK_REPORT.md`](topology/TOPOLOGY_BENCHMARK_REPORT.md)  
Proposed ADR (Status: `PROPOSED`): [`topology/ADR-COMPUTE-TOPOLOGY.md`](topology/ADR-COMPUTE-TOPOLOGY.md)

| Topology | Broker Architecture | Gates (`Univ` / `G-14` Offline / `G-15` Client) | Frozen Score | Pareto | Local Int p95 (L2 / WAN-250) | Client / Server Idle RAM | Central Msgs (22u/1,320j) | Security / Faults |
|---|---|---|---:|---|---:|---:|---:|---:|
| **`B2`** | Autonomous Local Redis + Remote Redis (Dramatiq) | **PASS / PASS / PASS** | **4.598** | **Yes** | `108.6` / **`81.0 ms`** | `184.5` / **`406.1 MiB`** | **`270`** (-79.5%) | **26/26** · **26/26** |
| **`E1`** | Autonomous Local Redis + Remote RabbitMQ VHosts (Dramatiq) | **PASS / PASS / PASS** | **4.448** | **Yes** | `131.7` / **`99.3 ms`** | `190.5` / `652.4 MiB` | **`270`** (-79.5%) | **26/26** · **26/26** |
| **`C2`** | Autonomous Local RabbitMQ + Remote RabbitMQ (Dramatiq) | **PASS / PASS / PASS** | **4.431** | **Yes** | **`97.2`** / **`55.1 ms`** | `380.2` / `565.6 MiB` | **`270`** (-79.5%) | **26/26** · **26/26** |
| **`C1`** | 1 Central RabbitMQ + Virtual Hosts (`/local`, `/remote`, `/remote/org-*`) | PASS / `ONLINE_ONLY` / PASS | `3.629` | **Yes** | `232.2` / `1,396.6 ms` | `42.6` / `595.9 MiB` | `1,320` | **26/26** · `22/26` |
| **`D1`** | 1 Central NATS `2.11` JetStream + Accounts + Taskiq | PASS / `ONLINE_ONLY` / PASS | `3.616` | **Yes** | `330.4` / `1,384.0 ms` | `42.9` / **`320.8 MiB`** | `1,320` | **26/26** · `21/26` |
| **`V1`** | 1 Central Valkey `7.2.11` + Namespace & ACL (Dramatiq) | PASS / `ONLINE_ONLY` / PASS | `3.585` | **Yes** | `312.5` / `1,363.0 ms` | **`42.2`** / `436.1 MiB` | `1,320` | **26/26** · `22/26` |
| **`B3`** | 1 Central Redis `7.2` + Namespace & ACL (Dramatiq) | PASS / `ONLINE_ONLY` / PASS | `3.558` | **Yes** | `330.2` / `1,059.0 ms` | `42.9` / `437.3 MiB` | `1,320` | **26/26** · `22/26` |
| **`B1`** | 1 Central Redis `7.2` + Gateway Device Leasing (Dramatiq) | PASS / `ONLINE_ONLY` / PASS | `3.538` | **Yes** | `204.4` / `981.1 ms` | `42.4` / `417.6 MiB` | `1,320` | **26/26** · `22/26` |
| **`C0`** | 1 Central RabbitMQ single `/` vhost *(control)* | PASS / `ONLINE_ONLY` / PASS | `3.265` | *Dom* | `465.1` / `1,520.9 ms` | `42.7` / `592.7 MiB` | `1,320` | **26/26** · `22/26` |

![Experiment 03 Decision Matrix and Composite Scores](topology/reports/charts/15_decision_matrix_heatmap.png)

*All 16 charts are published in [`topology/reports/charts/`](topology/reports/charts/), covering Level 1 isolation (`46.85 ms` tuned p95), real multi-client `N=1..3` scaling, 7 network profiles (`B2` vs `B2_central_ctrl` locality proof), Jain fairness, recovery times, artifact sync, Pareto frontier, modeled cost, and 10k Monte Carlo sensitivity.*

---

## Experiment 02 - Local-First Message Broker & Task Execution (`messaging/`)

Full documentation & reproduction guide: [`messaging/README.md`](messaging/README.md)  
Full empirical report (Level 1 / Level 2 / Fault Injection / Level 3 E2E / Sensitivity): [`messaging/BENCHMARK_REPORT.md`](messaging/BENCHMARK_REPORT.md)  
Proposed ADR (Status: `PROPOSED`): [`messaging/ADR-MESSAGING-ARCHITECTURE.md`](messaging/ADR-MESSAGING-ARCHITECTURE.md)

| Variant | Broker & Task Stack | Hard Gates (G-01..G-09) | Pre-Registered Score | Idle Queue RAM | Burst 1,000 (jobs/s) | 100 Cached Sims (Hit%) | Fault Pass Rate |
|---|---|---|---:|---:|---:|---:|---:|
| **Variant E** | NATS `2.11` JetStream + Taskiq `0.13` | **PASS (9/9)** | **4.2080** | 211.5 MiB | 97.5 | 2.01 s (100%) | 10 / 10 |
| **Variant A** | Redis `7.2` + Dramatiq `2.2` | **PASS (9/9)** | **4.1834** | **121.6 MiB** | 141.2 | **0.81 s (100%)** | 10 / 10 |
| **Variant C** | Redis `7.2` Streams + Taskiq `0.13` | **PASS (9/9)** | **4.1674** | 148.4 MiB | 116.0 | 1.49 s (100%) | 10 / 10 |
| *Control `A_split`* | Redis `7.2` + Dramatiq (Split CPU/IO) | *Control* | *3.9505* | 189.1 MiB | 135.3 | 1.35 s (100%) | *(inherits A)* |
| **Variant F** | PostgreSQL `17.11` + Procrastinate `3.12` | **FAIL (G-06)** | 3.9122 | **43.9 MiB** | 74.1 | 1.92 s (100%) | 9 / 10 |
| **Variant G2** | Redis `7.2` + Dramatiq (CPU) + Taskiq (I/O) | **PASS (9/9)** | 3.8389 | 209.7 MiB | **146.1** | 1.05 s (100%) | 13 / 13 |
| **Variant B** | Redis `7.2` + RQ `3.0` (`JSONSerializer`) | **FAIL (G-06)** | 3.8220 | 105.2 MiB | 19.9 | 8.61 s (**0%**) | 9 / 10 |
| **Variant D** | RabbitMQ `3.13.6` + Dramatiq `2.2` | **PASS (9/9)** | 3.7095 | 299.5 MiB | 79.9 | 0.96 s (100%) | 10 / 10 |

![Experiment 02 Decision Matrix and Stakeholder Sensitivity](messaging/reports/charts/06_decision_matrix_and_sensitivity.png)

*Additional charts in [`messaging/reports/charts/`](messaging/reports/charts/): Level 1 durability, local-first RAM breakdown, throughput & Prepared Model Cache scaling, 7-profile mixed workload matrix, and Level 3 E2E API/PostgreSQL WAL impact.*

---

## Experiment 01 - Compute Engine Architecture (`Python` vs `C#/.NET 10`)

Full evidence-backed ADR: [`docs/ADR-COMPUTE-ARCHITECTURE.md`](docs/ADR-COMPUTE-ARCHITECTURE.md)  
Full benchmark report: [`results/BENCHMARK_REPORT.md`](results/BENCHMARK_REPORT.md)

This benchmark empirically evaluated four compute architecture variants - **Variant A (Initial PoC Python prototype, `sim_engine`)**, **Variant B (Refined Python candidate + optional NumPy)**, **Variant C (Hybrid Python + C#/.NET 10 Release Core)**, and **Variant D (Full .NET - reference only)** - before making production architecture decisions.

> **PoC Baseline vs. Refined Candidate:** `Variant A` (`infratwin-studio@828f2b6`) is an **early Proof-of-Concept (PoC) prototype** built for rapid domain and semantic validation prior to performance engineering. To ensure a fair, apples-to-apples language evaluation rather than benchmarking an unoptimized PoC against compiled C#, **Variant B** establishes the refined, algorithmically engineered Python candidate that is compared head-to-head against **Variant C (.NET 10)**.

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
├── analysis/                             # Shared analytical layer (validation, config, stats, MC, OAT, Pareto, Matplotlib visualization)
├── Dockerfile.bench                      # Experiment 01: Linux container (.NET 10 SDK + Python 3.12)
├── contracts/                            # Experiment 01: Draft 2020-12 JSON Schema & Python/TS/C# codegen
├── dotnet/                               # Experiment 01: Pure-BCL .NET 10 compute core & CLI runner
├── python/poc/                           # Experiment 01: Variant A/B engines, adapters, generators, benchmarks
├── tests/                                # Experiment 01 tests + tests/analysis/ (deterministic analytical & regression tests)
├── docs/                                 # Experiment 01: Pre-registered criteria, determinism spec & ADR
├── results/                              # Experiment 01: Benchmark report, raw JSON & sensitivity output
└── messaging/                            # Experiment 02: Local-first Message Broker & Task Execution Lab (A-G)
    ├── adapters/                         # Pluggable adapters A-G + A_split + shared execution kernel
    ├── brokers/                          # Level 1 raw broker benchmark (Redis, RabbitMQ, NATS JS, PostgreSQL)
    ├── contracts/                        # Broker-independent JobEnvelope (13 fields), JobResult, 9 statuses
    ├── job_manager/                      # PostgreSQL Job Manager + idempotent results + static Job Router
    ├── workloads/                        # 14 workloads + PreparedModelCache + offline synthetic HTTP API
    ├── benchmarks/                       # Level 2, Level 3 E2E, sensitivity analysis & matplotlib charts
    ├── fault_injection/                  # In-network & Docker container-level chaos & recovery suites
    ├── oracles/                          # Independent reference oracles reusing Compute Lab Variant B
    ├── tests/                            # Contract, security boundary (pickle/secrets/ports), router & cache tests
    ├── deploy/                           # Dockerfile.worker, pinned requirements.txt & broker configs
    ├── results/                          # Raw JSON, CSV exports & sensitivity_analysis.json
    ├── reports/charts/                   # 6 PNG benchmark & sensitivity charts
    ├── compose.yaml                      # Single-stack-at-a-time isolated Compose (0 host ports)
    ├── PRE_REGISTERED_CRITERIA.md        # Frozen hard gates, 10-criteria weights & rubrics
    ├── BENCHMARK_REPORT.md               # Full empirical report across Variants A-G
    └── ADR-MESSAGING-ARCHITECTURE.md     # Proposed ADR (Status: PROPOSED)
└── topology/                             # Experiment 03: Local & Remote Broker Topology Lab (MSG-BENCH-02)
    ├── adapters/                         # Dramatiq/NATS workers, BrokerAdapters, Gateway, Local Agent & Sync
    ├── benchmarks/                       # Levels 0-7 drivers, stats_utils & 16-chart Pareto/MC analyzer
    ├── configurations/                   # Pinned manifest.json, Redis/Valkey ACL, RabbitMQ, NATS, Caddyfile
    ├── fault_injection/                  # FI-01..FI-26 chaos, OOM/partition overload & container crash probes
    ├── network_profiles/                 # Deterministic TCP proxy (7 profiles: Loopback -> Offline)
    ├── oracles/                          # 12 independent reference oracles (parity, device, sync, fairness, no-fallback)
    ├── security/                         # SEC-01..SEC-26 negative security suite + live ACL/VHost/Account checks
    ├── reports/                          # raw/ JSONs, 3 CSV tables & 16 PNG charts
    ├── tests/                            # Unit, contract, hygiene & published-artifact pytest suite
    ├── compose.yaml                      # Strictly isolated Compose (0 host ports, single stack at a time)
    ├── PRE_REGISTERED_CRITERIA.md        # Frozen G-01..G-15, 9-criteria weights, 11 profiles & H01..H15
    ├── TOPOLOGY_BENCHMARK_REPORT.md      # Full empirical report across Levels 0-7 & 11 topologies
    └── ADR-COMPUTE-TOPOLOGY.md           # Proposed ADR (Status: PROPOSED)
└── graph-processing-architecture-benchmark/ # Experiment 04: Local & Distributed Graph Processing Lab
    ├── contracts/                        # Graph JSON Schema, canonical hash & shared cypher_queries.json
    ├── generators/                       # Deterministic Xoshiro256**, 7 topologies, rules & change streams
    ├── implementations/                  # A: Python Native, B: C# Native, C: Python+Neo4j, D: C#+Neo4j
    ├── synchronization/                  # Client sync engine C01-C07 + SSE push
    ├── network/                          # Dual-link Linux kernel tc/netem controller
    ├── load-testing/                     # Shared async load generator (1-100 clients, open/closed loop)
    ├── oracles/ & validation/            # Independent reference oracle, 14 pytest tests & 4-way live parity
    ├── benchmarks/ & infrastructure/     # Checkpointed orchestrator, Dockerfiles & isolated compose.yaml
    └── results/                          # raw/ JSONs, processed/ CSVs, 15 PNG+SVG charts, Report & Proposed ADR
└── graph-persistence-versioning-benchmark/ # Experiment 05: Graph Persistence, Versioning & Snapshot Scalability (GRAPH-BENCH-02)
    ├── configs/                          # Profiles (smoke/quick/standard/extended/stress), cost-model.yaml & analysis_config.json
    ├── schemas/                          # PostgreSQL 17 DDL for P01-P12 (SCD-2, event log, declarative HASH/RANGE partitions, CAS, outbox)
    ├── generators/                       # Realistic IT infra generator (9 topologies, 11 change scenarios, cloning/branching, no-op)
    ├── snapshot_strategies/              # Canonical msgpack+zlib codecs, adaptive checkpoint policy & CAS deduplication
    ├── storage/                          # 12 adapters (PostgreSQL P01-P09/P11-P12, PG+Neo4j P10, live Silo S3 cold tier)
    ├── cache/ & reconstruction/          # 10 cache strategies + single-flight stampede + multi-worker RSS + local vs remote sync
    ├── validation/ & tests/              # Independent HistoryReferenceOracle, 28 unit/Hypothesis & 39 live Docker parity tests
    ├── benchmarks/ & scripts/            # Resumable 11-stage orchestrator, FastAPI Stage XI server & PowerShell 7 runner scripts
    ├── analysis/                         # Economic TCO model, Dual Monte Carlo (A+B), OAT/Pareto (reusing analysis/), 27 charts & 12 reports
    └── results/                          # raw/ (standard + smoke/quick archives), processed/, 27 PNG+SVG charts, 12 reports & Proposed ADR
```

---

## Quickstart: Reproducing Experiment 01 (Compute Engine)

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

## Quickstart: Reproducing Experiment 02 (Message Brokers A-G)

See [`messaging/README.md`](messaging/README.md) for complete instructions:

```bash
docker build -t infratwin-msg-bench-worker:latest -f messaging/deploy/Dockerfile.worker .
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest pytest -o cache_dir=/tmp/pytest_cache -v /app/messaging/tests/
python messaging/run_orchestrator.py --phase all
```

---

## Quickstart: Reproducing Experiment 03 (Broker Topology & Multi-Tenant Execution)

See [`topology/README.md`](topology/README.md) for full details and multi-host execution instructions:

```bash
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest pytest -o cache_dir=/tmp/pytest_cache -v /app/topology/tests/ /app/messaging/tests/
python topology/run_orchestrator.py --phase level01
python topology/run_orchestrator.py --phase level25
python topology/run_orchestrator.py --phase multiclient
python topology/run_orchestrator.py --phase level6
python topology/run_orchestrator.py --phase level7 --variants B2 E1 C2 C1 V1
docker run --rm -e PYTHONPATH=/app -v "$(pwd):/app" infratwin-msg-bench-worker:latest python3 /app/topology/benchmarks/analyze_and_plot.py
```

---

## Quickstart: Reproducing Experiment 05 (`GRAPH-BENCH-02`, Graph Persistence & Versioning)

See [`graph-persistence-versioning-benchmark/README.md`](graph-persistence-versioning-benchmark/README.md) for complete profiles and stage options:

```powershell
cd graph-persistence-versioning-benchmark

# 1. Verify unit, Hypothesis generative & live P01-P12 PostgreSQL/Neo4j oracle parity tests
.\scripts\Run-Benchmark.ps1 -Profile smoke -Stage tests -Tests

# 2. Run smoke, quick, or standard benchmark profiles (resumable via manifest)
.\scripts\Run-Benchmark.ps1 -Profile quick
.\scripts\Run-Benchmark.ps1 -Profile standard

# 3. Regenerate all economic projections, Dual Monte Carlo, OAT, Pareto, 27 charts & 12 reports
.\scripts\Generate-Reports.ps1

# 4. Stop or clean only infratwin-graph-bench-02 resources
.\scripts\Stop-Environment.ps1
```

---

## Security & Determinism Guarantees Tested

- **Zero arbitrary code execution:** Strict declarative AST/DSL (`max_depth <= 12`, allowlisted operators only) - no `eval`, `exec`, `pickle`, or Roslyn Scripting.
- **Process & network boundary hardening:** `shell=False`, safe identifier allowlists, path-traversal guards, input/output byte caps (`256 KiB` message cap), JSON depth caps, scrubbed minimal subprocess environment, isolated Docker bridge network with zero exposed host ports, and full process-tree termination on cancel/timeout.
- **Bit-exact cross-language determinism:** Canonical 8-tuple event ordering, `ROUND_HALF_EVEN` exact `Decimal` arithmetic, lossless preservation of all 8 special data states (`zero`, `null`, `unknown`, `not_applicable`, `not_calculated`, `disabled`, `incomplete`, `limit_reached`), and bit-exact `SplitMix64 + Xoshiro256**` PRNG streams across Python and .NET 10.
