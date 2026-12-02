# InfraTwin Compute Lab - Local-First Message Broker & Task Execution Benchmark

Empirical, reproducible comparative laboratory evaluating **7 local-first message broker and task execution stacks (Variants A-G)** - plus a single-framework split-pool control (`A_split`) and three hybrid worker sizing tiers (`G1`, `G2`, `G3`) - under single-workstation resource constraints.

> **Strict Isolation:** This laboratory runs completely offline inside a dedicated Docker Compose project (`infratwin-msg-bench`) with an internal bridge network and **zero exposed host ports**. Only one broker/variant stack executes at a time.

---

## Executive Summary of Findings

- **Pre-Registered Criteria (Frozen Prior to Benchmarks):** [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md)
- **Complete Empirical Benchmark Report:** [`BENCHMARK_REPORT.md`](BENCHMARK_REPORT.md)
- **Proposed Architecture Decision Record (Status: `PROPOSED`):** [`ADR-MESSAGING-ARCHITECTURE.md`](ADR-MESSAGING-ARCHITECTURE.md)
- **Raw Artifacts:** [`results/benchmark_results.json`](results/benchmark_results.json), [`results/sensitivity_analysis.json`](results/sensitivity_analysis.json), CSV exports in [`results/`](results/), and 6 charts in [`reports/charts/`](reports/charts/).

| Variant | Broker & Task Stack | Hard Gates (G-01..G-09) | Pre-Registered Score (1.0-5.0) | Idle Queue RAM (Broker + Worker) | Burst 1,000 (jobs/s) | 100 Cached Sims (Hit%) | Fault Pass Rate |
|---|---|---|---:|---:|---:|---:|---:|
| **Variant E** | NATS `2.11` JetStream + Taskiq `0.13` | **PASS (9/9)** | **4.2080** | 211.5 MiB | 97.5 | 2.01 s (100%) | 10 / 10 |
| **Variant A** | Redis `7.2` + Dramatiq `2.2` | **PASS (9/9)** | **4.1834** | **121.6 MiB** | 141.2 | **0.81 s (100%)** | 10 / 10 |
| **Variant C** | Redis `7.2` Streams + Taskiq `0.13` | **PASS (9/9)** | **4.1674** | 148.4 MiB | 116.0 | 1.49 s (100%) | 10 / 10 |
| *Control `A_split`* | Redis `7.2` + Dramatiq (Split CPU/IO) | *Control* | *3.9505* | 189.1 MiB | 135.3 | 1.35 s (100%) | *(inherits A)* |
| **Variant F** | PostgreSQL `17.11` + Procrastinate `3.12` | **FAIL (G-06)** | 3.9122 | **43.9 MiB** | 74.1 | 1.92 s (100%) | 9 / 10 |
| **Variant G2** | Redis `7.2` + Dramatiq (CPU) + Taskiq (I/O) | **PASS (9/9)** | 3.8389 | 209.7 MiB | **146.1** | 1.05 s (100%) | 13 / 13 |
| **Variant B** | Redis `7.2` + RQ `3.0` (`JSONSerializer`) | **FAIL (G-06)** | 3.8220 | 105.2 MiB | 19.9 | 8.61 s (**0%**) | 9 / 10 |
| **Variant D** | RabbitMQ `3.13.6` + Dramatiq `2.2` | **PASS (9/9)** | 3.7095 | 299.5 MiB | 79.9 | 0.96 s (100%) | 10 / 10 |

### Proposed Recommendation (`PROPOSED` - Requires Owner Sign-Off)

Although **Variant E (NATS JetStream + Taskiq)** edged out **Variant A (Redis + Dramatiq)** by **`+0.0246` (`0.58%`)** on the baseline frozen weights (a statistical tie within ±0.15 measurement uncertainty), **Variant A won the Minimal Desktop profile by `+0.1470`**, used **`90 MiB` less idle RAM**, executed CPU-bound workloads **1.9× faster** and Prepared Model Cache workloads **2.5× faster**, and avoids both `taskiq-nats 0.7.0`'s single-subject limitation and migration overhead.

**Proposed Decision:** Retain **Variant A - Redis (BSD-3-Clause 7.2 / drop-in Valkey 8) + Dramatiq 2.2.1** with three empirically derived hardening rules (dedicated interactive queue isolation / `DRAMATIQ_PREFETCH=1`, `maintenance_chance=10` + PostgreSQL Job Manager orphan reconciliation, and BSD-3-Clause broker pinning), while keeping the `BrokerAdapter` boundary clean so **Variant E (NATS JetStream)** remains the pre-validated upgrade path for future multi-user Shared Workspace or polyglot `.NET` compute. **Variant G (Dual-Framework Redis + Dramatiq + Taskiq)** is **not recommended** - single-framework `A` and `A_split` outperform it at lower RAM and half the operational complexity.

---

## Directory Structure

```text
messaging/
├── adapters/                  # Common BrokerAdapter interface + 7 variant adapters + shared execution kernel
├── brokers/                   # Level 1 raw broker benchmark driver (Redis Lists/Streams, RabbitMQ, NATS JS, PG)
├── contracts/                 # Broker-independent JobEnvelope (13 fields), JobResult, 9 statuses, Draft 2020-12 schema
├── job_manager/               # Authoritative PostgreSQL Job Manager + idempotent results + static Job Router
├── workloads/                 # 14 representative workloads + PreparedModelCache + offline synthetic HTTP API
├── benchmarks/                # Level 2, Level 3 E2E API/driver, summary & sensitivity/chart generator
├── fault_injection/           # In-network & Docker container-level chaos & recovery test harnesses
├── oracles/                   # Independent deterministic reference oracles (reusing Compute Lab Variant B oracles)
├── tests/                     # Unit, JSON schema, security boundary (pickle/secrets/ports), router & cache tests
├── deploy/                    # Dockerfile.worker, pinned requirements.txt, Redis/RabbitMQ/NATS/Caddy configs
├── results/                   # Raw per-level JSON telemetry, consolidated JSON, and CSV summary exports
├── reports/charts/            # 6 matplotlib comparison charts (PNG)
├── compose.yaml               # Profile-isolated single-stack-at-a-time Docker Compose definition
├── run_orchestrator.py        # Reproducible host orchestrator (starts/measures/faults/tears down 1 stack at a time)
├── PRE_REGISTERED_CRITERIA.md # Frozen hard gates, 10-criteria weights, rubrics & methodology
├── BENCHMARK_REPORT.md        # Full empirical report with tables, charts, sensitivity & threats to validity
└── ADR-MESSAGING-ARCHITECTURE.md # Proposed Architecture Decision Record (PROPOSED)
```

---

## Reproducing the Experiments

### 1. Build the pinned worker & runner container image

```bash
docker build -t infratwin-msg-bench-worker:latest -f messaging/deploy/Dockerfile.worker .
```

### 2. Run unit, contract schema, security boundary, router, and oracle tests

```bash
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  pytest -o cache_dir=/tmp/pytest_cache -v /app/messaging/tests/
```

### 3. Execute benchmark phases (one isolated stack at a time)

```bash
# Level 1: Raw broker durability, payload size & multi-producer benchmarks
python messaging/run_orchestrator.py --phase level1

# Level 2 + Resource Telemetry + Fault Injection across all 10 configurations (A-G + A_split + G1/G2/G3)
python messaging/run_orchestrator.py --phase level2

# Level 3: Full-stack End-to-End (Caddy + FastAPI + PostgreSQL 17 + Neo4j 5.26 + Queue Stack + Synth API)
python messaging/run_orchestrator.py --phase level3

# Recompute Decision Matrix, Sensitivity Analysis, CSV tables & PNG charts
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  python3 /app/messaging/benchmarks/sensitivity_and_charts.py
```

All containers, networks, and volumes created during runs are scoped exclusively to Docker Compose project `infratwin-msg-bench` and automatically removed via `down -v` after each variant completes.
