# Experiment 03 (`MSG-BENCH-02`) - Broker Topology, Queue Isolation & Multi-Tenant Execution Lab

Isolated empirical benchmark suite evaluating queue/worker isolation (`A0`, `A_split`, `A1`), central vs. autonomous client-local broker topologies (`B1`, `B2`, `B2_central_ctrl`, `B3`, `B3_db`, `C0`, `C1`, `C2`, `D0`, `D1`, `E1`), and BSD-3-Clause **Valkey `7.2.11`** compatibility (`V1`) for **InfraTwin Studio**.

## Key Documents

- **Frozen Methodology & Rubrics (Committed Pre-Run):** [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md)
- **Full Empirical Report (Levels 0-7, 16 Charts, Cost Model & Sensitivity):** [`TOPOLOGY_BENCHMARK_REPORT.md`](TOPOLOGY_BENCHMARK_REPORT.md)
- **Proposed Architecture Decision Record (`PROPOSED`):** [`ADR-COMPUTE-TOPOLOGY.md`](ADR-COMPUTE-TOPOLOGY.md)
- **Pinned Image Digests & Versions:** [`configurations/manifest.json`](configurations/manifest.json)
- **CSV Summary Exports:** [`reports/csv/`](reports/csv/) (`level01_isolation_summary.csv`, `topology_summary_matrix.csv`, `decision_matrix_scores.csv`)
- **All 16 Benchmark & Sensitivity Charts:** [`reports/charts/`](reports/charts/) (`01_interactive_p95_p99.png` .. `16_sensitivity_and_profiles.png`)
- **Raw Measurement JSONs:** [`reports/raw/`](reports/raw/) (`consolidated_topology_analysis.json` + per-level raw outputs)

## Summary of Proposed Decision (`PROPOSED`)

- **Phase 1 Default (Local-First + Optional Remote):** **Topology `B2`** - Autonomous client-local `Valkey 7.2.11+` / `Redis 7.2` + isolated Dramatiq worker pools (`interactive` with `25 ms` poll cap, `cpu.heavy`, `io`) + Local SQLite WAL outbox/sync + Central PostgreSQL/Gateway + physically separate Remote `Valkey`/`Redis` broker (**`4.598`**, #1 in `11/11` stakeholder profiles, `100.0%` of 10k Monte Carlo draws, `26/26` SEC, `26/26` FI, `5/5` offline, `-79.5%` central messages, `184.5 MiB` client RAM).
- **Phase 2/3 Enterprise & `.NET` Remote Upgrade Path:** **Topology `E1`** - Retain the identical Local Runtime while swapping only the Remote Broker behind `BrokerAdapter` to RabbitMQ with native `/remote/org-*` Virtual Hosts (**`4.448`**, #2 overall, `26/26` SEC, `26/26` FI, single Dramatiq framework for Python + native AMQP 0-9-1 for `.NET` workers).

## Directory Layout

```text
topology/
├── adapters/               # Dramatiq/NATS workers, pluggable BrokerAdapters, FastAPI Gateway, Local Agent & Sync Daemon
├── benchmarks/             # Level 0-1, Level 2, Level 3, Level 4, Level 6 E2E, stats_utils & 16-chart analyzer
├── configurations/         # Pinned manifest.json, Redis/Valkey base & ACL configs, RabbitMQ, NATS, Caddyfile
├── fault_injection/        # FI-01..FI-26 chaos, OOM/partition overload & container crash probes
├── network_profiles/       # Deterministic TCP impairment proxy (7 profiles: Loopback -> Offline)
├── oracles/                # 12 independent reference oracles (parity, routing, device, sync, SM, fairness, no-fallback)
├── reports/                # raw/ JSONs, csv/ tables, and 16 charts/ PNGs
├── security/               # SEC-01..SEC-26 negative security suite + live ACL/Lua, VHost & NATS Account tests
├── tests/                  # Unit, contract, security hygiene & artifact verification pytest suite
├── compose.yaml            # Strictly isolated Docker Compose stack (0 exposed host ports)
├── contracts.py            # Multi-tenant TopologyJobEnvelope, AuthPrincipal, HMAC bearer tokens & queue routing
├── store.py                # Authoritative PostgreSQL TopologyJobManager + Local SQLite WAL Outbox
└── run_orchestrator.py     # Resumable, checkpointed host orchestrator (Levels 0-7)
```

## Quick Reproduction

```bash
# 1. Build shared worker image (if not already built from Experiment 02)
docker build -t infratwin-msg-bench-worker:latest -f messaging/deploy/Dockerfile.worker .

# 2. Run unit, contract, security & regression tests
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  pytest -o cache_dir=/tmp/pytest_cache -v /app/topology/tests/ /app/messaging/tests/

# 3. Execute resumable benchmark phases (one isolated stack at a time, 0 host ports)
python topology/run_orchestrator.py --phase level01
python topology/run_orchestrator.py --phase level25
python topology/run_orchestrator.py --phase multiclient
python topology/run_orchestrator.py --phase level6
python topology/run_orchestrator.py --phase level7 --variants B2 E1 C2 C1 V1

# 4. Regenerate consolidated analysis JSON, CSVs, and all 16 PNG charts
docker run --rm -e PYTHONPATH=/app -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  python3 /app/topology/benchmarks/analyze_and_plot.py
```
