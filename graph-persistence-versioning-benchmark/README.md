# GRAPH-BENCH-02: Graph Persistence, Versioning & Snapshot Scalability Benchmark

Isolated, reproducible empirical benchmark suite (`EXP-05`) evaluating 12 graph persistence, versioning, and snapshotting architectures (`P01`-`P12`) across 11 experimental stages (`Stage I`-`Stage XI`) for InfraTwin Studio.

> **Isolation:** Reuses canonical contracts, PRNG, reference oracle, Python graph engine, `tc/netem` controller, and the shared `analysis/` package from `infratwin-compute-lab`. Does not modify `infratwin-studio` or prior experiments (`EXP-01`-`EXP-04`). Runs under Docker Compose project `infratwin-graph-bench-02` with isolated bridge networks (`10.245.x.x`), dedicated volumes, and no exposed host ports.

## Storage Variants (`P01`-`P12`)

| ID | Tier | Variant |
|---|---|---|
| `P01` | Priority | PostgreSQL: Full JSONB Snapshots (current `infratwin-studio` `snapshots` pattern) |
| `P02` | Priority | PostgreSQL: Full Binary Compressed Snapshots (`msgpack+zlib`) |
| `P03` | Priority | PostgreSQL: Relational Temporal Versioning (`valid_from_rev`, `valid_to_rev` SCD-2) |
| `P04` | Priority | PostgreSQL: Differential Snapshots (diff vs anchor) |
| `P05` | Priority | PostgreSQL: Incremental Snapshots (base + delta chain) |
| `P06` | Priority | PostgreSQL: Append-Only Domain Event Log (`ADD/UPDATE/DELETE_NODE/EDGE`, `UPDATE_PROPERTY`) |
| `P07` | Priority | PostgreSQL: Hybrid Checkpoints + Incremental Deltas |
| `P08` | Priority | PostgreSQL: Checkpoints + Deltas + Declarative Partitioning (`HASH(graph_id)`, `RANGE(created_at)`, `HASH(org_id)`) |
| `P09` | Extended | PostgreSQL + Cold Object Storage (Local Compressed & Live S3-compatible Silo/MinIO) |
| `P10` | Priority | PostgreSQL + Neo4j 5.26 Reference Architecture (`infratwin-studio` PG + Outbox + Neo4j latest projection) |
| `P11` | Extended | PostgreSQL: Content-Addressed Deduplicated Snapshots (CAS) |
| `P12` | Extended | PostgreSQL: Adaptive Checkpoints + Deltas |

## Quickstart (PowerShell 7)

```powershell
# Run unit, Hypothesis generative, and live P01-P12 PostgreSQL/Neo4j oracle parity tests
.\scripts\Run-Benchmark.ps1 -Profile smoke -Stage tests -Tests

# Run benchmark profiles (smoke | quick | standard | extended | stress)
.\scripts\Run-Benchmark.ps1 -Profile smoke
.\scripts\Run-Benchmark.ps1 -Profile quick
.\scripts\Run-Benchmark.ps1 -Profile standard

# Resume interrupted benchmark or target single stage / variant
.\scripts\Run-Benchmark.ps1 -Profile standard -Resume
.\scripts\Run-Benchmark.ps1 -Profile quick -Stage Snapshot -Variant P07

# Regenerate analysis, Monte Carlo, OAT, Pareto, 27 charts, and 12 reports without re-running benchmarks
.\scripts\Generate-Reports.ps1

# Stop or clean only GRAPH-BENCH-02 Docker resources
.\scripts\Stop-Environment.ps1
.\scripts\Clean-ExperimentData.ps1
```

## Key Artifacts

- Methodology & Pre-Registered Design: [`EXPERIMENT_DESIGN.md`](EXPERIMENT_DESIGN.md)
- Executive Summary: [`results/reports/EXECUTIVE_SUMMARY.md`](results/reports/EXECUTIVE_SUMMARY.md)
- Benchmark Report: [`results/reports/BENCHMARK_REPORT.md`](results/reports/BENCHMARK_REPORT.md)
- Architectural Decision Record (20 questions, 5 tiers): [`results/reports/ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md`](results/reports/ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md)
- Detailed Reports: [Storage](results/reports/STORAGE_SCALABILITY_REPORT.md) · [Snapshots](results/reports/SNAPSHOT_STRATEGY_REPORT.md) · [History](results/reports/HISTORICAL_RECONSTRUCTION_REPORT.md) · [Cache](results/reports/CACHE_SCALABILITY_REPORT.md) · [Cost](results/reports/COST_ANALYSIS_REPORT.md) · [Monte Carlo](results/reports/MONTE_CARLO_REPORT.md) · [OAT](results/reports/OAT_REPORT.md) · [Limitations](results/reports/LIMITATIONS.md) · [Reproducibility](results/reports/REPRODUCIBILITY.md)
- Charts (PNG + SVG + Manifest): [`results/charts/`](results/charts/)
