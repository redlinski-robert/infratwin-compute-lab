# GRAPH-BENCH-02: Executive Summary

- **Generated:** `2026-12-07 12:59 UTC` | **Profile:** `standard` | **Config SHA-256:** `d98690f204cbdd49`
- **Full Technical Report:** [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md) | **Architectural Decision Record:** [ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md](ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md)

## Summary of Results

Measurements across 12 storage variants (`P01`-`P12`) and 11 experimental stages on PostgreSQL 17, Neo4j 5.26, and S3-compatible Silo object storage show:

1. **Top-Ranked Architecture:** `P07` (`score = 4.6880`, 4D Pareto-optimal: `Yes`, `#2: P12 = 4.5933`), with `98.99%` win share in `MC-03 ±25%` and `91.49%` in `MC-03 Dirichlet(25)`.
2. **PostgreSQL Alone vs PostgreSQL + Neo4j (`P10`):** `P10` scored `2.1191` vs `4.6880` for `P07`. In InfraTwin Studio, Neo4j holds no revision history (latest projection only) and uses `829.3 MiB` combined service RAM vs `214.7 MiB` for PostgreSQL + revision-keyed Python cache (`74.1%` lower RAM in Stage XI).
3. **Snapshotting Storage Reduction (`P07`/`P08`/`P12` vs `P01` JSONB):** Replacing uncompressed full JSONB snapshots (`P01`: `79.4 KiB/rev` at `5.0%` churn) with compressed hybrid Checkpoint + Delta (`P07`: `3.7 KiB/rev`) reduces disk growth by `95.4%` while maintaining canonical SHA-256 and Blast Radius parity (`Q-01 PASS`, `Q-02 PASS`, `RPO = 0`).
4. **Tiered Recommendation:**
   - **Desktop / Local-First:** Remove Neo4j; use `P07` (compressed Checkpoint + Delta, `k=25`) in local PostgreSQL/SQLite with an in-process revision-keyed graph cache.
   - **Web / Small & Medium Server:** Remove Neo4j; use `P07` (unpartitioned up to ~500 GB / ~50k graphs), a dedicated revision-keyed graph cache process, and incremental delta sync to clients.
   - **Large Multi-Tenant Cloud (>500 GB / >50k-100k graphs):** Migrate to `P08` (`HASH(graph_id)` / `RANGE(created_at)` partitioning), `P09` (cold archival of aged revisions to S3 object storage), and optionally `P12` adaptive checkpointing.
   - **Conditions for Reconsidering Neo4j:** Ad-hoc user Cypher/GQL queries across multi-tenant graphs, or a single connected graph exceeding single-node RAM (>100k-500k nodes) with heavy multi-hop transactional traversals.

## Qualified Variants Summary (`MEASURED` at `5.0%` churn)

| Variant | Q-01 Oracle | MCDA Score | 4D Pareto | Commit p50 | Rand Reconstruct p50 | Bytes/Rev | MC-03 Win% |
|---|---|---|---|---|---|---|---|
| **P07** | PASS | 4.6880 | Yes | 13.35 ms | 6.68 ms | 3.7 KiB | 98.99% |
| P12 | PASS | 4.5933 | Yes | 15.57 ms | 9.45 ms | 3.4 KiB | 1.01% |
| P08 | PASS | 4.4751 | Yes | 17.10 ms | 7.58 ms | 7.1 KiB | 0.00% |
| P09 | PASS | 4.3896 | No | 19.17 ms | 7.10 ms | 3.5 KiB | 0.00% |
| P05 | PASS | 4.2495 | Yes | 17.92 ms | 31.65 ms | 3.0 KiB | 0.00% |
| P04 | PASS | 3.8600 | No | 36.51 ms | 12.79 ms | 17.8 KiB | 0.00% |
| P02 | PASS | 3.8519 | No | 28.71 ms | 5.75 ms | 39.3 KiB | 0.00% |
| P03 | PASS | 3.4786 | No | 25.91 ms | 21.33 ms | 50.6 KiB | 0.00% |
| P01 | PASS | 3.3810 | No | 38.75 ms | 10.32 ms | 79.4 KiB | 0.00% |
| P06 | PASS | 3.3511 | No | 21.82 ms | 124.64 ms | 45.2 KiB | 0.00% |
| P11 | PASS | 3.3053 | No | 28.74 ms | 18.79 ms | 99.8 KiB | 0.00% |
| P10 | PASS | 2.1191 | No | 226.42 ms | 11.71 ms | 90.2 KiB | 0.00% |

![Architecture Ranking](../charts/27_architecture_ranking.png)
