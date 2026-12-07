# GRAPH-BENCH-02: Empirical Benchmark Report

- **Study:** `GRAPH-BENCH-02` (`EXP-05`, Config `GRAPH-BENCH-02-v1.0`, SHA-256 `d98690f204cbdd49`)
- **Execution Profile:** `standard` | **Generated:** `2026-12-07 12:59 UTC`
- **Environment:** `Windows-11-10.0.26300-SP0` | Python `3.13.17` | CPU `18` logical | Docker VM `7654.3 MiB` | `postgres (PostgreSQL) 17.11` + `Neo4j 5.26-community` + `Silo S3`
- **Detailed Reports:** [Executive Summary](EXECUTIVE_SUMMARY.md) · [Storage Scalability](STORAGE_SCALABILITY_REPORT.md) · [Snapshots & Checkpoints](SNAPSHOT_STRATEGY_REPORT.md) · [Historical Reconstruction](HISTORICAL_RECONSTRUCTION_REPORT.md) · [Cache Scalability](CACHE_SCALABILITY_REPORT.md) · [Cost Analysis](COST_ANALYSIS_REPORT.md) · [Monte Carlo](MONTE_CARLO_REPORT.md) · [OAT & Pareto](OAT_REPORT.md) · [Limitations](LIMITATIONS.md) · [Reproducibility](REPRODUCIBILITY.md) · [ADR](ADR-GRAPH-PERSISTENCE-ARCHITECTURE.md)

---

## 1. Summary of Stages I-V (Links to Detailed Reports)
- **Stage I (Storage Scalability):** See [STORAGE_SCALABILITY_REPORT.md](STORAGE_SCALABILITY_REPORT.md). In Case A, PostgreSQL maintains near-constant active latency across large inactive graph pools; in Case B, binary checkpoint storage scales to 50k+ single-graph nodes while constrained-heap Neo4j hits OOM bounds above 5k nodes.
- **Stage II & IV (Snapshots & Checkpoints):** See [SNAPSHOT_STRATEGY_REPORT.md](SNAPSHOT_STRATEGY_REPORT.md). `P07`/`P08`/`P12` reduce disk growth by `95.4%` vs `P01` JSONB with low WAL amplification.
- **Stage III (Historical Reconstruction):** See [HISTORICAL_RECONSTRUCTION_REPORT.md](HISTORICAL_RECONSTRUCTION_REPORT.md). All 12 qualified variants passed `Q-01` canonical hash and Blast Radius parity against `HistoryReferenceOracle`.
- **Stage V (Cache Scalability):** See [CACHE_SCALABILITY_REPORT.md](CACHE_SCALABILITY_REPORT.md). Revision-keyed single-flight LRU prevents stale reads and cache stampedes without an external cache service.

---

## 2. Stage VI: Concurrent Workload & Transaction Isolation (`MEASURED`)

- **Snapshot Isolation Guarantee:** Zero cross-revision torn reads observed across all concurrent runs (`torn_reads = 0`).
- **Same-Graph Contention (12 concurrent writers):**
  - Optimistic CAS: `28` commits, `0` lost updates, `0` deadlocks, `9.7 TPS`.
  - Pessimistic `FOR UPDATE`: `28` commits, `0` lost updates, `0` deadlocks, `11.2 TPS`.
- **Native `pgbench` Baseline (scale 5, `fsync=on`):**
  - Read-Write (`c=10`): `1209.4 TPS` (avg `8.27 ms`).
  - Select-Only (`c=25`): `8994.8 TPS` (avg `2.78 ms`).

![Clients vs p95](../charts/10_clients_vs_p95.png)
![Clients vs Throughput](../charts/11_clients_vs_throughput.png)

---

## 3. Stage VII: Database Maintenance & Partitioning (`MEASURED`)

- **Partition Pruning Verification (`EXPLAIN (ANALYZE, BUFFERS, WAL)`):**
  - `P08_hash_graph` (`HASH(graph_id)`, 16 partitions): scanned `1` partition(s), pruning verified = `True`.
  - `P08_time_range` (`RANGE(created_at)`): scanned `1` partition(s), pruning verified = `True`.
  - `P08_org_hash` (`HASH(org_id)`, 8 partitions): scanned `1` partition(s), pruning verified = `True`.

![Partitioning Impact](../charts/18_partitioning_impact.png)

---

## 4. Stage VIII: Durability, Crash Safety, Backup & Recovery (`MEASURED`)

All tests ran with strict ACID durability (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_level=replica`):
- **PostgreSQL Container Restart:** `RTO = 2.59 s`, `RPO = 0` committed revisions lost across `P07`, `P06`, `P03` (oracle-verified post-restart).
- **Mid-Write Crash Rollback & Event Idempotency:** Aborted mid-transaction writes rolled back with zero partial checkpoints/deltas; duplicate `P06` event replay ignored; out-of-order revision commits rejected (`RevisionConflictError`).
- **`pg_dump` / `pg_restore`:** Dump `0.50 s` (`673.4 KiB`), Restore `RTO = 1.60 s`, row parity = `True`.
- **Neo4j Container Restart & Full Wipe/Rebuild (`P10`):** Neo4j restart `RTO = 48.91 s`; full wipe + PG-to-Neo4j projection rebuild = `1480.3 ms` (oracle-verified = `True`).
- **FastAPI Backend Restart (Cold Cache Recovery):** `RTO = 6.44 s`.

---

## 5. Stage IX: Cold Object Storage Tiering (`P09`, `MEASURED`)

Live S3-compatible Silo available: `True`.
- Archiving older revisions (`all_old` policy) reduced PostgreSQL table footprint by `65.1%` with 100% SHA-256 integrity (`integrity_verified = True`).
- Cold historical restore p50 = `20.46 ms` vs hot PG read p50 = `8.42 ms`.

---

## 6. Stage X: Local vs Remote Reconstruction under Kernel `tc/netem` (`MEASURED`)

- Compressed checkpoint+delta bundle transfer reduced wire payload by `91.0%` compared to full server-reconstructed JSON transfer; local RAM Blast Radius queries ran in `0.065 ms` independent of WAN RTT (`0-200 ms`).
- **Long-Offline Client Fallback:** When older deltas were pruned on the server, the offline client detected the non-contiguous gap and executed a full bundle resync with 100% SHA-256 hash parity (`fallback_triggered = True`).

![Local vs Remote RTT](../charts/20_local_vs_remote_rtt.png)

---

## 7. Stage XI: Production-Like FastAPI Integration Validation (`MEASURED`)

Reproduces the InfraTwin Studio HTTP stack (Bearer auth, Pydantic validation, PostgreSQL ACID CAS, Blast Radius, historical snapshot read, delta sync):

| Integration Stack | Variant | GET /graph p50 | PUT /model p50 | GET /rev p50 | Blast Radius p50 | Combined Service RAM | Errors |
|---|---|---|---|---|---|---|---|
| A_pg_neo4j | P10 | 155.83 ms | 395.03 ms | 75.40 ms | 37.35 ms | 829.3 MiB | 0 |
| B_pg_ondemand | P01 | 57.63 ms | 109.03 ms | 51.73 ms | 43.66 ms | 179.5 MiB | 0 |
| C_pg_rev_cache | P01 | 56.88 ms | 91.92 ms | 49.76 ms | 40.67 ms | 219.4 MiB | 0 |
| D_best_snapshot_cache | P07 | 51.34 ms | 80.77 ms | 49.36 ms | 37.76 ms | 214.7 MiB | 0 |

![PostgreSQL vs PG+Neo4j](../charts/19_postgres_vs_pg_neo4j_e2e.png)
![MCDA Heatmap](../charts/23_results_heatmap.png)
