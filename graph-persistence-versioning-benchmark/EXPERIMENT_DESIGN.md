# GRAPH-BENCH-02: Experiment Design & Pre-Registered Methodology

- **Experiment ID:** `EXP-05` (`GRAPH-BENCH-02`)
- **Config Version:** `GRAPH-BENCH-02-v1.0`
- **Repository:** `infratwin-compute-lab/graph-persistence-versioning-benchmark`
- **Reference Application (Read-Only):** `infratwin-studio` (inspected locally, never modified)
- **Predecessor Study:** `GRAPH-BENCH-01` (`graph-processing-architecture-benchmark`, `EXP-04`)

---

## 1. Objective & Decision Question

`GRAPH-BENCH-01` established that native in-memory Python graph processing outperforms Neo4j for local and interactive query latency (`-91%` idle RAM, `-86%` startup, `978×` faster small-graph blast radius), while WAN RTT attenuates language differences (`Python` vs `C#`). However, `GRAPH-BENCH-01` did not systematically resolve **long-term graph persistence, multi-revision versioning, differential/incremental/event-sourced snapshotting, massive independent graph counts vs very large single graphs, cache memory economics, database maintenance/partitioning, durability/RTO/RPO, cold object storage, and TCO**.

`GRAPH-BENCH-02` evaluates whether PostgreSQL 17 alone (with an appropriate snapshotting, caching, partitioning, and optional cold-tier strategy) can replace Neo4j across InfraTwin Studio deployment tiers, or under which measured conditions Neo4j or a hybrid architecture remains justified.

**Neutrality Principle:** Neither PostgreSQL nor Neo4j is assumed to win. Every variant is measured under identical inputs, identical ACID durability settings (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`), identical semantic verification via an independent reference oracle, and full system resource accounting.

---

## 2. Ground-Truth Alignment with `infratwin-studio`

Direct read-only inspection of `infratwin-studio/backend` established:

1. **Authoritative Source of Truth (`app/persistence/models.py`):**
   - Hierarchy: `projects` → `environments` → `digital_twins` (`revision`, `graph_revision`).
   - Current state: `components` (`(twin_id, id)`, `component_uid`, `parent_id`, `properties: JSONB`, `layout: JSONB`) and `relationships` (`(twin_id, id)`, `source`, `target`, `type_key`, `properties: JSONB`).
   - Snapshots (`snapshots` table): currently full uncompressed JSONB blobs created on demand (`POST /twins/{id}/snapshots`), corresponding directly to **`P01`**.
   - Optimistic concurrency (`app/domain/repository.py:write_model`): CAS update on `digital_twins.revision == expected_revision` (`HTTP 409` on conflict) with incremental row diffing and transactional `outbox_events`.
   - Cloning & diffing: `POST /twins/{id}/clone`, `GET /twins/{id}/diff/{other_id}`.
2. **Actual Neo4j Role (`app/persistence/neo4j_graph.py`, `app/workers/graph_worker.py`, `app/api/v1/graph.py`):**
   - Neo4j 5.26 is **exclusively an asynchronous projection of the latest revision** populated via `outbox_events` (`pg_try_advisory_lock` + `REPEATABLE READ` PG read + Cypher `UNWIND/MERGE` + `graph_revision` update).
   - Neo4j holds no revision history or snapshots.
   - Only two API endpoints use Neo4j (`GET /twins/{id}/graph`, returning `409` when `graph_revision != revision`; and `GET /twins/{id}/components/{cid}/impact`, which already falls back to Python `compute_impact_from_model`).
   - Variant `P10` replicates this PostgreSQL + Outbox + Neo4j projection architecture (counting PG + Neo4j storage, RAM, sync latency, and rebuild cost) without adding versioning capabilities that Neo4j does not have in InfraTwin Studio.

---

## 3. Storage & Snapshotting Variants (`P01`-`P12`)

| ID | Priority | Strategy | Storage Mechanism | Historical Query Support |
|---|---|---|---|---|
| **P01** | Core | PG Full JSONB Snapshots | Complete graph JSONB row per revision (current `snapshots` pattern) | Full load / JSONB scan |
| **P02** | Core | PG Binary Compressed Snapshots | Canonical `msgpack` + `zlib` (`BYTEA`) per revision | Full load + decompress |
| **P03** | Core | PG Relational Temporal Versioning | `nodes_hist` & `edges_hist` with `[valid_from_rev, valid_to_rev)` | **Direct SQL point/subgraph query at any rev without full replay** |
| **P04** | Core | PG Differential Snapshots | Anchor checkpoint + diff against last anchor (1-hop replay) | Load anchor + apply 1 diff |
| **P05** | Core | PG Incremental Snapshots | Initial base + sequential diff chain `R(i-1) -> R(i)` | Load base + replay `1..r` deltas |
| **P06** | Core | PG Append-Only Event Log | Domain events (`ADD/UPDATE/DELETE_NODE`, `ADD/UPDATE/DELETE_EDGE`, `UPDATE_PROPERTY`) | Replay domain event stream |
| **P07** | Core | PG Hybrid Checkpoint + Delta | Periodic compressed checkpoints (every `k` revs) + incremental deltas | Nearest checkpoint `<= r` + `<= k-1` deltas |
| **P08** | Core | PG Checkpoint + Delta + Partitioning | `P07` on declarative PostgreSQL partitions (`HASH(graph_id)`, `RANGE(created_at)`, `HASH(org_id)`) | Partition-pruned checkpoint + delta |
| **P09** | Extended | PG + Cold Object Storage | Hot revisions in PG; aged checkpoints/deltas offloaded to S3-compatible Silo/MinIO or local compressed store with SHA-256 verification | PG hot / S3 cold fetch + replay |
| **P10** | Core | PG + Neo4j Reference (`infratwin-studio`) | PG authoritative current tables + JSONB snapshots + Outbox + Neo4j latest-revision projection | Latest via Neo4j/PG; history via PG |
| **P11** | Extended | PG Content-Addressed Dedup (CAS) | Canonical SHA-256 content-addressed entity blobs + revision manifest referencing blob hashes | Manifest + batch blob fetch |
| **P12** | Extended | PG Adaptive Checkpoint + Delta | Dynamic checkpoint trigger based on chain length, cumulative delta byte ratio, graph size & historical read pressure | Bounded-cost checkpoint + delta |

All variants support identical no-op detection (hash equality avoids duplicating unchanged state when enabled, explicitly measured in Stage II) and cloning/branching (`parent_graph_id`, `branched_from_rev`).

---

## 4. Separation of Case A vs Case B & Experimental Matrix

- **Case A (Massive Graph Count):** Many independent graphs (`100`, `1,000`, `10,000`, scaled up to resource limits; `100,000` & `1,000,000` explicitly tagged `EXTRAPOLATED` or `RESOURCE_LIMIT` if hardware limits are reached). Explicitly measures **inactive graph interference**: 10 hot active graphs amidst `N` cold inactive graphs.
- **Case B (Large Single Graph):** Single graph scaling (`100`, `1,000`, `10,000`, `100,000` nodes; `1,000,000` nodes tested within memory guard or explicitly tagged `RESOURCE_LIMIT`/`EXTRAPOLATED`). Conclusions for Case B are not inferred from Case A.

No Cartesian product is executed: we use baseline scenarios, progressive scaling, OAT factor sweeps, selected multi-factor interactions (e.g., checkpoint interval × delta intensity), and adaptive termination on resource limits.

---

## 5. Eleven Experimental Stages (`Stage I`-`Stage XI`)

1. **Stage I (Graph Storage Scalability):** Case A (`N` graphs + inactive interference) & Case B (node count scaling), all CRUD + point/subgraph ops, DB/index/TOAST/WAL size, PG vs PG+Neo4j.
2. **Stage II (Snapshot Strategy Benchmark):** `P01`-`P12` across `0%` (no-op), `0.1%`, `1%`, `5%`, `10%`, `25%`, `50%` change rates; `small`/`medium`/`large` properties; write/read amplification; compression & dedup ratios; WAL generation.
3. **Stage III (Historical Graph Reconstruction):** Current, first, last, random, point-in-time, batch multi-rev reconstruction + direct historical query (`P03`) + 100% oracle verification.
4. **Stage IV (Checkpoint Optimization):** Static `k ∈ {5, 10, 25, 50, 100, 250, 500}` vs adaptive `P12` across delta intensities & read ratios; exact Pareto frontier (disk vs write vs reconstruct).
5. **Stage V (Graph Cache Scalability):** 10 cache modes (none, on-demand, full RAM, lazy, LRU, TTL, revision-keyed, memory-bounded, shared serialized, multi-worker `1/2/4/8` RSS duplication) across Uniform/Zipf/Hotspot + stampede protection.
6. **Stage VI (Concurrent Workload):** `1..100+` concurrent clients, `1/2/4/8` workers, `95/5`, `80/20`, `50/50` R/W, optimistic CAS vs `FOR UPDATE` locking, conflict/deadlock/torn-read verification + `pgbench` baseline.
7. **Stage VII (Database Maintenance):** Table/index/TOAST/WAL/MVCC bloat, autovacuum under churn, `pg_stat_statements`/`pg_stat_wal`/`pg_stat_io`, `EXPLAIN (ANALYZE, BUFFERS, WAL)`, unpartitioned vs `HASH(graph_id)` / `RANGE(created_at)` / `HASH(org_id)` partition pruning.
8. **Stage VIII (Durability & Recovery):** Backend restart, PG restart, Neo4j restart, mid-write abort, duplicate/out-of-order events, `pg_dump`/`pg_restore`, Neo4j projection wipe & rebuild; measured RPO and RTO.
9. **Stage IX (Cold Storage):** Local compressed cold store & live S3-compatible Silo (`P09`), comparing PG-only, archived checkpoints, archived deltas, and metadata-only references.
10. **Stage X (Local vs Remote Reconstruction):** Kernel `tc/netem` (`0, 10, 50, 100, 200 ms` RTT; `10, 100, 1000 Mb/s`) comparing server-reconstruct+full transfer vs checkpoint+delta transfer+local reconstruct vs remote queries + long-offline pruned-delta resync.
11. **Stage XI (Production-like Integration Validation):** Real FastAPI service with auth/Pydantic/transactions comparing (A) PG+Neo4j, (B) PG+Python on-demand, (C) PG+Python revision-cached, (D) Best snapshot strategy + revision cache.

---

## 6. Hard Qualification Gates & Provenance Discipline

- **Qualification Gates (non-compensable):**
  - `Q-01 Semantic Parity`: 100% canonical SHA-256 hash, node/edge/property/direction/deletion, and Blast Radius parity with `HistoryReferenceOracle` across deterministic + randomized generative sequences.
  - `Q-02 Durability & Isolation`: ACID persistence across crash/restart (`RPO = 0` for committed revisions) and zero cross-revision torn reads during concurrent writes.
- **Measurement Provenance Tags:** Every reported metric carries an explicit status: `MEASURED`, `ESTIMATED`, `EXTRAPOLATED`, `NOT_TESTED`, `RESOURCE_LIMIT`, or `FAILED`.
- **Execution Profiles:** `smoke`, `quick`, `standard`, `extended`, `stress` (resumable via `results/raw/manifest.json` with pre-flight hardware detection and resource guards).
