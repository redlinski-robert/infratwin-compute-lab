# Pre-Registered Methodology, Hypotheses & Decision Criteria

**Study Title:** Comparative Evaluation of Local and Distributed Graph Processing Architectures with Periodic Graph Synchronization  
**Module:** `graph-processing-architecture-benchmark` (Experiment 04 in `infratwin-compute-lab`)  
**Status:** FROZEN PRIOR TO BENCHMARK EXECUTION  
**Date Frozen:** 2026-12-04  

---

## 1. Research Objective and Key Architectural Questions

This study empirically compares custom in-memory graph engines and Neo4j across Python and C# (.NET 10) in both local and client-server architectures, including periodic and incremental graph synchronization under controlled network conditions and multi-user load.

The benchmark directly answers seven architectural decisions for InfraTwin Studio:

1. Is it justified to remove Neo4j completely from the local edition of InfraTwin Studio?
2. Should local graph generation and querying run in Python or C#?
3. Does Neo4j provide significant advantages in a client-server architecture?
4. Is periodic or incremental updating of a shared graph superior to on-demand generation?
5. Does using C# on the server side provide benefits justifying a second technology stack?
6. Does C#'s performance advantage become practically negligible once network latency, serialization, transfer, and Neo4j query execution are included?
7. Is it justified to use different technologies in local and remote modes?

No architecture is presumed superior prior to empirical measurement.

---

## 2. Environment, Isolation, and Guardrails

- **Host Environment (measured pre-run):** Windows 11, 18 logical CPUs (Intel64 Family 6 Model 170), 15.43 GiB physical RAM, 726.7 GB free disk on C:, Docker Engine 29.9.2, Docker Compose v5.6.1, WSL2 Linux kernel `6.18.58.1-microsoft-standard-WSL2` with native kernel `tc/netem` verified (`NETEM_OK`), Docker VM total memory `7.47 GiB` (~3.10 GiB available alongside active host containers).
- **Strict Isolation:**
  - Dedicated Docker Compose project name: `infratwin-graph-bench`.
  - Dedicated Docker bridge networks (`graphbench_client_net`: `10.244.10.0/24`, `graphbench_db_net`: `10.244.20.0/24`) and dedicated named volumes.
  - Zero exposed public host ports; zero interference with containers of other projects; zero edits to `infratwin-studio` or prior `infratwin-compute-lab` results.
- **Equal Resource Caps (Container Cgroups):**
  - Backend service (Python FastAPI or C# ASP.NET Core): `cpus: 2.0`, `mem_limit: 768m` (strictly identical for Python and C#).
  - Neo4j 5.26-community Server profile: `cpus: 2.0`, `mem_limit: 1024m`, heap `256m..384m`, pagecache `192m` (proportional to `infratwin-studio/compose.yaml`).
  - Neo4j 5.26-community Local profile (Stages I & II): `cpus: 2.0`, `mem_limit: 640m`, heap `128m..256m`, pagecache `96m` (exact match to `infratwin-studio/compose.local.yaml`).
  - PostgreSQL 17-alpine (source-of-truth reference in Stage II): `cpus: 1.0`, `mem_limit: 256m`.
  - Load generator / runner container: `cpus: 2.0`, `mem_limit: 768m`.
- **Dataset Size Guardrails:**
  - `XS` (100 nodes / 300 edges), `S` (1,000 / 3,000), `M` (10,000 / 30,000): executed across all applicable stages and implementations.
  - `L` (100,000 / 300,000): executed in guarded sweeps with explicit memory and per-operation timeout limits (`120 s`). Any variant exceeding container memory or timeout is marked explicitly (`RESOURCE_LIMIT_EXCEEDED` or `TIMEOUT`).
  - `XL` (1,000,000 / 3,000,000): gated by an automated pre-flight memory check against live container cgroup and host Docker VM available RAM. If projected or measured memory exceeds safe headroom (< 512 MiB safety margin in Docker VM), `XL` is recorded explicitly as `SKIPPED_MEMORY_GUARD` rather than risking host destabilization.

---

## 3. Frozen Research Hypotheses (H01 to H11)

Every hypothesis can be evaluated as **CONFIRMED**, **PARTIALLY CONFIRMED**, **INCONCLUSIVE**, or **REJECTED** strictly from empirical measurements and 95% bootstrap confidence intervals:

| ID | Hypothesis | Quantitative Evaluation Criterion |
|---|---|---|
| **H01** | C# provides higher performance than Python for custom graph algorithms. | Warm local engine median latency of C# Native (`L02`) is faster than Python Native (`L01`) with non-overlapping 95% CIs across M/L sizes (both `equiv` and `opt` tracks reported separately). |
| **H02** | Local RAM-based algorithms can replace Neo4j without significant functional loss. | 100% functional and semantic parity across all 18 contract operations + cycle/layer/rule-derivation queries validated against the independent reference oracle, plus durability parity with snapshot/SQLite persistence. |
| **H03** | Removing local Neo4j reduces resource usage, startup time, and deployment complexity. | Local Native variants (`L01`/`L02` + durable snapshot/SQLite) reduce total idle/active RAM, time-to-ready, disk footprint, and required runtime processes/JVM compared to `L03`/`L04`. |
| **H04** | Neo4j can provide advantages in multi-user environments through shared persistent storage. | Evaluated via multi-process/multi-client memory efficiency, transactional durability across restarts, concurrent read+write consistency, and server RAM per shared graph across `R01-R04`. |
| **H05** | Periodic graph refresh reduces total cost of serving graphs compared to on-demand generation. | Over a fixed observation window under multi-client read load, `S03`/`S04`/`S08` reduce total CPU-time and query latency per 1,000 queries relative to `S01` while quantifying staleness. |
| **H06** | Incremental updates can outperform full graph rebuilds. | `S04` (`ApplyDelta`) reduces refresh time, update CPU/RAM cost, and concurrent-query tail latency degradation relative to `S03` (`BuildGraph` full rebuild) below a measurable mutation-rate crossover point. |
| **H07** | Increasing network latency reduces the relative performance advantage of C# over Python. | Relative E2E latency reduction `(T_py - T_cs) / T_py` decreases monotonically as RTT rises from 0 ms to 200 ms, crossing practical significance thresholds (15%, 10%, 5%, 1%) at measurable RTT levels. |
| **H08** | With Neo4j, backend language choice has minimal impact on query execution time. | Difference between `R03` (Python+Neo4j) and `R04` (C#+Neo4j) on Neo4j-dominated queries falls below practical significance thresholds once Bolt + Cypher + serialization + network dominate. |
| **H09** | Local graph cache and delta synchronization mitigate network latency impact. | Under WAN RTT (20 to 200 ms), `C03`/`C05`/`C07` reduce client-observed query latency and network bytes transferred significantly compared to `C01` and `C02`, while maintaining version integrity. |
| **H10** | A heterogeneous architecture (different local and remote technologies) can outperform a uniform stack. | Evaluated via multi-criteria weighted score and Pareto optimality of `ARCH-E`/`ARCH-F`/`ARCH-G`/`ARCH-H` versus uniform `ARCH-A`..`ARCH-D`, accounting explicitly for dual-engine maintenance overhead. |
| **H11** | C# can improve server throughput and server resource consumption even when user-facing latency impact is negligible. | Under Stage VII multi-client load (10 to 100 concurrent clients) and WAN RTT where E2E latency delta is < 5%, compare server max RPS, CPU-time per 1,000 requests, and peak server RAM between `R01` and `R02` (and `R03` vs `R04`). |

---

## 4. Reference Implementations and Tracks

Four core implementations share an identical technology-neutral contract (18 operations + 5 analytical extensions):

- **A (`python-native`):** Python 3.12 custom in-memory graph engine (node index, out/in adjacency lists, type/layer indexes, JSON & binary `msgpack+zlib` snapshots, local SQLite store, FastAPI + uvicorn HTTP/SSE/WS server).
- **B (`csharp-native`):** C# / .NET 10 functional equivalent (Dictionary node index, out/in adjacency lists, JSON & MessagePack+ZLib snapshots, local SQLite store, ASP.NET Core Minimal API HTTP/SSE/WS server).
- **C (`python-neo4j`):** Official `neo4j` Python driver, parameterized Cypher, constraints & indexes, batch `UNWIND` (batch size `2000`), connection pool (`max_connection_pool_size=50`), FastAPI server.
- **D (`csharp-neo4j`):** Official `Neo4j.Driver` .NET driver, byte-identical Cypher queries, identical constraints/indexes, identical batch size (`2000`) and connection pool (`50`), ASP.NET Core server.

### Dual Reporting Tracks (Section 4)
1. **`equiv` (Algorithmically Equivalent Baseline):** Identical O(V+E) data structures (hash maps + adjacency lists), standard JSON serialization (`json` / `System.Text.Json`), identical BFS/DFS/Tarjan logic.
2. **`opt` (Runtime-Optimized Variant):** Idiomatic runtime optimizations reported strictly separately:
   - Python `opt`: integer-indexed dense adjacency arrays, `orjson` serialization, `__slots__` records, pre-indexed property lookup maps, batched Cypher fetch tuning.
   - C# `opt`: integer-indexed CSR/contiguous arrays, `ArrayPool`/struct edge entries, source-generated `System.Text.Json` / zero-allocation traversal buffers, tuned `Neo4j.Driver` batch pipelining.

---

## 5. Durability Guarantee Classes (Never Conflated)

Measurements always tag the active durability class:
- **Class D0 (Volatile RAM):** In-memory only; zero durability across process crash/restart.
- **Class D1 (RAM + Periodic/Explicit Snapshot):** JSON or binary `msgpack+zlib` file written atomically via temp file + `fsync` + rename; crash window limited to unsaved mutations.
- **Class D2 (RAM + Local Embedded ACID Store):** SQLite WAL (`synchronous=NORMAL` or `FULL`) storing canonical nodes, edges, and version log with full restart recovery and multi-project isolation.
- **Class D3 (Transactional Graph Database):** Neo4j 5.26 ACID write transactions with persisted native store files and recovery after container restart.

---

## 6. Statistical & Measurement Protocol

- **Cold vs. Warm Separation:** First invocation after fresh process/container start (capturing Python import, .NET JIT compilation, JVM warmup, driver connection pool init, Neo4j pagecache cold read) is logged separately from steady-state warm iterations.
- **Warmup & Repetitions:** Warm benchmarks execute dedicated warmup rounds (excluded from statistics) followed by `N >= 15` measured repetitions (or `N >= 5` for heavy `L`-scale builds), with randomized/alternating execution order between Python and C# using frozen seed `20261204`.
- **Summary Statistics:** Linear-interpolated median (P50), P95, P99, mean, stdev, IQR, CV%, Tukey 1.5xIQR outlier flagging (never deleting outliers), non-parametric Cliff's Delta effect size, lag-1 autocorrelation / block-bootstrap checks, and 2,000-resample bootstrap 95% confidence intervals. Missing or failed runs are recorded explicitly as `None`/`NaN` (`N/A` in tables and charts) and are never coerced to zero.
- **Practical Significance Thresholds (Section 19):** Evaluated parametrically at `1%`, `5%`, `10%`, and `15%` relative latency reduction, plus absolute thresholds (`1 ms`, `5 ms`, `10 ms`, `25 ms`, `50 ms`), always paired with 95% CIs. Absence of statistical significance is never interpreted as proof of equivalence.
- **Resource Attribution:**
  - Server-side and client-side resources reported separately.
  - All required processes included (JVM + Neo4j pagecache + backend + auxiliary stores/proxies).
  - Idle resource consumption (0 active clients) measured explicitly.
  - Normalized cost metrics computed: CPU-ms and RAM-MB-s per 1,000 queries, and unit cost per graph refresh.

---

## 7. Multi-Criteria Decision Matrix (Frozen Baseline Weights)

Values from empirical measurements (normalized 1.0 to 5.0) are strictly separated from transparent expert scores (deployment/maintenance/migration complexity).

| Criterion | Code | Type | Default Weight (%) |
|---|---|---|---:|
| Local performance | `local_perf` | Empirical | 12.0 |
| Remote performance | `remote_perf` | Empirical | 12.0 |
| Client resources | `client_res` | Empirical | 11.0 |
| Server resources | `server_res` | Empirical | 10.0 |
| Scalability | `scalability` | Empirical | 10.0 |
| Data durability | `durability` | Empirical + Rubric | 9.0 |
| Data freshness | `freshness` | Empirical | 8.0 |
| Reliability & correctness | `reliability` | Empirical | 8.0 |
| Deployment complexity | `deploy_cx` | Expert Rubric | 7.0 |
| Maintenance complexity | `maint_cx` | Expert Rubric | 7.0 |
| Migration cost (from InfraTwin) | `migration_cost` | Expert Rubric | 6.0 |
| **Total** | | | **100.0** |

Sensitivity analysis tests (configured declaratively in `scenarios/analysis_config.json`):
1. Six stakeholder priority profiles (Balanced, Local-First Desktop, Enterprise Multi-User Server, Lean Team / Low Maintenance, Maximum Compute Performance, Low-Latency WAN) and three normalization methods (`log_minmax`, `linear_minmax`, `rank`).
2. Exact analytical One-at-a-Time (OAT) weight sweeps preserving simplex sum = 1 and relative proportions of remaining weights, identifying all winner crossover points and stability intervals.
3. Five Monte Carlo scenarios (`MC-01` weights only under relative uniform `+-10%..+-50%` and Dirichlet `alpha=10..100`, `MC-02` non-measured score uncertainty, `MC-03` joint weights + correlated empirical measurement bootstrap + non-measured uncertainty without double-counting, `MC-04` empirical measurement propagation only, `MC-05` stakeholder profiles) with explicit tie handling, 95% Wilson/Clopper-Pearson simulation intervals, and convergence-selected iteration counts (`1,000` to `50,000` across 5 seeds).
4. Exact Pareto frontier identification strictly separating the full 11-criterion frontier, the 4-objective macro frontier, and 2D projections from weighted composite rankings.
