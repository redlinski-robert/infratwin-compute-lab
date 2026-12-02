# Message Broker & Task Execution Benchmark Report (Variants A-G)

- **Benchmark Date:** 2026-12-02
- **Base Commit Audited:** `966d435` (`infratwin-compute-lab`, extended under `messaging/`)
- **Pre-Registered Criteria Reference:** [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md) *(frozen strictly prior to execution)*
- **Raw Data Artifacts:** [`results/benchmark_results.json`](results/benchmark_results.json), [`results/sensitivity_analysis.json`](results/sensitivity_analysis.json), CSV exports in [`results/`](results/)

---

## 1. Execution Environment & Pinned Versions

| Dimension | Measured Value |
|---|---|
| **Container Engine** | Docker Desktop `4.98.0` / Engine `29.9.2` / Docker Compose `v5.6.1` |
| **Linux VM Kernel & Limits** | `Linux 6.18.58.1-microsoft-standard-WSL2 x86_64`, `18` logical CPUs, `7.475 GiB` VM RAM on `16 GB`-class desktop host |
| **Worker Runtime Base** | `python:3.12-slim` (`Python 3.12.16`), non-root user `benchuser`, `OMP_NUM_THREADS=1`, `OPENBLAS_NUM_THREADS=1` |
| **Per-Variant Budget Parity** | Broker `256 MiB` (`512 MiB` RabbitMQ), PostgreSQL `512 MiB / 1.5 CPU`, total worker pool `512 MiB / 2.0 CPU` across A, `A_split`, B, C, D, E, F, G1, G2 (`G3` perf tier: `768 MiB / 3.0 CPU`) |
| **Isolation & Security** | Dedicated bridge network `msgbench_net`, **0 public host ports**, JSON-only contracts (no `pickle`), hard `256 KiB` message cap, strictly 1 stack running at a time |

### Pinned Technology Matrix & License Audit

| Component | Exact Version | Container Digest / Package | Verified License |
|---|---|---|---|
| **Redis** | `7.2.17` | `redis:7.2-alpine@sha256:2f66de68...` | BSD-3-Clause *(last pre-RSALv2 OSS branch; Valkey 8 drop-in compatible)* |
| **RabbitMQ** | `3.13.6` | `rabbitmq:3.13.6-management-alpine@sha256:611107e2...` | MPL-2.0 |
| **NATS Server** | `2.11.17` | `nats:2.11-alpine@sha256:e4bf19f1...` | Apache-2.0 |
| **PostgreSQL** | `17.11` | `postgres:17-alpine@sha256:266d3c25...` | PostgreSQL License |
| **Neo4j (E2E)** | `5.26-community` | `neo4j:5.26-community@sha256:c5fd91e4...` | GPL-3.0 |
| **Caddy (E2E)** | `2.11.9` | `caddy:2-alpine@sha256:003a9780...` | Apache-2.0 |
| **Dramatiq** | `2.2.1` | `dramatiq==2.2.1`, `redis==8.2.0`, `pika==1.5.0` | LGPL-3.0+ / MIT / BSD-3-Clause |
| **RQ** | `3.0.1` | `rq==3.0.1` (`JSONSerializer` enforced) | BSD-2-Clause |
| **Taskiq Stack** | `0.13.0` | `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `taskiq-nats==0.7.0`, `taskiq-fastapi==0.5.0`, `nats-py==2.17.0` | MIT / Apache-2.0 |
| **Procrastinate** | `3.12.0` | `procrastinate==3.12.0`, `psycopg==3.3.9`, `psycopg-pool==3.3.3` | MIT / LGPL-3.0-only |

---

## 2. Level 1 - Raw Broker Benchmark & Durability Comparison

All four messaging backends were benchmarked directly (`54` total test cases across durability modes, payload sizes `256 B`-`100 KB`, batch scales `100`-`25,000`, and `1/2/4` concurrent producers). Non-durable modes are strictly separated from comparable durable modes.

![Level 1 Raw Broker Durability Comparison](reports/charts/01_level1_broker_durability.png)

### 2.1 Durability Mode Comparison (1 KB Payload, 1 Producer)

| Backend / Protocol | Durability Configuration | True Crash Loss Window | Publish (msg/s) | Consume+Ack (msg/s) | RTT p50 (ms) | RTT p95 (ms) | RTT p99 (ms) |
|---|---|---|---:|---:|---:|---:|---:|
| **Redis Lists** | Non-durable (`appendonly no`) | All in-memory data | 3,799.1 | 5,100.6 | 0.292 | 0.560 | 0.698 |
| **Redis Lists** | **Durable Local-First (`AOF everysec`)** | **Up to ~1 s on sudden power loss** | **5,727.4** | **6,340.0** | **0.247** | **0.430** | **0.635** |
| **Redis Lists** | Strict fsync (`AOF always`, n=200) | 0 committed writes | 343.3 | 419.9 | 6.032 | 9.162 | 12.886 |
| **Redis Streams** | Non-durable (`appendonly no`) | All in-memory data | 5,466.4 | 47,713.3 | 0.555 | 1.077 | 1.436 |
| **Redis Streams** | **Durable Local-First (`AOF everysec`)** | **Up to ~1 s on sudden power loss** | **6,327.1** | **49,994.2** | **0.442** | **0.774** | **0.857** |
| **Redis Streams** | Strict fsync (`AOF always`, n=200) | 0 committed writes | 281.4 | 5,450.9 | 8.733 | 12.457 | 13.254 |
| **RabbitMQ Classic** | Non-durable (`delivery_mode=1`, no confirms) | All queued messages | 13,116.0 | 910.3 | 0.790 | 1.119 | 55.800 |
| **RabbitMQ Classic** | **Durable + Publisher Confirms (`mode=2`)** | **0 confirmed writes (disk synced)** | **243.0** | **2,298.5** | **4.127** | **9.997** | **11.471** |
| **NATS Core** *(ref only)* | Non-durable Pub/Sub *(NOT a durable queue)* | Any offline/unconsumed msg | 288,351.0 | 110,812.3 | - | - | - |
| **NATS JetStream** | Memory storage (non-durable) | All on broker restart | 5,252.1 | 24,079.3 | 0.305 | 0.520 | 0.986 |
| **NATS JetStream** | **Durable File + Explicit ACK (`sync=1s`)** | **Up to ~1 s OS flush window** | **5,274.8** | **36,303.6** | **0.443** | **0.805** | **1.208** |
| **PostgreSQL Queue**\* | Async commit (`synchronous_commit=off`) | Up to ~600 ms WAL delay | 6,140.9 | 26,781.3 | 0.572 | 1.000 | 1.171 |
| **PostgreSQL Queue**\* | **Durable ACID (`synchronous_commit=on`)** | **0 committed transactions (WAL fsync)** | **1,119.2** | **18,116.2** | **2.063** | **3.908** | **5.267** |

*\*Semantic Disclosure: PostgreSQL `INSERT / FOR UPDATE SKIP LOCKED` is a relational ACID queue table sharing WAL, MVCC vacuum, and connection pools with application tables - not a standalone message broker. 1,000 × 1 KB durable messages generated **2.80 MB WAL** and **2.65 MB** peak table size.*

**Key Durability Finding:** Enabling per-message fsync durability changes throughput by **17×-54×** (`Redis everysec 5,727 -> always 343 msg/s`; `RabbitMQ non-durable 13,116 -> confirms 243 msg/s`). In practical local-first durable configurations (where PostgreSQL already persists the authoritative `bench_jobs` row synchronously before enqueue!), `Redis AOF everysec` and `NATS JetStream File` achieve `~5,300-6,300 msg/s` publish with sub-millisecond RTT (`0.25-0.44 ms` p50). Note that `100,000`-message unpipelined single-client bursts were capped at `25,000` messages for Redis Lists and `10,000` for Streams/NATS (`5,000` for RabbitMQ/PG confirms) to respect local workstation time budgets (`LIMIT_REACHED` beyond 25k unpipelined - see CSV `results/level1_broker_summary.csv`).

---

## 3. Level 2 - Complete Task Framework Benchmark (Variants A-G + `A_split` + `G1`-`G3`)

Every single configuration passed **100% of independent reference oracles** across all 14 representative workloads (`40/40` checks on A, `A_split`, B, C, D, E, F; `43/43` checks on G1, G2, G3 including static CPU/IO framework routing verification).

### 3.1 Core Performance, Throughput, CPU vs I/O, Cache & Responsiveness

| Variant | Empty 100 p50 (ms) | Empty 100 (jobs/s) | Burst 1,000 (jobs/s) | CPU 24×2k (s) | I/O 60×40ms (s) | Cache 100 Sims (s / Hit%) | L2 Interactive p95 (ms) | Concurrent PG CRUD p95 (ms) | PG WAL Delta (MB) |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| **A: Redis+Dramatiq** | 150.7 | 121.7 | 141.2 | **0.865** | 1.546 | **0.807 s (100%)** | 954.2 | 3.53 | 11.16 |
| **A_split** *(control)* | 127.0 | 138.9 | 135.3 | 1.237 | 1.880 | 1.347 s (100%) | 587.0 | 3.62 | 11.36 |
| **B: Redis+RQ** | 2,163.5 | 21.5 | 19.9 | 1.924 | 7.400 | 8.608 s (**0%**) | 210.2 | 4.54 | 11.20 |
| **C: RedisStr+Taskiq** | 409.5 | 79.4 | 116.0 | 0.963 | **1.135** | 1.485 s (100%) | 46.6 | 3.35 | 10.97 |
| **D: RabbitMQ+Dramatiq** | 341.0 | 71.8 | 79.9 | 0.987 | 1.141 | 0.960 s (100%) | 711.4 | 3.52 | **9.65** |
| **E: NATS JS+Taskiq** | 199.1 | 82.5 | 97.5 | 1.638 | 2.712 | 2.008 s (100%) | **27.7** | 4.08 | 11.11 |
| **F: PG+Procrastinate** | 599.6 | 76.1 | 74.1 | 1.160 | 2.832 | 1.924 s (100%) | 431.7 | **2.95** | **17.56 (+58%)** |
| **G1: Hybrid Minimal** | 196.7 | 96.8 | 99.9 | 1.363 | 1.556 | 1.905 s (100%) | 836.1 | 6.35 | 11.69 |
| **G2: Hybrid Balanced** | 150.7 | **153.5** | **146.1** | 1.298 | 2.048 | 1.050 s (100%) | 1,308.6 | 3.78 | 11.88 |
| **G3: Hybrid Perf** | 253.6 | 81.3 | 107.6 | 1.185 | 3.216 | 1.447 s (100%) | 1,876.6 | 5.52 | 11.91 |

![Throughput and Prepared Model Cache Scaling](reports/charts/03_throughput_and_cache.png)

### 3.2 Prepared Model Cache Analysis (`1, 5, 10, 50, 100` Simulations on Shared Snapshot)

- **Long-lived worker processes (A, C, D, E, F, G)** retained the pre-built CSR indexed graph and compiled safe AST closures across all 100 consecutive simulations (`100.0%` hit rate after initial warm entry), bringing per-simulation prep time down to `< 0.02 ms` and completing 100 simulations in **`0.807 s` (Variant A)** to **`2.008 s` (Variant E)**.
- **RQ's fork-per-job model (Variant B)** spawned a fresh work-horse PID for every single job (`100` distinct PIDs for `100` jobs), discarding worker-local cache on child exit (`0.0%` hit rate) and taking **`8.608 s` - 10.7× slower than Variant A**. While `rq.SimpleWorker` can avoid forking, doing so sacrifices RQ's primary process-isolation advantage.

---

## 4. Mixed Workloads & Dedicated Evaluation of Variant G (Redis + Dramatiq + Taskiq)

![7-Profile Mixed Workload Matrix](reports/charts/04_mixed_7profiles.png)

### 4.1 Seven-Profile Mixed Workload Matrix (40 Tasks / Profile, Total Wall Time in Seconds)

| Variant | 100/0 CPU | 90/10 | 75/25 | 50/50 Balanced | 25/75 | 10/90 | 0/100 I/O | Mean (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **D: RabbitMQ+Dramatiq** | **0.858** | 0.925 | 0.900 | **0.911** | **0.852** | **0.760** | 0.954 | **0.880** |
| **A: Redis+Dramatiq** | 0.924 | **0.884** | **0.847** | 1.139 | 0.956 | 0.954 | **0.776** | **0.926** |
| **G2: Hybrid Balanced** | 1.077 | 1.091 | 1.102 | 1.032 | 1.131 | 0.969 | 1.030 | 1.062 |
| **A_split** *(control)* | 1.649 | 1.241 | 0.958 | 0.922 | 1.266 | 1.028 | 0.989 | 1.150 |
| **G1: Hybrid Minimal** | 1.368 | 1.218 | 1.284 | 1.061 | 1.103 | 1.061 | 1.224 | 1.188 |
| **G3: Hybrid Perf** | 1.488 | 1.186 | 0.937 | 1.086 | 1.324 | 1.527 | 2.075 | 1.375 |
| **C: RedisStr+Taskiq** | 1.691 | 1.609 | 1.397 | 1.846 | 1.197 | 0.942 | 0.889 | 1.367 |
| **F: PG+Procrastinate** | 1.621 | 1.994 | 1.710 | 1.318 | 1.692 | 1.591 | 1.319 | 1.606 |
| **E: NATS JS+Taskiq** | 2.227 | 1.670 | 1.572 | 1.476 | 1.815 | 1.433 | 1.184 | 1.625 |
| **B: Redis+RQ** | 2.833 | 3.198 | 3.473 | 3.584 | 3.341 | 3.886 | 4.753 | 3.581 |

### 4.2 Multi-Stage Mixed Workflow Comparison (12 × `mixed_vuln_applicability`: 35 ms HTTP Fetch + 1,200-Node CPU Analysis)

| Execution Strategy | Total Wall Time (s) | Observation |
|---|---:|---|
| **Variant A (Monolithic Dramatiq)** | **0.658 s** | Fastest: zero cross-stage queue serialization or extra PG state writes |
| **Variant G2 (All-Dramatiq override)** | 0.706 s | Nearly identical to Variant A |
| **Variant G2 (Split: Taskiq Stage 1 → Dramatiq Stage 2)** | 0.946 s | **+43.8% slower than monolithic A** - extra enqueue/PG round-trips exceed 35 ms I/O overlap gain |
| **Variant G3 (Split: Taskiq Stage 1 → Dramatiq Stage 2)** | 0.942 s | Scaling Dramatiq to 4 processes did not recover cross-stage handoff overhead |
| **Variant C (Monolithic Taskiq)** | 1.001 s | Event loop stalls during CPU analysis stage |

### 4.3 Answering the Eight Variant G Architectural Questions

1. **Does splitting CPU and I/O into Dramatiq + Taskiq improve responsiveness?** No - interactive CPU tasks (`quick_analysis`) still competed with heavy simulations inside G2's Dramatiq pool (`L2 p95 = 1,309 ms`, `L3 p95 = 1,476 ms`), worse than Variant E (`55.5 ms`), Variant C (`555.5 ms`), and even `A_split` (`587 ms` L2).
2. **Does it shorten mixed workloads?** No - across the 7 profiles, single-pool Variant A averaged **`0.926 s`** vs G2 **`1.062 s`**, and on balanced 50/50 single-framework **`A_split` (`0.922 s`)** beat **`G2` (`1.032 s`)**!
3. **Does it improve resource utilization?** No - splitting a fixed `512 MiB / 2.0 CPU` budget across two distinct runtimes caused higher idle RAM (`209.7 MiB` vs `121.6 MiB`, **`+72.5%`**) and higher peak RAM (`295.5 MiB` vs `211.1 MiB`), while G3 (`300.1 MiB` idle, `426.8 MiB` peak) actually suffered CPU oversubscription (`1.375 s` mean mixed wall time > G2 `1.062 s`!).
4. **Is Redis sharing safe & conflict-free?** Yes: static routing added only `0.039 ms` p50 overhead and namespace verification confirmed **`0` overlapping Redis keys** (`msgbench:dramatiq:*` vs `msgbench:taskiq:*`), though single Redis remains a shared failure domain.
5. **Does it isolate worker crashes?** Yes - stopping `worker-g2-dramatiq` left `worker-g2-taskiq` completing `8/8` I/O jobs in `0.634 s`, and stopping `worker-g2-taskiq` left `worker-g2-dramatiq` completing `6/6` CPU jobs in `0.681 s`. However, **single-framework `A_split`** achieves identical container-level worker isolation without maintaining two frameworks!
6. **Does it justify maintaining two frameworks?** **No.** Under the frozen criteria, **Variant G2 scored `3.8389`** (`0%` Monte Carlo win probability), trailing both **Variant A (`4.1834`)** and single-framework control **`A_split` (`3.9505`)**.

---

## 5. Reliability, Fault Injection & Cancellation Results

| Variant | In-Network Faults | Container Faults | Active Cancel Stop Time | Self-Crash Recovery (Native?) | Docker SIGKILL Recovery (Native?) | Broker/DB Restart Lost Jobs (Restart Time) | Duplicate Side-Effects |
|---|---:|---:|---:|---|---|---|---:|
| **A: Redis+Dramatiq** | **8 / 8** | **2 / 2** | **44.6 ms** | 30.49 s (Reconciler) | 28.29 s (Reconciler) | **0 / 20** (`2.17 s`) | **0** |
| **B: Redis+RQ** | 7 / 8 *(cancel fail)* | 2 / 2 | *FAIL (PG stayed Running)* | **0.92 s (Native)** | 0.01 s\* *(2-container note)* | **0 / 20** (`2.11 s`) | **0** |
| **C: RedisStr+Taskiq** | **8 / 8** | **2 / 2** | **30.7 ms** | 30.19 s (Reconciler) | 28.20 s (Reconciler) | **0 / 20** (`2.13 s`) | **0** |
| **D: RabbitMQ+Dramatiq** | **8 / 8** | **2 / 2** | **45.8 ms** | **0.11 s (Native)** | **1.32 s (Native)** | **0 / 20** (`20.19 s`) | **0** |
| **E: NATS JS+Taskiq** | **8 / 8** | **2 / 2** | **65.4 ms** | **6.06 s (Native)** | **1.73 s (Native)** | **0 / 20** (`2.30 s`) | **0** |
| **F: PG+Procrastinate** | 7 / 8 *(cancel fail)* | 2 / 2 | *FAIL (`to_thread` leak)* | 30.12 s (Reconciler) | 28.10 s (Reconciler) | **0 / 20** (`2.22 s`) | **0** |
| **G2: Hybrid Balanced** | **9 / 9** | **4 / 4** | **24.4 ms** | 30.50 s (Reconciler) | 28.35 s (Reconciler) | **0 / 20** (`2.06 s`) | **0** |

*\*Threats to Validity Note (Variant B SIGKILL): Variant B ran two independent RQ worker containers (`worker-b-1`, `worker-b-2`); killing `worker-b-1` left `worker-b-2` able to complete the probe job without redelivery delay. RabbitMQ (`0.11 s` / `1.32 s`, single worker container, 10/10 pass) and NATS JetStream (`6.06 s` / `1.73 s`, single worker container, 10/10 pass) therefore hold verified native crash-recovery honors.*

**Critical Engineering Lessons from Fault Injection:**
- **Zero Duplicate Side-Effects Across All 7 Stacks:** PostgreSQL's `UNIQUE(idempotency_key)` constraint on `bench_job_results` combined with atomic `claim_running()` guaranteed **0 duplicate persisted results** even after intentional `os._exit(137)` crashes *between* database commit and broker acknowledgment!
- **Why PostgreSQL Reconciliation Matters for Redis & Procrastinate:** Unlike AMQP (immediate TCP-close redelivery) and NATS JetStream (`ack_wait` server-side timer), Redis Lists/Streams and Procrastinate rely on worker-initiated maintenance/reclaim or stalled-job sweeps; pairing them with a PostgreSQL Job Manager reconciler guaranteed **0 lost jobs** on mid-task `SIGKILL`.
- **Why Variants B and F Failed Hard Gate G-06:** RQ's `send_stop_job_command` sent `SIGKILL` to the work-horse before PostgreSQL could transition `Running -> Cancelled` (requiring external RQ registry reconciliation); Procrastinate's `cancel_job_by_id_async(abort=True)` raised `asyncio.CancelledError` on the awaiting coroutine while leaving the offloaded `asyncio.to_thread` CPU computation un-halted and PostgreSQL stuck in `Running`.

---

## 6. Local-First Resource Footprint & Level 3 End-to-End Application Impact

![Local-First Resource Footprint](reports/charts/02_ram_and_resources.png)

### 6.1 Resource Usage Breakdown (Standalone Broker vs Shared Service Disclosure)

| Variant | Cold Start (s) | Shutdown (s) | Broker Idle RAM (MiB) | Worker(s) Idle RAM (MiB) | Total Queue Idle RAM (MiB) | Shared-Redis Idle RAM (MiB) | Queue Peak RAM (MiB) | Idle CPU (%) | Broker Disk (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **F: PG+Procrastinate** | **7.7** | 4.9 | **0.0** | **43.9** | **43.9** | 43.9 | **93.6**\*\* | **1.09** | **0.00** (+3.6 PG) |
| **B: Redis+RQ** | 11.3 | 4.9 | 4.9 | 100.3 | 105.2 | 100.3 | 160.6 | 3.84 | 15.09 |
| **A: Redis+Dramatiq** | 11.9 | 4.9 | 6.7 | 114.9 | **121.6** | 114.9 | 211.1 | 7.65 | 4.09 |
| **C: RedisStr+Taskiq** | 12.2 | 4.8 | 5.1 | 143.3 | 148.4 | 143.3 | 228.6 | 3.32 | 4.62 |
| **G1: Hybrid Minimal** | 10.2 | 4.8 | 5.1 | 157.3 | 162.4 | 157.3 | 217.6 | 3.74 | 4.04 |
| **A_split** *(control)* | 15.6 | 4.9 | 10.5 | 178.6 | 189.1 | 178.6 | 249.9 | 5.87 | 4.01 |
| **G2: Hybrid Balanced** | 10.9 | 5.6 | 6.5 | 203.3 | 209.7 | 203.3 | 295.5 | 3.99 | 4.14 |
| **E: NATS JS+Taskiq** | 12.2 | **4.5** | 13.5 | 198.0 | 211.5 | 211.5 | 260.4 | 3.60 | 0.04 |
| **D: RabbitMQ+Dramatiq** | 32.0 | 5.8 | **192.8** | 106.7 | 299.5 | 299.5 | 384.4 | **89.97** | 0.75 |
| **G3: Hybrid Perf** | 12.7 | 5.7 | 7.8 | 292.2 | 300.1 | 292.2 | 426.8 | 9.27 | 4.49 |

*\*\*Variant F PostgreSQL Peak RAM rose to `81.0 MiB` (+16 MiB above the `~65 MiB` PG baseline on broker-backed stacks) and wrote `+58%` extra WAL (`17.56 MB` vs `~11.1 MB`).*

### 6.2 Level 3 Full-Stack End-to-End (`Caddy → FastAPI → PostgreSQL 17 + Neo4j 5.26 + Queue Stack + Synth API`)

*Disclosure (Section 23): End-to-end tests measured live HTTP API latency through Caddy reverse proxy with real PostgreSQL, Neo4j, and active simulation/sync workers. No browser UI rendering test was executed (`ui_browser_test: NOT_EXECUTED`).*

![Level 3 E2E API Responsiveness and PG WAL Impact](reports/charts/05_e2e_and_pg_impact.png)

| Variant | Completed | CRUD Read p50 / p95 (ms) | Project Save p95 (ms) | Neo4j Graph p95 (ms) | Job Submit 202 p95 (ms) | Interactive Job E2E p50 / p95 (ms) | Heavy Sim E2E p95 (ms) | PG Conns | E2E PG WAL (KB) | Full-Stack Idle / Peak RAM (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **A: Redis+Dramatiq** | 26/26 | 9.1 / 13.7 | 17.4 | 34.6 | 51.2 | 2,363 / 3,033 | 3,112 | 10 | 224.4 | 823.5 / 911.4 |
| **A_split** *(control)* | 26/26 | 8.3 / 16.4 | 17.2 | 33.5 | 63.2 | 2,120 / 2,516 | 3,874 | 13 | 221.8 | 862.8 / 930.5 |
| **B: Redis+RQ** | 26/26 | **5.5 / 6.5** | **8.3** | **18.3** | **17.5** | 164 / 294 | 1,497 | **5** | 218.1 | 773.8 / 806.7 |
| **C: RedisStr+Taskiq** | 26/26 | 5.7 / 8.2 | 11.8 | 21.0 | 27.9 | 118 / 556 | 2,345 | 10 | 219.7 | 843.4 / 898.5 |
| **D: RabbitMQ+Dramatiq** | 26/26 | 6.3 / 9.1 | 10.3 | 25.3 | 55.2 | 475 / 944 | **1,164** | 9 | 219.5 | 946.3 / 1,027.6 |
| **E: NATS JS+Taskiq** | 26/26 | 7.0 / 20.0 | 16.0 | 32.3 | 21.7 | **20.3 / 55.5** | 2,041 | 10 | 218.6 | 874.1 / 924.5 |
| **F: PG+Procrastinate** | 26/26 | 6.9 / 8.9 | 10.1 | 23.8 | 67.1 | 664 / 1,072 | 3,288 | **13** | **297.9 (+36%)** | **678.8 / 769.6** |
| **G2: Hybrid Balanced** | 26/26 | 6.8 / 8.7 | 15.3 | 20.4 | 24.6 | 1,333 / 1,476 | 2,246 | 11 | 225.7 | 850.6 / 938.5 |

**Key E2E Responsiveness Finding:** Synchronous API CRUD (`6.5-20.0 ms` p95), Project Save (`8.3-17.4 ms` p95), and Neo4j graph reads (`18.3-34.6 ms` p95) remained highly responsive across **all** stacks. However, **interactive job E2E p95** exposed head-of-line saturation in Dramatiq (`A: 3,033 ms`, `A_split: 2,516 ms`, `G2: 1,476 ms`) because heavy DES simulations saturated all Dramatiq CPU slots and prefetched messages - proving that interactive jobs **must** have a dedicated low-prefetch interactive worker slot regardless of broker choice (just as Variant E's dedicated interactive consumer achieved **`55.5 ms` p95**).

---

## 7. Pre-Registered Decision Matrix & Sensitivity Analysis

![Decision Matrix and Stakeholder Sensitivity](reports/charts/06_decision_matrix_and_sensitivity.png)

### 7.1 Hard Must-Have Gates & 10-Criteria Frozen Matrix (`1.00-5.00`)

| Criterion (Type) | Frozen Weight | **A** (Redis+Dram) | **B** (Redis+RQ) | **C** (RedisStr+Taskiq) | **D** (RMQ+Dram) | **E** (NATS+Taskiq) | **F** (PG+Procr) | **G2** (Hybrid) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Hard Gates (G-01..G-09)** | *Pass/Fail* | **PASS** | *FAIL (G-06)* | **PASS** | **PASS** | **PASS** | *FAIL (G-06)* | **PASS** |
| 1. RAM Utilization *(emp)* | 20% | 4.277 | 4.554 | 4.027 | 2.525 | 3.489 | **5.000** | 3.360 |
| 2. Reliability & Recovery *(emp)* | 20% | 4.224 | 4.480 | 4.227 | **5.000** | **5.000** | 3.319 | 4.224 |
| 3. E2E Performance *(emp)* | 15% | 4.559 | 2.392 | 4.147 | 4.371 | 3.888 | 3.442 | **4.613** |
| 4. CPU Utilization *(emp)* | 10% | 4.165 | 4.339 | 4.415 | 1.446 | 4.449 | **5.000** | 4.450 |
| 5. Deployment & Maintenance *(qual)* | 10% | 4.400 | 4.000 | 3.800 | 3.200 | 3.100 | **4.500** | 2.100 |
| 6. Isolation & Cancellation *(emp)* | 8% | 4.800 | 2.600 | 4.800 | 4.900 | 4.838 | 2.000 | **5.000** |
| 7. Priorities & Responsiveness *(emp)* | 7% | 2.803 | 4.547 | 4.454 | 3.736 | **4.833** | 3.819 | 3.298 |
| 8. .NET Integration *(qual)* | 5% | 3.600 | 2.300 | 3.900 | 4.700 | **4.800** | 2.800 | 3.800 |
| 9. Monitoring *(qual)* | 3% | 3.400 | 3.300 | 3.400 | **5.000** | 4.200 | 4.100 | 2.400 |
| 10. Startup & Shutdown *(emp)* | 2% | 4.030 | 4.111 | 4.013 | 2.288 | 4.038 | **4.590** | 4.114 |
| **WEIGHTED TOTAL (Standalone)** | **100%** | **4.1834** | *3.8220* | **4.1674** | **3.7095** | **4.2080** | *3.9122* | **3.8389** |
| *Shared-Redis Scenario Total* | *100%* | *4.1930* | *3.8288* | *4.1744* | *3.7095* | *4.2080* | *3.9122* | *3.8465* |

*(Control `A_split` weighted total: **`3.9505`** - outscoring dual-framework `G2` `3.8389` by `+0.1116`!)*

### 7.2 Sensitivity Analysis & Five Stakeholder Profiles

- **One-at-a-Time ±20% Weight Perturbations (20 cases):** **4 flips** between **Variant E** and **Variant A** triggered by `ram_utilization`, `deployment_maintenance`, `reliability_recovery`, and `priorities_responsiveness`. Neither D nor G2 ever threatened #1.
- **10,000 Monte Carlo Simultaneous ±20% Weight Perturbations:** Variant E won **73.5%** (`7,347`), Variant A won **26.5%** (`2,653`); C, D, G2 won **0%**. Median winning margin: **`0.0303`** (razor-thin statistical tie).
- **10,000 Monte Carlo Weight (±20%) + Empirical Measurement Uncertainty (±0.15 jitter):** Variant E **54.6%** (`5,457`), Variant A **32.5%** (`3,251`), Variant C **12.9%** (`1,292`); D and G2 **0%**.

| Stakeholder Profile | #1 Eligible Winner | #2 Runner-Up | Margin | Interpretation |
|---|---|---|---:|---|
| **Minimal Desktop** *(RAM 30%, Simp 18%)* | **Variant A (`4.255`)** | Variant C (`4.108`) | **+0.147** | Variant A decisively wins tight-RAM desktop setups (`-90 MiB` vs E) |
| **Balanced Desktop (Baseline)** | **Variant E (`4.208`)** | Variant A (`4.183`) | +0.025 | Statistical tie (0.58% gap) |
| **Heavy Simulation** *(E2E 25%, CPU 15%)* | **Variant E (`4.222`)** | Variant A (`4.212`) | +0.010 | Statistical tie (A leads CPU/cache; E leads cancel/interactive) |
| **Integration Intensive** *(Prio 15%, .NET 12%)* | **Variant E (`4.342`)** | Variant C (`4.160`) | **+0.182** | NATS JetStream + `NATS.Net` clearly leads polyglot/integration setups |
| **Shared Workspace** *(Rel 22%, Mon 6%, .NET 8%)* | **Variant E (`4.415`)** | Variant C (`4.214`) | **+0.201** | NATS JetStream clearly leads multi-user server deployments |

---

## 8. Category Winners Summary

| Category | Winner | Measured Evidence |
|---|---|---|
| **Lowest RAM Utilization** | **Variant F (PG + Procrastinate)** | `43.9 MiB` idle (`0 MiB` extra broker), `678.8 MiB` full-stack idle |
| **Lowest CPU Utilization** | **Variant F (PG + Procrastinate)** | `1.09%` idle CPU, `48.6%` avg active CPU |
| **Highest Burst Throughput** | **Variant G2 (Hybrid Redis)** | `146.1 jobs/s` burst 1,000 (`153.5 jobs/s` median 100); Variant A close #2 (`141.2 jobs/s`) |
| **Lowest Interactive Latency** | **Variant E (NATS JS + Taskiq)** | `27.7 ms` L2 / `55.5 ms` L3 E2E p95 under heavy simulation backlog |
| **Best CPU-Bound Execution** | **Variant A (Redis + Dramatiq)** | `0.865 s` for 24×2k failure propagation (`27.8 jobs/s`) |
| **Best I/O-Bound Execution** | **Variant C (Redis Streams + Taskiq)** | `1.135 s` for 60×40ms concurrent HTTP fetches (`52.8 jobs/s`) |
| **Best Crash Recovery** | **Variant D (RabbitMQ + Dramatiq)** | `0.11 s` self-crash / `1.32 s` SIGKILL native redelivery (10/10 faults); E #2 (`6.06 s` / `1.73 s` + `2.3 s` restart) |
| **Best Prepared Model Cache** | **Variant A (Redis + Dramatiq)** | `0.807 s` for 100 consecutive sims (**100% hit rate** vs RQ 0% / `8.61 s`) |
| **Simplest Installation** | **Variant F (PG + Procrastinate)** | Zero additional broker container; Variant A #2 (single 6 MiB Redis) |
| **Best Local-First Overall** | **Statistical Tie: Variant E (`4.208`) ≈ Variant A (`4.183`)** | Variant E leads Balanced matrix by `+0.025`; Variant A wins Minimal Desktop by `+0.147` and requires zero migration cost |

---

## 9. C#/.NET Future Interoperability Assessment (Section 27)

*Important distinction:* Having a mature `.NET` broker client does **not** mean C# can natively consume Python task framework envelopes (Dramatiq JSON actor headers, RQ job hashes, Taskiq dependency envelopes, or Procrastinate internal PL/pgSQL state). Any future C# compute worker requires a **broker-level thin JSON/MessagePack contract** on a dedicated queue/subject while keeping the existing **Optimized Python Architecture** as primary:

- **NATS JetStream (`NATS.Net`, Apache-2.0):** Cleanest polyglot subject-based contract (`compute.dotnet.*`) with native explicit ACK and minimal overhead.
- **RabbitMQ (`RabbitMQ.Client`, MPL-2.0):** Mature AMQP 0-9-1 exchange routing to dedicated `.NET` queues.
- **Redis Streams (`StackExchange.Redis`):** Clean polyglot interop on a raw Redis Stream channel (separate from Dramatiq/Taskiq internal keys).
- **PostgreSQL + Procrastinate (`Npgsql`) & Redis + RQ:** Highest framework-schema coupling; best bridged via raw SQL outbox/HTTP rather than consuming framework tables/keys directly.

---

## 10. Limitations & Threats to Validity

1. **Single-Host WSL2/Docker Desktop Virtualization:** All measurements ran on one 16 GB-class Windows/WSL2 Docker VM (`7.475 GiB` Linux VM RAM, `18` logical CPUs) sharing the host with OS services. Bare-metal Linux, 8 GB laptops, and 32-64 GB servers were `NOT_EXECUTED`.
2. **Interactive Queue Configuration Asymmetry Caught Empirically:** Variant E's `55.5 ms` interactive E2E p95 benefited from dedicating a separate interactive consumer process, whereas Variant A subscribed a single 2-process Dramatiq worker to all queues with default prefetch. Adding a dedicated interactive Dramatiq slot (`DRAMATIQ_PREFETCH=1`) closes this gap directly inside Variant A.
3. **Variant B Two-Container SIGKILL Artifact:** Because Variant B split its `512 MiB` budget across two RQ worker containers (`worker-b-1`, `worker-b-2`), SIGKILLing only `worker-b-1` allowed `worker-b-2` to complete the probe job (`0.009 s`); crash-recovery honors therefore exclude that artifact and go to single-worker-verified Variant D (`0.11 s` / `1.32 s`) and Variant E (`6.06 s` / `1.73 s`).
4. **No Browser UI Rendering Test:** Level 3 verified full HTTP API latency through Caddy + FastAPI + PostgreSQL + Neo4j; frontend DOM/WebGL responsiveness was not measured.
5. **100k Unpipelined Scale Cap:** Raw broker unpipelined 100k bursts were capped at `25k` (Redis Lists) / `10k` (Streams/NATS) / `5k` (RabbitMQ/PG sync) to preserve local time budgets (`LIMIT_REACHED`).
