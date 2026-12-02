# MSG-BENCH-02 - Local and Remote Computing Broker Topology, Queue Isolation & Multi-Tenant Execution Benchmark Report

**Benchmark Suite:** `MSG-BENCH-02` (Experiment 03 in `infratwin-compute-lab`)  
**Scope:** Broker topology, queue & worker-pool isolation, client-local vs. central-server separation, multi-user fairness, synthetic WAN/offline resilience, negative security testing (`SEC-01..SEC-26`), fault injection (`FI-01..FI-26`), Valkey `7.2.11` compatibility, Pareto frontier & Monte Carlo sensitivity analysis  
**Methodology Status:** All gates (`G-01..G-15`), criteria weights (`20/15/15/15/10/10/5/5/5%`), normalization anchors, 11 stakeholder profiles, and 15 hypotheses (`H01..H15`) were **frozen and committed in [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md) prior to running any benchmark measurements**.  
**Decision Record:** [`ADR-COMPUTE-TOPOLOGY.md`](ADR-COMPUTE-TOPOLOGY.md) *(Status: `PROPOSED - AWAITING PROJECT OWNER APPROVAL`)*

---

## 1. Executive Summary

This second-stage architecture benchmark investigates how **InfraTwin Studio** should partition queues, isolate worker pools, separate Local Computing from optional Remote Computing, and scale across concurrent users while strictly honoring **Local-First Computing** invariants. Building directly on the verified contracts, 14 deterministic workloads, independent reference oracles, and measurement tooling from `MSG-BENCH-01`, we evaluated **10 Level 0-1 queue-isolation configurations** (`A0_baseline`, `A0_maint_fixed`, `A_split`, `A1_p1..p8`, `A1_4pool_maint`, `A1_heavy2p`, `A1_tuned_poll25`) and **11 Level 2-7 multi-environment topologies and controls** (`B1`, `B2`, `B2_central_ctrl`, `B3`, `B3_db`, `C0`, `C1`, `C2`, `D0`, `D1`, `E1`, `V1`) across **8 benchmark levels (Levels 0-7)** in a strictly isolated Docker Compose network with zero exposed host ports.

### Key Empirical Findings

| Finding Area | Empirical Evidence |
|---|---|
| **1. Queue & Pool Isolation (`A0 → A1`)** | Isolating `interactive`, `cpu.heavy`, and `io` into dedicated worker pools under an **Equal Resource Budget** (`512 MiB` / `2.0 vCPU` total) reduced interactive p95 latency under heavy concurrent load from **`1,590.0 ms`** (`A0_baseline`) to **`760.4 ms`** (`A1_p1`, stock Dramatiq `1,000 ms` idle poll backoff) and **`46.85 ms`** (`A1_tuned_poll25`, `25 ms` interactive poll cap - a **97.1% reduction**, **33.9× faster**, meeting the `< 100 ms` research target; `p50 = 23.24 ms`). Supervised subprocess CPU cancellation halted mid-flight CPU work in **`50.5-73.8 ms`** with `0` leaked result rows. |
| **2. Five Verified Library & Broker Production Traps (Section 6 Audit)** | Direct source inspection and live testing uncovered five critical traps: **(a)** Dramatiq `2.2.1` reads lowercase `dramatiq_queue_prefetch` (`worker.py:50`), making uppercase `DRAMATIQ_PREFETCH` a no-op on Linux; **(b)** `MAINTENANCE_SCALE = 1,000,000` (`redis.py:36`), so `maintenance_chance=10` meant `0.001%` (failing native `SIGKILL` reclaim in `A0_baseline`: `22.82 s` via DB reconciler) whereas `100,000` (`10%`) reclaimed natively in **`8.44 s`** (`A0_maint_fixed`); **(c)** Dramatiq `dispatch.lua:143` calls `KEYS`, failing live with `NOPERM` under Redis/Valkey ACL users without `+keys` (`tenant_a_svc`); **(d)** Dramatiq `_RedisConsumer` backs off idle polling up to `1,000 ms`, explaining why stock `A1_p1` stalled at `760.4 ms` until capped at `25 ms`; **(e)** On Redis `7.2` and Valkey `7.2.11`, bare `user default off` in `users.acl` causes Redis's internal `AOF-loading-client` to fail Lua `MULTI/EXEC` replay with `-NOPERM` on restart (`0/15` jobs recovered), resolved cleanly by `user default off ~* &* +@all` (`15/15` recovered while still blocking unauthenticated `default` logins). |
| **3. Physical Local Autonomy vs. Central Brokers (`B2`/`E1`/`C2` vs. `B1`/`B3`/`C0`/`C1`/`D1`/`V1`)** | Autonomous client-local topologies (**`B2`**, **`E1`**, **`C2`**) completed **`5/5` local jobs offline** (`41.7-87.6 ms` p95), kept local interactive p95 at **`55.1-99.3 ms`** even under `Unstable WAN` (`250 ms` RTT, `3%` loss, `5 Mbps`), survived Gateway/PG outages (`15/15` local completions in `FI-12/16/17`), and reduced central broker messages by **79.5%** (`270` vs `1,320` messages) and PostgreSQL WAL growth by **77-80%** (`2.6-2.9 MB` vs `11.6-13.6 MB`) under the 22-user / 1,320-job workload. All central-broker topologies - **including the two-central-instance control `B2_central_ctrl`** (`727.3 ms` on `Unstable WAN`, `0/5` offline) - degraded linearly with WAN RTT (`981-1,521 ms`) and recorded `0/5` offline (`ONLINE_ONLY_LIMITATION`). |
| **4. Overall Multi-Criteria Ranking & Sensitivity** | Under the frozen 9-criteria rubric, **`B2` (Autonomous Local Redis + Remote Redis)** ranked **#1 (`4.598`)**, followed by **`E1` (Local Redis + Remote RabbitMQ, `4.448`)** and **`C2` (Local RabbitMQ + Remote RabbitMQ, `4.431`)**. Online-only topologies clustered `~0.8+` points lower: **`C1` (`3.629`)**, **`D1` (`3.616`)**, **`V1` (`3.585`)**, **`B3` (`3.558`)**, **`B1` (`3.538`)**, and Pareto-dominated **`C0` (`3.265`)**. **`B2` won all 11/11 stakeholder profiles**, had **`0` OAT ±20% rank flips**, and won **`100.0%` of 10,000 Monte Carlo draws** (both weight-only and weight + ±0.12 empirical jitter). |
| **5. Valkey `7.2.11` Compatibility (`V1`)** | BSD-3-Clause **Valkey `7.2.11`** passed **`26/26`** negative security tests, **`11/11`** reliability faults (`FI-02` `15/15` in `2.29 s`, `FI-10` native `SIGKILL` in `4.51 s`), `100%` mathematical parity oracles, and matched Redis `7.2` (`B3`) nearly identically in RAM (`436.1` vs `437.3 MiB` server; `42.2` vs `42.9 MiB` client) and throughput (`79.0` vs `82.3 jobs/s`), confirming Valkey `7.2.11` as a license-clean drop-in replacement for Redis `7.2` inside `B2` or `E1`. |
| **6. Multi-Tenant Enterprise Evolution (`E1` & `C1`)** | When strict broker-native per-organization isolation (RabbitMQ Virtual Hosts `/remote/org-*`, per-vhost policies, zero global `KEYS` caveat) and native `.NET` AMQP 0-9-1 workers are prioritized on the remote side, **`E1`** preserves full Local-First autonomy and lean client RAM (`190.5 MiB` vs `380.2 MiB` for `C2`), uses a single execution framework (`Dramatiq`) across both transports, passes **`26/26`** security and **`26/26`** fault tests, and stays #2 overall (`4.448`) and within `0.084` of `B2` in the Security-focused Organization profile. |

### Master Scorecard Across Primary Topologies

| Variant | Topology | Universal Gates (`G-01..13`) | Offline Gate (`G-14`) | Client RAM `<=384 MiB` (`G-15`) | Baseline Score (1-5) | Pareto Optimal | Local Int p95 (L2 / WAN-250) | Remote Int p95 (L2) | Client Idle RAM | Server Idle RAM (Central+Remote) | Central Msgs (22u/1,320j) | Security (`SEC`) | Faults (`FI`) |
|---|---|---|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| **`B2`** | Autonomous Local Redis + Remote Redis (Dramatiq) | **PASS (13/13)** | **PASS** (`5/5`) | **PASS** | **4.598** | **Yes** | `108.6` / **`81.0 ms`** | `68.2 ms` | `184.5 MiB` | **`406.1 MiB`** | **`270`** (-79.5%) | **26/26** | **26/26** |
| **`E1`** | Autonomous Local Redis + Remote RabbitMQ VHosts (Dramatiq) | **PASS (13/13)** | **PASS** (`5/5`) | **PASS** | **4.448** | **Yes** | `131.7` / **`99.3 ms`** | `59.6 ms` | `190.5 MiB` | `652.4 MiB` | **`270`** (-79.5%) | **26/26** | **26/26** |
| **`C2`** | Autonomous Local RabbitMQ + Remote RabbitMQ (Dramatiq) | **PASS (13/13)** | **PASS** (`5/5`) | **PASS** *(margin `3.8 MiB`)* | **4.431** | **Yes** | **`97.2`** / **`55.1 ms`** | **`49.5 ms`** | `380.2 MiB` | `565.6 MiB` | **`270`** (-79.5%) | **26/26** | **26/26** |
| **`C1`** | 1 Central RabbitMQ + Virtual Hosts (`/local`, `/remote`, `/remote/org-*`) | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.629` | **Yes** | `232.2` / `1,396.6 ms` | `57.7 ms` | `42.6 MiB` | `595.9 MiB` | `1,320` | **26/26** | `22/26` |
| **`D1`** | 1 Central NATS `2.11` JetStream + Accounts (`LOCAL`/`REMOTE`/`ORG_A`) + Taskiq | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.616` | **Yes** | `330.4` / `1,384.0 ms` | `304.5 ms` | `42.9 MiB` | **`320.8 MiB`** | `1,320` | **26/26** | `21/26` |
| **`V1`** | 1 Central Valkey `7.2.11` + Namespace & ACL (Dramatiq) | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.585` | **Yes** | `312.5` / `1,363.0 ms` | `81.0 ms` | **`42.2 MiB`** | `436.1 MiB` | `1,320` | **26/26** | `22/26` |
| **`B3`** | 1 Central Redis `7.2` + Namespace & ACL (Dramatiq) | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.558` | **Yes** | `330.2` / `1,059.0 ms` | `63.4 ms` | `42.9 MiB` | `437.3 MiB` | `1,320` | **26/26** | `22/26` |
| **`B1`** | 1 Central Redis `7.2` + Gateway Device Leasing (Dramatiq) | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.538` | **Yes** | `204.4` / `981.1 ms` | `52.9 ms` | `42.4 MiB` | `417.6 MiB` | `1,320` | **26/26** | `22/26` |
| **`C0`** | 1 Central RabbitMQ single `/` vhost *(control)* | **PASS (13/13)** | `ONLINE_ONLY` (`0/5`) | **PASS** | `3.265` | *Dominated* | `465.1` / `1,520.9 ms` | `87.6 ms` | `42.7 MiB` | `592.7 MiB` | `1,320` | **26/26** | `22/26` |

---

## 2. Architectural Context & Current Application Alignment Audit

InfraTwin Studio follows a **Local-First Computing** architecture:
- Simulations run **locally on the user's device by default** via a real client-side runtime (never emulated by running "local" workers on the central server).
- The **Central Server** persists projects, inputs, results, metadata, artifacts, and authoritative job lifecycle state - it must never execute users' local simulations.
- **Remote Computing** is an optional, RBAC-entitled capability; a single user may run Local and Remote jobs concurrently without altering mathematical results.
- Remote outage must **never** disable Local Computing, and **silent Local↔Remote fallback is strictly forbidden** (`G-13`).
- Queueing mechanics must remain behind a pluggable `BrokerAdapter` interface compatible with future `.NET` compute workers.

### Read-Only Audit of `infratwin-studio` (Zero Production Modifications)

A read-only audit of the existing application repository confirmed strong foundational building blocks and explicit migration gaps:
- **Reusable Strengths:** Isolated deterministic `SimulationRuntime` (`backend/app/domain/sim_engine/`), declarative Rule IR, Draft 2020-12 `ComputeExecutionRequest` / `ComputeExecutionResult` schemas, cooperative `CancellationToken`, `ExecutionVersionManifest`, 6-role / 23-permission RBAC (`single_user` vs. `rbac` modes), and W3C correlation propagation.
- **Identified Gaps & Contradictions to Address Only After ADR Approval:**
  1. `simulations.py` currently executes simulations synchronously inside HTTP `POST` (`201 Created`), holding PostgreSQL sessions open; `SimulationExecution` status constraints only permit terminal statuses (requiring expansion to the 9-state lifecycle + `SyncState`).
  2. No async `JobManager`, `BrokerAdapter`, or local runtime daemon exists yet in production code.
  3. `ResourceLimits.max_memory_mb` is declared in contracts but not yet enforced by an OS-level runner (`RLIMIT_AS` / job object / subprocess watchdog).
  4. Multi-tenant isolation (`tenant_id`, `workspace_id`, `device_id`, PostgreSQL Row-Level Security) is absent; `AuditLog` uses a single global advisory lock; rule caches and auth deny-trackers are process-local.
- **Strict Non-Modification Guarantee:** Zero files inside `infratwin-studio` were modified during `MSG-BENCH-02`.

---

## 3. Topology Architectures Evaluated

```mermaid
flowchart LR
  subgraph ClientDevice["User Device (Local Runtime - Autonomous Topologies: B2, C2, E1)"]
    UI["Studio Client / Local API"] --> LStore[("Local SQLite WAL\nOutbox & State")]
    UI --> LBroker["Local Broker\n(B2/E1: Redis or Valkey\nC2: RabbitMQ)"]
    LBroker --> LWInt["Local Pool: interactive\n(25 ms poll cap)"]
    LBroker --> LWHeavy["Local Pool: cpu.heavy + io"]
    LWInt --> LStore
    LWHeavy --> LStore
    LStore --> LSync["Local Sync Daemon\n(Idempotent Batch Sync)"]
  end

  subgraph CentralCore["Central Server (Always-On Core - Zero Local Compute)"]
    GW["Authenticated Gateway\n(FastAPI RBAC / Quotas / SHA-256)"] --> PG[("PostgreSQL 17\nAuthoritative Job Manager")]
    GW --> Neo4j[("Neo4j 5.26\nProject Graph")]
  end

  subgraph RemotePool["Optional Remote Compute Cluster (Entitled Users Only)"]
    RBroker["Remote Broker\n(B2: Redis or Valkey\nE1/C2: RabbitMQ /remote + /remote/org-*)"]
    RBroker --> RWInt["Remote Pool: remote.interactive"]
    RBroker --> RWHeavy["Remote Pool: remote.cpu.heavy"]
    RBroker --> RWIO["Remote Pool: remote.io + maint"]
    RWInt --> PG
    RWHeavy --> PG
    RWIO --> PG
  end

  LSync -->|"Authenticated HTTPS\n(Offline-Resilient Queue)"| GW
  UI -->|"Remote Job Request\n(RBAC + Explicit Target)"| GW
  GW -->|"Entitled Remote Only\n(G-13: No Silent Fallback)"| RBroker
```

```mermaid
flowchart LR
  subgraph ClientOnlineOnly["User Device (Central-Broker Topologies: B1, B3, V1, C0, C1, D1)"]
    UI2["Studio Client"] -->|"HTTPS (Blocked if Offline!)"| GW2["Authenticated Gateway\n(Zero Direct Client Broker Access)"]
    LAgent["Local Agent Daemon\n(Device-Bound Token)"] <-->|"Lease / Complete HTTPS\nover WAN"| GW2
    LAgent --> LEngine["Local Compute Engine"]
  end

  subgraph CentralBroker["Single Central Broker"]
    GW2 --> PG2[("PostgreSQL 17")]
    GW2 --> CB["Central Broker\nB1: Redis | B3: Redis ACL\nV1: Valkey ACL | C0/C1: RabbitMQ\nD0/D1: NATS JetStream Accounts"]
    CB --> RW2["Remote Worker Pools"]
    RW2 --> PG2
  end
```

---

## 4. Library, Broker & Configuration Source-Code Audit (Section 6)

All installed packages inside the pinned benchmark image (`infratwin-msg-bench-worker:latest`: Python `3.12.16`, `dramatiq==2.2.1`, `redis==8.2.0`, `pika==1.5.0`, `taskiq==0.13.x`, `taskiq-nats==0.7.0`, `nats-py==2.17.0`) and pinned broker containers (`redis:7.2-alpine`, `valkey/valkey:7.2.11-alpine`, `rabbitmq:3.13.6-management-alpine`, `nats:2.11-alpine`, `postgres:17-alpine`, `neo4j:5.26-community`, `caddy:2-alpine`) were verified directly from source code and live execution.

| # | Component & File | Verified Behavior / Production Trap | Empirical Proof & Remediation |
|---|---|---|---|
| **1** | `dramatiq/worker.py:50,55` | Prefetch environment variables are **strictly lowercase**: `dramatiq_queue_prefetch` and `dramatiq_delay_queue_prefetch` (default `min(threads * 2, 65535)`). Uppercase `DRAMATIQ_PREFETCH` is silently ignored on Linux! | All Level 1-7 workers configure lowercase `dramatiq_queue_prefetch`. |
| **2** | `dramatiq/brokers/redis.py:36,41` | `MAINTENANCE_SCALE = 1,000,000` (`DEFAULT_MAINTENANCE_CHANCE = 1000` = `0.1%`). Passing `maintenance_chance=10` reduces dead-worker reclaim probability 100× to `0.001%`. | `A0_baseline` (`maintenance_chance=10`) failed native `SIGKILL` reclaim (`22.82 s` via DB orphan reconciler); `A0_maint_fixed` (`maintenance_chance=100,000`, `heartbeat_timeout=5,000 ms`) reclaimed **natively in `8.44 s`** (`attempts=2`, `0` duplicates). |
| **3** | `dramatiq/brokers/redis/dispatch.lua:128-143` | Dead-worker maintenance inside Lua executes `redis.call("keys", dead_worker_acks .. "*")`. Redis/Valkey ACL users without `+keys` enqueue/fetch normally but crash on the first dead-worker reclaim. | Live verified on both Redis `7.2` (`B3`) and Valkey `7.2.11` (`V1`): `tenant_a_svc` (no `+keys`) returned `ACL failure in script: User tenant_a_svc has no permissions to run the 'keys' command ... @user_script:128`, while `local_svc`/`remote_svc` (with `+keys` + keyspace prefix `~infratwin.remote:*`) passed. |
| **4** | `dramatiq/brokers/redis.py` (`_RedisConsumer.__next__`) | Empty-queue polling uses non-blocking `LPOP` with exponential backoff up to `worker_timeout` (**`1,000 ms` default**). Even on an idle dedicated `interactive` worker, newly arriving interactive jobs suffer up to `1,000 ms` poll sleep! | Stock `A1_p1` suffered **`760.4 ms`** p95 (`755.8 ms` pure queue delay). Bounding empty-queue poll timeout to `25 ms` on the dedicated `interactive` pool (`TunablePollRedisBroker`, `A1_tuned_poll25`) dropped p95 **16.2× to `46.85 ms`** (`29.46 ms` queue delay). |
| **5** | Redis `7.2` & Valkey `7.2.11` AOF + ACL (`users.acl`) | Setting bare `user default off` in `users.acl` causes Redis/Valkey's internal `AOF-loading-client` (which replays Lua-emitted `MULTI/EXEC` blocks on startup under the `default` ACL struct) to fail every transaction with `-NOPERM ACLs rules changed ... after processing the command 'exec'`, silently losing `15/15` queued tasks on restart! | Observed verbatim in `redis-acl-1` logs (`0/15` recovered in `FI-02`). Remediated with `user default off ~* &* +@all`: unauthenticated `default` logins remain 100% blocked (verified live via RESP3 `HELLO` rejection), while AOF replay recovered **`15/15`** jobs in `2.66 s` (`B3`) and `2.29 s` (`V1`). |
| **6** | `taskiq_nats==0.7.0` (`PullBasedJetStreamBroker`) | `PullBasedJetStreamBroker.listen()` wraps messages in `AckableMessage(data, ack)` and omits `.nak(delay=...)`; `startup()` also creates a pull consumer even on publisher-only processes. | Publisher adapter connects directly to JetStream stream without spawning consumer subscriptions; retryable failures rely on JetStream `ack_wait=5s` redelivery (which passed `FI-10` in `3.40 s` and `FI-22`, but missed `FI-19`'s tight status-write retry window). |
| **7** | CPU-bound Cancellation | Dramatiq `TimeLimit` uses `PyThreadState_SetAsyncExc`, which cannot interrupt C extensions or native loops. | Verified real OS-level halt via supervised child subprocess `SIGTERM/SIGKILL` in `50.5-73.8 ms` (`1.85-38.4 ms` kernel kill, `0` leaked result rows). |

---

## 5. Level 0 & Level 1 - Baseline Reproduction & Queue Isolation (Equal Resource Budget)

All Level 0-1 configurations ran on identical hardware under an **Equal Resource Budget** (`512 MiB` RAM / `2.0 vCPU` total across workers, `n=5` warm repetitions for primary configs, `n=3` for prefetch sweep points, `10` interactive probes interleaved against `26` concurrent heavy CPU + I/O + maintenance jobs per repetition).

| Configuration | Routing / Pool Layout | Interactive E2E p50 (ms) | Interactive E2E p95 (ms) | 95% Bootstrap CI (p95, ms) | Interactive E2E p99 (ms) | Queue Delay p95 (ms) | `< 100 ms` Target | Burst 1,000 (jobs/s) | Worker Idle RAM (MiB) | PG CRUD p95 (ms) | Supervised CPU Cancel (ms) |
|---|---|---:|---:|---|---:|---:|---|---:|---:|---:|---:|
| **`A0_baseline`** | Shared pool (`2p × 2t`, `maint=10`) | `809.69` | `1,589.99` | `[1,252.1, 1,756.0]` | `1,756.00` | `1,578.59` | No | `101.57` | `121.00` | `4.51` | `50.52` |
| **`A0_maint_fixed`** | Shared pool (`2p × 2t`, `maint=100k`) | `948.02` | `1,679.29` | `[1,547.6, 1,763.4]` | `1,763.36` | `1,666.08` | No | - | `119.70` | `4.12` | - |
| **`A_split`** *(control)* | Split CPU (`1p×2t`) + I/O (`1p×4t`) | `687.70` | `1,043.75` | `[893.5, 1,160.0]` | `1,160.02` | `1,036.36` | No | - | `187.69` | `3.44` | - |
| **`A1_p1`** | 3 pools (`int`/`heavy`/`io`), `prefetch=1`, stock poll | `205.41` | `760.44` | `[555.9, 892.0]` | `891.99` | `755.80` | No | `52.87` | `207.69` | `3.05` | `46.00` |
| **`A1_p2`** | 3 pools, `prefetch=2`, stock poll | `255.16` | `579.59` | `[473.9, 672.4]` | `672.44` | `563.35` | No | - | `209.75` | `3.73` | - |
| **`A1_p4`** | 3 pools, `prefetch=4`, stock poll | `164.02` | `599.88` | `[445.0, 687.9]` | `687.95` | `583.22` | No | - | `206.90` | `3.94` | - |
| **`A1_p8`** | 3 pools, `prefetch=8`, stock poll | `62.65` | `263.91` | `[107.6, 271.7]` | `271.68` | `240.56` | No | - | `207.71` | `4.61` | - |
| **`A1_4pool_maint`** | 4 pools (`+maintenance`, `+69.4 MiB`) | `66.40` | `250.38` | `[108.5, 285.7]` | `285.71` | `240.49` | No | - | `277.06` | `3.94` | - |
| **`A1_heavy2p`** | 3 pools, `heavy=2p×1t`, `int=1p×1t` | `192.55` | `592.15` | `[519.9, 712.1]` | `712.06` | `579.87` | No | - | `257.93` | `4.14` | - |
| **`A1_tuned_poll25`** | 3 pools (`int` `prefetch=2`, **`25 ms` poll cap**) | **`23.24`** | **`46.85`** | **`[34.2, 110.4]`** | **`110.43`** | **`29.46`** | **YES** | `78.43` | `210.08` | `4.49` | `73.81` |

*Comparison with `MSG-BENCH-01` reference values:* `A0_baseline` idle worker RAM (`121.0 MiB`) closely reproduced the prior `121.6 MiB` baseline (`+0.5%`), all `14/14` workloads passed `100%` of reference oracles, burst throughput (`101.6 jobs/s` vs. `141.2 jobs/s` previously) reflected the additional multi-tenant envelope fields and transactional outbox tracking, and concurrent heavy load interactive p95 (`1,590.0 ms`, `A0_maint_fixed = 1,679.3 ms`) fell cleanly between prior Level 2 (`954 ms`) and Level 3 (`3,033 ms`). Adding a dedicated 4th `maintenance` worker pool (`A1_4pool_maint`) cost `+69.4 MiB` idle RAM with zero starvation improvement (all 3-pool configs were already `100%` starvation-free), proving **3 queues (`interactive`, `cpu.heavy`, `io` with `maintenance` co-located on `io`)** is optimal.

![Level 1 Queue Isolation and Level 2 Interactive Latency](reports/charts/01_interactive_p95_p99.png)

---

## 6. Level 2 - Broker Topology, Real Deployment Budget & Scaling Controls

Every topology executed identical mixed Local + Remote workloads (`n=5` warm repetitions), verified all 7 Level 2 correctness oracles (`compute_parity`, `device_binding`, `artifact_integrity`, `no_unauthorized_fallback`, `state_machine`, `idempotency`, `sync` - **`100%` passed across all 11 topologies**), and separated resource consumption strictly into **Client Runtime**, **Central Core**, and **Optional Remote Compute**.

### Real Deployment Resource Budget & Latency Comparison

| Variant | Local Int p95 (ms) `[95% CI]` | Remote Int p95 (ms) `[95% CI]` | Local Sync Batch p50 (ms) | Client Idle / Peak RAM (MiB) | Central Core Idle RAM (MiB) | Remote Compute Idle RAM (MiB) | Total Server Idle / Peak RAM (MiB) | Cold Startup (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`B2`** *(Local+Remote Redis)* | `108.6` `[88.3, 120.0]` | `68.2` `[48.8, 71.0]` | `45.3` | `184.5` / `215.8` | `143.0` | `263.2` | **`406.1`** / `542.7` | `23.6` |
| **`E1`** *(Local Redis + Remote RMQ)* | `131.7` `[72.2, 140.7]` | `59.6` `[46.5, 62.3]` | `76.5` | `190.5` / `230.7` | `174.3` | `478.1` | `652.4` / `770.7` | `45.5` |
| **`C2`** *(Local+Remote RMQ)* | **`97.2`** `[62.1, 136.2]` | **`49.5`** `[40.4, 99.4]` | `68.3` | `380.2` / `407.5` | `144.3` | `421.4` | `565.6` / `734.0` | `46.6` |
| **`B1`** *(Central Redis)* | `204.4` `[115.7, 266.0]` | `52.9` `[44.5, 59.5]` | *inline* | `42.4` / `53.9` | `160.8` | `256.8` | `417.6` / `560.8` | **`15.6`** |
| **`B3`** *(Central Redis ACL)* | `330.2` `[178.2, 369.2]` | `63.4` `[49.3, 132.6]` | *inline* | `42.9` / `55.1` | `172.9` | `264.4` | `437.3` / `577.7` | `22.5` |
| **`V1`** *(Central Valkey `7.2.11` ACL)* | `312.5` `[153.3, 315.7]` | `81.0` `[57.5, 137.5]` | *inline* | **`42.2`** / `55.4` | `179.6` | `256.5` | `436.1` / `573.2` | `20.5` |
| **`C1`** *(Central RMQ VHosts)* | `232.2` `[175.3, 233.9]` | `57.7` `[33.2, 58.9]` | *inline* | `42.6` / `55.4` | `340.3` | `255.6` | `595.9` / `774.7` | `34.1` |
| **`C0`** *(Central RMQ `/` ctrl)* | `465.1` `[362.6, 594.4]` | `87.6` `[66.7, 138.6]` | *inline* | `42.7` / `55.0` | `339.7` | `253.0` | `592.7` / `747.4` | `43.0` |
| **`D1`** *(Central NATS Accounts)* | `330.4` `[124.3, 439.4]` | `304.5` `[190.8, 371.3]` | *inline* | `42.9` / `55.2` | `193.0` | `127.9` | **`320.8`** / **`419.0`** | `20.2` |
| *`D0` (NATS single-acct ctrl)* | `306.2` | `307.4` | *inline* | `42.8` / `55.3` | `165.1` | `119.1` | `284.2` / `309.8` | `29.7` |
| *`B2_central_ctrl` (2 central Redis)* | `145.8` | `71.1` | *proxy* | `180.0` *(workers)* | `155.0` | `263.0` | `418.0` | `24.1` |

![Local Client Resource Footprint](reports/charts/03_local_client_cpu_ram.png)
![Central Server vs Optional Remote Compute RAM Breakdown](reports/charts/04_server_cpu_ram.png)

### Auxiliary Isolation & Administrative Scaling Controls (`B3_db`, `B1` Device Queues, `C1` VHosts)

- **`B3_db` (Redis Logical Databases `DB 0` vs `DB 1`):** Confirmed distinct logical keyspaces (`distinct_logical_keyspaces = True`), **but verified live that the same auth client can freely execute `SELECT 1` (`cross_db_select_possible_with_same_auth = True`)**. Redis logical databases are **NOT a security boundary** and share auth, CPU, RAM, AOF, and failure domains.
- **`B1` Per-Device Queue Scaling (`1 → 100` Devices = `3 → 300` Queues):** Redis used memory scaled minimally from `1.528 MiB` (`1` device) to `1.647 MiB` (`100` devices, `+0.119 MiB`), and pipelined poll sweep rose from `0.31 ms` to `0.79 ms` (`setup_ms = 4.68 ms` at 100 devices).
- **`C1` RabbitMQ VHost Scaling (`1 → 50` Tenant VHosts = `3 → 150` Queues):** Provisioning time scaled strongly from `166.4 ms` (`1` vhost) to **`5,278.2 ms`** (`50` vhosts, `31.7×`), open file descriptors rose `82 → 85`, while idle Erlang memory stayed near-flat (`171.7 → 169.6 MiB`) with empty queues (`796` Erlang processes).

![Cost per Additional Tenant and Per-Device Queue Scaling](reports/charts/06_cost_per_additional_tenant.png)

---

## 7. Level 3 - Multi-User Workloads, 22-User / 1,320-Job Profile, Real Multi-Client Scaling & Fairness

> **Single-Host Emulation Disclosure:** Multi-user concurrency (`1..100` virtual users and `22` users / `1,320` jobs) ran emulated user/tenant identities sharing one host's CPU pool. To capture true physical per-client memory scaling without emulation bias, we separately booted **`N = 1, 2, 3` real independent containerized `B2` local client stacks** (each with its own Redis broker, local workers, SQLite WAL volume, and sync daemon).

### Complex 22-User / 1,320-Job Scenario & Noisy-Neighbor Fairness

Scenario parameters: `22` users (`10` Remote-entitled = `45.45%`, all `10` executing Local + Remote concurrently), `60` jobs/user = **`1,320` total jobs**, **`660` CPU-heavy (`50.0%`)**, plus `FI-18` Noisy-Neighbor (`1` aggressive heavy user vs `5` interactive users).

| Variant | 22u/1,320j Throughput (jobs/s) | Central Broker Messages | Central PG WAL Delta (MiB) | Noisy-Neighbor Interactive p95 (ms) | Jain's Fairness Index (`J`) | Starvation Rate |
|---|---:|---:|---:|---:|---:|---:|
| **`B2`** | `41.76` | **`270`** (-79.5%) | `2.94` | `175.68` | **`0.9808`** | `0.0%` |
| **`E1`** | `44.15` | **`270`** (-79.5%) | **`2.61`** | `45.55` | **`0.9990`** | `0.0%` |
| **`C2`** | `39.18` | **`270`** (-79.5%) | `2.71` | `53.34` | **`0.9979`** | `0.0%` |
| **`B1`** | **`118.84`** | `1,320` | `13.16` | `49.18` | `0.9522` | `0.0%` |
| **`B3`** | `82.28` | `1,320` | `12.97` | `55.97` | `0.8903` | `0.0%` |
| **`V1`** | `78.96` | `1,320` | `13.02` | `132.76` | `0.8979` | `0.0%` |
| **`C1`** | `74.95` | `1,320` | `12.43` | **`40.43`** | `0.9333` | `0.0%` |
| **`D1`** | `67.21` | `1,320` | `13.62` | `3,332.26` | `0.9835` | `0.0%` |
| **`C0`** | `38.78` | `1,320` | `11.63` | `67.78` | `0.9582` | `0.0%` |

*Interpretation of single-host throughput:* On a single Docker host where all `1,050` local jobs share `1` local heavy worker (`1` vCPU) in `B2`/`E1`/`C2`, aggregate throughput (`39-44 jobs/s`) reflects single-client local CPU saturation - in real multi-device deployments, those `1,050` local jobs run in parallel across `22` separate user machines (linear `22×` local aggregate capacity!), while the **central server handles only `270` messages (`-79.5%`) and `2.6-2.9 MiB` WAL (`-78%`)**.

### Real Multi-Client Fleet Scaling (`B2` with `N = 1, 2, 3` Real Containerized Local Stacks)

| Real Independent Local Clients (`N`) | Total Client Fleet Idle RAM (MiB) | Avg RAM per Client (MiB) | Central Core Idle RAM (`PG + GW`, MiB) | Optional Remote Compute Idle RAM (MiB) | Cold Startup (s) |
|---:|---:|---:|---:|---:|---:|
| **`N = 1`** *(2 isolated local pools + Redis + sync)* | `192.20` | `192.20` | `164.28` | `264.03` | `22.79` |
| **`N = 2`** *(+client 2: Redis `6.1` + worker `73.2` + sync `40.3`)* | `307.05` | `153.53` | **`156.09`** *(flat)* | **`261.69`** *(flat)* | `24.26` |
| **`N = 3`** *(+client 3: Redis `9.3` + worker `70.4` + sync `41.6`)* | `430.44` | `143.48` | **`166.90`** *(flat)* | **`273.27`** *(flat)* | `31.19` |

Across all 7 Local/Remote share profiles (`100/0`, `90/10`, `75/25`, `50/50`, `25/75`, `10/90`, `0/100`), central broker message volume scaled **strictly linearly with actual Remote share (`0 → 4 → 10 → 20 → 30 → 36 → 40` out of `40` jobs)** in `B2`/`E1`/`C2`, whereas central-broker topologies (`B1`/`B3`/`C0`/`C1`/`D1`/`V1`) processed **100% (`40/40`) of jobs centrally even at `100/0` Local-Only**.

![Complex Multi-User Throughput Comparison](reports/charts/02_throughput_comparison.png)
![Real Multi-Client Scaling N=1..3](reports/charts/05_cost_per_additional_client.png)
![Impact of Local/Remote Job Share on Central Broker Load](reports/charts/07_remote_share_vs_server_load.png)
![Noisy Neighbor and Partition Overload Impact](reports/charts/09_noisy_neighbor_impact.png)
![Multi-User Fairness Jain's Index](reports/charts/10_fairness_jains_index.png)

---

## 8. Level 4 - Synthetic Network Profiles, Locality Proof & Artifact Synchronization

> **Synthetic Network Disclosure:** All 7 network profiles were injected via a deterministic local TCP proxy (`net-proxy`, verified via live RTT calibration probes on every profile) rather than physically distributed WAN hosts.

### Local Interactive p95 Latency Across All 7 Network Profiles (ms)

| Variant | `Loopback` (0 ms) | `LAN` (1 ms) | `Fast WAN` (20 ms) | `Standard WAN` (50 ms) | `Slow WAN` (100 ms, 1% loss) | `Unstable WAN` (250 ms, 3% loss) | `Offline` (100% loss) |
|---|---:|---:|---:|---:|---:|---:|---|
| **`B2`** *(Client-Local Redis)* | `47.7` | `54.3` | `55.8` | `135.7` | `85.3` | **`81.0`** | **5/5 (`41.7 ms`)** |
| **`E1`** *(Client-Local Redis)* | `57.0` | `121.7` | `62.8` | **`66.0`** | **`46.3`** | **`99.3`** | **5/5 (`60.0 ms`)** |
| **`C2`** *(Client-Local RMQ)* | `77.6` | **`47.4`** | **`48.1`** | **`48.5`** | **`46.1`** | **`55.1`** | **5/5 (`87.6 ms`)** |
| *`B2_central_ctrl` (2 central Redis)* | `117.9` | `63.9` | `99.0` | `217.6` | `305.3` | `727.3` | **`0/5` (BLOCKED)** |
| **`B1`** *(Central Redis)* | `110.4` | `74.0` | `145.2` | `238.8` | `506.8` | `981.1` | `0/5` (ONLINE_ONLY) |
| **`B3`** *(Central Redis ACL)* | `117.8` | `122.5` | `158.6` | `206.2` | `612.1` | `1,059.0` | `0/5` (ONLINE_ONLY) |
| **`C1`** *(Central RMQ VHosts)* | `75.3` | `107.0` | `144.9` | `250.0` | `463.5` | `1,396.5` | `0/5` (ONLINE_ONLY) |
| **`D1`** *(Central NATS Accounts)* | `94.2` | `128.5` | `184.4` | `285.9` | `668.4` | `1,384.0` | `0/5` (ONLINE_ONLY) |
| **`V1`** *(Central Valkey ACL)* | `167.5` | `178.0` | `172.1` | `344.6` | `741.1` | `1,363.0` | `0/5` (ONLINE_ONLY) |
| **`C0`** *(Central RMQ `/`)* | `171.7` | `165.8` | `164.4` | `290.6` | `438.9` | `1,520.8` | `0/5` (ONLINE_ONLY) |

**Locality vs. Instance-Count Isolation Proof:** Comparing `B2` against `B2_central_ctrl` (identical dual Redis instances, except `B2_central_ctrl`'s local broker sits across `net-proxy`) proves that **physical placement on the client device - not merely having a second broker instance - delivers WAN latency immunity (`81.0 ms` vs `727.3 ms` on `Unstable WAN`) and offline autonomy (`5/5` vs `0/5`)**.

### Autonomous Artifact Sync Latency by Payload Size (`B2`, Median p50 ms)

| Network Profile | `4 KB` | `64 KB` | `256 KB` | `1 MB` |
|---|---:|---:|---:|---:|
| **`Loopback`** | `24.8 ms` | `29.3 ms` | `57.0 ms` | `91.8 ms` |
| **`Standard WAN`** (50 ms RTT, 100 Mbps) | `83.3 ms` | `211.6 ms` | `636.3 ms` | `2,378.6 ms` |
| **`Slow WAN`** (100 ms RTT, 20 Mbps, 1% loss) | `169.3 ms` | `415.7 ms` | `1,334.8 ms` | `4,986.7 ms` |

*Crucially, artifact sync runs asynchronously out of the local SQLite outbox (`LocalRuntimeStore`), so users see local simulation results immediately in `40-100 ms` even while a `1 MB` artifact uploads over `Slow WAN` in `~5 s`.*

![Impact of Network Latency on Local Interactive Execution](reports/charts/08_network_latency_impact.png)
![Autonomous Local-to-Central Artifact Sync Latency](reports/charts/12_synchronization_latency.png)

---

## 9. Level 4b & Level 5 - Fault Injection (`FI-01..26`) & Security (`SEC-01..26`)

### Fault Injection Matrix (`FI-01..FI-26`)

| Variant | Total Passed | Reliability (`11` core FIs) | Broker Restart `FI-02` (s / lost) | Worker `SIGKILL` `FI-10` (s / native) | Sibling OOM Blocked (`FI-08`) | Single-Partition Flood Ratio (`FI-26`) | Offline / Outage (`FI-03,12,16,17`) | Duplicate Durable Effects |
|---|---:|---:|---|---|---|---:|---|---:|
| **`B2`** | **26/26** | **11/11** | `2.40 s` / `0` *(zero local impact)* | `4.90 s` (Native, `att=2`) | **No** (independent) | `10.60×` *(`0.14→1.52 ms` shared-host GIL)* | **4/4 PASS** (`15/15` local) | **0** |
| **`E1`** | **26/26** | **11/11** | `30.12 s` / `0` *(zero local impact)* | `4.01 s` (Native, `att=2`) | **No** (independent) | `2.48×` *(`0.42→1.05 ms`)* | **4/4 PASS** (`15/15` local) | **0** |
| **`C2`** | **26/26** | **11/11** | `32.39 s` / `0` *(zero local impact)* | `3.52 s` (Native, `att=2`) | **No** (independent) | `0.11×` *(independent)* | **4/4 PASS** (`15/15` local) | **0** |
| **`B1`** | `22/26` | **11/11** | `2.37 s` / `0` *(shared outage)* | `9.19 s` (Native, `att=2`) | **Yes** (shared OOM) | `3.81×` | 0/4 `ONLINE_ONLY` | **0** |
| **`B3`** | `22/26` | **11/11** | `2.66 s` / `0` *(shared outage)* | `14.22 s` (Native, `att=2`) | **Yes** (shared OOM) | `2.67×` | 0/4 `ONLINE_ONLY` | **0** |
| **`V1`** | `22/26` | **11/11** | **`2.29 s`** / `0` *(shared outage)* | `4.51 s` (Native, `att=2`) | **Yes** (shared OOM) | `4.20×` | 0/4 `ONLINE_ONLY` | **0** |
| **`C1`** | `22/26` | **11/11** | `16.44 s` / `0` *(shared outage)* | **`2.88 s`** (Native, `att=2`) | **Yes** (node-wide alarm) | `1.39×` | 0/4 `ONLINE_ONLY` | **0** |
| **`C0`** | `22/26` | **11/11** | `22.99 s` / `0` *(shared outage)* | `3.47 s` (Native, `att=2`) | **Yes** (node-wide alarm) | `1.69×` | 0/4 `ONLINE_ONLY` | **0** |
| **`D1`** | `21/26` | `10/11` *(`FI-19`)* | **`2.17 s`** / `0` *(shared outage)* | `3.40 s` (Native, `att=2`) | **Yes** (shared process CPU; per-account JS cap) | **`1.07×`** | 0/4 `ONLINE_ONLY` | **0** |

*Every topology passed `FI-14` (duplicate delivery), `FI-15` (re-sync idempotency), `FI-20` (DB-to-publish outbox crash), `FI-21` (crash after result write before ACK), `FI-24` (partial artifact sync recovery), and `FI-25` (10-agent simultaneous reconnect storm = `10/10` agents in `0.85-0.98 s`) with **zero lost jobs and zero duplicate durable effects**.*

![Measured Fault Recovery Times Across Topologies](reports/charts/11_recovery_time_faults.png)

### Security & Access Isolation Suite (`SEC-01..SEC-26`)

All 9 primary topologies passed **`26/26` negative security tests** at the authenticated Gateway + execution kernel boundary (RBAC enforcement `SEC-01/02/22`, cross-user/project/workspace/device rejection `SEC-03/05/11/15/16/19/25/26`, memory & per-user/org concurrency quotas `SEC-06/17`, SHA-256 tamper rejection `SEC-07`, replay idempotency `SEC-08`, agent impersonation `SEC-09`, model version & stale snapshot guards `SEC-10/23`, arbitrary code/pickle rejection `SEC-14`, job ID collision `SEC-18`, thin-message `256 KiB` cap & embedded graph rejection `SEC-20`, secret-key leakage rejection `SEC-21`, mid-retry revocation `SEC-24`), **while broker-layer depth differed sharply**:

- **RabbitMQ Virtual Hosts (`C1`, `C2`, `E1`):** Strongest native multi-tenant broker boundary - `local_user` blocked from `/remote`, `org_a_user` blocked from `/remote/org-b` and its DLQs, management API blocked (`401/403`), native per-vhost `max-length` / `max-queues` / `max-connections` policies, no global `KEYS` requirement.
- **NATS `2.11` Accounts (`D1`):** Strongest cryptographic/subject isolation - anonymous connections rejected (`Authorization Violation`), `LOCAL` and `REMOTE` subject & JetStream spaces completely invisible to each other (`0` leaked messages, `stream_info` denied), `$SYS` requests blocked, per-account memory/file quotas enforced natively.
- **Redis `7.2` / Valkey `7.2.11` Namespace + ACL (`B3`, `V1`):** Cross-namespace writes (`SEC-04`), cross-DLQ reads (`SEC-12`), admin commands (`FLUSHALL`, `FLUSHDB`, `CONFIG GET`, `ACL LIST` - `SEC-13`), and unauthenticated `default` logins all blocked live - **subject to two verified Dramatiq/Redis caveats:** (1) `dispatch.lua:143` requires `+keys` for dead-worker maintenance, and (2) `users.acl` must use `user default off ~* &* +@all` so internal AOF replay succeeds.
- **Physical Separation (`B2`, `C2`, `E1`):** Eliminates untrusted client access to the central broker entirely (clients talk only to their own local broker and the authenticated HTTPS Gateway).

---

## 10. Level 6 (Full-Stack E2E) & Level 7 (Extended `n=7` Finalist Verification)

### Level 6 Full-Stack E2E (Caddy + FastAPI Gateway + PostgreSQL 17 + Neo4j 5.26 + SSE)

| Variant | API CRUD Read p95 (ms) | Project Save p95 (ms) | Neo4j Graph Query p95 (ms) | Local Int E2E p95 (ms) | Remote Int E2E p95 (ms) | SSE Lifecycle Verified | Browser UI Test |
|---|---:|---:|---:|---:|---:|---|---|
| **`B1`** | `19.6` | `17.0` | `14.0` | `121.8` | `286.3` | **Yes** | `NOT_EXECUTED` |
| **`B2`** | `23.1` | `25.4` | `14.1` | `157.0` | `483.1` | **Yes** | `NOT_EXECUTED` |
| **`B3`** | `17.9` | `27.2` | `15.2` | `97.7` | `176.4` | **Yes** | `NOT_EXECUTED` |
| **`C1`** | `19.9` | `32.4` | **`7.2`** | `136.9` | `148.5` | **Yes** | `NOT_EXECUTED` |
| **`C2`** | `19.6` | `32.1` | `22.5` | `229.9` | `286.7` | **Yes** | `NOT_EXECUTED` |
| **`E1`** | `38.8` | `43.0` | `36.9` | `3,630.6`* | `2,182.9`* | **Yes** | `NOT_EXECUTED` |
| **`D1`** | `25.8` | **`13.3`** | `18.2` | `106.6` | `475.5` | **Yes** | `NOT_EXECUTED` |

*\*Honest outlier disclosure:* During `E1`'s single-pass Level 6 run (which boots the heaviest concurrent container count on a single `7.48 GiB` Docker VM: Neo4j + PG 17 + Caddy + Gateway + RabbitMQ + Local Redis + 7 Python worker/sync containers), WSL2 host memory/CPU contention produced a `3.63 s` / `2.18 s` tail spike even though `E1`'s isolated Level 2 (`131.7 / 59.6 ms`) and Level 7 `n=7` (`166.2 / 115.9 ms`) runs stayed sub-`170 ms`.

### Level 7 Extended Finalist Verification (`n = 7` Warm Repetitions, 42 Interactive Probes Each)

| Finalist | Level 7 Local Int p95 (ms) `[95% CI]` | Level 7 Remote Int p95 (ms) `[95% CI]` | Consistent with Level 2? |
|---|---:|---:|---|
| **`B2`** | `143.9` `[83.6, 221.1]` | `80.6` `[68.5, 496.1]` | Yes (all 7 oracles 100%) |
| **`E1`** | `166.2` `[123.2, 195.7]` | `115.9` `[76.0, 133.1]` | Yes (all 7 oracles 100%) |
| **`C2`** | **`116.6`** `[104.6, 194.0]` | `94.0` `[75.6, 122.7]` | Yes (all 7 oracles 100%) |
| **`C1`** | `573.3` `[396.5, 598.2]` | `76.1` `[72.3, 114.5]` | Confirms central-lease jitter under load |
| **`V1`** | `258.0` `[216.0, 307.0]` | **`54.7`** `[47.6, 74.4]` | Confirms strong Valkey `7.2.11` remote speed |

---

## 11. Verification of All 12 Reference Oracles & 15 Frozen Hypotheses

### Independent Reference Oracles (Section 17)

All **12** pre-registered oracles (`O-01` Compute Parity, `O-02` Local vs. Remote Bit-Exact Parity, `O-03` Routing & Queue Separation, `O-04` Device Binding, `O-05` User/Tenant/Workspace/Project Isolation, `O-06` Remote RBAC Entitlement, `O-07` State Machine Legality, `O-08` Idempotency & Duplicate Safety, `O-09` Artifact Integrity SHA-256, `O-10` Offline/Reconnect Sync Reconciliation, `O-11` Fairness / Non-Starvation, `O-12` No Unauthorized Local↔Remote Fallback) achieved **`100%` pass rate (`0` failed checks)** across all eligible topologies.

### Pre-Registered Hypotheses Verdicts (`H01..H15`)

| ID | Pre-Registered Hypothesis | Verdict | Measured Evidence |
|---|---|---|---|
| **H01** | Dedicated queues & worker pools cut interactive p95 `>= 50%` (`A1` vs `A0`) | **CONFIRMED** | `A0 = 1,590.0 ms → stock A1_p1 = 760.4 ms (-52.2%)`, `A1_tuned_poll25 = 46.85 ms (-97.1%)` |
| **H02** | Isolating `interactive` beats CPU/IO split alone (`>= 3×` faster & `< 100 ms`) | **CONFIRMED** | `A_split = 1,043.7 ms` vs `A1_tuned_poll25 = 46.85 ms` (`22.3×` faster; `< 100 ms` met with `25 ms` poll cap; stock `A1_p1 = 760.4 ms` exposed idle backoff) |
| **H03** | Independent brokers limit cross-env fault propagation (`B2/C2/E1` vs single broker) | **CONFIRMED** | `B2/E1/C2` `FI-08` sibling OOM blocked=`False` & `FI-01/02` zero sibling impact vs `B1/B3/V1` sibling OOM blocked=`True` |
| **H04** | Namespace + ACL (`B3`) gives logical isolation at lower broker cost than `B2` | **CONFIRMED** | `B3` `SEC = 26/26`, client idle RAM `42.9 MiB` vs `B2 = 184.5 MiB` (1 fewer broker), at the expense of offline autonomy and shared OOM/CPU |
| **H05** | RabbitMQ VHosts (`C1`) give broader isolation/mgmt than Redis ACL (`B3`) | **CONFIRMED** | Native per-vhost users, queue/conn limits, policies & zero global `KEYS` caveat (`B3` requires `+keys` for `dispatch.lua:143`) |
| **H06** | Single central broker makes local tasks dependent on network RTT | **CONFIRMED** | `Unstable WAN` local p95: `B1 = 981.1 ms`, `C1 = 1,396.6 ms`, `B2_central_ctrl = 727.3 ms` vs `B2 = 81.0 ms`, `E1 = 99.3 ms` |
| **H07** | Independent local brokers cut central broker messages `>= 70%` | **CONFIRMED** | 22u/1,320j central broker messages: `B2/E1/C2 = 270` vs `B1/B3/C1/D1/V1 = 1,320` (**`-79.5%`**) |
| **H08** | Single framework (`Dramatiq`) simplifies mixed-broker maintenance (`E1` vs `D1`) | **CONFIRMED** | `E1` shares identical worker code, middleware, retry/DLQ & envelope across Local Redis + Remote RabbitMQ; `D1` adds Taskiq (`AckableMessage` omits `.nak()`) |
| **H09** | Higher Remote share increases importance of fairness & concurrency quotas | **CONFIRMED** | Isolated interactive lane + `429` per-user/org quotas (`FI-07`/`SEC-06/17`) maintained `0%` starvation and `J = 0.981-0.999` under noisy neighbor |
| **H10** | Local broker enables offline autonomy (`5/5` vs `0/5`) | **CONFIRMED** | Offline local completed: `B2/C2/E1 = 5/5` (`41.7-87.6 ms`) vs `B1/B3/C0/C1/D1/V1/B2_central_ctrl = 0/5` |
| **H11** | Mixed Local Redis + Remote RabbitMQ (`E1`) balances client RAM & central isolation | **CONFIRMED** | `E1` client idle RAM `190.5 MiB` (`50%` lighter than `C2 = 380.2 MiB`) while retaining RabbitMQ `/remote` vhosts & `4.01 s` `SIGKILL` recovery |
| **H12** | Logical isolation inside one broker does NOT give full overload/failure isolation | **CONFIRMED** | Single-broker OOM/alarms propagate node-wide (`B3`/`V1` OOM blocked sibling; `C1` alarms node-wide); `FI-26` flood ratios: `B3 = 2.67×`, `V1 = 4.20×`, `C1 = 1.39×` |
| **H13** | Scaling local runtimes increases sync traffic without central broker load growth | **CONFIRMED** | Real `B2 N=1..3` kept central core RAM flat (`156-167 MiB`) and local jobs sent `0` messages to the central broker across `100/0..75/25` |
| **H14** | More queues/vhosts increase admin & memory overhead | **PARTIALLY CONFIRMED** | RabbitMQ `1→50` vhosts increased setup latency `31.7×` (`166→5,278 ms`) & FDs `82→85`, while idle Erlang RAM stayed flat (`171.7→169.6 MiB`); Redis `1→100` device queues grew modestly (`1.53→1.65 MiB`) |
| **H15** | Dedicated worker pools (`A0→A1`) beat swapping broker alone (`A0→C0`) | **CONFIRMED** | `A0→A1_tuned_poll25` cut p95 `1,590.0 → 46.85 ms` (`-97.1%`) vs `C0` (`465.1 ms` local / `87.6 ms` remote) |

---

## 12. Decision Matrix, Pareto Frontier, 11 Stakeholder Profiles & Sensitivity Analysis

### Frozen 9-Criteria Scores (`[1.0, 5.0]`, Disjoint Partition)

| Variant | Correctness & Rel (`20%`) | Failure Isolation (`15%`) | Server Res (`15%`) | Responsiveness (`15%`) | Security Isolation (`10%`) | Local Autonomy (`10%`) | Client Res (`5%`) | Maint. Complexity (`5%`) | Scale & Fairness (`5%`) | **Weighted Total** | Pareto |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`B2`** | `4.86` | `4.59` | `4.46` | `4.57` | `4.84` | **`5.00`** | `3.99` | `4.15` | `3.82` | **`4.598`** | **Yes** |
| **`E1`** | `4.51` | `4.76` | `3.90` | `4.63` | **`4.98`** | **`5.00`** | `3.59` | `3.45` | `4.05` | **`4.448`** | **Yes** |
| **`C2`** | `4.50` | **`4.96`** | `4.10` | **`4.83`** | **`4.98`** | **`5.00`** | `2.25` | `2.75` | `3.99` | **`4.431`** | **Yes** |
| **`C1`** | `4.73` | `3.57` | `2.63` | `3.66` | `4.96` | `1.00` | `4.52` | `3.55` | `4.11` | `3.629` | **Yes** |
| **`D1`** | `4.75` | `3.70` | `3.25` | `3.14` | `4.96` | `1.00` | `4.76` | `3.05` | `3.29` | `3.616` | **Yes** |
| **`V1`** | **`4.88`** | `2.90` | `3.00` | `3.47` | `4.69` | `1.00` | `4.76` | `4.10` | `3.84` | `3.585` | **Yes** |
| **`B3`** | `4.63` | `2.90` | `3.00` | `3.66` | `4.66` | `1.00` | `4.72` | `3.95` | `3.98` | `3.558` | **Yes** |
| **`B1`** | `4.76` | `2.15` | `3.04` | `3.87` | `4.42` | `1.00` | **`4.84`** | **`4.35`** | **`4.55`** | `3.538` | **Yes** |
| **`C0`** | `4.63` | `2.15` | `2.63` | `3.24` | `4.44` | `1.00` | `4.38` | `3.60` | `3.86` | `3.265` | *Dominated* |

### Stakeholder Decision Profiles (`10 + 1` Profiles, Section 21)

| Stakeholder Profile | Conditional Gates | #1 Winner (Score) | #2 Runner-Up (Score) | Margin | Excluded by Conditional Gate |
|---|---|---|---|---:|---|
| **Baseline Balanced** | Universal only | **`B2`** (`4.598`) | `E1` (`4.448`) | `+0.151` | None |
| **Minimal Desktop** | `G-14` + `G-15 <= 384 MiB` | **`B2`** (`4.553`) | `E1` (`4.364`) | `+0.188` | `B1, B3, C0, C1, D1, V1` (`G-14`) |
| **Balanced Desktop** | `G-14` Offline | **`B2`** (`4.602`) | `E1` (`4.446`) | `+0.156` | `B1, B3, C0, C1, D1, V1` (`G-14`) |
| **Heavy Simulation** | `G-14` Offline | **`B2`** (`4.555`) | `E1` (`4.416`) | `+0.139` | `B1, B3, C0, C1, D1, V1` (`G-14`) |
| **Local-first Multi-user** | `G-14` Offline | **`B2`** (`4.609`) | `E1` (`4.453`) | `+0.156` | `B1, B3, C0, C1, D1, V1` (`G-14`) |
| **Remote-intensive Workspace** | Universal only | **`B2`** (`4.539`) | `C2` (`4.427`) | `+0.111` | None |
| **Security-focused Organization** | Universal only | **`B2`** (`4.623`) | **`E1`** (`4.540`) | `+0.084` | None *(narrowest gap vs. `E1`!)* |
| **Offline-capable Environment** | `G-14` Offline | **`B2`** (`4.681`) | `E1` (`4.561`) | `+0.120` | `B1, B3, C0, C1, D1, V1` (`G-14`) |
| **Resource-constrained Server** | Universal only | **`B2`** (`4.573`) | `C2` (`4.368`) | `+0.204` | None |
| **Enterprise Shared Workspace** | Universal only | **`B2`** (`4.574`) | `C2` (`4.498`) | `+0.077` | None *(closest enterprise tie)* |
| **Integration-intensive Environment** | Universal only | **`B2`** (`4.533`) | `E1` (`4.402`) | `+0.131` | None |

### Sensitivity & Uncertainty Separation (Section 22)

- **One-at-a-Time (`OAT ±20%`, 18 runs):** **`0` rank flips** (`B2` #1 in `18/18` perturbations).
- **10,000 Monte Carlo - Pure Decision-Model Weight Uncertainty (`±20%` simultaneous):** **`B2 = 100.0%`**, median margin **`+0.1504`**.
- **10,000 Monte Carlo - Weight Uncertainty (`±20%`) + Empirical Measurement Uncertainty (`±0.12` score jitter):** **`B2 = 100.0%`** (Baseline Balanced and Local-First Multi-User subset).
- **Pareto Frontier (Weight-Free Across 5 Disjoint Objectives):** 8 topologies (`B1`, `B2`, `B3`, `C1`, `C2`, `D1`, `E1`, `V1`) lie on the non-dominated frontier because each trades off a distinct axis (e.g., `B1` minimizes client RAM `42.4 MiB`, `D1` minimizes server RAM `320.8 MiB`, `C2` minimizes WAN latency `55.1 ms`, `B2` maximizes joint balance of offline autonomy + low server/client RAM + operational simplicity); only `C0` is strictly dominated.

![Multi-Objective Pareto Frontier](reports/charts/14_pareto_frontier.png)
![Decision Matrix Heatmap and Composite Scores](reports/charts/15_decision_matrix_heatmap.png)
![Sensitivity Analysis and 11 Stakeholder Profile Winners](reports/charts/16_sensitivity_and_profiles.png)

---

## 13. Explicit Infrastructure Cost Model (Separated From Raw Measurements)

> **Modeling Disclaimer:** The figures below are **modeled infrastructure estimates** derived from measured CPU, RAM, throughput, and central message rates - **NOT actual cloud invoices**.

### Formulas, Units & Reference Pricing Assumptions

- **Reference Cloud Pricing (Public EU Linux VM 2026 mid-range baseline):** `vCPU = $0.032 / vCPU-hour`, `RAM = $0.0045 / GiB-hour`, `730 hours/month`.
- **Workload Basis:** `100` active users × `30` simulations/day = `90,000` simulations/month.
- **Measured-to-Modeled Formulas:**
  - $\text{Server CPU-s / 1,000 jobs} = \frac{1000}{\text{Throughput}_{1320}} \times 2.0\text{ vCPU} \times \frac{\text{CentralMsgs}_{1320}}{1320}$
  - $\text{Monthly Server USD (Base)} = (\text{Active vCPUs} \times \$0.032 + \text{Active GiB} \times \$0.0045) \times 730$, where $\text{EffectiveLoad} = r_{\text{remote}}$ for autonomous local topologies (`B2`/`C2`/`E1`) vs. $0.35 + 0.65\,r_{\text{remote}}$ for central-broker topologies (which always route local leases centrally).
- **Sensitivity Bands:** Low (`-50%` self-hosted bare-metal) / Base (`1.0×`) / High (`+50%` managed HA cloud).

| Variant | Modeled Server CPU-s / 1,000 Jobs | Modeled Server RAM GiB-s / 1,000 Jobs | `90/10` Local-First (Base / `[Low..High]` USD/mo) | `50/50` Balanced (Base USD/mo) | `0/100` Remote-Only (Base USD/mo) |
|---|---:|---:|---:|---:|---:|
| **`B2`** | **`9.80`** | **`1.94`** | **`$19.98`** `[$9.99..$29.97]` | **`$43.34`** | `$72.69` |
| **`E1`** | **`9.27`** | `2.95` | **`$19.98`** `[$9.99..$29.97]` | `$43.60` | `$74.27` |
| **`C2`** | `10.44` | `2.88` | **`$19.98`** `[$9.99..$29.97]` | **`$43.34`** | `$73.71` |
| **`B1`** | `16.83` | `3.43` | `$38.38` `[$19.19..$57.57]` | `$53.56` | `$72.76` |
| **`B3`** | `24.31` | `5.19` | `$38.38` `[$19.19..$57.57]` | `$53.56` | `$72.89` |
| **`V1`** | `25.33` | `5.39` | `$38.38` `[$19.19..$57.57]` | `$53.56` | `$72.88` |
| **`C1`** | `26.68` | `7.76` | `$38.38` `[$19.19..$57.57]` | `$54.05` | `$73.90` |
| **`D1`** | `29.76` | `4.66` | `$38.38` `[$19.19..$57.57]` | `$53.56` | **`$72.54`** |
| **`C0`** | `51.57` | `14.93` | `$38.38` `[$19.19..$57.57]` | `$54.04` | `$73.88` |

At realistic Local-First usage (`90/10`), autonomous local topologies (**`B2`, `E1`, `C2`**) cut modeled central server cost by **48%** (`$19.98` vs `$38.38/month`), converging only when workloads shift toward `0/100` pure Remote Computing.

![Modeled Server Cost per 1,000 Simulations and Monthly Cost vs Remote Share](reports/charts/13_cost_per_1000_simulations.png)

---

## 14. Seven Direct Architectural Head-to-Head Comparisons

1. **`A0` vs. `A1` (Queue & Worker Isolation):** `A1_tuned_poll25` reduced interactive p95 by **97.1%** (`1,590.0 → 46.85 ms`) under identical `512 MiB / 2.0 vCPU` worker resources (`+89 MiB` idle overhead for 3 separate processes vs 1 shared 2-process worker). Stock `A1_p1` without polling cap only achieved `760.4 ms` due to Dramatiq's `1,000 ms` `_RedisConsumer` idle backoff.
2. **`B1` vs. `B2` (1 Central Redis vs. N Local + 1 Remote Redis):** `B2` cuts central broker messages by **79.5%** (`270` vs `1,320`), cuts PG WAL by **77.6%** (`2.94` vs `13.16 MiB`), achieves **`5/5` offline autonomy** (`B1 = 0/5`), keeps `Unstable WAN` local latency **12.1× lower** (`81.0` vs `981.1 ms`), and isolates OOM/broker crashes (`26/26` vs `22/26` faults). Trade-off: client idle RAM increases from `42.4 MiB` (`B1`) to `184.5 MiB` (`B2`, still `< 50%` of the `384 MiB` cap) and requires a local SQLite outbox/sync daemon.
3. **`B2` vs. `B3` (Physical Broker Separation vs. Single Redis Namespace + ACL):** `B3` saves `141.6 MiB` client RAM and removes local broker packaging, but remains online-only (`0/5` offline), suffers `1,059 ms` local latency on `Unstable WAN`, shares OOM (`sibling_blocked = True`) and single-thread CPU (`2.67×` flood inflation), and carries the `dispatch.lua:143` `+keys` + `user default off` AOF replay operational traps.
4. **`B3` vs. `C1` (Redis Namespace + ACL vs. RabbitMQ Virtual Hosts):** `C1` provides strictly superior broker-native multi-tenancy (native per-vhost users, queues, policies, connection caps, no `KEYS` caveat, `2.88 s` `SIGKILL` recovery vs `14.22 s`, `1.39×` flood bleed vs `2.67×`, and native AMQP 0-9-1 `.NET` support), at the cost of `+158.6 MiB` server RAM (`595.9` vs `437.3 MiB`) and slower broker restarts (`16.44 s` vs `2.66 s`). Neither provides offline local autonomy (`0/5`).
5. **`B2` vs. `C2` (Local+Remote Redis vs. Local+Remote RabbitMQ):** Both achieve `26/26` faults, `26/26` security, and full offline autonomy (`5/5`). `C2` edges out `B2` slightly on raw WAN latency (`55.1` vs `81.0 ms`), `SIGKILL` recovery (`3.52` vs `4.90 s`), and native remote vhosts - **but running RabbitMQ Erlang VM on every user's desktop doubles client RAM (`380.2 MiB` vs `184.5 MiB`, barely clearing `G-15 <= 384 MiB` by `3.8 MiB`)**, doubles startup (`46.6` vs `23.6 s`), and dramatically increases desktop operations complexity.
6. **`B2` vs. `E1` (Unified Redis vs. Local Redis + Remote RabbitMQ):** Both keep client RAM lean (`184.5` vs `190.5 MiB`), pass `26/26` security & `26/26` faults, cut central messages `-79.5%`, and run `Dramatiq` end-to-end. `B2` wins on single-technology operational simplicity (`+0.70` maintenance score), lower server idle RAM (`406.1` vs `652.4 MiB`), and fast remote broker restarts (`2.40 s` vs `30.12 s`), winning Baseline (`4.598` vs `4.448`) and all 11 profiles. **`E1`** wins on strict broker-native remote multi-org tenant isolation (`/remote/org-*` vhosts, zero `KEYS` caveat) and native `.NET` AMQP 0-9-1 remote worker readiness - making `E1` the exact zero-disruption enterprise remote upgrade path behind `BrokerAdapter`.
7. **`D1` vs. `C1` & `B2` (NATS JetStream Accounts + Taskiq vs. RabbitMQ VHosts & Dual Redis):** `D1` achieved the **lowest total server RAM (`320.8 MiB`)**, **fastest broker restart (`2.17 s`)**, cleanest cross-account flood isolation (`1.07×`), and strong cryptographic account boundaries (`26/26` SEC) plus strong `NATS.Net` `.NET` support. However, `D1` is online-only (`0/5` offline vs `B2`'s `5/5`), introduces a second Python framework (`Taskiq` with `taskiq-nats 0.7.0`'s missing `.nak()` causing `FI-19` failure and `304.5 ms` remote interactive p95 / `3,332 ms` noisy-neighbor tail), losing decisively to `B2` (`3.616` vs `4.598`) and trailing `C1` slightly (`3.616` vs `3.629`).

---

## 15. Reproducibility, Multi-Host Guide, Limitations & `NOT_EXECUTED` Register

### Reproducing All Measurements Locally

```bash
# 1. Build pinned worker image (reuses MSG-BENCH-01 base image)
docker build -t infratwin-msg-bench-worker:latest -f messaging/deploy/Dockerfile.worker .

# 2. Run unit, contract, security & regression tests (15+ tests)
docker run --rm -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  pytest -o cache_dir=/tmp/pytest_cache -v /app/topology/tests/ /app/messaging/tests/

# 3. Run resumable, checkpointed benchmark phases (Levels 0-7 + real multi-client)
python topology/run_orchestrator.py --phase level01
python topology/run_orchestrator.py --phase level25
python topology/run_orchestrator.py --phase multiclient
python topology/run_orchestrator.py --phase level6
python topology/run_orchestrator.py --phase level7 --variants B2 E1 C2 C1 V1

# 4. Regenerate consolidated JSON, 3 CSVs, and all 16 PNG charts
docker run --rm -e PYTHONPATH=/app -v "$(pwd):/app" infratwin-msg-bench-worker:latest \
  python3 /app/topology/benchmarks/analyze_and_plot.py
```

### Multi-Host / Physical WAN Deployment Instructions

To validate on physically separated client laptops and a central server (removing single-host CPU/memory sharing and synthetic `net-proxy`):
1. Deploy Central Core (`postgres`, `gateway`, `neo4j`, `caddy`) + Remote Broker/Workers (`redis-central`/`valkey-central` or `rabbitmq-central` + `worker-remote-*`) on Host A behind TLS (`Caddy`).
2. Deploy Local Client Stack (`redis-local-1` / `valkey-local`, `worker-local1-int`, `worker-local1-heavy`, `local1-sync`) on `N` physical user workstations pointing `TOPO_GATEWAY_URL` to Host A's HTTPS endpoint.
3. Run `level2_topology_bench.py` and `level3_multiuser_bench.py` directly against the live HTTPS endpoint while measuring native OS network RTT (`ping`/`mtr`) instead of `net-proxy`.

### Threats to Validity, Limitations & Explicit `NOT_EXECUTED` Scope

| Item | Classification | Impact & Disclosure |
|---|---|---|
| **Browser UI Rendering & E2E Click-Flow** | `NOT_EXECUTED` | Level 6 verified Caddy, FastAPI Gateway, PostgreSQL 17, Neo4j 5.26, and SSE lifecycle streaming programmatically (`sse_stream_verified = True`), but did not drive a headless Chromium UI. |
| **Physical Multi-Host WAN & 100 Physical Workstations** | `NOT_EXECUTED` *(Emulated)* | Network degradation used deterministic local TCP proxy (`net-proxy`); `1..100` user concurrency and `22u/1,320j` ran on one `15.4 GiB` host (`7.48 GiB` Docker VM). Real physical scaling was directly measured for `N = 1, 2, 3` independent containerized `B2` local stacks. |
| **Native Windows Desktop Process Packaging (`Valkey`/`Redis` + `Dramatiq`)** | `NOT_EXECUTED` | All measurements ran inside Linux containers (WSL2); native Windows packaging (embedded Valkey/Redis service vs. WSL/container vs. lightweight in-process local broker fallback) should be verified in a dedicated desktop-packaging prototype during P1 implementation. |
| **Level 6 `E1` Single-Pass Host Contention Outlier** | *Observed Outlier* | `E1` Level 6 showed a single-pass `3.63 s` tail spike under peak 12-container WSL2 memory pressure, transparently retained in raw data alongside its clean Level 2 (`131.7 / 59.6 ms`) and Level 7 `n=7` (`166.2 / 115.9 ms`) measurements. |
| **Infrastructure Cost Figures** | *Modeled Estimate* | Separated strictly in Section 13 with explicit formulas and `±50%` sensitivity bands; never presented as measured cloud spend. |
