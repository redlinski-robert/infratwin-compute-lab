# Pre-Registered Decision Criteria & Benchmark Methodology - Message Broker & Task Execution Lab

- **Document Status:** FROZEN PRIOR TO BENCHMARK EXECUTION
- **Date Frozen:** 2026-12-02
- **Scope:** Empirical comparison of **7 local-first message broker & task execution stacks (Variants A-G)** plus a single-framework split-pool control (`A_split`) and three Variant G worker sizing tiers (`G1 Minimal`, `G2 Balanced`, `G3 Performance`).
- **Context:** Local-first desktop engineering & simulation platform (FastAPI + PostgreSQL 17 + Neo4j 5.26 + Caddy + Optimized Python compute core) operating within a constrained single-host desktop RAM budget (~16 GB physical host / ~7.5 GiB Docker Linux VM shared with OS and browser), with optional future multi-user shared workspace and C#/.NET interoperability.

---

## 1. Compared Architecture Variants (Pinned Versions)

| Variant | Broker / Storage | Task Framework | Pinned Container Image(s) | Pinned Python Packages | Execution Model |
|---|---|---|---|---|---|
| **Variant A** | Redis `7.2.17` | Dramatiq `2.2.1` | `redis:7.2-alpine` (`sha256:2f66de68...`) | `dramatiq==2.2.1`, `redis==8.2.0` | Multi-process + multi-thread workers (`RedisBroker`) |
| **Variant A_split** *(control)* | Redis `7.2.17` | Dramatiq `2.2.1` | `redis:7.2-alpine` | `dramatiq==2.2.1`, `redis==8.2.0` | Dedicated CPU worker pool + dedicated I/O worker pool (same total budget as A & G2) |
| **Variant B** | Redis `7.2.17` | RQ `3.0.1` | `redis:7.2-alpine` | `rq==3.0.1`, `redis==8.2.0` | Fork-per-job work-horse processes (`JSONSerializer` enforced for security) |
| **Variant C** | Redis `7.2.17` (Streams) | Taskiq `0.13.0` | `redis:7.2-alpine` | `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `taskiq-fastapi==0.5.0` | Asyncio event loop + `RedisStreamBroker` (`XREADGROUP`/`XACK`/`XAUTOCLAIM`) |
| **Variant D** | RabbitMQ `3.13.6` (single node) | Dramatiq `2.2.1` | `rabbitmq:3.13.6-management-alpine` (`sha256:611107e2...`) | `dramatiq==2.2.1`, `pika==1.5.0` | Multi-process + multi-thread workers (`RabbitmqBroker`, `confirm_delivery=True`, persistent classic queues) |
| **Variant E** | NATS `2.11.17` (JetStream) | Taskiq `0.13.0` | `nats:2.11-alpine` (`sha256:e4bf19f1...`) | `taskiq==0.13.0`, `taskiq-nats==0.7.0`, `nats-py==2.17.0` | Asyncio event loop + `PullBasedJetStreamBroker` (file storage, explicit ACK, durable consumer) |
| **Variant F** | PostgreSQL `17.11` | Procrastinate `3.12.0` | `postgres:17-alpine` (`sha256:266d3c25...`) | `procrastinate==3.12.0`, `psycopg==3.3.9`, `psycopg-pool==3.3.3` | Asyncio workers polling/notified via `LISTEN`/`NOTIFY` + `FOR UPDATE SKIP LOCKED` |
| **Variant G** (`G1`, `G2`, `G3`) | Redis `7.2.17` (single shared instance) | Dramatiq `2.2.1` (CPU) + Taskiq `0.13.0` (I/O) | `redis:7.2-alpine` | `dramatiq==2.2.1`, `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.0` | Dual specialized worker pools behind a unified Job Manager & static router (`msgbench:dramatiq:*` vs `msgbench:taskiq:*`) |

### Verified Licensing Audit (Pre-Benchmark)

- **Redis `7.2-alpine` (`7.2.17`):** BSD-3-Clause (last OSI-permissive Redis 7.2 branch; note that Redis 7.4+ switched to RSALv2/SSPLv1 and Redis 8 added AGPLv3 - `valkey/valkey:7.2/8-alpine` provides a BSD-3-Clause wire-compatible migration path).
- **RabbitMQ `3.13.6`:** MPL-2.0 (OSI-approved).
- **NATS `2.11.17`:** Apache-2.0 (OSI-approved).
- **PostgreSQL `17.11`:** PostgreSQL License (OSI-approved permissive).
- **Dramatiq `2.2.1`:** LGPL-3.0+ (OSI-approved; library linking compliant).
- **RQ `3.0.1`:** BSD-2-Clause (OSI-approved).
- **Taskiq `0.13.0` / `taskiq-redis` / `taskiq-nats` / `taskiq-fastapi`:** MIT (OSI-approved).
- **Procrastinate `3.12.0`:** MIT (OSI-approved); **psycopg `3.3.9`:** LGPL-3.0-only (OSI-approved).

---

## 2. Hard Must-Have Pass/Fail Gates (Section 24)

Any variant that fails a **Hard Gate** is disqualified from winning regardless of raw throughput or score:

| Gate ID | Mandatory Requirement | Verification Criterion |
|---|---|---|
| **G-01** | **Local-First Operation** | Runs completely offline on a single workstation via Docker Compose with zero external cloud services. |
| **G-02** | **Single-Node Operation** | Operates reliably as a single broker node with zero clustering, replication, or Kubernetes requirement. |
| **G-03** | **Durable Task Execution** | Persists queued messages/tasks to disk in durable mode and survives clean broker restart without losing queued jobs. |
| **G-04** | **Crash Recovery** | Recovers or reconciles jobs after mid-task worker `SIGKILL` within bounded timeout without permanent silent loss. |
| **G-05** | **Duplicate Side-Effect Prevention** | Combined with PostgreSQL Job Manager idempotency (`idempotency_key` + unique result constraint), duplicate deliveries produce **0** duplicate persisted results. |
| **G-06** | **Cancellable Heavy Compute** | Supports cancelling a running heavy compute job (cooperative and/or supervised subprocess termination) with verified compute halt (not merely DB status mutation). |
| **G-07** | **Local-First Resource Budget** | Idle broker + baseline worker stack fits comfortably within `<= 768 MiB` combined RAM (keeping full local-first stack safe on a 16 GB workstation / 7.5 GiB Docker VM). |
| **G-08** | **OSI-Compatible License** | Broker and framework have OSI-approved or clean self-hostable open-source licensing compatible with open-source desktop distribution (license caveats documented transparently). |
| **G-09** | **Security Baseline** | No arbitrary code execution on deserialization (JSON-only; no untrusted `pickle`), strict message schema & payload size validation, zero public host ports exposed, least-privilege non-root containers. |

---

## 3. Frozen 10-Criteria Decision Matrix Weights (Sum = 100%)

*Strictly frozen prior to running any benchmark. Weights MUST NOT be altered after observing results.*

| # | Criterion | Frozen Weight | Type | Primary Measurement Source |
|---|---|---:|---|---|
| 1 | **RAM Utilization** | **20%** | Empirical | Idle stack RAM (broker + workers, incremental PG cost for F, standalone vs shared Redis for A/B/C/G) & peak RSS under load |
| 2 | **Reliability & Recovery** | **20%** | Empirical | Fault injection pass rate (15+ scenarios), lost jobs (must be 0), duplicate side-effects (must be 0), recovery time, crash resilience |
| 3 | **End-to-End Performance** | **15%** | Empirical | Level 2 & Level 3 throughput, queueing latency p50/p95/p99, mixed 7-profile completion time, Prepared Model Cache reuse (1..100 runs) |
| 4 | **CPU Utilization** | **10%** | Empirical | Idle CPU %, CPU cost per task, efficiency under CPU-bound vs I/O-bound workloads, broker CPU overhead |
| 5 | **Deployment & Maintenance Simplicity** | **10%** | Qualitative (evidence-anchored) | Container count, config complexity, custom adapter LOC required for missing native features, dependency count, operational model (1 vs 2 frameworks) |
| 6 | **Isolation & Cancellation** | **8%** | Empirical | Measured time from cancel request to actual compute stop, blast radius on sibling tasks, memory/timeout enforcement, CPU/IO isolation |
| 7 | **Priorities & Responsiveness** | **7%** | Empirical | Interactive quick-analysis p95 latency under heavy simulation backlog, API CRUD p95 degradation, anti-starvation of low-priority queues |
| 8 | **.NET Integration Potential** | **5%** | Qualitative (evidence-anchored) | Maturity of official .NET broker client, wire-format interoperability vs Python framework protocol lock-in, thin-contract compatibility |
| 9 | **Monitoring & Observability** | **3%** | Qualitative (evidence-anchored) | Native inspection UI/CLI/metrics, queue depth & PEL/DLQ visibility, PostgreSQL / broker introspection |
| 10 | **Startup & Shutdown Time** | **2%** | Empirical | Measured cold start time to healthy ready-to-process state and clean graceful shutdown time |
| | **TOTAL** | **100%** | | |

---

## 4. Pre-Registered Quantitative & Qualitative Scoring Rubrics (1.0 - 5.0 Scale)

Every criterion is scored on a continuous `1.0` (very poor) to `5.0` (excellent) scale using the following pre-registered anchors:

### 4.1 Empirical Criteria

1. **RAM Utilization (20%)** - Composite of `0.60 * idle_incremental_ram_score + 0.40 * peak_ram_efficiency_score`:
   - `5.0`: Incremental idle RAM (broker + workers above shared PG) `<= 80 MiB`; peak RSS delta under mixed load `<= 200 MiB`.
   - `4.0`: Incremental idle RAM `81-160 MiB`; peak delta `<= 320 MiB`.
   - `3.0`: Incremental idle RAM `161-280 MiB`; peak delta `<= 480 MiB`.
   - `2.0`: Incremental idle RAM `281-450 MiB`; peak delta `<= 650 MiB`.
   - `1.0`: Incremental idle RAM `> 450 MiB` or OOM/eviction instability.
   *(Note: Both standalone-broker RAM and shared-service incremental RAM are explicitly reported for Redis and PostgreSQL.)*

2. **Reliability & Recovery (20%)** - Grounded in fault injection pass rate, zero lost jobs, zero duplicate side-effects, and recovery speed:
   - `5.0`: 100% fault scenarios pass, 0 lost jobs, 0 duplicate effects, automatic redelivery/reclaim `<= 10 s`, native publisher confirms/explicit ACK + DLQ, zero DB contention side-effects.
   - `4.0`: >= 93% pass, 0 lost jobs after reconciliation, 0 duplicate effects, recovery `<= 30 s`, minor adapter glue needed for DLQ or reclaim tuning.
   - `3.0`: >= 85% pass, 0 duplicate effects, recovery `<= 60 s` or requires periodic Job Manager reconciler for orphaned mid-task crashes.
   - `2.0`: < 85% pass, or significant recovery delay (`> 60 s`), or manual intervention needed on broker restart / mid-task crash.
   - `1.0`: Unrecoverable job loss or duplicate side-effects under durable mode.

3. **End-to-End Performance (15%)** - Composite of `0.25 * empty_throughput + 0.25 * mixed_7profile_speed + 0.25 * cached_sim_speedup + 0.25 * e2e_latency`:
   - `5.0`: Top-tier across both CPU-bound (preserves worker-local Prepared Model Cache) and I/O-bound concurrency, empty task p50 `< 15 ms`, E2E p95 within 1.2× of fastest variant.
   - `4.0`: Strong on primary workloads, preserves Prepared Model Cache, E2E p95 within 1.5× of fastest.
   - `3.0`: Balanced performance with moderate overhead (within 2.5× of fastest), OR strong on one axis (I/O or CPU) with noticeable trade-off on the other.
   - `2.0`: High per-task overhead (`> 50 ms` empty p50) OR destroys Prepared Model Cache on every job (e.g., mandatory fork-per-job) OR severely stalls event loop on CPU tasks.
   - `1.0`: Fails to complete standard benchmark tiers within time budget.

4. **CPU Utilization (10%)** - Idle broker+worker CPU + CPU efficiency during active load:
   - `5.0`: Idle CPU `< 0.5%`, minimal broker serialization/polling CPU overhead (`< 5%` broker CPU during 1k burst).
   - `4.0`: Idle CPU `< 1.5%`, low broker CPU overhead (`< 12%`).
   - `3.0`: Idle CPU `< 3.0%`, moderate broker/DB CPU overhead (`12-25%`).
   - `2.0`: Noticeable polling or Erlang/DB CPU overhead (`25-45%`) or GIL/event-loop contention wasting CPU.
   - `1.0`: Severe CPU contention degrading co-located services (`> 45%` non-compute overhead).

5. **Isolation & Cancellation (8%)** - Measured cancel-to-stop latency, blast radius, and memory/timeout enforcement:
   - `5.0`: Verified compute halt `< 150 ms`, zero impact on sibling tasks, clean process/memory reclamation on timeout/OOM.
   - `4.0`: Verified compute halt `< 500 ms`, clean isolation between interactive and heavy tasks, reliable timeout & cooperative/process cancel.
   - `3.0`: Verified compute halt `500-2000 ms`, cooperative cancel works reliably but hard kill requires adapter supervision.
   - `2.0`: Cancel latency `> 2000 ms`, or cancelling/blocking one heavy task degrades/stalls sibling tasks in the same worker.
   - `1.0`: Cannot reliably halt running heavy compute.

6. **Priorities & Responsiveness (7%)** - Measured interactive quick-analysis p95 & API CRUD p95 under active heavy simulation + backlog:
   - `5.0`: Interactive p95 `< 150 ms` and API CRUD p95 `< 30 ms` during active heavy simulation + 500-task backlog; zero low-priority starvation.
   - `4.0`: Interactive p95 `< 400 ms` and API CRUD p95 `< 60 ms`; clean queue separation without starvation.
   - `3.0`: Interactive p95 `400-1200 ms` or API CRUD p95 `60-150 ms` (e.g., PG contention or event-loop jitter).
   - `2.0`: Interactive p95 `1200-3000 ms` or noticeable head-of-line blocking / prefetch hoarding.
   - `1.0`: Interactive tasks blocked behind heavy simulations (`> 3000 ms`) or API CRUD severely degraded (`> 300 ms`).

7. **Startup & Shutdown Time (2%)**:
   - `5.0`: Cold start to healthy ready `< 3 s`, clean shutdown `< 2 s`.
   - `4.0`: Cold start `3-6 s`, clean shutdown `< 4 s`.
   - `3.0`: Cold start `6-12 s`, clean shutdown `< 6 s`.
   - `2.0`: Cold start `12-25 s` (e.g., heavy runtime boot like RabbitMQ/Erlang VM).
   - `1.0`: Cold start `> 25 s` or unclean shutdown leaving stuck tasks.

### 4.2 Qualitative Criteria (Evidence-Anchored)

8. **Deployment & Maintenance Simplicity (10%)**:
   - `5.0`: Zero extra broker service (reuses PG) OR single lightweight broker + single mature Python framework, minimal adapter glue, trivial local Compose & Windows/Linux parity.
   - `4.0`: One lightweight broker + one mature framework, well-documented durable config, modest adapter code (`< 200` LOC for missing features).
   - `3.0`: Heavier broker management (Erlang/AMQP tuning or JetStream stream/consumer lifecycle) OR moderate custom adapter glue (`200-400` LOC) for native gaps (retry/DLQ/cancel).
   - `2.0`: Two distinct task frameworks to configure, test, monitor, upgrade, and reconcile (e.g., dual execution models, dual retry/ACK/cancel semantics, dual worker pools, higher cognitive/CI overhead) unless strongly offset by operational simplicity.
   - `1.0`: Complex multi-component operational footprint unsuitable for single-developer local-first maintenance.

9. **.NET Integration Potential (5%)**:
   - Explicitly separates **broker .NET client availability** (`StackExchange.Redis`, `RabbitMQ.Client`, `NATS.Net`, `Npgsql`) from **Python task framework wire-protocol lock-in** (Dramatiq JSON envelope, RQ job hash, Taskiq message JSON, Procrastinate SQL schema - none are natively consumed by C# without a shared thin-envelope contract!).
   - `5.0`: First-class official .NET client + native broker-level routing/streaming/contracts (`NATS.Net` JetStream or `RabbitMQ.Client` AMQP 0-9-1) making polyglot JSON/Proto workers straightforward on raw subjects/queues.
   - `4.0`: Mature .NET client (`StackExchange.Redis` Streams / `Npgsql`) with clean thin-envelope interoperability if bypassing Python-specific framework serialization.
   - `3.0`: Mature .NET client (`StackExchange.Redis` Lists) where polyglot interop requires either a thin raw Redis Stream/List channel or HTTP/gRPC bridge rather than consuming framework-internal keys directly.
   - `2.0`: Strong framework schema coupling (e.g., RQ pickle/internal keys or Procrastinate internal PL/pgSQL procedures) requiring an explicit bridge layer for .NET workers.

10. **Monitoring & Observability (3%)**:
    - `5.0`: Built-in management UI + Prometheus metrics + rich CLI/queue/DLQ inspection out of the box (e.g., RabbitMQ Management).
    - `4.0`: Rich HTTP/CLI monitoring endpoint (`/varz`, `/jsz` in NATS) or direct SQL introspection (`pg_stat_*` + Procrastinate job tables) + straightforward Prometheus exporter.
    - `3.0`: Basic CLI/Redis key inspection + custom Job Manager SQL views required for clean visibility.
    - `2.0`: Dual disparate monitoring pipelines (two frameworks' metrics, queue structures, and PEL/DLQ formats).

---

## 5. Pre-Registered Methodology & Statistical Rigor

1. **Durability Separation (Section 11):** Non-durable, durable, and local-first tuned configurations are measured and reported separately; the production decision matrix is strictly anchored to **comparable durable local-first mode** (Redis AOF `everysec` + `noeviction`; RabbitMQ persistent classic queues + publisher confirms; NATS JetStream file storage + explicit ACK; PostgreSQL synchronous commit transactions).
2. **Single-Stack Isolation (Section 12):** Strictly ONE broker/variant stack runs at a time inside an isolated Compose project (`infratwin-msg-bench`) with fixed resource limits (`256m-512m` broker, `512m` PostgreSQL, `512m` total worker RAM budget & `2.0` total worker CPUs across all comparable variants).
3. **Warmup & Repetitions (Section 13):** Cold start is measured separately from warm runs. Warm latency/throughput tests perform explicit worker warmup followed by multiple repetitions reporting **median (p50), p95, p99, IQR/spread, and sample count `n`**. Memory profiling is never enabled via `tracemalloc` during timing passes; RSS and CPU are sampled externally from Linux cgroups (`docker stats` / `/proc`).
4. **Honest Budget Boundaries (Section 15):** Any workload tier exceeding host time/RAM/disk safety budgets is explicitly marked `LIMIT_REACHED` or `NOT_EXECUTED` - never extrapolated or fabricated.
5. **Sensitivity Analysis & 5 Decision Profiles (Section 26):**
   - One-at-a-time (OAT) ±20% weight perturbations (renormalized).
   - 10,000-iteration deterministic Monte Carlo simultaneous ±20% weight perturbations + measurement uncertainty jitter (±0.15 score noise on empirical metrics).
   - Five pre-registered stakeholder weight profiles:
     1. **Minimal Desktop** (8-16 GB tight RAM: RAM 30%, Simplicity 18%, Startup 5%, Reliability 18%, E2E 10%, CPU 10%, Isolation 4%, Priority 3%, .NET 1%, Monitoring 1%)
     2. **Balanced Desktop** *(baseline frozen weights above)*
     3. **Heavy Simulation** (E2E 25%, CPU 15%, Isolation 14%, RAM 15%, Reliability 15%, Priority 8%, Simplicity 4%, .NET 2%, Monitoring 1%, Startup 1%)
     4. **Integration Intensive** (Priority 15%, E2E 20%, Reliability 20%, .NET 12%, RAM 12%, CPU 8%, Simplicity 6%, Isolation 4%, Monitoring 2%, Startup 1%)
     5. **Shared Workspace** (Reliability 22%, Priority 12%, Isolation 12%, E2E 16%, RAM 12%, .NET 8%, Monitoring 6%, CPU 6%, Simplicity 5%, Startup 1%)
6. **Variant G Selection Gate (Variant G Section 19):** Variant G (Redis + Dramatiq + Taskiq) shall only be recommended over a single-framework stack (`A`, `A_split`, `C`, etc.) if empirical mixed-workload and responsiveness data demonstrate **material gains beyond what `A_split` (single framework with separated CPU/IO pools) already achieves**, while staying within RAM budget and justifying dual-framework maintenance cost.
