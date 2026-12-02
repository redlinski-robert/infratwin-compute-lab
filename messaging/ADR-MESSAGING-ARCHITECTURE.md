# ADR-MESSAGING-ARCHITECTURE: Local-First Message Broker & Task Execution Stack Selection

- **Document ID:** `ADR-MESSAGING-01`
- **Status:** **PROPOSED - AWAITING PROJECT OWNER APPROVAL** *(No production architecture changes have been applied)*
- **Date:** 2026-12-02
- **Evidence Base:** [`BENCHMARK_REPORT.md`](BENCHMARK_REPORT.md), [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md), [`results/benchmark_results.json`](results/benchmark_results.json), [`results/sensitivity_analysis.json`](results/sensitivity_analysis.json)

---

## 1. Context & Architectural Problem

InfraTwin Studio requires an asynchronous background job execution architecture supporting deterministic graph analysis, failure propagation, discrete-event simulations (DES), AST/DSL rule evaluation, population cohort simulations, vulnerability feed synchronization, and report generation under a **Local-First Desktop** deployment model (~16 GB workstation / ~7.5 GiB Docker VM RAM shared with OS, browser, FastAPI, PostgreSQL 17, Neo4j 5.26, and Caddy), with an optional future path to Shared Workspace and polyglot `.NET` compute workers.

Rather than assuming the originally planned **Redis + Dramatiq** stack is optimal, seven complete execution stacks (**Variants A-G**, plus single-framework split-pool control `A_split` and Variant G tiers `G1`-`G3`) were implemented behind a common broker-independent contract and PostgreSQL Job Manager and empirically evaluated across Level 1 (raw brokers), Level 2 (14 workloads, CPU vs I/O, Prepared Model Cache, 7-profile mixed matrix, priority/backpressure), Fault Injection (10-13 scenarios per stack), and Level 3 End-to-End (full Caddy + FastAPI + PG + Neo4j stack).

---

## 2. Proposed Decision

### **Retain `Variant A - Redis (BSD-3-Clause 7.2 / Valkey 8) + Dramatiq 2.2.1` for Local-First P1/MVP, Hardened with 3 Empirical Configuration Rules; Reject Variant G; Keep `Variant E (NATS JetStream)` as Pre-Validated P2/P3 Upgrade Path**

Although **Variant E (NATS JetStream + Taskiq)** achieved the highest raw baseline matrix score (**`4.2080`** vs **Variant A `4.1834`** vs **Variant C `4.1674`**), the **`+0.0246` (`0.58%`)** margin sits well inside empirical measurement uncertainty (`±0.15` Monte Carlo uncertainty yields `E 54.6%`, `A 32.5%`, `C 12.9%`) and **does not justify migrating away from Redis + Dramatiq** for a local-first desktop product because:

1. **Variant A wins the Minimal Desktop profile decisively (`4.255` vs `C 4.108` vs `E 3.969`, margin `+0.147`)**, consuming **`121.6 MiB` idle RAM (`90 MiB` less than Variant E's `211.5 MiB`)** and **`211.1 MiB` peak RAM** (`49 MiB` less than E).
2. **Variant A wins both core InfraTwin compute axes:** **#1 CPU-bound (`0.865 s` vs E `1.638 s` = 1.89× faster)**, **#1 Prepared Model Cache (`0.807 s` vs E `2.008 s` = 2.49× faster, 100% cache hit rate)**, and **`141.2 jobs/s` burst throughput** (vs E `97.5 jobs/s`), while keeping the codebase aligned with the **Refined Python Architecture** from Experiment 01.
3. **`taskiq-nats 0.7.0` exhibited a concrete maturity gap:** `PullBasedJetStreamBroker` binds a single subject per broker instance, forcing custom dual-broker supervisor code (`185` LOC) for priority separation and providing no native dead-letter queue.
4. **Both empirical weaknesses observed in Variant A are directly addressable inside `Redis + Dramatiq` without switching brokers:**
   - **Rule 1 (Interactive Isolation):** Dedicate a low-prefetch interactive lane (`DRAMATIQ_PREFETCH=1` + reserved interactive process/thread for `interactive` / `quick_analysis`) so heavy DES simulations cannot saturate interactive responsiveness (eliminating the `954-3,033 ms` head-of-line delay measured on single-pool Dramatiq).
   - **Rule 2 (Crash Recovery & Durability):** Configure `RedisBroker(maintenance_chance=10, heartbeat_timeout=8000)`, Redis `appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`, password authentication on an internal-only Docker network (0 public host ports), AND retain PostgreSQL as the authoritative Job Manager Source of Truth with `UNIQUE(idempotency_key)` result constraints and periodic orphan reconciliation (proven `10/10` faults passed, `0` lost jobs, `0` duplicate side-effects).
   - **Rule 3 (OSI Permissive Licensing):** Pin `redis:7.2-alpine` (BSD-3-Clause) or adopt wire-compatible `valkey/valkey:8-alpine` (BSD-3-Clause) rather than Redis 7.4+ (RSALv2/SSPLv1).

---

## 3. Why Alternative Variants Were Not Selected for P1

| Variant | Pre-Registered Score | Decision | Key Evidence-Based Rationale |
|---|---:|---|---|
| **Variant E** *(NATS JS + Taskiq)* | **4.2080** *(PASS)* | **Pre-Validated P2/P3 Option** | Best raw score (+0.025 tie), Apache-2.0, `55.5 ms` interactive E2E p95, `1.7-6.1 s` native crash recovery, best `.NET` story (`NATS.Net`), and clear winner for **Shared Workspace (`+0.201`)** & **Integration Intensive (`+0.182`)**. Deferred for P1 due to `+90 MiB` higher idle RAM, 1.9×-2.5× slower CPU/cache compute, and `taskiq-nats 0.7.0` single-subject/DLQ gaps. |
| **Variant C** *(Redis Streams + Taskiq)* | **4.1674** *(PASS)* | **Strong Alternative (Not Worth Migration)** | Best pure I/O (`1.135 s`), clean FastAPI DI (`taskiq-fastapi`), 10/10 faults, `148.4 MiB` idle RAM. Trails Variant A on CPU/cache (`1.49 s` vs `0.81 s`), mixed workloads (`1.37 s` vs `0.93 s`), and requires explicit stream trimming + custom DLQ + CPU thread/process offloading to prevent event-loop stalls. |
| **Variant G** *(Redis + Dramatiq + Taskiq)* | **3.8389** *(PASS)* | **Rejected** | Failed Variant G's pre-registered selection gate: **0% Monte Carlo win rate**, **`-0.345` below Variant A**, and **`-0.112` below single-framework control `A_split` (`3.9505`)**. Added `+88 MiB` (+72.5%) idle RAM, 2.5× adapter LOC (`340` vs `135`), dual monitoring/retry/ACK/DLQ complexity, and slowed 12-task multi-stage mixed workflows by **+44%** (`0.946 s` vs monolithic A `0.658 s`). |
| **Variant F** *(PostgreSQL + Procrastinate)* | *3.9122 (FAIL G-06)* | **Rejected for Primary Compute Queue** | Uncontested RAM (`43.9 MiB`), CPU, and installation winner (`0` extra brokers), but failed Hard Gate G-06 (active cancel leaked offloaded CPU thread and left PG `Running`), generated **`+58%` extra PostgreSQL WAL** (`17.56 MB` vs `11.1 MB`), increased DB connections (`13`), and produced the slowest job submission latency (`67.1 ms` p95). |
| **Variant B** *(Redis + RQ)* | *3.8220 (FAIL G-06)* | **Rejected** | Fork-per-job architecture destroyed worker-local Prepared Model Cache (**`0%` hit rate**, `8.61 s` = **10.7× slower** than A), throttled burst throughput to `19.9 jobs/s` (7.1× slower), defaulted to insecure `pickle` (requiring `JSONSerializer`), lacked native Windows `fork()`, and failed G-06 PG cancel state transition on hard `send_stop_job_command`. |
| **Variant D** *(RabbitMQ + Dramatiq)* | **3.7095** *(PASS)* | **Rejected for Local-First Desktop** | Best native crash recovery (`0.11 s` / `1.32 s`), best monitoring (`5.0`), and fastest balanced mixed time (`0.91 s`), but unsuitable for 16 GB local-first workstations: **`192.8 MiB` broker idle RAM** (`299.5 MiB` queue / **`1,027.6 MiB` full-stack peak**), **`32.0 s` cold start**, **`20.2 s` restart**, and **`89.97%` Erlang idle/metrics CPU**. |

---

## 4. Consequences & Safeguards

### Positive Consequences
- Zero migration disruption to current architecture plans; keeps a single mature Python task framework (`Dramatiq 2.2.1`) and single lightweight BSD-3-Clause broker (`Redis 7.2 / Valkey 8`, `~6.7 MiB` broker RAM).
- Maximizes CPU simulation throughput and Prepared Model Cache reuse (100% hit rate across consecutive snapshot simulations).
- Preserves clean broker abstraction (`BrokerAdapter` + thin `JobEnvelope` + PostgreSQL Source of Truth) so switching brokers later never touches domain simulation engines or frontend contracts.

### Trade-Offs & Mitigations
- **Single-worker SIGKILL recovery delay (~28-30 s vs ~1-6 s on AMQP/NATS):** Mitigated by `maintenance_chance=10`, short worker heartbeats, Docker `restart: on-failure`, and PostgreSQL Job Manager orphan reconciliation.
- **Head-of-line interactive contention under heavy simulation saturation:** Mitigated by separating interactive queue consumption (`DRAMATIQ_PREFETCH=1` + dedicated interactive lane) - proven cheaper and simpler than introducing a second framework (Variant G).
- **Future high-concurrency async I/O integrations:** If future integration workloads exceed Dramatiq's thread-pool I/O efficiency, add a lightweight single-framework I/O Dramatiq worker pool (`A_split` pattern) first before considering any second framework.

---

## 5. Quantitative Re-Evaluation Triggers (Future P2/P3 Gate)

Re-open this ADR to migrate from **Variant A (Redis/Valkey + Dramatiq)** to **Variant E (NATS JetStream)** - or evaluate a direct NATS JetStream client without `taskiq-nats` - **ONLY IF at least two** of the following measured production conditions occur:

1. **Shared Workspace Multi-User Mode Becomes Primary:** Multi-node concurrent users require native `< 5 s` server-enforced crash redelivery (`AckPolicy.EXPLICIT`) and built-in stream observability without relying on PostgreSQL reconciliation sweeps.
2. **Polyglot C#/.NET Compute Workers Are Activated:** Production workloads trigger the separate compute ADR re-evaluation gate requiring native `.NET` workers to consume jobs directly from the broker (`NATS.Net` JetStream subjects) without a Python-specific framework envelope.
3. **`taskiq-nats` (or Direct `nats-py` Adapter) Closes Maturity Gaps:** Native multi-subject routing, priority consumers, and dead-letter advisory handling are supported cleanly without custom supervisor workarounds.

---

## 6. Governance Note

This ADR has status **`PROPOSED`**. No changes have been made to production repositories, and final technology selection remains strictly the decision of the project owner.
