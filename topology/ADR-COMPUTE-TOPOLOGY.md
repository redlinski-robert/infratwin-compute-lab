# ADR: Compute Broker Topology, Queue Isolation & Multi-Tenant Execution Architecture

- **Status:** `PROPOSED - AWAITING PROJECT OWNER APPROVAL`
- **Date:** 2026-12-02
- **Applies To:** InfraTwin Studio (Local Computing Runtime, Central Control Plane, Optional Remote Computing)
- **Empirical Evidence Base:** [`TOPOLOGY_BENCHMARK_REPORT.md`](TOPOLOGY_BENCHMARK_REPORT.md) · [`PRE_REGISTERED_CRITERIA.md`](PRE_REGISTERED_CRITERIA.md) · [`reports/raw/consolidated_topology_analysis.json`](reports/raw/consolidated_topology_analysis.json)
- **Relation to Prior ADR:** Extends (without approving or modifying) [`messaging/ADR-MESSAGING-ARCHITECTURE.md`](../messaging/ADR-MESSAGING-ARCHITECTURE.md) (`PROPOSED`), moving from single-node broker technology selection to multi-environment Local/Remote topology, queue isolation, security boundaries, and multi-tenant scaling.

> **Governance Notice:** This ADR is strictly **PROPOSED**. No production changes to `infratwin-studio` shall be initiated until the Project Owner explicitly reviews and approves this decision.

---

## 1. Context & Architectural Drivers

InfraTwin Studio is architected around **Local-First Computing**:
1. Simulations execute **on the user's device by default** via a real client-side Local Runtime.
2. The Central Server stores projects, inputs, results, metadata, artifacts, and authoritative job lifecycle state - and **must never execute local user simulations**.
3. **Remote Computing** is an optional, RBAC-entitled capability; users may run Local and Remote jobs concurrently while producing bit-exact identical mathematical outputs.
4. Remote or central outages must **not** break Local Computing; **silent Local↔Remote fallback is strictly forbidden (`G-13`)**.
5. Queueing mechanisms must sit behind a pluggable `BrokerAdapter` decoupled from domain logic and the compute engine, enabling future `.NET` compute workers without rebuilding the platform.
6. Interactive operations (`quick_analysis`, `rule_evaluation`) must remain responsive (`< 100 ms` research target) even during concurrent heavy CPU simulations (`discrete_event_sim`, `failure_propagation`, `population_simulation`).

---

## 2. Proposed Decision

### 2.1 Primary Architecture (Phase 1 Local-First + Optional Remote Computing): **Topology `B2` with Isolated Pools (`A1_tuned_poll25`) and Valkey `7.2.11` Compatibility**

Adopt **Topology `B2`** - **Autonomous Client-Local Broker + Independent Optional Remote Broker** - using a single execution framework (`Dramatiq 2.2+`), **Valkey `7.2.11+` (BSD-3-Clause) or Redis `7.2`** behind the pluggable `BrokerAdapter`, and **three isolated queue lanes** (`interactive`, `cpu.heavy`, `io` with `maintenance` co-located on `io`):

1. **Client-Side Local Runtime (Default, Mandatory for All Users):**
   - Local broker instance (`Valkey 7.2.11+` / `Redis 7.2` with `appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`), `~5-9 MiB` idle RAM.
   - Isolated local Dramatiq worker pools (`interactive` dedicated pool with `dramatiq_queue_prefetch=2` and **`25 ms` idle-poll cap** via `TunablePollRedisBroker`; `cpu.heavy` + `io` isolated pool with `dramatiq_queue_prefetch=1`, supervised subprocess CPU cancellation, and `maintenance_chance=100,000` out of `1,000,000` with `heartbeat_timeout=5,000 ms`).
   - Local SQLite WAL transactional outbox (`LocalRuntimeStore`) + asynchronous idempotent `Local Sync Daemon` syncing completed results and SHA-256-verified artifacts to the Central Gateway over authenticated HTTPS.
   - Total measured client idle footprint: **`184.5-192.2 MiB`** (`< 50%` of the `384 MiB` Minimal Desktop cap `G-15`), `100%` offline-autonomous (`5/5` offline jobs, `41.7 ms` p95), and immune to WAN latency (`81.0 ms` p95 under `250 ms` `Unstable WAN`).

2. **Central Control Plane (Always-On Core - Zero Local Compute):**
   - FastAPI Authenticated Gateway + PostgreSQL 17 authoritative `JobManager` + Neo4j project graph.
   - Untrusted clients and Local Agents **never** receive direct Central/Remote Broker credentials.
   - Enforces RBAC (`remote_compute:execute`), tenant/workspace/project/device boundaries, per-user and per-organization concurrency quotas (`HTTP 429`), memory limits (`HTTP 403`), thin-message `256 KiB` / embedded-graph / secret-key rejection (`HTTP 422`), SHA-256 artifact integrity, snapshot freshness (`HTTP 409`), and zero silent fallback (`HTTP 503` when Remote is down).

3. **Optional Remote Computing Cluster (Entitled Users Only):**
   - Physically independent Remote Broker (`Valkey 7.2.11+` / `Redis 7.2`) with isolated `remote.interactive` (`25 ms` poll cap, `prefetch=2`), `remote.cpu.heavy` (`prefetch=1`, `2p × 1t`), and `remote.io` + `remote.maintenance` (`prefetch=4`, `1p × 8t`) worker pools.
   - If ACL isolation is enabled on a shared Remote Valkey/Redis instance, enforce `user default off ~* &* +@all` (preventing the verified AOF `MULTI/EXEC` `-NOPERM` replay bug while blocking all `default` logins) and grant least-privilege `+keys` scoped to the namespace prefix for Dramatiq `dispatch.lua:143` dead-worker maintenance.

### 2.2 Enterprise / Strict Multi-Organization Remote Evolution Path (Phase 2/3): **Topology `E1` Behind `BrokerAdapter`**

When InfraTwin Studio onboards strict multi-organization enterprise tenants requiring broker-native per-tenant quotas/policies OR deploys `.NET` remote compute workers:
- **Keep the Client-Side Local Runtime (`Valkey`/`Redis` + `Dramatiq` + SQLite Outbox) 100% unchanged.**
- **Swap ONLY the Remote Broker behind `BrokerAdapter` to RabbitMQ (`E1`)** with native Virtual Hosts (`/remote`, `/remote/org-a`, `/remote/org-b`, ...), per-vhost credentials, queue-length policies, and native AMQP 0-9-1 `.NET` consumer interoperability.
- Both client and remote Python workers continue running the **exact same `Dramatiq` execution framework, middleware, retry/DLQ semantics, and Draft 2020-12 `TopologyJobEnvelope`**.

---

## 3. Evaluation of All 9 Candidate Architectures (Section 30)

| Candidate Architecture | Frozen Score | Gates (`Univ` / `G-14` / `G-15`) | Decision Status | Rationale Anchored in Empirical Measurements |
|---|---:|---|---|---|
| **1. `A1` + `B2` (Local+Remote Redis/Valkey, Isolated Pools)** | **`4.598`** | **PASS / PASS / PASS** | **RECOMMENDED (P1 Default)** | **#1 overall and #1 in all 11/11 stakeholder profiles**; `0` OAT flips; `100.0%` of 10k MC draws; `26/26` SEC; `26/26` FI; `-79.5%` central messages (`270` vs `1,320`); `-48%` modeled server cost at `90/10`; `184.5 MiB` client RAM; single broker tech & single framework. |
| **2. `E1` (Local Redis/Valkey + Remote RabbitMQ VHosts)** | **`4.448`** | **PASS / PASS / PASS** | **RECOMMENDED (Enterprise / `.NET` Remote Path)** | **#2 overall**; `26/26` SEC; `26/26` FI; keeps lean `190.5 MiB` client RAM and full offline autonomy (`5/5`, `60.0 ms`), while adding native RabbitMQ `/remote/org-*` VHosts, zero `KEYS` caveat, `4.01 s` `SIGKILL` recovery, and native `.NET` AMQP 0-9-1 workers without adding a second Python framework. Deferred to P2/P3 because it adds a second broker technology and `+246 MiB` server RAM (`652.4` vs `406.1 MiB`). |
| **3. `C2` (Local RabbitMQ + Remote RabbitMQ)** | `4.431` | PASS / PASS / PASS *(3.8 MiB margin)* | **NOT SELECTED** | Strong isolation (`26/26` FI) and lowest WAN local latency (`55.1 ms`), but running RabbitMQ + Erlang VM on every desktop doubles client RAM to **`380.2 MiB`** (dangerously close to `384 MiB` `G-15` cap), doubles startup (`46.6 s`), and imposes unacceptable desktop operational complexity (`2.75` maintenance score). |
| **4. `C1` (1 Central RabbitMQ + Virtual Hosts)** | `3.629` | PASS / **ONLINE_ONLY** / PASS | **NOT SELECTED (Central-Only)** | Best single-broker central multi-tenant isolation (`26/26` SEC, `2.88 s` `SIGKILL`, `1.39×` flood ratio), **but violates Local-First autonomy (`0/5` offline, `1,396.6 ms` local p95 on `Unstable WAN`, `1,320` central messages)**. Its remote vhost design is adopted cleanly inside `E1`. |
| **5. `D1` (1 Central NATS JetStream + Accounts + Taskiq)** | `3.616` | PASS / **ONLINE_ONLY** / PASS | **NOT SELECTED** | Lowest server RAM (`320.8 MiB`), fastest restart (`2.17 s`), and strongest cross-account isolation (`1.07×`), **but online-only (`0/5` offline, `1,384 ms` on `Unstable WAN`)**, introduces a second Python framework (`Taskiq`), and suffered `304.5 ms` remote p95, `3,332 ms` noisy-neighbor tail, and `FI-19` failure due to `taskiq-nats 0.7.0`'s missing `.nak()`. |
| **6. `V1` (1 Central Valkey `7.2.11` + Namespace & ACL)** | `3.585` | PASS / **ONLINE_ONLY** / PASS | **ADOPTED AS ENGINE FOR `B2`/`E1` (Not Single-Broker)** | Proved 100% functional & performance drop-in parity with Redis `7.2` (`26/26` SEC, `4.51 s` `SIGKILL`, `2.29 s` restart, BSD-3-Clause license), but as a single central broker it remains online-only (`0/5` offline, `1,363 ms` on `Unstable WAN`, shared OOM). |
| **7. `B3` (1 Central Redis + Namespace & ACL)** | `3.558` | PASS / **ONLINE_ONLY** / PASS | **NOT SELECTED** | Online-only (`0/5` offline), `1,059 ms` on `Unstable WAN`, shared OOM (`sibling_blocked = True`), plus Dramatiq `dispatch.lua:143` `+keys` and AOF `user default off` caveats. |
| **8. `B1` (1 Central Redis + Gateway Leasing)** | `3.538` | PASS / **ONLINE_ONLY** / PASS | **NOT SELECTED** | Simplest central topology (`42.4 MiB` client), but online-only (`0/5` offline), `981.1 ms` on `Unstable WAN`, single failure domain (`FI-01/02/08` impact both Local and Remote), and `1,320` central messages. |
| **9. `C0` (1 Central RabbitMQ single `/` vhost)** | `3.265` | PASS / **ONLINE_ONLY** / PASS | **REJECTED (Pareto-Dominated)** | Strictly Pareto-dominated across objectives: worst local latency (`465.1 ms` L2, `1,520.9 ms` WAN-250), high server RAM (`592.7 MiB`), and zero multi-tenant broker isolation. |

---

## 4. `.NET` Worker Interoperability Strategy

Because domain logic, the `TopologyJobEnvelope` (Draft 2020-12 JSON Schema, UTF-8, `<= 256 KiB`), and `TopologyJobResult` (with SHA-256 artifact hashes) are completely broker-independent:
- **In Phase 1 (`B2` on Valkey/Redis):** Future `.NET 10` compute workers can either consume from a dedicated `.NET`-typed queue via `StackExchange.Redis` using the exact JSON envelope contract (or via an authenticated Gateway worker lease API without coupling to Dramatiq internals).
- **In Phase 2/3 (`E1` on Remote RabbitMQ):** `.NET 10` remote workers connect directly to RabbitMQ `/remote` or `/remote/org-*` using the official `RabbitMQ.Client` (AMQP 0-9-1) consuming the exact same JSON `TopologyJobEnvelope` and writing idempotent results to PostgreSQL / Gateway with zero Python worker changes.

---

## 5. Mandatory Implementation Safeguards (Lessons From Section 6 Audit)

Any production implementation of this ADR in `infratwin-studio` **MUST** enforce all six verified safeguards:
1. **Lowercase Prefetch Env Var:** Always configure `dramatiq_queue_prefetch` (never uppercase `DRAMATIQ_PREFETCH`), using `2` for `interactive`, `1` for `cpu.heavy`, and `4` for `io`.
2. **Interactive Polling Cap:** Apply `TunablePollRedisBroker` (`TOPO_REDIS_MAX_POLL_MS=25`) exclusively on dedicated `interactive` Valkey/Redis worker pools to avoid Dramatiq's `1,000 ms` empty-queue polling backoff (`46.85 ms` vs `760.4 ms` p95).
3. **Corrected Maintenance Scale:** Set `maintenance_chance=100_000` (10% of `1,000,000`) and `heartbeat_timeout=5,000 ms` so dead workers are reclaimed natively in `< 10 s` instead of waiting for DB orphan reconciliation.
4. **Safe Redis/Valkey ACL + AOF:** Whenever ACLs are enabled alongside AOF + Dramatiq Lua scripts, configure `user default off ~* &* +@all` (blocking all `default` logins while permitting internal AOF `MULTI/EXEC` replay) and grant scoped `+keys` to Dramatiq service users.
5. **OS-Level CPU Cancellation & Memory Enforcement:** Execute heavy CPU simulations inside supervised worker child processes with real `SIGTERM/SIGKILL` termination (`50-74 ms` verified halt) and OS memory caps (`max_memory_mb`).
6. **Zero Silent Fallback (`G-13`):** Remote submission failures return explicit `HTTP 503`; Local execution never silently reroutes to Remote, and Remote never silently falls back to Local without explicit user action and authorization.

---

## 6. Explicit Prerequisites Before Modifying `infratwin-studio`

1. Explicit Project Owner approval of this ADR (`PROPOSED → ACCEPTED`) and of the prior messaging ADR.
2. Schema migration expanding `SimulationExecution` to the 9-state lifecycle + `SyncState`, adding `tenant_id`, `workspace_id`, `device_id`, `execution_target_requested/actual`, idempotency unique key, and transactional outbox tables.
3. Desktop packaging prototype validating native Windows Local Runtime startup (embedded Valkey/Redis service vs. managed container runtime vs. lightweight local fallback for non-containerized workstations).

---

## 7. Quantitative Re-Evaluation Triggers

Re-open this ADR and consider upgrading Remote Computing from **`B2 → E1`** (or re-benchmarking `D1`) if any of the following triggers occur:
- **Trigger 1 (Multi-Org Isolation):** InfraTwin Studio onboards `>= 5` independent enterprise organizations requiring strict broker-enforced per-tenant queue/connection/memory isolation without sharing a single Valkey/Redis ACL process.
- **Trigger 2 (`.NET` Remote Compute Fleet):** Production deployment of `.NET 10` remote simulation workers exceeds `25%` of remote job volume (where native AMQP 0-9-1 in `E1` eliminates Dramatiq-specific Lua wire coupling).
- **Trigger 3 (Remote Share Dominance):** Sustained Remote Computing share exceeds `60%` of total platform jobs across `>= 50` concurrent remote users and remote single-broker OOM/CPU contention pushes remote interactive p95 above `150 ms`.
- **Trigger 4 (Desktop Footprint Regression):** Packaged native Windows client runtime (Valkey + local worker pools + sync daemon) exceeds the `384 MiB` Minimal Desktop idle ceiling (`G-15`).
