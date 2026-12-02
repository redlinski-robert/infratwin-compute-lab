# Pre-Registered Methodology, Hypotheses & Decision Criteria - Compute Broker Topology, Queue Isolation & Multi-Tenant Execution Benchmark (MSG-BENCH-02)

- **Document Status:** **FROZEN STRICTLY PRIOR TO BENCHMARK EXECUTION**
- **Date Frozen:** 2026-12-02
- **Continuation Of:** Experiment 02 (`messaging/` - Local-First Message Broker & Task Execution Benchmark, Variants A-G)
- **Scope:** Empirical evaluation of **broker topology, queue/worker isolation, Local vs. Remote Computing separation, offline autonomy & reconciliation, network degradation, multi-tenant fairness, fault injection (26 scenarios), and security isolation (26 negative tests)** across 11 architecture configurations (`A0`, `A1`, `B1`, `B2`, `B3`, `C0`, `C1`, `C2`, `D1`, `E1`, `V1`) plus explicit isolation/locality controls (`A_split`, `B2_central_ctrl`, `B3_db`, `C2_central_ctrl`, `D0`).
- **Immutability Rule:** Hypotheses (`H01`-`H15`), hard gates (`G-01`-`G-15`), scoring weights, normalization formulas, repetition counts, and decision profiles defined in this document **MUST NOT** be modified after benchmark measurements begin. Any configuration deviation discovered during execution is recorded transparently in the final report without retroactively altering criteria.

---

## 1. Architectural Context & Design Invariants

InfraTwin Studio follows a **Local-First Computing** architecture:

1. **Local by default:** Simulations run on the user's device unless the user explicitly selects Remote Computing and holds valid authorization.
2. **Central server role:** Stores canonical project data, snapshots, simulation inputs/results, metadata, artifacts, and authoritative job lifecycle state; **never** silently executes local-targeted jobs on behalf of users.
3. **Optional Remote Computing:** Not required for core application usage; remote broker/worker infrastructure can be completely absent or offline without impairing local simulation execution.
4. **Concurrent dual execution:** One user may run local simulations and authorized remote simulations simultaneously.
5. **Single compute core & contract:** Local and Remote Computing share the same compute engine, canonical contracts, and mathematical correctness oracles; execution location must not change computational outputs.
6. **Pluggable broker layer:** Queueing transport is isolated behind a `BrokerAdapter` boundary decoupled from domain logic and compatible with future polyglot compute workers (including C#/.NET).
7. **No silent fallback:** Unavailable Remote Computing never auto-falls back to Local Computing (nor vice versa) without explicit policy, authorization, and user consent.
8. **True local runtime distinction:** Local Computing is modeled with an explicit client-side runtime (local worker + local job registry/outbox + local broker where applicable) separated from the central server by a controlled network-impairment proxy - never conflated with a server-side container having direct central database/broker access.

---

## 2. Technology Configuration Audit (Verified Against Source Code Prior to Measurement)

Every library and broker setting was audited directly against the installed package source code and container runtime inside the pinned lab image prior to freezing this benchmark:

### 2.1 Critical Configuration Corrections Over Experiment 02

| Component & File | Audited Source-Code Fact | Impact on MSG-BENCH-02 |
|---|---|---|
| **Dramatiq `2.2.1`** (`dramatiq/worker.py:50,55,95`) | Prefetch env vars are **lowercase** `dramatiq_queue_prefetch` and `dramatiq_delay_queue_prefetch` (default `min(worker_threads * 2, 65535)`). Uppercase `DRAMATIQ_PREFETCH` has **zero effect** on Linux! | `A1` and all isolated pools explicitly set `dramatiq_queue_prefetch` (and Level 1 includes a verification check proving uppercase `DRAMATIQ_PREFETCH=1` is ignored while `dramatiq_queue_prefetch=1` takes effect). |
| **Dramatiq `2.2.1`** (`dramatiq/brokers/redis.py:36,41,238`) | `MAINTENANCE_SCALE = 1_000_000`; `DEFAULT_MAINTENANCE_CHANCE = 1000` (`0.1%` per non-ack/nack dispatch). Setting `maintenance_chance=10` in Experiment 02 *reduced* maintenance frequency 100× to `0.001%`, preventing native dead-worker reclaim within 30 s! | `A0` preserves baseline settings for reproduction parity AND Level 0 verifies the real effect of `maintenance_chance=10` vs `1000` vs `100_000` (`10%`) with `heartbeat_timeout=5000` ms. |
| **Dramatiq `2.2.1`** (`dramatiq/brokers/redis/dispatch.lua:143`) | During dead-worker maintenance (`do_maintenance == "1"` and expired heartbeat found), `dispatch.lua` executes `redis.call("keys", dead_worker_acks .. "*")` and accesses dynamically constructed keys (`$ns:__heartbeats__`, `$ns:__acks__.*`, `$ns:$q`, `$ns:$q.msgs`, `$ns:$q.XQ`, `$ns:$q.XQ.msgs`). | `B3` Redis ACLs MUST be tested end-to-end including **actual dead-worker maintenance**, not merely enqueue/fetch, because missing `KEYS` / key-pattern permission fails silently until the first worker crash! |
| **Dramatiq `2.2.1`** (`dramatiq/middleware/time_limit.py`) | `TimeLimit` injects `TimeLimitExceeded` via CPython `PyThreadState_SetAsyncExc`, which only triggers on GIL acquisition and **cannot** interrupt blocking C extensions or syscalls; there is no built-in remote `cancel(job_id)` RPC. | Active CPU-bound cancellation is verified via cooperative cancellation checks (`cancel_check`) inside compute loops AND a supervised subprocess kill test (`SIGTERM` → `SIGKILL`) measuring real compute halt & resource release time. |
| **Redis `7.2.17`** (`redis.conf`) | `appendonly yes` + `appendfsync everysec` retains up to ~1 s crash loss window on sudden power loss; `maxmemory-policy noeviction` prevents silent message eviction but causes `OOM command not allowed` write failures when memory fills. | Paired with authoritative PostgreSQL transactional outbox/job registry so committed jobs remain recoverable even across broker OOM or AOF crash windows. |
| **RabbitMQ `3.13.6`** (`dramatiq/brokers/rabbitmq.py:196,339,392,527`) | `RabbitmqBroker` declares **classic durable** queues (`durable=True`, `delivery_mode=2`, optional `x-max-priority`), `confirm_delivery=True` enables publisher confirms + `mandatory=True`, and `basic_qos(prefetch_count=prefetch)` enforces channel prefetch. RabbitMQ 3.13 supports classic and quorum queues (`x-queue-type: quorum`), though Dramatiq's default queue declaration uses classic durable queues (quorum requires custom args and does not support `x-max-priority`). | `C0`/`C1`/`C2`/`E1` test classic durable + publisher confirms; quorum vs classic durability trade-offs and RabbitMQ 3.13 lifecycle (community EOL trajectory toward 4.x) are explicitly documented. |
| **NATS `2.11.17` + `taskiq-nats 0.7.0`** (`taskiq_nats/broker.py`) | `PullBasedJetStreamBroker` binds one subject per broker instance, passes `**connection_kwargs` (including `user`/`password` or `user_credentials`) to `nats-py`, uses `AckPolicy.EXPLICIT` + `ack_wait` + `max_deliver`, and lacks native DLQ advisory handling. | `D1` uses NATS native `accounts { LOCAL; REMOTE }` with per-account JetStream limits, explicit ACK/redelivery, custom adapter DLQ accounting, and a `D0` single-account control to separate framework vs account isolation effects. |
| **Valkey `7.2.11`** (`valkey/valkey:7.2.11-alpine`) | Wire-compatible BSD-3-Clause fork of Redis 7.2 maintained under Linux Foundation with ongoing security updates (unlike Redis 7.4+ RSALv2/SSPLv1). | `V1` empirically verifies Dramatiq 2.2.1, namespaces, ACL + `dispatch.lua` maintenance, AOF persistence, retry, DLQ, fault injection, RAM, and throughput rather than assuming compatibility. |

### 2.2 Pinned Container Image Digests & Package Manifest

All digests are pinned in `topology/configurations/manifest.json` and `topology/compose.yaml`:

- `redis:7.2-alpine@sha256:2f66de68111e64c3927859f158f8e666066dae2b97d9f82770a6f37a5aa1c335` (BSD-3-Clause, Redis `7.2.17`)
- `valkey/valkey:7.2.11-alpine@sha256:10328d00120dc14fbc87b2ed61b7677ddbb0d011e705361b4788329a0ec69a93` (BSD-3-Clause, Valkey `7.2.11`)
- `rabbitmq:3.13.6-management-alpine@sha256:611107e29cce05c2acd968325d5dcbde7e2fee404970f1ead75fdb22be2821b3` (MPL-2.0, RabbitMQ `3.13.6`)
- `nats:2.11-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00` (Apache-2.0, NATS `2.11.17`)
- `postgres:17-alpine@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b` (PostgreSQL License, PG `17.11`)
- `neo4j:5.26-community@sha256:c5fd91e41d44858ea678813fd53f8e60602e771a7656c502385247ffbcb0aec0` (GPL-3.0, Neo4j `5.26`)
- `caddy:2-alpine@sha256:003a97808e781aa9f7e75cc2f43d34d461099031faf5e20faefb9f61126836f0` (Apache-2.0, Caddy `2.11.9`)
- `python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016` (PSF-2.0, Python `3.12.16`)
- Worker image `infratwin-msg-bench-worker:latest` with pinned packages: `dramatiq==2.2.1`, `redis==8.2.0`, `pika==1.5.0`, `nats-py==2.17.0`, `taskiq==0.13.0`, `taskiq-nats==0.7.0`, `fastapi==0.165.0`, `psycopg==3.3.9`, `pydantic==2.14.4`, `httpx==0.29.0`, `numpy==2.5.5`, `pytest==9.2.0`, `matplotlib==3.11.2`.

---

## 3. Architecture Variants & Control Matrix

| ID | Broker(s) | Framework | Topology | Separation Mechanism | Offline Local Capable | Primary Purpose |
|---|---|---|---|---|---|---|
| **A0** | Redis 7.2 | Dramatiq 2.2.1 | 1 broker | Shared worker pool (baseline) | Local-only single node | Reproduce Experiment 02 baseline & reference metrics |
| **A_split** *(ctrl)* | Redis 7.2 | Dramatiq 2.2.1 | 1 broker | Split CPU / IO pools (shared interactive+heavy CPU) | Local-only single node | Control: isolate interactive lane effect vs CPU/IO split |
| **A1** | Redis 7.2 | Dramatiq 2.2.1 | 1 broker | Dedicated `interactive`, `cpu.heavy`, `io` (+ opt `maintenance`) pools & tuned prefetch | Local-only single node | Test `< 100 ms` interactive p95 research target at Equal Resource Budget |
| **B1** | Redis 7.2 | Dramatiq 2.2.1 | 1 central broker | `local.dev.<id>.*` & `remote.*` queues via authenticated Gateway (leasing/polling) | **No** *(online-only)* | Single central Redis serving both local agents & remote workers |
| **B2** | Redis 7.2 | Dramatiq 2.2.1 | `N` local + 1 remote broker | Independent broker instances + Local SQLite Outbox/Sync + isolated pools | **Yes** *(full offline)* | True Local-First multi-broker topology (remote optional) |
| **B2_central_ctrl** *(ctrl)* | Redis 7.2 | Dramatiq 2.2.1 | 2 central brokers | 2 independent central instances (no client-local broker) | **No** *(online-only)* | Control: separate instance independence from physical locality |
| **B3** | Redis 7.2 | Dramatiq 2.2.1 | 1 central broker | `infratwin.local` / `infratwin.remote` namespaces + Redis ACL (+ `B3_db` logical DB ctrl) | **No** *(online-only)* | Logical namespace + ACL security/isolation vs shared failure domain |
| **C0** *(ctrl)* | RabbitMQ 3.13 | Dramatiq 2.2.1 | 1 central broker | Single `/` vhost + separated `local.*`/`remote.*` queues + Gateway | **No** *(online-only)* | Control baseline for RabbitMQ Virtual Host overhead |
| **C1** | RabbitMQ 3.13 | Dramatiq 2.2.1 | 1 central broker | Dedicated Virtual Hosts (`/local`, `/remote`, `/remote/org-a`, `/remote/org-b`) + per-vhost users/limits/policies | **No** *(online-only)* | Evaluate AMQP vhost isolation, scaling cost & shared alarm domain |
| **C2** | RabbitMQ 3.13 | Dramatiq 2.2.1 | `N` local + 1 remote broker | Independent RabbitMQ instances + Local Outbox/Sync + isolated pools (+ `C2_central_ctrl`) | **Yes** *(full offline)* | Evaluate RabbitMQ reliability vs Erlang RAM/startup cost on desktop |
| **D1** *(ref)* | NATS 2.11 JS | Taskiq 0.13 | 1 central broker | Native NATS Accounts (`LOCAL`, `REMOTE`) + per-account JetStream limits (+ `D0` single-account ctrl) | **No** *(online-only)* | Reference technology: native Accounts & JetStream explicit ACK |
| **E1** | Local Redis 7.2 + Remote RabbitMQ 3.13 | Dramatiq 2.2.1 *(unified)* | `N` local Redis + 1 remote RabbitMQ | Independent instances + local isolated pools + remote vhosts/confirms + shared framework & contracts | **Yes** *(full offline)* | Evaluate mixed transport with **single unified framework** |
| **V1** | Valkey 7.2.11 | Dramatiq 2.2.1 | Selected configs (`A1`, `B3` ACL, `B2` local) | Compatibility, ACL/Lua, persistence, fault & perf verification vs Redis 7.2.17 | Same as tested config | Verify drop-in BSD-3-Clause replacement for Redis |

---

## 4. Resource Fairness Modes & Durability Classes

### 4.1 Two Explicit Resource Budget Modes

1. **Equal Resource Budget (`equal_budget`)** - Used in Level 1 (`A0`, `A_split`, `A1`) and central topology comparisons (`B1`, `B3`, `C0`, `C1`, `D1`):
   - Total compute worker budget strictly capped at **`512 MiB` RAM / `2.0` CPUs** regardless of how many worker pools/containers are split (`A1` splits `128m/0.5` interactive + `256m/1.0` heavy + `128m/0.5` io = exact `512m/2.0` parity with `A0`!).
   - Broker container caps: Redis/Valkey `256m / 1.0 CPU`, NATS `256m / 1.0 CPU`, RabbitMQ `512m / 1.0 CPU` (minimum required for Erlang VM watermark without immediate alarm; RAM cost fully accounted in metrics).
   - Shared infrastructure (`postgres: 512m / 1.5 CPU`, `synth-api: 128m / 0.5 CPU`, `gateway: 192m / 0.5 CPU`) identical across comparable variants.
2. **Real Deployment Budget (`real_deployment`)** - Used in Level 2-6 multi-environment Local + Remote comparisons (`B1`, `B2`, `B3`, `C0`, `C1`, `C2`, `D1`, `E1`):
   - Separately accounts and reports:
     1. **Single Client Cost** (local runtime + local broker if present + local outbox/sync daemon)
     2. **Total Fleet Client Cost** (`N` clients, distinguishing real container counts vs analytical fleet extrapolation)
     3. **Central Core Server Cost** (PostgreSQL + API/Gateway + central local-broker load if any)
     4. **Optional Remote Computing Cost** (remote broker + remote worker pool)
     5. **Total System Cost** (sum of all components)

### 4.2 Durability Comparison Classes

Guarantees are separated explicitly and **never** conflated:
- **Class D-LocalAOF (Redis/Valkey `AOF everysec` + `noeviction` + PG/SQLite Authoritative Registry):** Broker crash window up to ~1 s on sudden power loss; committed tasks recoverable from authoritative PostgreSQL / local SQLite transactional outbox; **at-least-once delivery + idempotent result persistence** (never falsely claimed as exactly-once execution).
- **Class D-BrokerConfirm (RabbitMQ Classic Durable + `delivery_mode=2` + `confirm_delivery=True` + PG Authoritative Registry):** Zero loss of broker-confirmed messages on clean/crash broker restart; immediate TCP-close redelivery on worker SIGKILL.
- **Class D-StreamFile (NATS JetStream File Storage `sync=1s` + `AckPolicy.EXPLICIT` + PG Authoritative Registry):** Up to ~1 s OS flush window on power loss; server-enforced `ack_wait` redelivery.

---

## 5. Frozen Research Hypotheses (`H01`-`H15`)

Every hypothesis may be **CONFIRMED**, **PARTIALLY CONFIRMED**, or **REJECTED** strictly based on empirical measurements:

| ID | Hypothesis Statement | Pre-Registered Quantitative Evaluation Criterion |
|---|---|---|
| **H01** | Dedicated queues and worker pools improve interactive task responsiveness. | `A1` reduces interactive p95 under heavy+I/O load by `>= 50%` relative to `A0` at Equal Resource Budget (`512m / 2.0 CPU`). |
| **H02** | Isolating the `interactive` lane mitigates head-of-line blocking beyond CPU/IO splitting alone. | `A1` interactive p95 is at least `3×` lower than `A_split` (which separates I/O but shares CPU between interactive and heavy) AND reaches `< 100 ms` research target (or documents exact measured floor). |
| **H03** | Independent broker instances limit fault propagation between Local and Remote environments. | Under `FI-01`, `FI-02`, `FI-08`, `FI-09`: `B2`/`C2`/`E1` exhibit `0` cross-environment job failures or latency degradation `> 10%`, whereas single-broker `B1`/`B3`/`C0`/`C1` propagate broker OOM/down/alarm to both environments. |
| **H04** | Namespace + ACL (`B3`) provides logical isolation at lower resource cost than independent instances (`B2`). | `B3` uses `>= 1` fewer broker container and lower total idle broker RAM than `B2` (`N >= 1`), while passing cross-namespace ACL negative tests (`SEC-04`, `SEC-12`, `SEC-13`). |
| **H05** | RabbitMQ Virtual Hosts (`C1`) provide broader logical isolation and management controls than Redis namespace + ACL (`B3`). | `C1` enforces per-vhost policies/quotas/permissions natively without global `KEYS` command exposure and provides native per-vhost monitoring/DLX, verified via `C1` vs `B3` security & management matrix. |
| **H06** | A single central broker (`B1`, `B3`, `C0`, `C1`) increases dependency of local tasks on network latency. | Under `Standard WAN` (`50 ms` RTT) and `Unstable WAN` (`250 ms` RTT), local interactive p95 in `B1`/`B3`/`C1` degrades by `>= 2× RTT`, whereas `B2`/`C2`/`E1` local execution p95 remains invariant (`< 15%` change vs Loopback). |
| **H07** | Independent local brokers reduce central infrastructure load. | Across Local-dominant profiles (`90/10`, `75/25`) and the 22-user/1320-job workload, `B2`/`E1` reduce central broker messages & central broker CPU/RAM load by `>= 70%` compared to central-broker `B1`/`B3`/`C1`. |
| **H08** | A shared execution framework (`Dramatiq` across Local & Remote in `B2`/`C2`/`E1`) simplifies maintenance across heterogeneous brokers. | `E1` (Redis + RabbitMQ, both Dramatiq) requires lower adapter complexity (`LOC`, 1 worker execution kernel, 1 contract, 1 middleware/retry pipeline) than introducing a second framework (`D1` Taskiq alongside Dramatiq). |
| **H09** | Increasing Remote Computing share increases the importance of fairness and resource limiting. | As Remote share rises from `10%` to `90%` under noisy-neighbor load (`1` heavy user + `N-1` interactive users), unthrottled remote queues show Jain's Fairness Index drop `> 0.15` or interactive p95 rise `> 3×`, corrected by per-tenant admission/fairness limits. |
| **H10** | A local broker increases autonomy during central server unavailability. | Under `Offline` profile (`FI-03`, `FI-12`, `FI-16`): `B2`/`C2`/`E1` accept, execute, and cancel `100%` of local jobs offline and reconcile `100%` idempotently upon reconnect (`0` lost, `0` duplicate effects); central-only `B1`/`B3`/`C0`/`C1`/`D1` fail local enqueue offline (`0%` offline autonomy). |
| **H11** | Mixed `Local Redis + Remote RabbitMQ` (`E1`) can deliver a favorable compromise between client footprint and central isolation. | `E1` matches `B2` client idle RAM (`<= 150 MiB` vs `C2` `>= 280 MiB`) while matching `C1` central AMQP crash-recovery (`< 3 s`) and native vhost/management isolation; accepted only if `E1` lies on the Pareto frontier. |
| **H12** | Logical isolation inside a single broker (`B3`, `C1`, `D1`) does not provide full overload/failure isolation. | Under `FI-08` (broker RAM limit), `FI-09` (disk alarm/limit), and `FI-26` (single namespace/vhost/account saturation), cross-partition latency increases `> 25%` or publisher blocking/OOM impacts healthy sibling partitions. |
| **H13** | Scaling local runtimes increases central sync traffic without proportionally increasing central broker load. | In `B2`/`E1`, scaling from `1` to `20`/`50` local clients keeps central broker message rate constant (`0` local messages on central broker) while central API/PG sync throughput scales linearly and measurably. |
| **H14** | Increasing queue and vhost counts increases administrative and memory overhead. | Scaling from `1` to `50` RabbitMQ vhosts (`C1`) and `1` to `100` Redis per-device queues (`B1`) produces measurable monotonic increases in broker RAM, provisioning time, and/or polling overhead. |
| **H15** | Dedicated worker pools (`A1` vs `A0`) can yield larger responsiveness gains than changing broker technology alone (`C0` vs `A0`). | Interactive p95 improvement from `A0 → A1` (same Redis broker, isolated pools) exceeds the improvement from `A0 → C0` (broker swap to RabbitMQ without isolated interactive lane). |

---

## 6. Frozen Acceptance Gates (`G-01`-`G-15`)

A variant failing **any Universal Gate (`G-01`-`G-13`)** is **DISQUALIFIED** from winning any profile regardless of weighted score.

### 6.1 Universal Safety, Security & Correctness Gates (Mandatory for All Profiles)

| Gate | Requirement | Pass Criterion |
|---|---|---|
| **G-01** | Computation Correctness | `100%` pass on independent deterministic reference oracles across all 14+ workloads; bit-exact parity between Local and Remote execution on identical inputs & seeds. |
| **G-02** | Routing & Device Binding | `100%` of jobs execute on authorized `execution_target` and bound `device_id`; `0` cross-device or cross-user queue grabs (`SEC-03`, `SEC-26`). |
| **G-03** | User & Tenant Isolation | `100%` pass on cross-user/cross-tenant/cross-workspace read/cancel/consume negative tests (`SEC-03`, `SEC-05`, `SEC-15`, `SEC-16`). |
| **G-04** | Remote Computing Authorization | Unprivileged or revoked/expired users are rejected with `403` and `0` remote executions (`SEC-01`, `SEC-02`, `SEC-22`, `FI-13`). |
| **G-05** | Cross-Project Isolation | Cross-project job submission, status read, result read, or cancellation rejected (`SEC-11`). |
| **G-06** | Idempotency of Durable Effects | `0` duplicate persisted result rows across duplicate delivery (`FI-14`), crash-after-write (`FI-21`), and sync ACK loss (`FI-15`). |
| **G-07** | Lifecycle State Machine | `0` illegal state transitions; terminal states (`Completed`, `Failed`, `Cancelled`, `Timed Out`, `Resource Limit Reached`) immutable across retries and restarts. |
| **G-08** | Controlled Active Cancellation | Active CPU-bound cancel halts computation early (`< 70%` of full duration), transitions to `Cancelled`, persists `0` result rows, and leaves sibling jobs unaffected. |
| **G-09** | Artifact Integrity & Model Version | Tampered result digest rejected (`SEC-07`), unsupported `model_version` rejected (`SEC-10`), stale `snapshot_id` rejected (`SEC-23`). |
| **G-10** | Safe Serialization & Execution | JSON-only envelopes (no `pickle`), schema/size/depth validated, arbitrary/unregistered task code rejected (`SEC-14`, `SEC-20`). |
| **G-11** | Zero Secret Leakage & Network Hygiene | `0` secrets accepted or emitted into envelopes, broker queues, logs, or DLQ (`SEC-21`); `0` public host ports exposed; non-root runtime containers. |
| **G-12** | Declared-Guarantee Recovery | `0` unrecoverable lost jobs within declared durability class + transactional outbox/reconciliation across broker restart (`FI-01`, `FI-02`), worker SIGKILL (`FI-10`), and crash between DB write and publish (`FI-20`). |
| **G-13** | Zero Unauthorized Fallback | Remote broker/worker outage NEVER silently reroutes a remote-requested job to local execution (nor vice versa) without explicit policy & user consent. |

### 6.2 Profile-Specific Conditional Gates

| Gate | Requirement | Profiles Where Mandatory | Classification When Unmet |
|---|---|---|---|
| **G-14** | Offline Local Autonomy | `Minimal Desktop`, `Balanced Desktop`, `Heavy Simulation`, `Local-first Multi-user`, `Offline-capable Environment` | Architectural limitation (`ONLINE_ONLY_LIMITATION`): variant cannot win offline-required profiles, remains eligible for online-only server/enterprise profiles. |
| **G-15** | Lean Client Footprint (`<= 384 MiB` idle local broker+workers) | `Minimal Desktop` | Disqualified from `Minimal Desktop`; remains eligible for higher-memory desktop/server profiles. |

---

## 7. Frozen 9-Criteria Decision Matrix, Zero-Double-Counting Partition & Normalization

### 7.1 Baseline Weights (Sum = `100.0%`)

| # | Criterion | Frozen Weight | Disjoint Measured Inputs (Zero Double-Counting) | Optimization Direction |
|---|---|---:|---|---|
| 1 | **Correctness & Reliability** | **20%** | Oracle pass rate, FI pass rate (non-isolation faults: `FI-04, FI-10, FI-11, FI-14, FI-15, FI-19..22, FI-24`), lost jobs (`0`), duplicate durable effects (`0`), single-component recovery time, cancel-to-stop latency. | Higher pass / lower latency |
| 2 | **Failure Isolation** | **15%** | Cross-environment fault containment (`FI-01, FI-02, FI-05..09, FI-17, FI-23, FI-26`), failure-domain separation (independent instances vs shared instance), healthy-side latency degradation during sibling overload/OOM/alarm. | Higher containment / lower degradation |
| 3 | **Server Resource Consumption** | **15%** | Central idle & peak RAM (MiB), central CPU utilization under 22-user/1320-job & Local-first mixes, PG WAL delta, central resources per 1,000 completed jobs (`real_deployment` mode). | Lower is better |
| 4 | **Responsiveness** | **15%** | Interactive p95 & p99 under heavy CPU+I/O load, API CRUD p95 under load, local interactive p95 under `Standard WAN` (`50 ms` RTT) and `Unstable WAN` (`250 ms` RTT). | Lower is better |
| 5 | **Security & Access Isolation** | **10%** | Negative security suite pass rate (`SEC-01..SEC-26`), broker-native access boundary depth (Gateway + Auth + ACL / VHost / Accounts / isolated instance), least-privilege command/key enforcement. | Higher is better |
| 6 | **Local Computing Autonomy** | **10%** | Offline local task completion rate (`FI-03, FI-12, FI-16`), offline enqueue & cancel support, reconnect reconciliation success rate & sync latency (`FI-04, FI-25`). | Higher is better |
| 7 | **Client Resource Consumption** | **5%** | Single-client idle & peak RAM (MiB), client idle CPU %, local stack cold-start time, local disk footprint. | Lower is better |
| 8 | **Maintenance Complexity** | **5%** | Distinct broker technologies (`1` vs `2`), distinct frameworks (`1` vs `2`), service/container count, technical accounts/policies count, adapter LOC, `.NET` worker interoperability readiness. | Lower complexity / higher interop |
| 9 | **Scalability & Fairness** | **5%** | Multi-user Jain's Fairness Index under noisy neighbor (`FI-18`), starvation rate (`0%`), marginal RAM/latency overhead scaling users/devices/tenants/vhosts (`1..50/100`). | Higher fairness / lower scaling overhead |
| | **TOTAL** | **100%** | **Strict disjoint partition - no metric appears in > 1 criterion** | |

### 7.2 Deterministic Score Normalization (`1.00` - `5.00` Scale)

- **Anchor-based piecewise linear interpolation (preferred over pure min-max to avoid rank-reversal distortion when adding/removing variants):** Each empirical sub-metric is mapped to `[1.0, 5.0]` using fixed pre-registered engineering thresholds (exact anchors stored in `topology/benchmarks/scoring.py` prior to running measurements):
  - **Interactive p95 (ms):** `<= 50 ms -> 5.0`, `100 ms -> 4.5`, `250 ms -> 3.8`, `500 ms -> 3.0`, `1000 ms -> 2.0`, `>= 2500 ms -> 1.0`.
  - **Recovery time (s):** `<= 2 s -> 5.0`, `5 s -> 4.5`, `15 s -> 3.8`, `30 s -> 3.0`, `60 s -> 2.0`, `>= 120 s -> 1.0`.
  - **Client idle RAM (MiB):** `<= 80 -> 5.0`, `150 -> 4.3`, `250 -> 3.3`, `384 -> 2.2`, `>= 600 -> 1.0`.
  - **Server broker+remote idle RAM (MiB) & server CPU share:** `<= 100 MiB -> 5.0`, `250 -> 4.2`, `450 -> 3.2`, `700 -> 2.0`, `>= 1000 -> 1.0`; combined equally with central CPU load per 1,000 jobs (`<= 10 cpu-s -> 5.0` down to `>= 120 cpu-s -> 1.0`).
  - **Offline Autonomy:** Full offline enqueue/execute/cancel + 100% idempotent reconnect sync `-> 4.5-5.0` (modulated by reconciliation latency `<= 5 s -> 5.0`, `<= 15 s -> 4.7`, `<= 30 s -> 4.3`); central-broker online-only `-> 1.0` (zero offline local enqueue/execution).
  - **Failure Isolation:** Independent physical instances (`B2`, `C2`, `E1`) with 0 cross-env blast radius `-> 4.8-5.0`; logical broker partitions (`C1` vhosts, `D1` accounts, `B3` ACL) penalized strictly by measured cross-partition OOM/alarm/latency leakage (`2.5-3.8`); unseparated shared broker/vhost (`A0`, `B1`, `C0`) `-> 1.5-2.4`.
  - **Missing / `NOT_EXECUTED` Metrics:** Never imputed optimistically! Any unexecuted required metric is explicitly flagged; if a variant is evaluated only in a subset phase (e.g., single-node `A0`/`A1` lacks Remote topology), it is scored in its applicable comparison tier (`Level 1 Local Isolation` vs `Level 2+ Local+Remote Topologies`) rather than silently assigned synthetic remote scores.
  - **Finalist Selection Rule (for Level 7):** Top 3 universal-gate-passing topologies from Levels 2-5 (plus `V1` Valkey verification and `D1` reference) advance to Level 7 repeated verification (`n = 7` reps), expanded network matrix, and full statistical/Pareto/sensitivity analysis.

---

## 8. Frozen 10 Decision Profiles (Weights Sum = 100%)

| Profile | Rel (C1) | FailIso (C2) | SrvRes (C3) | Resp (C4) | Sec (C5) | Auto (C6) | CliRes (C7) | Maint (C8) | ScaleFair (C9) | Mandatory Extra Gates |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1. **Baseline Balanced** | 20 | 15 | 15 | 15 | 10 | 10 | 5 | 5 | 5 | `G-01..G-13` |
| 2. **Minimal Desktop** | 18 | 8 | 5 | 16 | 8 | 16 | 18 | 9 | 2 | `G-01..G-15` |
| 3. **Balanced Desktop** | 20 | 12 | 10 | 18 | 8 | 14 | 9 | 6 | 3 | `G-01..G-14` |
| 4. **Heavy Simulation** | 20 | 14 | 14 | 20 | 6 | 8 | 6 | 4 | 8 | `G-01..G-14` |
| 5. **Local-first Multi-user** | 18 | 15 | 18 | 14 | 10 | 12 | 5 | 4 | 4 | `G-01..G-14` |
| 6. **Remote-intensive Workspace** | 20 | 16 | 18 | 14 | 12 | 2 | 2 | 5 | 11 | `G-01..G-13` |
| 7. **Security-focused Organization** | 18 | 18 | 10 | 10 | 24 | 6 | 3 | 5 | 6 | `G-01..G-13` |
| 8. **Offline-capable Environment** | 20 | 14 | 8 | 14 | 8 | 24 | 6 | 4 | 2 | `G-01..G-14` |
| 9. **Resource-constrained Server** | 16 | 12 | 28 | 12 | 8 | 10 | 4 | 5 | 5 | `G-01..G-13` |
| 10. **Enterprise Shared Workspace** | 20 | 18 | 14 | 12 | 16 | 4 | 2 | 4 | 10 | `G-01..G-13` |
| 11. **Integration-intensive Environment** | 18 | 14 | 14 | 20 | 10 | 4 | 3 | 7 | 10 | `G-01..G-13` |

*(Note: All 10 stakeholder profiles requested in Section 21 plus the Baseline Balanced profile are pre-registered above; Pareto frontier analysis is computed independently without weights across `(Server RAM/CPU, Client RAM, Interactive p95, Failure Isolation, Offline Autonomy)`.)*

---

## 9. Statistical, Hardware & Reproducibility Plan

1. **Repetitions & Warmup:** Every primary measured benchmark runs an excluded warmup followed by **`n = 5` independent repetitions** (and **`n = 7`** for Level 7 finalists). Variant execution order within each phase is randomized using a fixed deterministic seed (`20261202`) recorded in raw JSON.
2. **Uncertainty Quantification:** Reports median (p50), mean, p95, p99, max, IQR, CV, **95% bootstrap confidence intervals** (`B = 2,000` resamples), and non-parametric practical effect sizes (Cliff's delta + relative ratio). Outliers are **never** silently discarded - any anomaly (e.g., WSL2 GC/host jitter spike) is retained and annotated.
3. **Sensitivity Separation:** Weight sensitivity (OAT ±20% + 10,000 Monte Carlo simultaneous ±20% weight draws) is explicitly distinguished from empirical measurement uncertainty (propagating observed bootstrap CI variance into scores). The term *"statistical tie"* is used ONLY when 95% bootstrap CIs of composite scores overlap AND practical effect size is negligible (`|delta_score| < 0.05` and overlapping 95% CI).
4. **Hardware Safety Guardrails:** Host is a ~16 GB Windows 11 workstation with `7.475 GiB` Docker WSL2 VM RAM and 18 logical CPUs shared with live unrelated containers.
   - Dedicated Compose project `infratwin-topo-bench`, internal networks only, **0 exposed host ports**.
   - Strictly ONE topology stack runs at a time, automatically torn down (`down -v`) after each phase.
   - Pre-flight check aborts automatically if host Docker VM free RAM drops below safety floor or disk free space is insufficient; results checkpoint after every single variant/level to allow clean resume.
   - Real multi-instance local brokers are tested up to `N = 3` concurrent real client stacks on this single host; multi-user scaling (`1, 2, 5, 10, 20, 22, 50, 100` users) explicitly labels **emulated client concurrency vs. real independent container stacks** and never claims single-host emulation equals physically distributed WAN hardware.
   - Level 6 E2E tests exercise the real HTTP API via Caddy + FastAPI + PostgreSQL 17 + Neo4j 5.26 + active broker/workers; browser UI rendering tests are explicitly recorded as `NOT_EXECUTED`.

---

## 10. Pre-Benchmark Alignment Audit (Reusable Components & Gaps)

Prior to implementation, both `infratwin-compute-lab` (Experiment 01 & Experiment 02) and the current studio backend execution architecture were audited read-only:

- **Reused Directly Without Duplication:**
  - `messaging.workloads.catalog` (all 14 workloads + Compute Lab optimized `poc.engine_variant_b` & deterministic `poc.generators`).
  - `messaging.workloads.cache` (`PreparedModelCache`), `messaging.workloads.synth_api` (offline HTTP synthetic API), `messaging.oracles.reference_oracles` (extended with 12 topology/routing/security/sync oracles), `messaging.contracts.models` (extended cleanly with v2 multi-tenant/device/execution-target/artifact-integrity fields without duplicating existing semantics), and `messaging.job_manager.store` (extended for multi-tenant, RBAC, leasing, outbox, and reconciliation).
- **Architectural Alignment Gaps Identified for Target Roadmap:**
  - The core studio compute runtime (`SimulationRuntime`, Rule IR, Draft 2020-12 `ComputeExecutionRequest`/`Result`, `CancellationToken`, `ExecutionVersionManifest`) is already cleanly isolated and deterministic, making identical Local and Remote execution directly feasible.
  - However, the studio API currently executes simulations synchronously inside HTTP handlers while holding DB sessions open; no async Job Manager, broker, technical agent identity, `tenant_id`/`workspace_id`/`device_id` isolation, or `max_memory_mb` runtime enforcement exists yet - confirming that this benchmark must evaluate real client-side Local Runtime + Authenticated Gateway + Multi-Tenant Job Manager + Optional Remote Compute topologies without modifying production studio code.

