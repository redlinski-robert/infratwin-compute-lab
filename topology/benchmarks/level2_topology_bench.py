"""Level 2 Benchmark: Broker Topology Comparison (B1, B2, B2_central_ctrl, B3, B3_db, C0, C1, C2, C2_central_ctrl, D0, D1, E1, V1).

Executes identical Local + Remote mixed workloads (n=5 warm repetitions after warmup) with:
- Local vs Remote mathematical parity oracle (bit-exact digests on identical seeds)
- Device binding, routing, artifact SHA-256, idempotency, state-machine & no-fallback oracles
- Interactive Local p50/p95/p99 and Interactive Remote p50/p95/p99 under concurrent heavy load
- Queue/device scaling benchmark (1..100 Redis per-device queues for B1; 1..50 RabbitMQ vhosts for C1)
- B3 logical DB auxiliary control comparison (`DB 0` local vs `DB 1` remote)
- Separate accounting of local execution latency vs sync-to-central latency
"""
from __future__ import annotations

import json
import os
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import redis

from messaging.contracts.models import JobStatus
from topology.adapters.broker_adapters import (
    DramatiqRabbitmqTopoAdapter,
    DramatiqRedisTopoAdapter,
    LocalAutonomousAdapter,
    TaskiqNatsTopoAdapter,
)
from topology.adapters.local_agent_daemon import run_sync_once
from topology.adapters.rabbitmq_bootstrap import benchmark_vhost_scaling
from topology.benchmarks.stats_utils import summarize_samples
from topology.contracts import (
    AuthPrincipal,
    ExecutionTarget,
    TopologyJobEnvelope,
    issue_bearer_token,
    resolve_topology_queue,
)
from topology.oracles.topology_oracles import (
    verify_artifact_integrity_oracle,
    verify_compute_parity_oracle,
    verify_device_binding_oracle,
    verify_idempotency_oracle,
    verify_no_unauthorized_fallback_oracle,
    verify_state_machine_oracle,
    verify_sync_oracle,
)
from topology.store import LocalRuntimeStore, TopologyJobManager


def _user_token(user_id: str = "user-01", device_id: str = "dev-01") -> str:
    p = AuthPrincipal(
        principal_type="user",
        user_id=user_id,
        tenant_id="org-a",
        workspace_id="ws-org-a-main",
        device_id=device_id,
        allowed_projects=["proj-org-a-001", "proj-bench-001"],
        permissions=["local_compute:execute", "remote_compute:execute"],
        max_concurrent_jobs=128,
        max_org_concurrent_jobs=256,
    )
    return issue_bearer_token(p)


def benchmark_redis_device_queue_scaling(
    redis_url: str,
    counts: tuple[int, ...] = (1, 5, 10, 20, 50, 100),
) -> list[dict[str, Any]]:
    """Measure Redis RAM & polling overhead for 1..100 per-device queues (Section 4 B1)."""
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    out = []
    for n in counts:
        t0 = time.perf_counter()
        pipe = r.pipeline()
        for i in range(n):
            for lane in ("interactive", "cpu.heavy", "io"):
                k = f"scale_b1:local.dev.dev-{i:03d}.{lane}"
                pipe.rpush(k, f"msg-{i}")
                pipe.hset(f"{k}.msgs", f"msg-{i}", '{"job_id":"probe"}')
        pipe.execute()
        setup_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        # Simulate agent polling sweep across all N device queues
        tp = time.perf_counter()
        pipe2 = r.pipeline()
        for i in range(n):
            pipe2.llen(f"scale_b1:local.dev.dev-{i:03d}.interactive")
        pipe2.execute()
        poll_ms = round((time.perf_counter() - tp) * 1000.0, 2)
        mem = r.info("memory")
        out.append(
            {
                "device_count": n,
                "queues_created": n * 3,
                "setup_ms": setup_ms,
                "poll_sweep_ms": poll_ms,
                "redis_used_memory_mib": round(int(mem.get("used_memory", 0)) / (1024 * 1024), 3),
            }
        )
    # Clean up
    for k in r.scan_iter("scale_b1:*"):
        r.delete(k)
    r.close()
    return out


def benchmark_redis_logical_db_control(redis_host: str = "redis-central", password: str = "toporedis") -> dict[str, Any]:
    """Auxiliary control B3_db: separate logical DBs (DB 0 local vs DB 1 remote) - confirms isolation is NOT a security boundary."""
    r0 = redis.Redis(host=redis_host, port=6379, db=0, password=password, decode_responses=True)
    r1 = redis.Redis(host=redis_host, port=6379, db=1, password=password, decode_responses=True)
    r0.set("b3db:key", "local_val")
    r1.set("b3db:key", "remote_val")
    distinct_keyspaces = (r0.get("b3db:key") == "local_val") and (r1.get("b3db:key") == "remote_val")
    # Demonstrate that same password can SELECT DB 1 (NOT a security boundary!)
    can_select_other_db = False
    try:
        r0.select(1)
        can_select_other_db = (r0.get("b3db:key") == "remote_val")
    except Exception:
        can_select_other_db = False
    r0.select(0)
    r0.delete("b3db:key")
    r1.delete("b3db:key")
    r0.close()
    r1.close()
    return {
        "distinct_logical_keyspaces": distinct_keyspaces,
        "cross_db_select_possible_with_same_auth": can_select_other_db,
        "security_boundary_status": "NOT_A_SECURITY_BOUNDARY (Redis logical DBs share auth, CPU, RAM, AOF & failure domain)",
    }


def run_level2_topology(
    variant: str,
    out_path: Path,
    *,
    remote_broker_type: str,
    remote_broker_url: str,
    remote_namespace: str = "dramatiq",
    autonomous_local: bool = False,
    local_broker_type: str = "redis",
    local_broker_url: str = "redis://:toporedis@redis-local-1:6379/0",
    local_db_path: str = "/local1/local_runtime.sqlite",
    gateway_url: str = "http://net-proxy:18000",
    routing_style: str = "local_remote",
    reps: int = 5,
    extra_scaling: str = "none",  # none | redis_queues | rabbitmq_vhosts | redis_logical_db
) -> dict[str, Any]:
    jm = TopologyJobManager(min_size=2, max_size=10)
    jm.ensure_schema()
    jm.reset_tables()

    # Reset proxy to loopback for baseline topology measurement
    with httpx.Client(timeout=5.0) as c:
        c.post("http://net-proxy:8474/profile", json={"profile": "loopback", "reset_stats": True})

    if remote_broker_type == "rabbitmq":
        remote_adapter: Any = DramatiqRabbitmqTopoAdapter(jm, amqp_url=remote_broker_url, variant_id=variant)
    elif remote_broker_type == "nats":
        remote_adapter = TaskiqNatsTopoAdapter(
            jm,
            nats_url=remote_broker_url,
            user=os.environ.get("TOPO_NATS_REMOTE_USER", ""),
            password=os.environ.get("TOPO_NATS_REMOTE_PASS", ""),
            stream_name=os.environ.get("TOPO_NATS_REMOTE_STREAM", "TOPO_REMOTE_JS"),
            subject_prefix=os.environ.get("TOPO_NATS_REMOTE_PREFIX", "topo.remote"),
            variant_id=variant,
        )
    else:
        remote_adapter = DramatiqRedisTopoAdapter(jm, redis_url=remote_broker_url, namespace=remote_namespace, variant_id=variant)

    local_store = LocalRuntimeStore(local_db_path) if autonomous_local else None
    local_adapter = None
    if autonomous_local and local_store is not None:
        local_store.reset()
        if local_broker_type == "rabbitmq":
            lb: Any = DramatiqRabbitmqTopoAdapter(None, amqp_url=local_broker_url, mgmt_url="http://rabbitmq-local-1:15672/api", variant_id=variant)
        else:
            lb = DramatiqRedisTopoAdapter(None, redis_url=local_broker_url, namespace="dramatiq", variant_id=variant)
        local_adapter = LocalAutonomousAdapter(local_store, lb, variant_id=variant)

    tok = _user_token("user-01", "dev-01")
    hdrs = {"Authorization": f"Bearer {tok}"}

    out: dict[str, Any] = {
        "variant": variant,
        "autonomous_local": autonomous_local,
        "remote_broker_type": remote_broker_type,
        "local_broker_type": local_broker_type if autonomous_local else "central_gateway_lease",
        "reps": reps,
        "pg_before": jm.pg_diagnostics(),
        "benchmarks": {},
    }

    try:
        # 0. Excluded warmup
        q_ri, wc_ri, _ = resolve_topology_queue("quick_analysis", execution_target=ExecutionTarget.REMOTE, routing_style=routing_style)
        w_rem = TopologyJobEnvelope.make("quick_analysis", execution_target=ExecutionTarget.REMOTE, queue=q_ri, workload_class=wc_ri)
        remote_adapter.publish(w_rem)
        jm.wait_for_jobs([w_rem.job_id], timeout_s=30.0)
        if autonomous_local and local_adapter and local_store:
            w_loc = TopologyJobEnvelope.make("quick_analysis", device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue="interactive")
            local_adapter.publish(w_loc)
            local_store.wait_for_local_jobs([w_loc.job_id], timeout_s=30.0)
        else:
            with httpx.Client(base_url=gateway_url, timeout=10.0) as c:
                rw = c.post("/api/v1/jobs", headers=hdrs, json={"job_type": "quick_analysis", "execution_target": "local", "device_id": "dev-01"})
                if rw.status_code == 202:
                    jm.wait_for_jobs([rw.json()["job_id"]], timeout_s=30.0)

        # 1. Local vs Remote Mathematical Parity Oracle Verification (identical seeds on 6 core workloads!)
        jm.reset_tables()
        if local_store:
            local_store.reset()
        parity_specs = [
            ("quick_analysis", {"n_nodes": 200, "seed": 42}),
            ("graph_analysis", {"n_nodes": 1200, "seed": 42}),
            ("failure_propagation", {"n_nodes": 1200, "seed": 42}),
            ("discrete_event_sim", {"n_events": 8000, "n_nodes": 300, "seed": 101}),
            ("rule_evaluation", {"n_components": 600, "n_rules": 40}),
            ("population_simulation", {"total_population": 500_000, "n_cohorts": 16, "steps": 8}),
        ]
        all_envs: list[TopologyJobEnvelope] = []
        pairs: list[tuple[str, str]] = []
        local_ids: list[str] = []
        remote_ids: list[str] = []

        for jtype, params in parity_specs:
            qr, wcr, _ = resolve_topology_queue(jtype, execution_target=ExecutionTarget.REMOTE, routing_style=routing_style)
            re_env = TopologyJobEnvelope.make(jtype, execution_target=ExecutionTarget.REMOTE, queue=qr, workload_class=wcr, execution_parameters=params)
            remote_adapter.publish(re_env)
            all_envs.append(re_env)
            remote_ids.append(re_env.job_id)

            if autonomous_local and local_adapter and local_store:
                ql, wcl, _ = resolve_topology_queue(jtype, execution_target=ExecutionTarget.LOCAL, routing_style="isolated")
                le_env = TopologyJobEnvelope.make(jtype, device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue=ql, workload_class=wcl, execution_parameters=params)
                local_adapter.publish(le_env)
                all_envs.append(le_env)
                local_ids.append(le_env.job_id)
                pairs.append((le_env.job_id, re_env.job_id))
            else:
                with httpx.Client(base_url=gateway_url, timeout=15.0) as c:
                    rl = c.post("/api/v1/jobs", headers=hdrs, json={"job_type": jtype, "execution_target": "local", "device_id": "dev-01", "execution_parameters": params})
                    rl.raise_for_status()
                    ljid = rl.json()["job_id"]
                le_row = jm.get_job(ljid)
                le_env = TopologyJobEnvelope.model_validate(le_row["envelope_json"])
                all_envs.append(le_env)
                local_ids.append(ljid)
                pairs.append((ljid, re_env.job_id))

        rem_rows = jm.wait_for_jobs(remote_ids, timeout_s=90.0)
        if autonomous_local and local_store:
            loc_rows = local_store.wait_for_local_jobs(local_ids, timeout_s=90.0)
            # Sync local results to central and verify sync oracle!
            t_sync = time.perf_counter()
            for _ in range(40):
                if local_store.backlog_count() == 0:
                    break
                run_sync_once(local_store, gateway_url=gateway_url)
                time.sleep(0.05)
            sync_ms = round((time.perf_counter() - t_sync) * 1000.0, 2)
            c_loc_rows = jm.wait_for_jobs(local_ids, timeout_s=15.0)
            sync_oracle = verify_sync_oracle(
                {jid: local_store.get_local_job(jid) for jid in local_ids},
                c_loc_rows,
                expect_synced=True,
            ).to_dict()
            combined_rows = {**rem_rows, **c_loc_rows}
        else:
            c_loc_rows = jm.wait_for_jobs(local_ids, timeout_s=90.0)
            sync_ms = 0.0
            sync_oracle = {"passed": True, "checks_passed": len(local_ids), "checks_failed": 0, "note": "central_inline_sync"}
            combined_rows = {**rem_rows, **c_loc_rows}

        ev_map = {jid: jm.get_job_events(jid) for jid in combined_rows}
        rc_map = {jid: jm.count_result_rows(jid) for jid in combined_rows}
        out["benchmarks"]["local_remote_parity_oracles"] = {
            "sync_batch_ms": sync_ms,
            "compute_parity": verify_compute_parity_oracle(all_envs, combined_rows, local_vs_remote_pairs=pairs).to_dict(),
            "device_binding": verify_device_binding_oracle(all_envs, combined_rows).to_dict(),
            "artifact_integrity": verify_artifact_integrity_oracle(all_envs, combined_rows).to_dict(),
            "no_unauthorized_fallback": verify_no_unauthorized_fallback_oracle(all_envs, combined_rows).to_dict(),
            "state_machine": verify_state_machine_oracle(ev_map).to_dict(),
            "idempotency": verify_idempotency_oracle(combined_rows, rc_map).to_dict(),
            "sync": sync_oracle,
        }

        # 2. Repeated Mixed Local + Remote Latency & Throughput (n=reps)
        local_int_lats: list[float] = []
        remote_int_lats: list[float] = []
        rep_throughputs: list[float] = []
        rep_sync_ms: list[float] = []

        for rep in range(1, reps + 1):
            jm.reset_tables()
            if local_store:
                local_store.reset()
            t_rep = time.perf_counter()

            # Enqueue 4 remote heavy + 4 remote io + 2 local heavy background jobs
            r_bg: list[str] = []
            for i in range(4):
                q, wc, _ = resolve_topology_queue("discrete_event_sim", execution_target=ExecutionTarget.REMOTE, routing_style=routing_style)
                r_bg.append(remote_adapter.publish(TopologyJobEnvelope.make("discrete_event_sim", execution_target=ExecutionTarget.REMOTE, queue=q, workload_class=wc, execution_parameters={"n_events": 18000, "n_nodes": 400, "seed": 200 + rep * 10 + i})))
                qi, wci, _ = resolve_topology_queue("vulnerability_fetch", execution_target=ExecutionTarget.REMOTE, routing_style=routing_style)
                r_bg.append(remote_adapter.publish(TopologyJobEnvelope.make("vulnerability_fetch", execution_target=ExecutionTarget.REMOTE, queue=qi, workload_class=wci, execution_parameters={"batch": i + 1, "count": 20, "delay_ms": 20})))

            l_bg: list[str] = []
            if autonomous_local and local_adapter:
                for i in range(2):
                    le = TopologyJobEnvelope.make("discrete_event_sim", device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue="cpu.heavy", execution_parameters={"n_events": 18000, "n_nodes": 400, "seed": 300 + rep * 10 + i})
                    l_bg.append(local_adapter.publish(le))
            else:
                with httpx.Client(base_url=gateway_url, timeout=15.0) as c:
                    for i in range(2):
                        rl = c.post("/api/v1/jobs", headers=hdrs, json={"job_type": "discrete_event_sim", "execution_target": "local", "device_id": "dev-01", "execution_parameters": {"n_events": 18000, "n_nodes": 400, "seed": 300 + rep * 10 + i}})
                        if rl.status_code == 202:
                            l_bg.append(rl.json()["job_id"])

            time.sleep(0.1)
            # Measure 6 Remote interactive + 6 Local interactive jobs during active background load
            for i in range(6):
                # Remote interactive
                qri, wcri, _ = resolve_topology_queue("quick_analysis", execution_target=ExecutionTarget.REMOTE, routing_style=routing_style)
                re_i = TopologyJobEnvelope.make("quick_analysis", execution_target=ExecutionTarget.REMOTE, queue=qri, workload_class=wcri, priority=10, execution_parameters={"n_nodes": 200, "seed": 50 + i})
                tr0 = time.perf_counter()
                remote_adapter.publish(re_i)
                jm.wait_for_jobs([re_i.job_id], timeout_s=30.0, poll_interval_s=0.015)
                remote_int_lats.append((time.perf_counter() - tr0) * 1000.0)

                # Local interactive
                tl0 = time.perf_counter()
                if autonomous_local and local_adapter and local_store:
                    le_i = TopologyJobEnvelope.make("quick_analysis", device_id="dev-01", execution_target=ExecutionTarget.LOCAL, queue="interactive", priority=10, execution_parameters={"n_nodes": 200, "seed": 60 + i})
                    local_adapter.publish(le_i)
                    local_store.wait_for_local_jobs([le_i.job_id], timeout_s=30.0, poll_s=0.015)
                    local_int_lats.append((time.perf_counter() - tl0) * 1000.0)
                else:
                    with httpx.Client(base_url=gateway_url, timeout=15.0) as c:
                        rl = c.post("/api/v1/jobs", headers=hdrs, json={"job_type": "quick_analysis", "execution_target": "local", "device_id": "dev-01", "priority": 10, "execution_parameters": {"n_nodes": 200, "seed": 60 + i}})
                        if rl.status_code == 202:
                            jm.wait_for_jobs([rl.json()["job_id"]], timeout_s=30.0, poll_interval_s=0.015)
                            local_int_lats.append((time.perf_counter() - tl0) * 1000.0)

            jm.wait_for_jobs(r_bg, timeout_s=90.0)
            if autonomous_local and local_store:
                local_store.wait_for_local_jobs(l_bg, timeout_s=90.0)
                ts0 = time.perf_counter()
                run_sync_once(local_store, gateway_url=gateway_url)
                rep_sync_ms.append((time.perf_counter() - ts0) * 1000.0)
            else:
                jm.wait_for_jobs(l_bg, timeout_s=90.0)
            tot_rep = time.perf_counter() - t_rep
            rep_throughputs.append(22.0 / max(tot_rep, 1e-6))

        out["benchmarks"]["mixed_local_remote"] = {
            "local_interactive_latency": summarize_samples(local_int_lats),
            "remote_interactive_latency": summarize_samples(remote_int_lats),
            "throughput_jobs_per_s": summarize_samples(rep_throughputs),
            "sync_batch_latency": summarize_samples(rep_sync_ms) if rep_sync_ms else None,
        }

        # 3. Topology-specific scaling or auxiliary control tests
        if extra_scaling == "redis_queues":
            out["benchmarks"]["redis_device_queue_scaling"] = benchmark_redis_device_queue_scaling(remote_broker_url)
        elif extra_scaling == "rabbitmq_vhosts":
            out["benchmarks"]["rabbitmq_vhost_scaling"] = benchmark_vhost_scaling("http://rabbitmq-central:15672/api")
        elif extra_scaling == "redis_logical_db":
            out["benchmarks"]["b3_logical_db_control"] = benchmark_redis_logical_db_control("redis-central", "toporedis")

        out["pg_after"] = jm.pg_diagnostics()
        out["pg_wal_delta_bytes"] = out["pg_after"]["wal_bytes"] - out["pg_before"]["wal_bytes"]
    finally:
        remote_adapter.close()
        if local_adapter:
            local_adapter.close()
        jm.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    lp95 = out["benchmarks"]["mixed_local_remote"]["local_interactive_latency"]["p95_ms"]
    rp95 = out["benchmarks"]["mixed_local_remote"]["remote_interactive_latency"]["p95_ms"]
    print(f"[Level 2] {variant}: local_int_p95={lp95} ms, remote_int_p95={rp95} ms -> {out_path}", flush=True)
    return out


if __name__ == "__main__":
    run_level2_topology(
        variant=sys.argv[1],
        out_path=Path(sys.argv[2]),
        remote_broker_type=sys.argv[3],
        remote_broker_url=sys.argv[4],
        remote_namespace=sys.argv[5],
        autonomous_local=(sys.argv[6] == "1"),
        local_broker_type=sys.argv[7],
        local_broker_url=sys.argv[8],
        routing_style=sys.argv[9],
        reps=int(sys.argv[10]) if len(sys.argv) > 10 else 5,
        extra_scaling=sys.argv[11] if len(sys.argv) > 11 else "none",
    )
