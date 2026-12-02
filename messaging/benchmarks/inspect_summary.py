"""Inspect all measured Level 1, Level 2, and Level 3 JSON results cleanly."""
from __future__ import annotations

import json
from pathlib import Path

RES = Path(__file__).resolve().parents[1] / "results"
VS = [
    "variant_a",
    "variant_a_split",
    "variant_b",
    "variant_c",
    "variant_d",
    "variant_e",
    "variant_f",
    "variant_g1",
    "variant_g2",
    "variant_g3",
]


def main() -> None:
    print("=== LEVEL 2 RESOURCES (IDLE & PEAK RAM MiB, STARTUP/SHUTDOWN s, DISK MB) ===")
    for v in VS:
        p = RES / f"level2_{v}.json"
        if not p.exists():
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        r = d["resources"]
        idle = r["idle_stats"]
        peak = r["peak_stats"]["peak_ram_mib"]
        brk_keys = [k for k in idle if k in ("redis", "rabbitmq", "nats")]
        wrk_keys = [k for k in idle if k.startswith("worker-")]
        brk_ram = sum(idle[k]["ram_mib"] for k in brk_keys)
        wrk_ram = sum(idle[k]["ram_mib"] for k in wrk_keys)
        pg_ram = idle.get("postgres", {}).get("ram_mib", 0.0)
        brk_pk = sum(peak.get(k, 0.0) for k in brk_keys)
        wrk_pk = sum(peak.get(k, 0.0) for k in wrk_keys)
        pg_pk = peak.get("postgres", 0.0)
        idle_cpu = sum(idle[k]["cpu_pct"] for k in brk_keys + wrk_keys)
        avg_cpu = sum(r["peak_stats"]["avg_cpu_pct"].get(k, 0.0) for k in brk_keys + wrk_keys)
        disk_brk = sum(val for k, val in r["disk_bytes"].items() if k != "postgres") / 1e6
        disk_pg = r["disk_bytes"].get("postgres", 0) / 1e6
        print(
            f"{v:16s} start={r['startup_s']:5.1f}s stop={r['shutdown_s']:4.1f}s | "
            f"brk={brk_ram:6.1f}M wrk={wrk_ram:6.1f}M tot_q={brk_ram+wrk_ram:6.1f}M pg={pg_ram:5.1f}M | "
            f"pk_q={brk_pk+wrk_pk:6.1f}M pk_pg={pg_pk:5.1f}M | "
            f"cpu_idle={idle_cpu:5.2f}% cpu_avg={avg_cpu:6.1f}% | disk_b={disk_brk:5.2f}M disk_pg={disk_pg:5.1f}M"
        )

    print("\n=== 7-PROFILE MIXED WORKLOAD WALL TIME (s) ===")
    profs = [
        "compute_only_100_0",
        "compute_intensive_90_10",
        "compute_dominant_75_25",
        "balanced_50_50",
        "integration_dominant_25_75",
        "integration_intensive_10_90",
        "io_only_0_100",
    ]
    print(f"{'variant':16s} " + " ".join(f"{p[:10]:>10s}" for p in profs))
    for v in VS:
        p = RES / f"level2_{v}.json"
        if not p.exists():
            continue
        m = json.loads(p.read_text(encoding="utf-8"))["benchmarks"]["mixed_7_profiles"]
        print(f"{v:16s} " + " ".join(f"{m[pr]['total_s']:10.3f}" for pr in profs))

    print("\n=== MULTISTAGE MIXED WORKFLOW (12 TASKS) ===")
    for v in VS:
        p = RES / f"level2_{v}.json"
        if not p.exists():
            continue
        mm = json.loads(p.read_text(encoding="utf-8"))["benchmarks"]["mixed_multistage"]
        print(f"{v:16s} {json.dumps(mm)}")

    print("\n=== FAULT INJECTION SUMMARY ===")
    for v in ("variant_a", "variant_b", "variant_c", "variant_d", "variant_e", "variant_f", "variant_g2"):
        p = RES / f"level2_{v}.json"
        if not p.exists():
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        fi = d["fault_injection"]["in_network"]
        sc = fi["scenarios"]
        cf = d["fault_injection"]["container_level"]
        c_ms = sc["active_cancellation"].get("cancel_to_stop_ms")
        cbw = sc["crash_before_write_recovery"]
        kill = cf.get("docker_sigkill_worker_mid_task", {})
        br = cf.get("broker_restart_durability") or cf.get("postgres_restart_durability") or {}
        print(
            f"{v:11s} in={fi['scenarios_passed']}/{fi['scenarios_total']} "
            f"cancel={sc['active_cancellation']['passed']}({c_ms}ms) "
            f"cbw_nat={cbw['recovered_natively_by_broker']}({cbw['recovery_time_s']}s) "
            f"kill_nat={kill.get('recovered_natively_by_broker')}({kill.get('recovery_time_s')}s) "
            f"restart_lost={br.get('lost_jobs')}({br.get('broker_restart_s')}s)"
        )

    print("\n=== VARIANT G RAM BREAKDOWN (IDLE & PEAK) ===")
    for v in ("variant_g1", "variant_g2", "variant_g3"):
        d = json.loads((RES / f"level2_{v}.json").read_text(encoding="utf-8"))
        idle = d["resources"]["idle_stats"]
        peak = d["resources"]["peak_stats"]["peak_ram_mib"]
        print(v, "IDLE:", {k: idle[k]["ram_mib"] for k in idle}, "PEAK:", peak)
        print("   routing_ms:", d["benchmarks"].get("routing_overhead_ms"), "ns_iso:", d["benchmarks"].get("namespace_isolation"))


if __name__ == "__main__":
    main()
