"""Inspect Level 3 Full-Stack E2E results across all 8 stacks."""
from __future__ import annotations

import json
from pathlib import Path

RES = Path(__file__).resolve().parents[1] / "results"
VS = ["variant_a", "variant_a_split", "variant_b", "variant_c", "variant_d", "variant_e", "variant_f", "variant_g2"]

print(
    f"{'variant':16s} {'done':>5s} {'drain':>6s} | "
    f"{'crud50':>6s} {'crud95':>6s} {'save95':>6s} {'neo95':>6s} {'sub95':>6s} | "
    f"{'int50':>7s} {'int95':>7s} {'hvy95':>7s} | "
    f"{'pg_c':>4s} {'walKB':>7s} | {'e2eRAM_idle':>11s} {'e2eRAM_pk':>9s} {'start':>5s}"
)
for v in VS:
    d = json.loads((RES / f"level3_{v}.json").read_text(encoding="utf-8"))
    ul = d["api_under_load"]
    ie = d["interactive_job_e2e"]
    he = d["heavy_simulation_e2e"]
    pg = d["pg_impact"]
    fsr = d["full_stack_resources"]
    idle_tot = sum(x["ram_mib"] for k, x in fsr["idle_stats"].items() if k != "runner")
    peak_tot = sum(val for k, val in fsr["peak_stats"]["peak_ram_mib"].items() if k != "runner")
    print(
        f"{v:16s} {d['jobs_completed']:2d}/{d['jobs_submitted']:2d} {d['drain_time_s']:5.2f}s | "
        f"{ul['crud_read']['p50_ms']:6.1f} {ul['crud_read']['p95_ms']:6.1f} {ul['project_save']['p95_ms']:6.1f} "
        f"{ul['neo4j_graph_read']['p95_ms']:6.1f} {ul['job_submit_202']['p95_ms']:6.1f} | "
        f"{ie['p50_ms']:7.1f} {ie['p95_ms']:7.1f} {he['p95_ms']:7.1f} | "
        f"{pg['connections_after']:4d} {pg['wal_delta_bytes']/1024:7.1f} | "
        f"{idle_tot:9.1f}MiB {peak_tot:7.1f}MiB {fsr['startup_s']:4.1f}s"
    )
