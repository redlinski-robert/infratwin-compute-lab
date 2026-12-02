"""Adapter factory resolving Variants A, A_split, B, C, D, E, F, and G (G1/G2/G3)."""
from __future__ import annotations

from messaging.adapters.base import BrokerAdapter
from messaging.job_manager.store import JobManager


def create_adapter(variant: str, jm: JobManager) -> BrokerAdapter:
    v = variant.lower().strip()
    if v in ("a", "variant_a"):
        from messaging.adapters.variant_a_dramatiq_redis import DramatiqRedisAdapter

        return DramatiqRedisAdapter(jm, variant_id="variant_a")
    if v in ("a_split", "variant_a_split"):
        from messaging.adapters.variant_a_dramatiq_redis import DramatiqRedisAdapter

        return DramatiqRedisAdapter(jm, variant_id="variant_a_split")
    if v in ("b", "variant_b"):
        from messaging.adapters.variant_b_rq_redis import RqRedisAdapter

        return RqRedisAdapter(jm)
    if v in ("c", "variant_c"):
        from messaging.adapters.variant_c_taskiq_redis import TaskiqRedisStreamAdapter

        return TaskiqRedisStreamAdapter(jm)
    if v in ("d", "variant_d"):
        from messaging.adapters.variant_d_dramatiq_rabbitmq import DramatiqRabbitmqAdapter

        return DramatiqRabbitmqAdapter(jm)
    if v in ("e", "variant_e"):
        from messaging.adapters.variant_e_taskiq_nats import TaskiqNatsJetStreamAdapter

        return TaskiqNatsJetStreamAdapter(jm)
    if v in ("f", "variant_f"):
        from messaging.adapters.variant_f_procrastinate_pg import ProcrastinatePgAdapter

        return ProcrastinatePgAdapter(jm)
    if v in ("g", "variant_g", "g1", "variant_g1", "g2", "variant_g2", "g3", "variant_g3"):
        from messaging.adapters.variant_g_hybrid_redis import HybridRedisDramatiqTaskiqAdapter

        tier = v.replace("variant_", "")
        if tier == "g":
            tier = "g2"
        return HybridRedisDramatiqTaskiqAdapter(jm, tier=tier)
    raise ValueError(f"Unknown messaging benchmark variant: {variant!r}")
