"""Factory & registry for all 12 GRAPH-BENCH-02 storage variants (P01-P12)."""
from __future__ import annotations

from typing import Any

from storage.base import GraphPersistenceStore
from storage.neo4j.p10_pg_neo4j import P10PgNeo4jReferenceStore
from storage.postgres.p01_p02 import P01JsonbSnapshotStore, P02BinaryCompressedStore
from storage.postgres.p03_temporal import P03RelationalTemporalStore
from storage.postgres.p04_p05_p06 import (
    P04DifferentialStore,
    P05IncrementalStore,
    P06AppendOnlyEventLogStore,
)
from storage.postgres.p07_p08_p12 import (
    P07CheckpointDeltaStore,
    P08PartitionedStore,
    P12AdaptiveCheckpointStore,
)
from storage.postgres.p09_p11 import P09ColdTierStore, P11CasDedupStore

PRIORITY_VARIANTS: tuple[str, ...] = ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P08", "P10")
EXTENDED_VARIANTS: tuple[str, ...] = ("P09", "P11", "P12")
ALL_VARIANTS: tuple[str, ...] = ("P01", "P02", "P03", "P04", "P05", "P06", "P07", "P08", "P09", "P10", "P11", "P12")

VARIANT_META: dict[str, dict[str, Any]] = {
    "P01": {"name": "PG Full JSONB", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": False},
    "P02": {"name": "PG Binary Compressed", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": False},
    "P03": {"name": "PG Relational Temporal", "tier": "priority", "services": ["postgres"], "direct_hist_query": True, "native_delta_stream": False},
    "P04": {"name": "PG Differential", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": False},
    "P05": {"name": "PG Incremental", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": True},
    "P06": {"name": "PG Append-Only Event Log", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": True},
    "P07": {"name": "PG Checkpoint + Delta", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": True},
    "P08": {"name": "PG Checkpoint + Delta + Partitioned", "tier": "priority", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": True},
    "P09": {"name": "PG + Cold Object Storage", "tier": "extended", "services": ["postgres", "silo"], "direct_hist_query": False, "native_delta_stream": True},
    "P10": {"name": "PG + Neo4j Reference (InfraTwin)", "tier": "priority", "services": ["postgres", "neo4j"], "direct_hist_query": False, "native_delta_stream": False},
    "P11": {"name": "PG CAS Deduplicated", "tier": "extended", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": False},
    "P12": {"name": "PG Adaptive Checkpoint + Delta", "tier": "extended", "services": ["postgres"], "direct_hist_query": False, "native_delta_stream": True},
}


def create_store(variant_id: str, dsn: str | None = None, **kwargs: Any) -> GraphPersistenceStore:
    vid = variant_id.upper()
    if vid == "P01":
        return P01JsonbSnapshotStore(dsn, **kwargs)
    if vid == "P02":
        return P02BinaryCompressedStore(dsn, **kwargs)
    if vid == "P03":
        return P03RelationalTemporalStore(dsn, **kwargs)
    if vid == "P04":
        return P04DifferentialStore(dsn, **kwargs)
    if vid == "P05":
        return P05IncrementalStore(dsn, **kwargs)
    if vid == "P06":
        return P06AppendOnlyEventLogStore(dsn, **kwargs)
    if vid == "P07":
        return P07CheckpointDeltaStore(dsn, **kwargs)
    if vid == "P08":
        return P08PartitionedStore(dsn, partition_mode=kwargs.pop("partition_mode", "hash"), **kwargs)
    if vid == "P08_TIME":
        return P08PartitionedStore(dsn, partition_mode="time", **kwargs)
    if vid == "P08_ORG":
        return P08PartitionedStore(dsn, partition_mode="org", **kwargs)
    if vid == "P09":
        return P09ColdTierStore(dsn, **kwargs)
    if vid == "P10":
        return P10PgNeo4jReferenceStore(dsn, **kwargs)
    if vid == "P11":
        return P11CasDedupStore(dsn, **kwargs)
    if vid == "P12":
        return P12AdaptiveCheckpointStore(dsn, **kwargs)
    raise ValueError(f"Unknown storage variant: {variant_id}")
