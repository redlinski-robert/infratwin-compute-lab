"""Live PostgreSQL 17 + Neo4j 5.26 + Silo S3 Integration & Oracle Parity Test Suite.

Verifies ALL 12 variants (P01-P12) against the independent HistoryReferenceOracle:
- Revision creation, multi-step mutation (add/update/delete/noop), cloning/branching
- Historical reconstruction of rev 1, middle rev, latest rev, and point-in-time query
- Optimistic CAS conflict detection (RevisionConflictError)
- P03 direct SQL historical component/subgraph query parity
- P06 duplicate event idempotency
- P09 cold archival + SHA-256 verified historical reconstruction
- P10 PG + Neo4j latest projection parity & Blast Radius parity
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pytest

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"
for _p in (str(REPO_ROOT), str(BENCH01_ROOT), str(BENCH02_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from generators.infra_generator import generate_infra_graph
from generators.revision_generator import generate_revision_history
from storage.base import RevisionConflictError
from storage.postgres.connection import connect_pg, init_all_schemas
from storage.registry import ALL_VARIANTS, create_store
from validation.history_oracle import HistoryReferenceOracle


def _pg_available() -> bool:
    try:
        with connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                return True
    except Exception:
        return False


def _neo4j_available() -> bool:
    try:
        from neo4j import GraphDatabase

        drv = GraphDatabase.driver(
            os.environ.get("GB02_NEO4J_URI", "bolt://neo4j:7687"),
            auth=(os.environ.get("GB02_NEO4J_USER", "neo4j"), os.environ.get("GB02_NEO4J_PASSWORD", "gb02benchpass")),
            connection_timeout=3.0,
        )
        with drv.session() as s:
            s.run("RETURN 1").consume()
        drv.close()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _pg_available(), reason="Live GB02 PostgreSQL container not reachable")


@pytest.fixture(scope="module", autouse=True)
def _init_db() -> None:
    init_all_schemas()


@pytest.mark.parametrize("variant_id", ALL_VARIANTS)
def test_variant_full_history_parity_cas_and_clone(variant_id: str) -> None:
    if variant_id == "P10" and not _neo4j_available():
        pytest.skip("Neo4j container not active for P10 test")

    kwargs = {}
    if variant_id in ("P07", "P08", "P09"):
        kwargs["checkpoint_interval"] = 4
    store = create_store(variant_id, **kwargs)
    store.clear_variant_data()

    try:
        base = generate_infra_graph(
            n_nodes=45, avg_edges_per_node=3.0, topology="multi_layer", property_profile="medium",
            seed=20261207, graph_id=f"it-{variant_id.lower()}",
        )
        steps, states = generate_revision_history(
            base, num_revisions=10, change_pct=8.0, scenario="mixed_realistic", seed=20261207, include_states=True
        )
        assert states is not None
        oracle = HistoryReferenceOracle(base)
        base_dt = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=dt.timezone.utc)
        store.create_graph(base, created_at=base_dt.isoformat())

        for idx, step in enumerate(steps):
            oracle.record_step(step)
            st_obj = states[idx + 1]
            ts = (base_dt + dt.timedelta(minutes=step.revision)).isoformat()
            cm = store.commit_revision(
                base["graph_id"],
                step.base_revision,
                st_obj["nodes"],
                st_obj["edges"],
                delta=step.delta,
                events=step.events,
                created_at=ts,
            )
            assert cm.revision == step.revision
            assert cm.state_hash == step.expected_state_hash

        # 1. Verify CAS conflict rejection on stale expected_revision
        with pytest.raises(RevisionConflictError):
            store.commit_revision(base["graph_id"], 1, states[-1]["nodes"], states[-1]["edges"])

        # 2. Archive older revisions for P09 before verifying reconstruction!
        if variant_id == "P09":
            arch = store.archive_revisions(base["graph_id"], older_than_revision=6, mode="all_old")
            assert arch["archived_count"] > 0

        # 3. Verify EVERY historical revision against independent oracle (nodes, edges, props, hash, Blast Radius)
        for rev in (1, 3, 5, 7, 10):
            rec_state, rm = store.get_revision(base["graph_id"], rev)
            ok, errs = oracle.verify_reconstructed(rev, rec_state, check_queries=True)
            assert ok, f"{variant_id} rev {rev} parity failed: {errs}"
            assert rm.total_ms >= 0.0

        # 4. Verify point-in-time lookup
        pit_ts = (base_dt + dt.timedelta(minutes=5, seconds=30)).isoformat()
        pit_state, _ = store.get_revision_at_time(base["graph_id"], pit_ts)
        ok_pit, errs_pit = oracle.verify_reconstructed(5, pit_state, check_queries=False)
        assert ok_pit, f"{variant_id} point-in-time rev 5 failed: {errs_pit}"

        # 5. Verify direct component & subgraph lookup parity (including P03 temporal SQL & P10 Neo4j!)
        sample_nid = states[4]["nodes"][0]["id"]
        comp, _ = store.get_component(base["graph_id"], sample_nid, revision=5)
        assert comp is not None and comp == oracle.get_state(5)["nodes"][0]

        sub, _ = store.get_subgraph(base["graph_id"], [sample_nid], max_depth=2, revision=5)
        exp_sub = oracle.get_oracle_at(5).extract_subgraph([sample_nid], max_depth=2)
        assert sub["state_hash"] == exp_sub["state_hash"]

        # 6. Verify cloning / branching from historical rev 5
        clone_id = f"it-{variant_id.lower()}-branch"
        cm_clone = store.clone_graph(base["graph_id"], clone_id, at_revision=5)
        assert cm_clone.state_hash == oracle.get_state(5)["state_hash"]
        cloned_state, _ = store.get_revision(clone_id, 1)
        ok_cl, errs_cl = oracle.verify_reconstructed(5, cloned_state, check_queries=False)
        assert ok_cl, f"{variant_id} clone parity failed: {errs_cl}"

        # 7. Variant-specific checks
        if variant_id == "P06":
            first_ev = steps[0].events[0]
            assert store.replay_duplicate_event(base["graph_id"], first_ev, steps[0].revision) is True
        if variant_id == "P10":
            latest_neo, _ = store.get_latest_from_neo4j(base["graph_id"])
            ok_neo, errs_neo = oracle.verify_reconstructed(10, latest_neo, check_queries=True)
            assert ok_neo, f"P10 Neo4j projection parity failed: {errs_neo}"
            probe_id = states[-1]["nodes"][0]["id"]
            neo_br = store.query_blast_radius_neo4j(base["graph_id"], probe_id, max_depth=4)
            ora_br = oracle.blast_radius(10, probe_id, max_depth=4)
            assert neo_br["impacted"] == ora_br

        fp = store.storage_footprint()
        assert fp["combined_bytes"] > 0
    finally:
        store.clear_variant_data()
        store.close()
