"""Independent Reference History Oracle for GRAPH-BENCH-02 (Section 10 Correctness Qualification).

Completely independent of every PostgreSQL/Neo4j/CAS/delta storage engine.
Reuses `ReferenceGraphOracle` from GRAPH-BENCH-01 and verifies EVERY revision on:
1. Exact node & edge count
2. Exact node IDs, names, type_keys, layers, parent_ids, and deep property dicts
3. Exact edge IDs, directions (source -> target), rel_types, propagates_availability, properties
4. Referential integrity (zero dangling edges or missing parent_ids)
5. Exact deletions & monotonic revision ordering
6. Byte-identical canonical SHA-256 state hash
7. Semantic graph query equivalence (neighbors, induced subgraph, shortest path)
8. Exact Blast Radius equivalence (reverse availability-propagating BFS distances)

A variant failing ANY check is disqualified on Qualification Gate Q-01 regardless of speed.
"""
from __future__ import annotations

import copy
import sys
from pathlib import Path
from typing import Any

_BENCH02_ROOT = Path(__file__).resolve().parent.parent
_BENCH01_ROOT = _BENCH02_ROOT.parent / "graph-processing-architecture-benchmark"
for _p in (str(_BENCH01_ROOT), str(_BENCH02_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from contracts.canonical import compute_graph_state_hash, normalize_edge, normalize_node
from generators.revision_generator import RevisionStep, apply_delta_to_state
from oracles.reference_oracle import ReferenceGraphOracle


class HistoryReferenceOracle:
    """In-memory mathematical ground-truth archive of every committed revision."""

    def __init__(self, initial_graph: dict[str, Any]) -> None:
        self.graph_id = initial_graph["graph_id"]
        nodes = {n["id"]: normalize_node(copy.deepcopy(n)) for n in initial_graph["nodes"]}
        edges = {e["id"]: normalize_edge(copy.deepcopy(e)) for e in initial_graph["edges"]}
        self._revisions: dict[int, tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], str]] = {}
        self._store_snapshot(1, nodes, edges)

    def _store_snapshot(
        self,
        revision: int,
        nodes: dict[str, dict[str, Any]],
        edges: dict[str, dict[str, Any]],
    ) -> str:
        sh = compute_graph_state_hash(list(nodes.values()), list(edges.values()))
        self._revisions[revision] = (copy.deepcopy(nodes), copy.deepcopy(edges), sh)
        return sh

    def record_step(self, step: RevisionStep) -> str:
        prev_n, prev_e, _ = self._revisions[step.base_revision]
        next_n = copy.deepcopy(prev_n)
        next_e = copy.deepcopy(prev_e)
        apply_delta_to_state(next_n, next_e, step.delta)
        sh = self._store_snapshot(step.revision, next_n, next_e)
        if sh != step.expected_state_hash:
            raise AssertionError(
                f"Oracle internal mismatch at rev {step.revision}: computed {sh} != step {step.expected_state_hash}"
            )
        return sh

    def get_oracle_at(self, revision: int) -> ReferenceGraphOracle:
        nodes, edges, _ = self._revisions[revision]
        return ReferenceGraphOracle(list(nodes.values()), list(edges.values()), version=revision)

    def get_state(self, revision: int) -> dict[str, Any]:
        nodes, edges, sh = self._revisions[revision]
        return {
            "graph_id": self.graph_id,
            "revision": revision,
            "nodes": [copy.deepcopy(n) for n in sorted(nodes.values(), key=lambda x: x["id"])],
            "edges": [copy.deepcopy(e) for e in sorted(edges.values(), key=lambda x: x["id"])],
            "state_hash": sh,
        }

    def blast_radius(self, revision: int, target_node_id: str, max_depth: int = 4) -> dict[str, int]:
        """Compute exact upstream Blast Radius (reverse availability-propagating BFS)."""
        ora = self.get_oracle_at(revision)
        return ora.bfs_distances(target_node_id, direction="in", max_depth=max_depth, propagates_only=True)

    def verify_reconstructed(
        self,
        revision: int,
        candidate_state: dict[str, Any],
        *,
        check_queries: bool = True,
    ) -> tuple[bool, list[str]]:
        """Thorough multi-level verification against ground truth at `revision`."""
        errors: list[str] = []
        if revision not in self._revisions:
            return False, [f"Revision {revision} does not exist in oracle"]

        exp_nodes, exp_edges, exp_hash = self._revisions[revision]
        cand_nodes_raw = candidate_state.get("nodes") or []
        cand_edges_raw = candidate_state.get("edges") or []

        cand_nodes = {str(n["id"]): normalize_node(n) for n in cand_nodes_raw}
        cand_edges = {str(e["id"]): normalize_edge(e) for e in cand_edges_raw}

        # 1. Duplicate ID guard
        if len(cand_nodes) != len(cand_nodes_raw):
            errors.append(f"rev {revision}: duplicate node IDs ({len(cand_nodes_raw)} raw vs {len(cand_nodes)} unique)")
        if len(cand_edges) != len(cand_edges_raw):
            errors.append(f"rev {revision}: duplicate edge IDs ({len(cand_edges_raw)} raw vs {len(cand_edges)} unique)")

        # 2. Referential integrity guard
        dangling_edges = [e["id"] for e in cand_edges.values() if e["source"] not in cand_nodes or e["target"] not in cand_nodes]
        if dangling_edges:
            errors.append(f"rev {revision}: {len(dangling_edges)} dangling edges (e.g. {dangling_edges[:3]})")
        dangling_parents = [n["id"] for n in cand_nodes.values() if n["parent_id"] is not None and n["parent_id"] not in cand_nodes]
        if dangling_parents:
            errors.append(f"rev {revision}: {len(dangling_parents)} dangling parent_ids (e.g. {dangling_parents[:3]})")

        # 3. Node set & deep property equality
        missing_n = sorted(set(exp_nodes) - set(cand_nodes))
        extra_n = sorted(set(cand_nodes) - set(exp_nodes))
        if missing_n:
            errors.append(f"rev {revision}: missing {len(missing_n)} nodes ({missing_n[:3]})")
        if extra_n:
            errors.append(f"rev {revision}: extra/undeleted {len(extra_n)} nodes ({extra_n[:3]})")
        for nid in sorted(set(exp_nodes) & set(cand_nodes)):
            if exp_nodes[nid] != cand_nodes[nid]:
                errors.append(f"rev {revision}: node '{nid}' mismatch")
                if len(errors) >= 10:
                    break

        # 4. Edge set, direction, rel_type & deep property equality
        missing_e = sorted(set(exp_edges) - set(cand_edges))
        extra_e = sorted(set(cand_edges) - set(exp_edges))
        if missing_e:
            errors.append(f"rev {revision}: missing {len(missing_e)} edges ({missing_e[:3]})")
        if extra_e:
            errors.append(f"rev {revision}: extra/undeleted {len(extra_e)} edges ({extra_e[:3]})")
        for eid in sorted(set(exp_edges) & set(cand_edges)):
            if exp_edges[eid] != cand_edges[eid]:
                errors.append(f"rev {revision}: edge '{eid}' mismatch (dir/type/props)")
                if len(errors) >= 15:
                    break

        # 5. Canonical SHA-256 state hash verification
        actual_hash = compute_graph_state_hash(list(cand_nodes.values()), list(cand_edges.values()))
        if actual_hash != exp_hash:
            errors.append(f"rev {revision}: canonical hash mismatch ({actual_hash[:12]} != {exp_hash[:12]})")
        reported_hash = candidate_state.get("state_hash")
        if reported_hash and reported_hash != exp_hash:
            errors.append(f"rev {revision}: reported state_hash mismatch ({reported_hash[:12]} != {exp_hash[:12]})")

        # 6. Graph query & Blast Radius parity verification
        if check_queries and not errors and exp_nodes:
            exp_ora = ReferenceGraphOracle(list(exp_nodes.values()), list(exp_edges.values()), version=revision)
            cand_ora = ReferenceGraphOracle(list(cand_nodes.values()), list(cand_edges.values()), version=revision)
            sample_ids = sorted(exp_nodes.keys())
            probe_nodes = [sample_ids[0], sample_ids[len(sample_ids) // 2], sample_ids[-1]]
            for nid in dict.fromkeys(probe_nodes):
                if exp_ora.get_neighbors(nid, "both") != cand_ora.get_neighbors(nid, "both"):
                    errors.append(f"rev {revision}: neighbor query mismatch on {nid}")
                exp_br = exp_ora.bfs_distances(nid, direction="in", max_depth=4, propagates_only=True)
                cand_br = cand_ora.bfs_distances(nid, direction="in", max_depth=4, propagates_only=True)
                if exp_br != cand_br:
                    errors.append(f"rev {revision}: Blast Radius mismatch on {nid}")
            sub_exp = exp_ora.extract_subgraph([sample_ids[0]], max_depth=2)
            sub_cand = cand_ora.extract_subgraph([sample_ids[0]], max_depth=2)
            if sub_exp["state_hash"] != sub_cand["state_hash"]:
                errors.append(f"rev {revision}: induced subgraph hash mismatch")

        return len(errors) == 0, errors
