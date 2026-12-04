"""Independent Reference Oracle for Section 17 Correctness Validation.

Implemented strictly from first-principles mathematical graph definitions, completely
independent from python-native, csharp-native, python-neo4j, and csharp-neo4j.
Never uses any benchmarked implementation as the ground truth.

Supports:
- Exact canonical node/edge set validation and SHA-256 state hash verification
- Semantic validation of shortest paths (verifies ANY valid shortest path of optimal length L
  rather than requiring an arbitrary tie-breaking order)
- Independent Tarjan strongly connected components & self-loop cycle verifier
- Independent multi-hop BFS dependency / reverse-dependency / reachability verifier
- Independent induced subgraph, property/rel/layer filter, delta, and version-diff verifier
"""
from __future__ import annotations

from collections import deque
from typing import Any

from contracts.canonical import (
    compute_graph_state_hash,
    derive_edges_from_rules,
    normalize_edge,
    normalize_node,
)


class ReferenceGraphOracle:
    """Pure mathematical reference model operating on immutable dictionaries/sets."""

    def __init__(self, nodes: list[dict[str, Any]], edges: list[dict[str, Any]], version: int = 1) -> None:
        self.nodes: dict[str, dict[str, Any]] = {}
        self.edges: dict[str, dict[str, Any]] = {}
        self.version: int = version
        for n in nodes:
            nn = normalize_node(n)
            self.nodes[nn["id"]] = nn
        for e in edges:
            ne = normalize_edge(e)
            if ne["source"] in self.nodes and ne["target"] in self.nodes:
                self.edges[ne["id"]] = ne

    @classmethod
    def from_rules(cls, nodes: list[dict[str, Any]], rules: list[dict[str, Any]] | None = None) -> "ReferenceGraphOracle":
        derived = derive_edges_from_rules(nodes, rules)
        return cls(nodes, derived, version=1)

    def state_hash(self) -> str:
        return compute_graph_state_hash(list(self.nodes.values()), list(self.edges.values()))

    def _filtered_edges(self, rel_types: list[str] | None = None, propagates_only: bool = False) -> list[dict[str, Any]]:
        allowed = set(rel_types) if rel_types else None
        out = []
        for e in self.edges.values():
            if allowed is not None and e["rel_type"] not in allowed:
                continue
            if propagates_only and not e["propagates_availability"]:
                continue
            out.append(e)
        return out

    def get_neighbors(self, node_id: str, direction: str = "out", rel_types: list[str] | None = None) -> dict[str, Any]:
        if node_id not in self.nodes:
            return {"found": False, "neighbor_ids": [], "edge_ids": []}
        nbrs: set[str] = set()
        eids: list[str] = []
        for e in self._filtered_edges(rel_types):
            if direction in ("out", "both") and e["source"] == node_id:
                nbrs.add(e["target"])
                eids.append(e["id"])
            if direction in ("in", "both") and e["target"] == node_id:
                nbrs.add(e["source"])
                eids.append(e["id"])
        return {
            "found": True,
            "neighbor_ids": sorted(nbrs),
            "edge_ids": sorted(set(eids)),
        }

    def bfs_distances(
        self,
        start_id: str,
        *,
        direction: str = "out",
        max_depth: int = 6,
        rel_types: list[str] | None = None,
        propagates_only: bool = False,
    ) -> dict[str, int]:
        """Return {reached_node_id: min_hop_distance} excluding start_id."""
        if start_id not in self.nodes:
            return {}
        adj: dict[str, set[str]] = {nid: set() for nid in self.nodes}
        for e in self._filtered_edges(rel_types, propagates_only=propagates_only):
            if direction in ("out", "both"):
                adj[e["source"]].add(e["target"])
            if direction in ("in", "both"):
                adj[e["target"]].add(e["source"])

        dist: dict[str, int] = {start_id: 0}
        q: deque[str] = deque([start_id])
        while q:
            u = q.popleft()
            d = dist[u]
            if d >= max_depth:
                continue
            for v in sorted(adj[u]):
                if v not in dist:
                    dist[v] = d + 1
                    q.append(v)
        dist.pop(start_id, None)
        return dict(sorted(dist.items(), key=lambda kv: (kv[1], kv[0])))

    def shortest_path_length(
        self,
        source_id: str,
        target_id: str,
        *,
        max_depth: int = 10,
        rel_types: list[str] | None = None,
    ) -> int | None:
        if source_id not in self.nodes or target_id not in self.nodes:
            return None
        if source_id == target_id:
            return 0
        dists = self.bfs_distances(source_id, direction="out", max_depth=max_depth, rel_types=rel_types)
        return dists.get(target_id)

    def verify_shortest_path_result(
        self,
        source_id: str,
        target_id: str,
        candidate: dict[str, Any],
        *,
        max_depth: int = 10,
        rel_types: list[str] | None = None,
    ) -> tuple[bool, str]:
        """Semantic verification of ANY valid shortest path (supports multiple equal-cost paths)."""
        expected_len = self.shortest_path_length(source_id, target_id, max_depth=max_depth, rel_types=rel_types)
        found = bool(candidate.get("found", False))
        if expected_len is None:
            if found:
                return False, f"Expected no path {source_id}->{target_id} within depth {max_depth}, got {candidate}"
            return True, "ok (no path)"
        if not found:
            return False, f"Expected path of length {expected_len}, got found=False"
        node_ids = list(candidate.get("node_ids") or [])
        edge_ids = list(candidate.get("edge_ids") or [])
        length = int(candidate.get("length", -1))
        if length != expected_len:
            return False, f"Expected length {expected_len}, got {length}"
        if len(node_ids) != expected_len + 1 or len(edge_ids) != expected_len:
            return False, f"Path array lengths mismatch: nodes={len(node_ids)}, edges={len(edge_ids)}, len={expected_len}"
        if node_ids[0] != source_id or node_ids[-1] != target_id:
            return False, f"Endpoints mismatch: {node_ids[0]}..{node_ids[-1]} != {source_id}..{target_id}"
        allowed = set(rel_types) if rel_types else None
        for i, eid in enumerate(edge_ids):
            e = self.edges.get(eid)
            if e is None:
                return False, f"Edge {eid} does not exist"
            if e["source"] != node_ids[i] or e["target"] != node_ids[i + 1]:
                return False, f"Edge {eid} ({e['source']}->{e['target']}) does not match hop {node_ids[i]}->{node_ids[i+1]}"
            if allowed is not None and e["rel_type"] not in allowed:
                return False, f"Edge {eid} rel_type {e['rel_type']} not in allowed {allowed}"
        return True, "ok"

    def extract_subgraph(
        self,
        root_ids: list[str],
        *,
        max_depth: int = 3,
        direction: str = "both",
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        selected: set[str] = {r for r in root_ids if r in self.nodes}
        for r in list(selected):
            reached = self.bfs_distances(r, direction=direction, max_depth=max_depth, rel_types=rel_types)
            selected.update(reached.keys())
        sub_nodes = sorted((self.nodes[nid] for nid in selected), key=lambda x: x["id"])
        allowed = set(rel_types) if rel_types else None
        sub_edges = sorted(
            (
                e
                for e in self.edges.values()
                if e["source"] in selected
                and e["target"] in selected
                and (allowed is None or e["rel_type"] in allowed)
            ),
            key=lambda x: x["id"],
        )
        return {
            "node_ids": [n["id"] for n in sub_nodes],
            "edge_ids": [e["id"] for e in sub_edges],
            "state_hash": compute_graph_state_hash(sub_nodes, sub_edges),
        }

    def filter_graph(
        self,
        *,
        node_type: str | None = None,
        layer: str | None = None,
        property_filters: dict[str, Any] | None = None,
        rel_types: list[str] | None = None,
    ) -> dict[str, Any]:
        matched_nodes: list[dict[str, Any]] = []
        for n in sorted(self.nodes.values(), key=lambda x: x["id"]):
            if node_type and n["type_key"] != node_type:
                continue
            if layer and n["layer"] != layer:
                continue
            if property_filters:
                props = n["properties"]
                if any(props.get(k) != v for k, v in property_filters.items()):
                    continue
            matched_nodes.append(n)
        matched_ids = {n["id"] for n in matched_nodes}
        allowed = set(rel_types) if rel_types else None
        matched_edges = sorted(
            (
                e
                for e in self.edges.values()
                if e["source"] in matched_ids
                and e["target"] in matched_ids
                and (allowed is None or e["rel_type"] in allowed)
            ),
            key=lambda x: x["id"],
        )
        return {
            "node_ids": [n["id"] for n in matched_nodes],
            "edge_ids": [e["id"] for e in matched_edges],
        }

    def detect_cycles(self, rel_types: list[str] | None = None) -> dict[str, Any]:
        """Iterative Tarjan's SCC algorithm + self-loop detection."""
        adj: dict[str, list[str]] = {nid: [] for nid in self.nodes}
        self_loops: set[str] = set()
        for e in self._filtered_edges(rel_types):
            adj[e["source"]].append(e["target"])
            if e["source"] == e["target"]:
                self_loops.add(e["source"])
        for nid in adj:
            adj[nid] = sorted(set(adj[nid]))

        index_counter = 0
        indices: dict[str, int] = {}
        lowlink: dict[str, int] = {}
        on_stack: set[str] = set()
        stack: list[str] = []
        cycle_sccs: list[list[str]] = []

        for root in sorted(self.nodes.keys()):
            if root in indices:
                continue
            # Iterative Tarjan frame: (node, neighbor_iter_idx)
            call_stack: list[tuple[str, int]] = [(root, 0)]
            indices[root] = lowlink[root] = index_counter
            index_counter += 1
            stack.append(root)
            on_stack.add(root)

            while call_stack:
                v, ni = call_stack[-1]
                nbrs = adj[v]
                if ni < len(nbrs):
                    call_stack[-1] = (v, ni + 1)
                    w = nbrs[ni]
                    if w not in indices:
                        indices[w] = lowlink[w] = index_counter
                        index_counter += 1
                        stack.append(w)
                        on_stack.add(w)
                        call_stack.append((w, 0))
                    elif w in on_stack:
                        if indices[w] < lowlink[v]:
                            lowlink[v] = indices[w]
                else:
                    call_stack.pop()
                    if call_stack:
                        parent = call_stack[-1][0]
                        if lowlink[v] < lowlink[parent]:
                            lowlink[parent] = lowlink[v]
                    if lowlink[v] == indices[v]:
                        comp: list[str] = []
                        while True:
                            w = stack.pop()
                            on_stack.remove(w)
                            comp.append(w)
                            if w == v:
                                break
                        if len(comp) > 1 or (len(comp) == 1 and comp[0] in self_loops):
                            cycle_sccs.append(sorted(comp))

        cycle_sccs.sort(key=lambda c: c[0])
        cycle_nodes = sorted({n for comp in cycle_sccs for n in comp})
        return {
            "has_cycles": len(cycle_sccs) > 0,
            "cycle_scc_count": len(cycle_sccs),
            "cycle_node_count": len(cycle_nodes),
            "cycle_sccs": cycle_sccs,
        }

    def apply_delta(self, delta: dict[str, Any]) -> None:
        base_v = int(delta["base_version"])
        target_v = int(delta["target_version"])
        if base_v != self.version:
            raise ValueError(f"Version conflict: expected {self.version}, got base_version={base_v}")
        rem_nodes = set(delta.get("removed_node_ids") or [])
        for rid in rem_nodes:
            self.nodes.pop(rid, None)
        if rem_nodes:
            for eid in [eid for eid, e in self.edges.items() if e["source"] in rem_nodes or e["target"] in rem_nodes]:
                self.edges.pop(eid, None)
        for n in delta.get("added_nodes") or []:
            nn = normalize_node(n)
            self.nodes[nn["id"]] = nn
        for upd in delta.get("updated_nodes") or []:
            nid = str(upd["id"])
            if nid in self.nodes:
                self.nodes[nid]["properties"].update(upd.get("properties_patch") or {})
        for reid in delta.get("removed_edge_ids") or []:
            self.edges.pop(str(reid), None)
        for e in delta.get("added_edges") or []:
            ne = normalize_edge(e)
            if ne["source"] in self.nodes and ne["target"] in self.nodes:
                self.edges[ne["id"]] = ne
        for eupd in delta.get("updated_edges") or []:
            eid = str(eupd["id"])
            if eid in self.edges:
                self.edges[eid]["properties"].update(eupd.get("properties_patch") or {})
        self.version = target_v
