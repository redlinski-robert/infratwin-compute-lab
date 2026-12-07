"""Abstract storage contract and shared measurement dataclasses for GRAPH-BENCH-02."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from typing import Any


class RevisionConflictError(RuntimeError):
    """Raised on optimistic concurrency control (CAS) revision mismatch."""


class GraphNotFoundError(KeyError):
    """Raised when a graph or revision does not exist."""


@dataclass
class CommitMetrics:
    variant_id: str
    graph_id: str
    revision: int
    state_hash: str
    kind: str  # checkpoint | snapshot | delta | event_log | temporal | cas | noop
    total_ms: float
    db_ms: float
    diff_ms: float = 0.0
    serialize_ms: float = 0.0
    sync_projection_ms: float = 0.0
    raw_bytes: int = 0
    stored_bytes: int = 0
    wal_bytes_delta: int = 0
    is_noop: bool = False
    dedup_hits: int = 0
    dedup_total: int = 0
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ReadMetrics:
    variant_id: str
    graph_id: str
    revision: int
    state_hash: str
    node_count: int
    edge_count: int
    total_ms: float
    db_ms: float
    deserialize_ms: float = 0.0
    reconstruct_ms: float = 0.0
    chain_length: int = 1
    bytes_read: int = 0
    storage_tier: str = "hot_pg"
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class GraphPersistenceStore(ABC):
    """Uniform persistence & versioning contract implemented by all variants P01-P12."""

    variant_id: str = ""
    variant_label: str = ""

    @abstractmethod
    def create_graph(
        self,
        graph: dict[str, Any],
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        created_at: str | None = None,
    ) -> CommitMetrics:
        """Persist revision 1 of a graph durably."""

    @abstractmethod
    def commit_revision(
        self,
        graph_id: str,
        expected_revision: int,
        new_nodes: list[dict[str, Any]],
        new_edges: list[dict[str, Any]],
        *,
        delta: dict[str, Any] | None = None,
        events: list[dict[str, Any]] | None = None,
        created_at: str | None = None,
        suppress_noop: bool = True,
    ) -> CommitMetrics:
        """Commit next revision with strict optimistic CAS on `expected_revision`."""

    @abstractmethod
    def get_revision(self, graph_id: str, revision: int) -> tuple[dict[str, Any], ReadMetrics]:
        """Reconstruct and return `(graph_dict, ReadMetrics)` for any historical revision."""

    @abstractmethod
    def get_latest(self, graph_id: str) -> tuple[dict[str, Any], ReadMetrics]:
        """Return latest revision state and timing breakdown."""

    @abstractmethod
    def get_revision_at_time(self, graph_id: str, timestamp_iso: str) -> tuple[dict[str, Any], ReadMetrics]:
        """Resolve and reconstruct latest revision committed at or before `timestamp_iso`."""

    @abstractmethod
    def get_component(
        self, graph_id: str, node_id: str, *, revision: int | None = None
    ) -> tuple[dict[str, Any] | None, ReadMetrics]:
        """Retrieve a single component (direct SQL when supported, otherwise reconstructed)."""

    @abstractmethod
    def get_subgraph(
        self,
        graph_id: str,
        root_ids: list[str],
        *,
        max_depth: int = 2,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], ReadMetrics]:
        """Retrieve k-hop induced subgraph around `root_ids`."""

    @abstractmethod
    def delete_graph(self, graph_id: str) -> float:
        """Delete a graph and all of its revisions cleanly. Returns elapsed_ms."""

    @abstractmethod
    def clone_graph(
        self,
        source_graph_id: str,
        target_graph_id: str,
        *,
        at_revision: int | None = None,
    ) -> CommitMetrics:
        """Clone/branch a graph from `at_revision` (default latest) into `target_graph_id`."""

    @abstractmethod
    def storage_footprint(self) -> dict[str, Any]:
        """Return measured database, index, TOAST, WAL, Neo4j, or object storage bytes."""

    @abstractmethod
    def clear_variant_data(self) -> None:
        """Delete ONLY rows/objects belonging to this variant for clean stage isolation."""
