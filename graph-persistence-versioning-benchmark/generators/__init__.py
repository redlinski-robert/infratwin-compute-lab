"""Shared path bootstrap & generator exports for GRAPH-BENCH-02.

Directly imports canonical contracts and PRNG from `graph-processing-architecture-benchmark`
and `analysis` from repository root without duplicating code.
"""
from __future__ import annotations

import sys
from pathlib import Path

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
BENCH01_ROOT = REPO_ROOT / "graph-processing-architecture-benchmark"

for _p in (str(REPO_ROOT), str(BENCH01_ROOT), str(BENCH02_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from generators.infra_generator import (
    ALL_TOPOLOGIES,
    INFRA_COMPONENT_CATALOG,
    generate_infra_graph,
    generate_multi_graph_corpus,
)
from generators.revision_generator import (
    CHANGE_SCENARIOS,
    RevisionStep,
    apply_delta_to_state,
    apply_events_to_state,
    compute_state_delta,
    delta_to_domain_events,
    generate_revision_history,
)

__all__ = [
    "BENCH02_ROOT",
    "REPO_ROOT",
    "BENCH01_ROOT",
    "ALL_TOPOLOGIES",
    "INFRA_COMPONENT_CATALOG",
    "generate_infra_graph",
    "generate_multi_graph_corpus",
    "CHANGE_SCENARIOS",
    "RevisionStep",
    "apply_delta_to_state",
    "apply_events_to_state",
    "compute_state_delta",
    "delta_to_domain_events",
    "generate_revision_history",
]
