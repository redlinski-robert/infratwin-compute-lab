"""Multi-objective Pareto frontier identification with full-precision dominance checks.

Distinguishes clearly between:
- Full N-criterion Pareto frontier across all decision objectives
- Macro-objective Pareto frontier (aggregated orthogonal dimensions)
- 2D projection frontier (for visualization without conflating 2D non-dominance with full Pareto)

Handles minimize/maximize directions, equal vectors, missing/NaN values, and order independence.
"""
from __future__ import annotations

from typing import Any, Literal, Mapping, Sequence

from analysis.validation import MetricStatus, Observation, classify_numeric, is_valid_number


def _extract_obs(raw: Observation | float | None) -> Observation:
    if isinstance(raw, Observation):
        return raw
    return classify_numeric(raw)


def compute_pareto_frontier(
    variants: Mapping[str, Mapping[str, Observation | float | None]],
    directions: Mapping[str, Literal["maximize", "minimize"]],
    *,
    tie_tolerance: float = 1e-9,
    missing_policy: Literal["exclude", "strict_error"] = "exclude",
) -> dict[str, Any]:
    """Compute exact non-dominated Pareto set across specified objectives.

    Variant U dominates variant V iff:
    - for every objective i, directed(U_i) >= directed(V_i) - tie_tolerance
    - for at least one objective j, directed(U_j) > directed(V_j) + tie_tolerance

    Equal variants (within tie_tolerance on all objectives) do NOT dominate each other.
    Result is strictly independent of input variant order.
    """
    if not directions:
        raise ValueError("directions must specify at least one objective.")
    if tie_tolerance < 0.0 or not is_valid_number(tie_tolerance):
        raise ValueError(f"tie_tolerance must be finite and non-negative, got {tie_tolerance}.")

    objectives = list(directions.keys())
    signs: dict[str, float] = {}
    for obj, d in directions.items():
        if d == "maximize":
            signs[obj] = 1.0
        elif d == "minimize":
            signs[obj] = -1.0
        else:
            raise ValueError(f"Invalid optimization direction '{d}' for objective '{obj}'.")

    eligible: dict[str, list[float]] = {}
    excluded: dict[str, list[dict[str, Any]]] = {}

    for vid in sorted(variants.keys()):
        row = variants[vid]
        vec: list[float] = []
        missing_objs: list[dict[str, Any]] = []
        for obj in objectives:
            obs = _extract_obs(row.get(obj))
            if obs.is_ok and obs.value is not None:
                vec.append(signs[obj] * float(obs.value))
            else:
                missing_objs.append({"objective": obj, "status": obs.status.value, "note": obs.note})
        if missing_objs:
            if missing_policy == "strict_error":
                raise ValueError(f"Variant '{vid}' has missing/invalid Pareto objectives: {missing_objs}")
            excluded[vid] = missing_objs
        else:
            eligible[vid] = vec

    vids = sorted(eligible.keys())
    frontier: list[str] = []
    dominated_by: dict[str, list[str]] = {}

    for v in vids:
        vv = eligible[v]
        dominators: list[str] = []
        for u in vids:
            if u == v:
                continue
            uv = eligible[u]
            ge_all = all(uv[i] >= vv[i] - tie_tolerance for i in range(len(objectives)))
            if not ge_all:
                continue
            gt_one = any(uv[i] > vv[i] + tie_tolerance for i in range(len(objectives)))
            if gt_one:
                dominators.append(u)
        if dominators:
            dominated_by[v] = sorted(dominators)
        else:
            frontier.append(v)

    return {
        "objectives": objectives,
        "directions": dict(directions),
        "n_objectives": len(objectives),
        "tie_tolerance": tie_tolerance,
        "frontier": frontier,
        "dominated_by": dominated_by,
        "excluded_variants": excluded,
        "eligible_count": len(vids),
    }


def compute_pareto_2d_projection(
    variants: Mapping[str, Mapping[str, Observation | float | None]],
    x_objective: str,
    y_objective: str,
    *,
    x_direction: Literal["maximize", "minimize"] = "maximize",
    y_direction: Literal["maximize", "minimize"] = "maximize",
    full_frontier: Sequence[str] | None = None,
    tie_tolerance: float = 1e-9,
    missing_policy: Literal["exclude", "strict_error"] = "exclude",
) -> dict[str, Any]:
    """Compute a 2D Pareto projection and explicitly contrast it with the full frontier."""
    proj = compute_pareto_frontier(
        variants,
        {x_objective: x_direction, y_objective: y_direction},
        tie_tolerance=tie_tolerance,
        missing_policy=missing_policy,
    )
    proj_set = set(proj["frontier"])
    full_set = set(full_frontier) if full_frontier is not None else None

    points: list[dict[str, Any]] = []
    for vid in sorted(variants.keys()):
        ox = _extract_obs(variants[vid].get(x_objective))
        oy = _extract_obs(variants[vid].get(y_objective))
        points.append(
            {
                "variant": vid,
                "x": ox.value if ox.is_ok else None,
                "y": oy.value if oy.is_ok else None,
                "x_status": ox.status.value,
                "y_status": oy.status.value,
                "on_2d_frontier": vid in proj_set,
                "on_full_frontier": (vid in full_set) if full_set is not None else None,
            }
        )

    # Sort 2D frontier points along x for clean line plotting
    frontier_points = sorted(
        (p for p in points if p["on_2d_frontier"] and p["x"] is not None and p["y"] is not None),
        key=lambda p: (float(p["x"]), float(p["y"])),
    )

    return {
        "x_objective": x_objective,
        "y_objective": y_objective,
        "x_direction": x_direction,
        "y_direction": y_direction,
        "frontier_2d": proj["frontier"],
        "dominated_in_2d": proj["dominated_by"],
        "excluded_variants": proj["excluded_variants"],
        "points": points,
        "frontier_polyline": frontier_points,
        "full_only_variants": sorted(full_set - proj_set) if full_set is not None else None,
    }
