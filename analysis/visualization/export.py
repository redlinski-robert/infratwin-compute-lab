"""Unified Matplotlib style loading, value formatting, and PNG/SVG chart export."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

CHART_STYLE_PATH = Path(__file__).resolve().parent / "research.mplstyle"


def apply_research_style() -> None:
    """Apply the shared InfraTwin Compute Lab Matplotlib stylesheet."""
    if CHART_STYLE_PATH.exists():
        plt.style.use(str(CHART_STYLE_PATH))


def format_metric(val: float | None, decimals: int = 2, suffix: str = "", na_label: str = "N/A") -> str:
    """Format a numeric metric strictly at presentation time; never render missing as 0."""
    if val is None:
        return na_label
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return na_label
    if fv != fv:  # NaN check without math import
        return na_label
    return f"{fv:.{decimals}f}{suffix}"


def save_figure(
    fig: plt.Figure,
    out_dir: str | Path,
    stem: str,
    *,
    formats: Sequence[str] = ("png", "svg"),
    dpi: int = 150,
    close: bool = True,
) -> list[dict[str, Any]]:
    """Export a Matplotlib figure to PNG and optional SVG with SHA-256 checksums."""
    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    exported: list[dict[str, Any]] = []
    for fmt in formats:
        ext = fmt.lower().lstrip(".")
        path = target_dir / f"{stem}.{ext}"
        fig.savefig(path, format=ext, dpi=dpi if ext == "png" else None)
        exported.append(
            {
                "format": ext,
                "filename": path.name,
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    if close:
        plt.close(fig)
    return exported


@dataclass
class ChartRegistry:
    """Tracks every generated chart together with its exact data source and config version."""

    experiment_id: str
    config_version: str
    config_sha256: str
    entries: list[dict[str, Any]] = field(default_factory=list)

    def register(
        self,
        chart_id: str,
        title: str,
        data_source: str,
        files: list[dict[str, Any]],
        *,
        notes: str = "",
    ) -> None:
        self.entries.append(
            {
                "chart_id": chart_id,
                "title": title,
                "data_source": data_source,
                "files": files,
                "notes": notes,
            }
        )

    def write_manifest(self, path: str | Path) -> Path:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "experiment_id": self.experiment_id,
            "config_version": self.config_version,
            "config_sha256": self.config_sha256,
            "chart_count": len(self.entries),
            "charts": self.entries,
        }
        p.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return p
