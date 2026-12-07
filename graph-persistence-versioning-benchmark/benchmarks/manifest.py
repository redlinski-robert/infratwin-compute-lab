"""Resumable manifest, hardware/resource guards, and statistical summary helpers for GRAPH-BENCH-02."""
from __future__ import annotations

import json
import os
import platform
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil
import yaml

BENCH02_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from analysis.statistical_methods import summarize_distribution

RAW_DIR = BENCH02_ROOT / "results" / "raw"
PROC_DIR = BENCH02_ROOT / "results" / "processed"
CHARTS_DIR = BENCH02_ROOT / "results" / "charts"
REPORTS_DIR = BENCH02_ROOT / "results" / "reports"
PROFILES_DIR = BENCH02_ROOT / "configs" / "profiles"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_profile(profile_name: str) -> dict[str, Any]:
    p = PROFILES_DIR / f"{profile_name}.yaml"
    if not p.exists():
        raise FileNotFoundError(f"Profile not found: {p}")
    return yaml.safe_load(p.read_text(encoding="utf-8"))


def summarize_samples(values: list[float], *, seed: int = 20261207) -> dict[str, Any]:
    """Compute exact min, max, mean, median/p50, p95, p99, std, and 95% bootstrap CI using shared analysis package."""
    clean = [float(v) for v in values if v is not None]
    if not clean:
        return {
            "status": "NOT_TESTED",
            "n": 0,
            "min": None,
            "max": None,
            "mean": None,
            "median": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "std": None,
            "ci_low": None,
            "ci_high": None,
        }
    s = summarize_distribution(clean, n_boot=500, seed=seed)
    ci = s.get("ci_median") or [s["p50"], s["p50"]]
    return {
        "status": "MEASURED",
        "n": int(s["n"]),
        "min": round(float(s["min"]), 4),
        "max": round(float(s["max"]), 4),
        "mean": round(float(s["mean"]), 4),
        "median": round(float(s["p50"]), 4),
        "p50": round(float(s["p50"]), 4),
        "p95": round(float(s["p95"]), 4),
        "p99": round(float(s["p99"]), 4),
        "std": round(float(s["stdev"] or 0.0), 4),
        "ci_low": round(float(ci[0]), 4) if isinstance(ci, (list, tuple)) and len(ci) >= 2 and ci[0] is not None else round(float(s["p50"]), 4),
        "ci_high": round(float(ci[1]), 4) if isinstance(ci, (list, tuple)) and len(ci) >= 2 and ci[1] is not None else round(float(s["p50"]), 4),
    }


def detect_environment() -> dict[str, Any]:
    vm = psutil.virtual_memory()
    disk = shutil.disk_usage(str(BENCH02_ROOT))
    return {
        "timestamp_utc": utc_now(),
        "os": platform.platform(),
        "python_version": platform.python_version(),
        "cpu_logical": os.cpu_count(),
        "ram_total_mib": round(vm.total / (1024 * 1024), 1),
        "ram_available_mib": round(vm.available / (1024 * 1024), 1),
        "disk_total_gb": round(disk.total / (1024**3), 2),
        "disk_free_gb": round(disk.free / (1024**3), 2),
    }


class ResourceGuard:
    """Enforces RAM, disk, and wall-clock limits before launching heavy scale points."""

    def __init__(self, *, max_ram_mib: float = 2200.0, max_disk_mb: float = 4096.0, max_total_seconds: float = 3600.0) -> None:
        self.max_ram_mib = float(max_ram_mib)
        self.max_disk_mb = float(max_disk_mb)
        self.max_total_seconds = float(max_total_seconds)
        self.started_at = time.monotonic()

    def check(self, *, estimated_extra_ram_mib: float = 0.0, estimated_extra_disk_mb: float = 0.0) -> tuple[bool, str]:
        elapsed = time.monotonic() - self.started_at
        if elapsed > self.max_total_seconds:
            return False, f"elapsed {elapsed:.1f}s > max_total_seconds {self.max_total_seconds:.1f}s"
        proc_rss_mib = psutil.Process().memory_info().rss / (1024 * 1024)
        if proc_rss_mib + estimated_extra_ram_mib > self.max_ram_mib:
            return False, f"projected RSS {proc_rss_mib + estimated_extra_ram_mib:.1f} MiB > limit {self.max_ram_mib:.1f} MiB"
        disk = shutil.disk_usage(str(BENCH02_ROOT))
        free_mb = disk.free / (1024 * 1024)
        if free_mb - estimated_extra_disk_mb < 2048.0:
            return False, f"free disk {free_mb:.1f} MB too low for +{estimated_extra_disk_mb:.1f} MB"
        if estimated_extra_disk_mb > self.max_disk_mb:
            return False, f"estimated dataset {estimated_extra_disk_mb:.1f} MB > max_disk_mb {self.max_disk_mb:.1f} MB"
        return True, "ok"


class ExecutionManifest:
    """Resumable JSON checkpoint manifest tracking completed stages & metadata."""

    def __init__(self, profile: str, path: Path | None = None) -> None:
        RAW_DIR.mkdir(parents=True, exist_ok=True)
        self.path = path or (RAW_DIR / f"manifest_{profile}.json")
        self.profile = profile
        if self.path.exists():
            self.data = json.loads(self.path.read_text(encoding="utf-8"))
        else:
            self.data = {
                "study_id": "GRAPH-BENCH-02",
                "profile": profile,
                "created_utc": utc_now(),
                "updated_utc": utc_now(),
                "environment": detect_environment(),
                "stages": {},
            }
            self.save()

    def is_stage_done(self, stage_key: str) -> bool:
        st = self.data.get("stages", {}).get(stage_key)
        return isinstance(st, dict) and st.get("status") == "COMPLETED"

    def mark_stage(self, stage_key: str, status: str, *, output_file: str | None = None, duration_s: float = 0.0, note: str = "") -> None:
        self.data.setdefault("stages", {})[stage_key] = {
            "status": status,
            "output_file": output_file,
            "duration_s": round(duration_s, 3),
            "note": note,
            "updated_utc": utc_now(),
        }
        self.data["updated_utc"] = utc_now()
        self.save()

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=2), encoding="utf-8")
        tmp.replace(self.path)


def save_stage_json(stage_key: str, payload: dict[str, Any], profile: str) -> Path:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RAW_DIR / f"{stage_key}.json"
    wrapped = {
        "study_id": "GRAPH-BENCH-02",
        "profile": profile,
        "stage": stage_key,
        "timestamp_utc": utc_now(),
        **payload,
    }
    tmp = out_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(wrapped, indent=2), encoding="utf-8")
    tmp.replace(out_path)
    return out_path
