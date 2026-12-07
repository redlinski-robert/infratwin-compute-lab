#!/usr/bin/env python3
"""Cross-platform Python CLI entrypoint mirroring scripts/Run-Benchmark.ps1."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from benchmarks.orchestrator import run_orchestrator, teardown_all

if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description="GRAPH-BENCH-02 CLI runner")
    p.add_argument("--profile", default="smoke", choices=["smoke", "quick", "standard", "extended", "stress"])
    p.add_argument("--stage", default="all")
    p.add_argument("--variant", nargs="*", default=None)
    p.add_argument("--resume", action="store_true")
    p.add_argument("--tests", action="store_true")
    p.add_argument("--teardown", action="store_true")
    a = p.parse_args()
    if a.teardown:
        teardown_all(remove_volumes=False)
    else:
        run_orchestrator(profile=a.profile, stage=a.stage, variants=a.variant, resume=a.resume, run_integration_tests=a.tests)
