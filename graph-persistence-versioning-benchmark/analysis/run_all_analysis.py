"""Master post-processing runner: Cost Model -> MC Growth -> MCDA/OAT/Pareto -> 27 Charts -> 12 Reports + ADR.

Executes strictly from existing raw measurements in `results/raw/` without re-running benchmarks.
"""
from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
BENCH02_ROOT = HERE.parent
REPO_ROOT = BENCH02_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _load_local(name: str):
    spec = importlib.util.spec_from_file_location(f"gb02_analysis_{name}", HERE / f"{name}.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full GRAPH-BENCH-02 analysis, chart & report pipeline.")
    parser.add_argument("--skip-charts", action="store_true")
    args = parser.parse_args()

    print("[1/5] Running economic cost model (1m/1y/3y/5y across 1k..1M graphs)...")
    cm = _load_local("cost_model")
    cm.run_cost_analysis()

    print("[2/5] Running Monte Carlo A (data growth & resource consumption forecast, 10k draws)...")
    mcg = _load_local("monte_carlo_growth")
    mcg.run_monte_carlo_growth_forecast()

    print("[3/5] Running Monte Carlo B + OAT + Pareto + MCDA (reusing shared analysis/ package)...")
    da = _load_local("decision_analysis")
    res_dec = da.run_decision_analysis()
    print("      Qualified:", res_dec["qualified_variants"], "| Winner:", res_dec["baseline_evaluation"]["ranking"]["winners"])

    if not args.skip_charts:
        print("[4/5] Generating PNG + SVG visualization suite (research.mplstyle)...")
        ch = _load_local("charts")
        c_out = ch.generate_all_charts()
        print(f"      Generated {c_out['chart_count']} PNG+SVG charts.")
    else:
        print("[4/5] Skipping charts (--skip-charts).")

    print("[5/5] Generating all 12 markdown reports + ADR...")
    rg = _load_local("report_generator")
    files = rg.generate_all_reports()
    print(f"      Generated {len(files)} reports in results/reports/.")


if __name__ == "__main__":
    main()
