"""Unified CLI entrypoint for Experiment 04 statistical analysis, Monte Carlo & charting.

Routes all statistical aggregation, decision matrix evaluation, OAT sensitivity,
Pareto frontier computation, Monte Carlo convergence/uncertainty modeling, and
dual PNG+SVG chart rendering through the shared `analysis/` package and
`exp04_adapter.py`.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

EXP_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = EXP_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(EXP_ROOT) not in sys.path:
    sys.path.insert(0, str(EXP_ROOT))

from analysis.config import load_config
from benchmarks.exp04_adapter import (
    DEFAULT_ANALYSIS_CONFIG,
    _load_stage_files,
    generate_charts_bundle,
    run_analysis,
    validate_exp04_raw_data,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Experiment 04 Analytical Pipeline")
    parser.add_argument(
        "--mode",
        default="analyze",
        choices=["validate", "analyze", "mc", "charts"],
        help="Execution mode (default: analyze)",
    )
    parser.add_argument("--raw-dir", default=str(EXP_ROOT / "results" / "raw"), help="Directory containing stage1..stage7 raw JSONs")
    parser.add_argument("--processed-dir", default=str(EXP_ROOT / "results" / "processed"), help="Output directory for processed JSON & CSV tables")
    parser.add_argument("--charts-dir", default=str(EXP_ROOT / "results" / "reports" / "charts"), help="Output directory for PNG + SVG charts")
    parser.add_argument("--config", default=str(DEFAULT_ANALYSIS_CONFIG), help="Declarative analysis config JSON/YAML")
    parser.add_argument("--run-label", default="EXP-04", help="Experiment run label recorded in outputs")
    parser.add_argument("--no-charts", action="store_true", help="Skip chart rendering")
    parser.add_argument("--processed-json", default="", help="Existing consolidated_analysis.json for --mode charts")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    processed_dir = Path(args.processed_dir)
    charts_dir = Path(args.charts_dir)
    config_path = Path(args.config)

    if args.mode == "validate":
        rep = validate_exp04_raw_data(raw_dir)
        print(json.dumps(rep, indent=2))
        if not rep["core_metrics_valid"]:
            sys.exit(1)
        return

    if args.mode == "charts":
        pjson = Path(args.processed_json) if args.processed_json else (processed_dir / "consolidated_analysis.json")
        data = json.loads(pjson.read_text(encoding="utf-8"))
        cfg = load_config(config_path)
        st = _load_stage_files(raw_dir)
        manifest_p = generate_charts_bundle(data, st, charts_dir, cfg)
        print(json.dumps({"charts_manifest": str(manifest_p)}, indent=2))
        return

    res = run_analysis(
        raw_dir,
        processed_dir,
        charts_dir,
        config_path=config_path,
        run_label=args.run_label,
        generate_charts=(not args.no_charts and args.mode != "mc"),
    )
    summary = {
        "run_label": res["run_label"],
        "config_version": res["config_version"],
        "top3": res["decision_matrix"]["baseline_ranking"]["tiers"][:3],
        "pareto_11d": res["pareto"]["full_11_criteria"]["frontier"],
        "pareto_4d_macro": res["pareto"]["macro_4_objectives"]["frontier"],
        "pareto_2d_proj": res["pareto"]["projection_2d"]["frontier_2d"],
        "mc_selected_iterations": res["monte_carlo"]["selected_iterations"],
        "mc03_pm25_top3": sorted(
            ((v, round(100.0 * d["proportional_win_share"], 2)) for v, d in res["monte_carlo"]["MC-03_uniform_pm25"]["variants"].items()),
            key=lambda x: -x[1],
        )[:3],
        "oat_crossovers": len(res["oat_sensitivity"]["crossover_points"]),
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
