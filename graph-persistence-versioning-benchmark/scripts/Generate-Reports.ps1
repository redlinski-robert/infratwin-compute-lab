<#
.SYNOPSIS
    Re-generate all processed aggregates, economic cost projections, Monte Carlo, OAT,
    Pareto frontiers, 25+ charts (PNG + SVG), and all 12 markdown reports + ADR WITHOUT re-running benchmarks.
#>
[CmdletBinding()]
param(
    [switch]$SkipCharts
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = Split-Path -Parent $ModuleRoot

$cmd = @(
    "run", "--rm",
    "-e", "PYTHONPATH=/repo:/repo/graph-processing-architecture-benchmark:/repo/graph-persistence-versioning-benchmark",
    "-v", "${RepoRoot}:/repo:rw",
    "infratwin-graph-bench-python:latest",
    "python3", "/repo/graph-persistence-versioning-benchmark/analysis/run_all_analysis.py"
)
if ($SkipCharts) { $cmd += "--skip-charts" }

Write-Host "[GRAPH-BENCH-02] Generating analysis, charts, reports & ADR from raw measurements..."
& docker @cmd
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
