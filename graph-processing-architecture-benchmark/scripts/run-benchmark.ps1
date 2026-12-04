<#
.SYNOPSIS
    PowerShell automation runner for Graph Processing Architecture Benchmark (EXP-04).
.DESCRIPTION
    Provides independent entrypoints for benchmark execution, data validation,
    statistical/Monte Carlo analysis, and chart generation:
    - init: build isolated Docker benchmark images (Python, Neo4j, C#/.NET 10)
    - datasets: generate deterministic synthetic graph datasets
    - unit-tests: run deterministic analysis, chart & oracle pytest suites in Docker
    - validate-data: validate raw JSON completeness & numeric integrity
    - analyze: run full statistical, decision-matrix, OAT, Pareto, MC & chart pipeline
    - mc: run Monte Carlo & convergence analysis without regenerating charts
    - charts: regenerate PNG + SVG charts from processed JSON without re-running benchmarks
    - smoke, validate, stage1..stage7, extended-l-xl, short, standard, extended, resume, teardown
#>
param(
    [ValidateSet(
        "init", "datasets", "smoke", "validate",
        "validate-data", "unit-tests", "analyze", "mc", "charts",
        "stage1", "stage2", "stage3", "stage4", "stage5", "stage6", "stage7", "extended-l-xl",
        "short", "standard", "extended", "resume", "teardown"
    )]
    [string]$Action = "smoke"
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = Split-Path -Parent $ModuleRoot
$Py = (Get-Command python -ErrorAction SilentlyContinue).Source
if (-not $Py) { throw "Python 3 not found in PATH." }

function Invoke-DockerAnalysis([string[]]$ScriptArgs) {
    docker run --rm -e PYTHONPATH=/repo -v "${RepoRoot}:/repo:rw" infratwin-graph-bench-python:latest python3 /repo/graph-processing-architecture-benchmark/benchmarks/stats_and_analysis.py @ScriptArgs
}

switch ($Action) {
    "init" {
        Write-Host "[INIT] Building isolated benchmark images (Python, Neo4j, C#/.NET 10)..."
        docker build -t infratwin-graph-bench-python:latest -f "$ModuleRoot\infrastructure\Dockerfile.python" "$ModuleRoot"
        docker build -t infratwin-graph-bench-neo4j:latest -f "$ModuleRoot\infrastructure\Dockerfile.neo4j" "$ModuleRoot"
        docker build -t infratwin-graph-bench-csharp:latest -f "$ModuleRoot\infrastructure\Dockerfile.csharp" "$ModuleRoot"
        Write-Host "[INIT] Images built cleanly."
    }
    "datasets" {
        & $Py "$ModuleRoot\generators\graph_generator.py" --out "$ModuleRoot\datasets" --sizes XS S M L
    }
    "unit-tests" {
        docker run --rm -e PYTHONPATH=/repo -v "${RepoRoot}:/repo:rw" infratwin-graph-bench-python:latest pytest -v -o cache_dir=/tmp/pytest_cache /repo/tests/analysis/ /repo/graph-processing-architecture-benchmark/validation/test_correctness_and_parity.py
    }
    "validate-data" {
        Invoke-DockerAnalysis @("--mode", "validate")
    }
    "analyze" {
        Invoke-DockerAnalysis @("--mode", "analyze")
    }
    "mc" {
        Invoke-DockerAnalysis @("--mode", "mc")
    }
    "charts" {
        Invoke-DockerAnalysis @("--mode", "charts")
    }
    "extended-l-xl" {
        & $Py "$ModuleRoot\benchmarks\run_extended_L_and_XL.py"
    }
    "short" {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage all --mode short
    }
    "standard" {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage all --mode standard
    }
    "extended" {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage all --mode extended
    }
    "resume" {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage all --mode standard --resume
    }
    "teardown" {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage teardown
    }
    default {
        & $Py "$ModuleRoot\benchmarks\orchestrator.py" --stage $Action --mode standard
    }
}
