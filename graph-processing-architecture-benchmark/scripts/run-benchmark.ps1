<#
.SYNOPSIS
    PowerShell automation runner for Graph Processing Architecture Benchmark (Section 25).
.DESCRIPTION
    Provides convenient entrypoints for initializing images, generating datasets, running
    validation, executing single stages, short/standard/extended benchmarks, resuming
    interrupted runs, processing results, generating reports, and safe teardown of ONLY
    the isolated `infratwin-graph-bench` Docker project.
#>
param(
    [ValidateSet("init", "datasets", "smoke", "validate", "stage1", "stage2", "stage3", "stage4", "stage5", "stage6", "stage7", "analyze", "short", "standard", "extended", "resume", "teardown")]
    [string]$Action = "smoke"
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$Py = (Get-Command python -ErrorAction SilentlyContinue).Source
if (-not $Py) { throw "Python 3 not found in PATH." }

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
