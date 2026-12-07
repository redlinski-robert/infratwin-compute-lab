<#
.SYNOPSIS
    Safely remove ONLY containers, networks, and volumes belonging to `infratwin-graph-bench-02`.
    NEVER runs global `docker system prune` and NEVER removes previous experiments' results.
#>
[CmdletBinding()]
param(
    [switch]$IncludeRawResults
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = Split-Path -Parent $ModuleRoot
$VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$Py = if (Test-Path $VenvPy) { $VenvPy } else { (Get-Command python -ErrorAction Stop).Source }

& $Py (Join-Path $ModuleRoot "benchmarks\orchestrator.py") --clean-volumes
if ($IncludeRawResults) {
    $rawDir = Join-Path $ModuleRoot "results\raw"
    if (Test-Path $rawDir) {
        Get-ChildItem -Path $rawDir -File | Remove-Item -Force
        Write-Host "[GRAPH-BENCH-02] Cleared results/raw/ for GRAPH-BENCH-02 only."
    }
}
