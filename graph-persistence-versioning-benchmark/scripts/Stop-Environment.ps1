<#
.SYNOPSIS
    Stop ONLY `infratwin-graph-bench-02` containers (preserves volumes and all other Docker projects).
#>
$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = Split-Path -Parent $ModuleRoot
$VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$Py = if (Test-Path $VenvPy) { $VenvPy } else { (Get-Command python -ErrorAction Stop).Source }
& $Py (Join-Path $ModuleRoot "benchmarks\orchestrator.py") --teardown
