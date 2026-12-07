<#
.SYNOPSIS
    PowerShell 7 runner for GRAPH-BENCH-02 (Graph Persistence, Versioning & Snapshot Scalability Benchmark).
.EXAMPLE
    .\scripts\Run-Benchmark.ps1 -Profile smoke
    .\scripts\Run-Benchmark.ps1 -Profile quick
    .\scripts\Run-Benchmark.ps1 -Profile standard
    .\scripts\Run-Benchmark.ps1 -Stage Snapshot
    .\scripts\Run-Benchmark.ps1 -Variant P07
    .\scripts\Run-Benchmark.ps1 -Resume
    .\scripts\Run-Benchmark.ps1 -Tests
#>
[CmdletBinding()]
param(
    [ValidateSet("smoke", "quick", "standard", "extended", "stress")]
    [string]$Profile = "smoke",

    [string]$Stage = "all",

    [string[]]$Variant = @(),

    [switch]$Resume,

    [switch]$Tests
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$RepoRoot = Split-Path -Parent $ModuleRoot
$VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$Py = if (Test-Path $VenvPy) { $VenvPy } else { (Get-Command python -ErrorAction Stop).Source }

$argsList = @(
    (Join-Path $ModuleRoot "benchmarks\orchestrator.py"),
    "--profile", $Profile,
    "--stage", $Stage
)
if ($Variant.Count -gt 0) {
    $argsList += "--variant"
    $argsList += $Variant
}
if ($Resume) { $argsList += "--resume" }
if ($Tests)  { $argsList += "--tests" }

Write-Host "[GRAPH-BENCH-02] Running: $Py $($argsList -join ' ')"
& $Py @argsList
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
