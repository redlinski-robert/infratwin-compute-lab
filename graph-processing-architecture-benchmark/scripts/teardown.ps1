<#
.SYNOPSIS
    Safe teardown script stopping and removing ONLY `infratwin-graph-bench` containers, networks, and volumes.
#>
$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
python "$ModuleRoot\benchmarks\orchestrator.py" --stage teardown
