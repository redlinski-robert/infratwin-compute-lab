<#
.SYNOPSIS
    Start isolated GRAPH-BENCH-02 Docker environment (PostgreSQL 17 + Runner, optional Neo4j / Silo).
#>
[CmdletBinding()]
param(
    [switch]$WithNeo4j,
    [switch]$WithObjectStorage
)

$ErrorActionPreference = "Stop"
$ModuleRoot = Split-Path -Parent $PSScriptRoot
$composeFile = Join-Path $ModuleRoot "docker-compose.yml"
$profiles = @("--profile", "base")
if ($WithNeo4j) { $profiles += @("--profile", "neo4j") }
if ($WithObjectStorage) { $profiles += @("--profile", "object-storage") }

& docker compose -p infratwin-graph-bench-02 -f $composeFile @profiles up -d
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "[GRAPH-BENCH-02] Isolated environment started."
