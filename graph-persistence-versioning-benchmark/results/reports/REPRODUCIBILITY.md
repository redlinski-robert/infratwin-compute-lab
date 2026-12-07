# GRAPH-BENCH-02: Reproducibility & Operations Guide

## Environment & Versions Recorded
- **OS:** `Windows-11-10.0.26300-SP0`
- **Python (Host / Container):** `3.13.17` / `Python 3.12` (`infratwin-graph-bench-python:latest`)
- **Database Images (Pinned/Verified):**
  - PostgreSQL: `postgres:17-alpine@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b`
  - Neo4j: `infratwin-graph-bench-neo4j:latest` (`neo4j:5.26-community`)
  - Object Storage (S3): `pgsty/silo:RELEASE.2026-09-16T00-00-00Z`
- **Deterministic Primary Seed:** `20261207` (`Xoshiro256StarStar` PRNG reused from `GRAPH-BENCH-01`)
- **Analysis Config Digest:** `d98690f204cbdd499167e15f5ac7f1a04b3b78fbfa2c11da344f7093152d2dfb`

## Step-by-Step Reproduction Commands (PowerShell 7)

```powershell
cd graph-persistence-versioning-benchmark

# 1. Run unit, generative (Hypothesis), and live P01-P12 PostgreSQL/Neo4j oracle parity tests
.\scripts\Run-Benchmark.ps1 -Profile smoke -Stage tests -Tests

# 2. Run Smoke, Quick, or Standard benchmark profiles (resumable via manifest)
.\scripts\Run-Benchmark.ps1 -Profile smoke
.\scripts\Run-Benchmark.ps1 -Profile quick
.\scripts\Run-Benchmark.ps1 -Profile standard

# 3. Resume an interrupted run without repeating completed stages
.\scripts\Run-Benchmark.ps1 -Profile standard -Resume

# 4. Run a single stage or specific variant
.\scripts\Run-Benchmark.ps1 -Profile quick -Stage Snapshot -Variant P07

# 5. Regenerate economic projections, Monte Carlo, OAT, Pareto, 27 charts, and 12 reports without re-running benchmarks
.\scripts\Generate-Reports.ps1

# 6. Stop or clean only infratwin-graph-bench-02 resources
.\scripts\Stop-Environment.ps1
.\scripts\Clean-ExperimentData.ps1
```
