# InfraTwin Compute Lab - Comparative Benchmark Report

- **Generated (UTC):** `2026-12-02T10:20:39Z`
- **OS / Kernel:** `Linux-6.18.58.1-microsoft-standard-WSL2-x86_64-with-glibc2.39` (`x86_64`)
- **CPU:** `Intel(R) Core(TM) Ultra 5 135H` (`18` logical cores)
- **RAM:** `7.47 GB` container VM (`Host Windows 11 x64 has 15.4 GB physical RAM; Docker Desktop Linux VM allocated ~7.5 GB`)
- **Toolchains:** Python `3.12.3` (NumPy `2.5.5`) vs .NET `10.0.404` (`Release`, `GC.IsServerGC=false`)
- **Initial PoC Baseline Commit (read-only):** `828f2b6`
- **Compared Variants:** `Variant A` = initial Proof-of-Concept Python prototype (prior to performance engineering); `Variant B` = refined Python candidate (production-engineered algorithms/data structures); `Variant C` = hybrid Python + `.NET 10` Release core

## Hardware Coverage Matrix
| Hardware Class | Status |
|---|---|
| `tested_container_on_owner_workstation` | EXECUTED (Intel 18 logical cores, 7.5 GB Docker Linux VM on 15.4 GB Windows 11 host) |
| `low_power_8gb_laptop` | NOT_EXECUTED |
| `midrange_16gb_baremetal_linux` | NOT_EXECUTED |
| `workstation_32gb_64gb` | NOT_EXECUTED |
| `dedicated_server` | NOT_EXECUTED |

> **Native Windows 11 Empirical Finding:** On native Windows 11 host with Smart App Control / Application Control enabled, unsigned locally compiled .NET assemblies (InfraTwin.Poc.Runner.dll/.exe) failed to load with FileLoadException (0x800711C7). Containerized Linux execution (matching InfraTwin Studio Docker deployment) executed cleanly with 0 warnings/errors.

## 1. Synthetic Graphs (Warm Compute, p50 ms)
| Operation | Nodes | Edges | Topo | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C | B=C Digest |
|---|---:|---:|---|---:|---:|---:|---:|---:|:---:|
| `failure_propagation` | 100 | 163 | mixed | 13.133 | 0.361 | 0.407 | 36.38x | 0.89x | EXACT |
| `failure_propagation` | 1,000 | 1,638 | mixed | 250.117 | 3.63 | 3.766 | 68.9x | 0.96x | EXACT |
| `graph_build_and_traverse` | 1,000 | 1,638 | mixed | 27.858 | 2.005 | 2.51 | 13.89x | 0.8x | EXACT |
| `failure_propagation` | 1,000 | 3,387 | dense | SKIPPED_O_E2_LIMIT | 6.826 | 4.016 | -x | 1.7x | EXACT |
| `failure_propagation` | 10,000 | 16,405 | mixed | SKIPPED_O_E2_LIMIT | 116.279 | 51.789 | -x | 2.25x | EXACT |
| `failure_propagation` | 10,000 | 33,903 | dense | SKIPPED_O_E2_LIMIT | 311.039 | 60.445 | -x | 5.15x | EXACT |
| `failure_propagation` | 100,000 | 164,071 | mixed | SKIPPED_O_E2_LIMIT | 1239.314 | 416.503 | -x | 2.98x | EXACT |
| `graph_build_and_traverse` | 10,000 | 16,405 | mixed | SKIPPED_O_E2_LIMIT | 95.346 | 37.802 | -x | 2.52x | EXACT |
| `graph_build_and_traverse` | 100,000 | 164,071 | mixed | SKIPPED_O_E2_LIMIT | 1070.689 | 381.46 | -x | 2.81x | EXACT |

## 2. Discrete Event Simulation (10k .. 1M Events, p50 ms)
| Target Events | Processed | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B ev/s | C ev/s | A->B | B->C |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 784 | 53.408 | 0.947 | 0.922 | 827,878 | 850,325 | 56.4x | 1.03x |
| 10,000 | 7,772 | 1112.71 | 12.247 | 8.39 | 634,604 | 926,341 | 90.86x | 1.46x |
| 100,000 | 77,878 | SKIPPED_EXCEEDS_STUDIO_CAP | 274.582 | 98.071 | 283,624 | 794,098 | -x | 2.8x |
| 1,000,000 | 774,280 | SKIPPED_EXCEEDS_STUDIO_CAP | 5906.681 | 672.856 | 131,086 | 1,150,737 | -x | 8.78x |

## 3. Security Scenario Exploration (p50 ms)
| Nodes | Max Depth | Max Paths | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B->C |
|---:|---:|---:|---:|---:|---:|---:|
| 200 | 8 | 500 | 16.813 | 8.305 | 1.543 | 5.38x |
| 1,000 | 8 | 500 | 66.01 | 19.028 | 3.535 | 5.38x |
| 5,000 | 8 | 1000 | 393.363 | 73.619 | 10.159 | 7.25x |

## 4. Populations (1k .. 10M Aggregated) & Independent Cohort Scaling (p50 ms)
| Participants | Cohorts | Steps | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 16 | 40 | 41.22 | 1.903 | 1.85 | 21.66x | 1.03x |
| 10,000 | 16 | 40 | 56.11 | 2.6 | 2.513 | 21.58x | 1.03x |
| 100,000 | 16 | 40 | 68.544 | 3.756 | 3.068 | 18.25x | 1.22x |
| 1,000,000 | 16 | 40 | 82.096 | 4.253 | 4.0 | 19.3x | 1.06x |
| 10,000,000 | 16 | 40 | 89.945 | 4.747 | 4.296 | 18.95x | 1.1x |

### Cohort Scaling (1M Participants, Varying Cohorts & Merge)
| Initial Cohorts | Steps | Merge | Peak Cohorts | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | B->C |
|---:|---:|:---:|---:|---:|---:|---:|---:|
| 10 | 40 | True | 338 | 81.567 | 6.209 | 4.426 | 1.4x |
| 100 | 40 | True | 340 | 105.506 | 5.106 | 3.999 | 1.28x |
| 1,000 | 20 | True | 1,000 | 53.834 | 4.453 | 2.558 | 1.74x |
| 5,000 | 10 | True | 5,000 | SKIPPED_SLOW_DEEPCOPY | 9.597 | 3.596 | 2.67x |
| 200 | 8 | False | 87,400 | 587.636 | 148.882 | 113.603 | 1.31x |

## 5. AST/DSL Rules & Exact Decimal Financial Summation (p50 ms)
| Components | Rules | Total Evals | Variant A (ms) | Variant B (ms) | Variant C warm (ms) | A->B | B->C |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 20 | 4,000 | 251.149 | 7.303 | 2.009 | 34.39x | 3.64x |
| 500 | 50 | 25,000 | 2700.903 | 45.6 | 9.269 | 59.23x | 4.92x |
| 2,000 | 50 | 100,000 | SKIPPED_SLOW_CONTEXT_REBUILD | 183.296 | 39.403 | -x | 4.65x |
| 10,000 | 50 | 500,000 | SKIPPED_SLOW_CONTEXT_REBUILD | 905.201 | 95.938 | -x | 9.44x |

## 6. End-to-End Integration & IPC Overhead (Section 26, p50 ms)
| Case | Payload (bytes) | Variant B In-Process (ms) | C On-Demand `--file` (ms) | C On-Demand `--stdin` (ms) | C Persistent `--worker` (ms) | E2E B / C_worker |
|---|---:|---:|---:|---:|---:|---:|
| `small_graph_100` | 97,001 | 0.345 | 181.851 | 150.681 | 4.082 | **0.08x** |
| `medium_graph_10k` | 9,630,570 | 109.687 | 641.505 | 593.534 | 295.832 | **0.37x** |
| `heavy_graph_100k` | 96,343,358 | 1441.574 | 3235.206 | 3547.125 | 3338.959 | **0.43x** |
| `medium_des_100k` | 18,346,663 | 337.47 | 1283.934 | 962.553 | 414.388 | **0.81x** |
| `heavy_security_5k` | 5,891,056 | 80.37 | 409.866 | 372.723 | 172.169 | **0.47x** |
| `heavy_ast_10kx50` | 5,850,444 | 1005.496 | 2749.781 | 934.283 | 353.23 | **2.85x** |
| `heavy_cohorts_87k` | 23,041 | 182.798 | 363.724 | 318.449 | 145.639 | **1.26x** |

## 7. Local-First RAM, Publish Size & Cancellation
- **Python benchmark process RSS:** `506.55 MB`
- **.NET on-demand idle RSS:** `0.0 MB`
- **.NET persistent warm worker idle RSS:** `31.32 MB`
- **.NET persistent worker RSS after 100k-node graph:** `1434.94 MB`
- **.NET framework-dependent publish size:** `195.04 KB` (Framework-dependent output is tiny (~0.2 MB), but requires .NET 10 runtime (~110 MB installed or ~90 MB container layer) OR self-contained publish (~65-80 MB per OS/arch).)
- **.NET process-tree cancellation reaction latency:** `547.98 ms`
