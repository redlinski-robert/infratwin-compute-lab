# Stage II & Stage IV: Snapshot Strategy & Checkpoint Optimization Report

- **Profile:** `standard` | **Graph Size:** `500` nodes | **Revisions:** `100` | **Reference Churn:** `5.0%`

## Snapshot Strategy Comparison (`P01`-`P12`, `MEASURED` at `5.0%`)

| Variant | Status | Commit p50 | DB SQL p50 | Serialize p50 | Compress Ratio | WAL/Rev | Disk/Rev | 1M Revs (EXTRAPOLATED) |
|---|---|---|---|---|---|---|---|---|
| P01 | MEASURED | 38.75 ms | 23.60 ms | 1.50 ms | 1.00x | 60.3 KiB | 79.4 KiB | 75.76 GB *(EXTRAP.)* |
| P02 | MEASURED | 28.71 ms | 4.15 ms | 6.64 ms | 11.59x | 37.6 KiB | 39.3 KiB | 37.46 GB *(EXTRAP.)* |
| P03 | MEASURED | 25.91 ms | 9.38 ms | 0.27 ms | 1.00x | 62.8 KiB | 50.6 KiB | 48.29 GB *(EXTRAP.)* |
| P04 | MEASURED | 36.51 ms | 9.12 ms | 2.23 ms | 8.34x | 16.8 KiB | 17.8 KiB | 17.01 GB *(EXTRAP.)* |
| P05 | MEASURED | 17.92 ms | 2.94 ms | 0.12 ms | 8.38x | 1.9 KiB | 3.0 KiB | 2.82 GB *(EXTRAP.)* |
| P06 | MEASURED | 21.82 ms | 8.96 ms | 0.33 ms | 1.00x | 47.5 KiB | 45.2 KiB | 43.11 GB *(EXTRAP.)* |
| P07 | MEASURED | 13.35 ms | 2.69 ms | 0.10 ms | 10.04x | 2.2 KiB | 3.7 KiB | 3.51 GB *(EXTRAP.)* |
| P08 | MEASURED | 17.10 ms | 3.62 ms | 0.12 ms | 10.04x | 4.4 KiB | 7.1 KiB | 6.79 GB *(EXTRAP.)* |
| P09 | MEASURED | 19.17 ms | 3.43 ms | 0.12 ms | 10.04x | 3.0 KiB | 3.5 KiB | 3.36 GB *(EXTRAP.)* |
| P10 | MEASURED | 226.42 ms | 57.87 ms | 1.44 ms | 1.00x | 997.9 KiB | 90.2 KiB* | 85.98 GB *(EXTRAP.)* |
| P11 | MEASURED | 28.74 ms | 12.05 ms | 4.22 ms | 1.64x | 98.7 KiB | 99.8 KiB | 95.14 GB *(EXTRAP.)* |
| P12 | MEASURED | 15.57 ms | 3.16 ms | 0.12 ms | 9.68x | 1.7 KiB | 3.4 KiB | 3.20 GB *(EXTRAP.)* |

> **Note on `P10*` (MVCC Bloat Separation):** `P10` reproduces InfraTwin Studio's `save_model` path (`DELETE + INSERT` on current-state tables `p10_components`/`p10_relationships`, full JSONB snapshot in `p10_snapshots`, `p10_outbox`, and Neo4j latest projection). Before `VACUUM`, consecutive full-replace writes accumulated `17.1 MiB` of transient MVCC dead tuples across `p10_components`/`p10_relationships` (generating `997.9 KiB/rev` WAL, ~450x higher than `P07`). Because current-state dead tuples are reclaimed by `VACUUM` and scale `O(Graphs x Nodes)` rather than `O(Revisions)`, the `Disk/Rev` and `1M Revs` columns count only append-only `p10_snapshots + p10_outbox` (`90.2 KiB/rev`).

![Change Pct vs Delta Size](../charts/07_change_pct_vs_delta_size.png)
![WAL vs Strategy](../charts/15_wal_vs_snapshot_strategy.png)
![Write Amplification](../charts/16_write_amplification.png)

## No-Op Revision Suppression Impact (`0%` Semantic Change)

Checking canonical `state_hash` before persisting avoids duplicating snapshots on layout-only or accidental re-saves:

| Variant | No-Op Suppression OFF | No-Op Suppression ON | Space Saved |
|---|---|---|---|
| P01 | 1.23 MiB | 160.0 KiB | 87.3% |
| P02 | 680.0 KiB | 120.0 KiB | 82.4% |
| P07 | 136.0 KiB | 136.0 KiB | 0.0% |

## Stage IV: Static vs Adaptive Checkpoint Optimization (`5.0%` churn)

Pareto-optimal configurations (minimizing disk, write latency, and reconstruction latency simultaneously): `adaptive_high_read, static_k100, static_k25, static_k250, static_k5, static_k50, static_k500`.

| Config | Mode | Checkpoints | Write p50 | Reconstruct p50 | Avg Chain | Disk/Rev | 3D Pareto |
|---|---|---|---|---|---|---|---|
| static_k5 | static | 92 | 12.22 ms | 4.35 ms | 3.5 | 7.3 KiB | Yes |
| static_k10 | static | 50 | 12.07 ms | 7.32 ms | 4.7 | 4.6 KiB | No |
| static_k25 | static | 19 | 11.55 ms | 5.55 ms | 12.6 | 2.4 KiB | Yes |
| static_k50 | static | 10 | 13.21 ms | 7.13 ms | 21.8 | 1.9 KiB | Yes |
| static_k100 | static | 5 | 11.04 ms | 10.42 ms | 27.9 | 1.6 KiB | Yes |
| static_k250 | static | 2 | 10.47 ms | 23.91 ms | 131.8 | 1.4 KiB | Yes |
| static_k500 | static | 1 | 13.12 ms | 81.48 ms | 223.8 | 1.3 KiB | Yes |
| adaptive_low_read | adaptive | 15 | 13.70 ms | 10.37 ms | 21.4 | 2.2 KiB | No |
| adaptive_high_read | adaptive | 18 | 10.26 ms | 6.03 ms | 11.5 | 2.4 KiB | Yes |

![Checkpoint Freq vs Reconstruct](../charts/08_checkpoint_freq_vs_reconstruct.png)
![Checkpoint Freq vs Disk](../charts/09_checkpoint_freq_vs_disk.png)
