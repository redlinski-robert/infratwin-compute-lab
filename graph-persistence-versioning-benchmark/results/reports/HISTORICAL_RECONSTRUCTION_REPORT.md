# Stage III: Historical Graph Reconstruction & Oracle Verification Report

- **Profile:** `standard` | **Graph Size:** `500` nodes | **Revisions:** `250` | **Churn:** `5.0%`

Every tested variant was verified against `HistoryReferenceOracle`, checking canonical SHA-256 hashes, node/edge IDs, directions, properties, deletions, referential integrity, subgraph hashes, and Blast Radius parity (`Q-01`).

## Reconstruction Latency Breakdown (`MEASURED`)

| Variant | Q-01 Parity | Revs | Latest p50 | First p50 | Random p50 | Point-in-Time p50 | Direct Hist. Component p50 | Avg Chain |
|---|---|---|---|---|---|---|---|---|
| P01 | PASS | 250 | 9.01 ms | 11.69 ms | 10.32 ms | 9.43 ms | 8.61 ms | 1.0 |
| P02 | PASS | 250 | 4.95 ms | 4.55 ms | 5.75 ms | 5.35 ms | 6.87 ms | 1.0 |
| P03 | PASS | 250 | 20.61 ms | 17.40 ms | 21.33 ms | 32.71 ms | 2.67 ms | 1.0 |
| P04 | PASS | 250 | 13.69 ms | 6.72 ms | 12.79 ms | 15.12 ms | 15.09 ms | 2.0 |
| P05 | PASS | 250 | 48.43 ms | 4.84 ms | 31.65 ms | 27.28 ms | 28.68 ms | 121.5 |
| P06 | PASS | 250 | 214.39 ms | 50.65 ms | 124.64 ms | 126.46 ms | 130.67 ms | 12364.0 |
| P07 | PASS | 250 | 6.98 ms | 5.12 ms | 6.68 ms | 9.11 ms | 7.97 ms | 13.3 |
| P08 | PASS | 250 | 11.33 ms | 6.75 ms | 7.58 ms | 9.91 ms | 10.12 ms | 12.0 |
| P09 | PASS | 250 | 7.28 ms | 5.58 ms | 7.10 ms | 12.31 ms | 9.57 ms | 11.0 |
| P10 | PASS | 40 | 12.13 ms | 13.21 ms | 11.71 ms | 10.56 ms | 13.63 ms | 1.0 |
| P11 | PASS | 250 | 15.49 ms | 22.48 ms | 18.79 ms | 18.73 ms | 21.91 ms | 1.0 |
| P12 | PASS | 250 | 9.36 ms | 5.53 ms | 9.45 ms | 6.29 ms | 8.28 ms | 17.9 |

### Key Findings
- **Direct Historical SQL Queries (`P03` Temporal SCD-2):** `P03` answers single-component and localized subgraph queries at any historical revision via the `[valid_from_rev, valid_to_rev)` range index without reconstructing the full graph, outperforming full-graph replay on point lookups.
- **Bounded Replay vs Unbounded Chains:** `P05` (incremental chain from rev 1) and `P06` (append-only domain events) scale linearly with revision depth (`O(R)`), degrading on deep histories without checkpoints. `P07`, `P08`, and `P12` bound replay to `O(k)` (`<= 25` deltas), combining low random reconstruction latency with small disk growth.
- **Neo4j (`P10`):** Holds no historical revisions; all historical reads fall back to PostgreSQL JSONB snapshots.

![Revisions vs Reconstruction Latency](../charts/06_revisions_vs_reconstruction_time.png)
