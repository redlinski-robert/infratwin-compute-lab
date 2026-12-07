# Economic Cost Analysis Report (1m, 1y, 3y, 5y TCO)

> **Provenance Notice (`EXTRAPOLATED`):** Unit footprints (`bytes/rev`, RAM MiB) are `MEASURED` from Stages II, IX, and XI. Multi-year infrastructure costs are `EXTRAPOLATED` using reference pricing scenarios in [`configs/cost-model.yaml`](../../configs/cost-model.yaml) (Self-Hosted VPS, Standard Managed Cloud, Enterprise HA Multi-AZ) and are not vendor quotes.

## 3-Year Cumulative TCO: Standard Managed Cloud Scenario (`EXTRAPOLATED`)

| Architecture | 1k Graphs (3y) | 10k Graphs (3y) | 100k Graphs (3y) | 1M Graphs (3y) | Peak PG Disk @100k | Peak Cold @100k |
|---|---|---|---|---|---|---|
| PostgreSQL Only (Full JSONB Snapshots) | \$10,305 | \$49,370 | \$448,858 | \$3,443,344 | 56352.9 GB | 0.0 GB |
| PostgreSQL Only (Binary Compressed) | \$8,385 | \$28,111 | \$257,845 | \$1,816,725 | 27864.3 GB | 0.0 GB |
| PostgreSQL Only (Relational Temporal) | \$8,928 | \$34,124 | \$315,101 | \$2,277,590 | 35922.9 GB | 0.0 GB |
| PostgreSQL Only (Differential Snapshots) | \$7,360 | \$16,762 | \$128,673 | \$938,798 | 12655.3 GB | 0.0 GB |
| PostgreSQL Only (Incremental Chain) | \$6,649 | \$8,885 | \$34,220 | \$284,389 | 2099.7 GB | 0.0 GB |
| PostgreSQL Only (Append-Only Event Log) | \$8,668 | \$31,245 | \$288,394 | \$2,056,966 | 32063.8 GB | 0.0 GB |
| PostgreSQL Only (Checkpoint + Delta) | \$6,683 | \$9,266 | \$38,791 | \$321,293 | 2610.5 GB | 0.0 GB |
| PostgreSQL Partitioned (Checkpoint + Delta) | \$6,848 | \$11,087 | \$60,627 | \$482,190 | 5050.8 GB | 0.0 GB |
| PostgreSQL + Revision Cache (In-App RAM) | \$6,628 | \$9,772 | \$44,898 | \$383,417 | 2610.5 GB | 0.0 GB |
| PostgreSQL + Object Storage Cold Tier | \$8,120 | \$9,959 | \$29,293 | \$230,496 | 419.1 GB | 2078.0 GB |
| PostgreSQL + Neo4j Reference (InfraTwin) | \$19,047 | \$74,319 | \$623,760 | \$5,069,809 | 64591.3 GB | 0.0 GB |
| PostgreSQL Only (CAS Deduplicated) | \$11,277 | \$60,126 | \$537,723 | \$4,264,621 | 70767.4 GB | 0.0 GB |
| PostgreSQL Only (Adaptive Checkpoint + Delta) | \$6,613 | \$9,602 | \$42,866 | \$367,254 | 2383.5 GB | 0.0 GB |
| Local Client Compute + Incremental Delta Sync | \$6,628 | \$9,772 | \$44,898 | \$383,417 | 2610.5 GB | 0.0 GB |
| Remote Server Compute Only (No Local Cache) | \$7,596 | \$11,024 | \$48,995 | \$413,567 | 2610.5 GB | 0.0 GB |

### Key Economic Findings
1. **Neo4j Dual-Database Overhead (`P10`):** Running Neo4j alongside PostgreSQL adds dedicated JVM RAM/vCPU, replicated SSD storage for projected graphs, duplicated backups, and second-service operations cost, increasing 3-year TCO at every tested scale without providing revision history.
2. **Checkpoint + Delta (`P07`/`P08`) vs Uncompressed JSONB (`P01`):** Cuts SSD and backup storage growth at 10k-1M graphs by over 80%.
3. **Cold Object Storage Break-Even (`P09`):** At 1k-10k graphs, `P07`/`P08` in PostgreSQL alone is cheaper because object-storage service overhead exceeds small SSD savings. Once PostgreSQL volume crosses ~500 GB-2 TB (typically `>= 50k-100k` graphs with multi-year retention), offloading aged checkpoints and deltas to S3-compatible storage (`P09`) produces the lowest projected TCO.
4. **Local Compute + Delta Sync vs Remote-Only:** Running interactive queries in local client RAM with incremental delta sync reduces server vCPU and network egress costs at high active user counts.

![Projected Data Growth](../charts/21_projected_data_growth.png)
![Projected 3-Year TCO](../charts/22_projected_infrastructure_costs.png)
