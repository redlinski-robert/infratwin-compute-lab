# Stage I: Graph Storage Scalability Report (Case A vs Case B)

- **Profile:** `standard` | **Data Source:** `results/raw/stage1_storage_scalability.json`

## Case A: Large Number of Independent Graphs (Inactive Graph Interference)

Active hot set = `10` graphs amidst growing pools of inactive graphs.
PostgreSQL B-tree primary keys (`(graph_id, revision)`) keep active-graph read and update latency nearly flat from `100` to `10,000+` graphs (`O(log N)` index lookup). Neo4j (`P10`) experiences rising JVM heap and store pressure as total projected nodes and relationships accumulate across all stored graphs.

| Variant | Total Graphs | Status | Active Full Load p50 | Component p50 | Update p50 | PG Data+TOAST | PG Index | Combined Size / Note |
|---|---|---|---|---|---|---|---|---|
| P01 | 100 | MEASURED | 3.15 ms | 3.76 ms | 13.92 ms | 1.94 MiB | 32.0 KiB | 1.99 MiB |
| P01 | 1000 | MEASURED | 2.52 ms | 3.27 ms | 10.96 ms | 18.17 MiB | 104.0 KiB | 18.30 MiB |
| P01 | 10000 | MEASURED | 2.27 ms | 2.72 ms | 9.94 ms | 179.43 MiB | 744.0 KiB | 180.19 MiB |
| P02 | 100 | MEASURED | 1.49 ms | 1.87 ms | 8.20 ms | 1.11 MiB | 32.0 KiB | 1.16 MiB |
| P02 | 1000 | MEASURED | 1.08 ms | 1.48 ms | 6.38 ms | 10.23 MiB | 104.0 KiB | 10.35 MiB |
| P02 | 10000 | MEASURED | 1.87 ms | 2.99 ms | 11.02 ms | 100.85 MiB | 744.0 KiB | 101.60 MiB |
| P03 | 100 | MEASURED | 3.58 ms | 0.69 ms | 7.84 ms | 16.91 MiB | 6.34 MiB | 23.33 MiB |
| P03 | 1000 | MEASURED | 3.00 ms | 0.51 ms | 7.42 ms | 168.84 MiB | 62.28 MiB | 231.23 MiB |
| P03 | 10000 | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | N/A | P03 row-per-entity insert for 10000 graphs (1000000 nodes) e |
| P07 | 100 | MEASURED | 1.32 ms | 1.66 ms | 7.16 ms | 1.05 MiB | 48.0 KiB | 1.12 MiB |
| P07 | 1000 | MEASURED | 1.78 ms | 1.83 ms | 8.70 ms | 10.17 MiB | 160.0 KiB | 10.35 MiB |
| P07 | 10000 | MEASURED | 2.28 ms | 3.53 ms | 11.53 ms | 100.80 MiB | 1.13 MiB | 101.95 MiB |
| P08 | 100 | MEASURED | 1.84 ms | 2.44 ms | 10.44 ms | 1.74 MiB | 512.0 KiB | 2.24 MiB |
| P08 | 1000 | MEASURED | 2.95 ms | 2.38 ms | 7.23 ms | 10.00 MiB | 512.0 KiB | 10.88 MiB |
| P08 | 10000 | MEASURED | 3.39 ms | 2.51 ms | 11.51 ms | 94.28 MiB | 1.30 MiB | 95.95 MiB |
| P10 | 100 | MEASURED | 40.79 ms | 6.26 ms | 80.36 ms | 16.08 MiB | 3.76 MiB | 19.93 MiB |
| P10 | 1000 | MEASURED | 59.80 ms | 3.22 ms | 114.29 ms | 153.12 MiB | 35.63 MiB | 188.90 MiB |
| P10 | 10000 | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | N/A | Neo4j 384m heap budget caps Case A at <=1000 full projection |

![Case A Read Latency](../charts/01_graphs_vs_read_latency.png)
![Case A Storage Size](../charts/03_graphs_vs_db_size.png)

---

## Case B: Large Single Graph Scaling (Measured Independently from Case A)

Single-graph scaling is measured separately from Case A. Compressed binary snapshot and checkpoint variants (`P02`, `P07`, `P08`) handle `10,000-50,000+` nodes in PostgreSQL with compact TOAST/BYTEA storage. `P10` (Neo4j within a 384 MiB container heap) reaches heap limits above `5,000` nodes / `15,000` edges, while `P03` row-per-entity relational tables incur linear SQL insert overhead in exchange for fast point and subgraph SQL lookups.

| Variant | Scale (Nodes/EdgeFactor) | Status | Create | Full Load p50 | Subgraph p50 | 1% Update | Combined Size / Note |
|---|---|---|---|---|---|---|---|
| P01 | N10000_E10x | MEASURED | 2306.16 ms | 616.49 ms | 795.23 ms | 3764.84 ms | 8.59 MiB |
| P01 | N10000_E1x | MEASURED | 508.70 ms | 149.44 ms | 163.68 ms | 495.63 ms | 1.85 MiB |
| P01 | N10000_E3x | MEASURED | 467.73 ms | 199.88 ms | 278.74 ms | 1347.41 ms | 3.12 MiB |
| P01 | N1000_E10x | MEASURED | 140.43 ms | 57.23 ms | 74.46 ms | 174.62 ms | 928.0 KiB |
| P01 | N1000_E1x | MEASURED | 32.85 ms | 12.01 ms | 13.77 ms | 44.20 ms | 264.0 KiB |
| P01 | N1000_E3x | MEASURED | 54.09 ms | 19.62 ms | 21.93 ms | 67.60 ms | 392.0 KiB |
| P01 | N100_E10x | MEASURED | 16.77 ms | 5.03 ms | 11.90 ms | 19.67 ms | 168.0 KiB |
| P01 | N100_E1x | MEASURED | 9.62 ms | 1.53 ms | 1.98 ms | 7.59 ms | 104.0 KiB |
| P01 | N100_E3x | MEASURED | 8.98 ms | 2.18 ms | 3.33 ms | 10.48 ms | 120.0 KiB |
| P01 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Single-graph 50000 nodes x 10 edges exceeds 768m container R |
| P01 | N50000_E1x | MEASURED | 3516.58 ms | 697.89 ms | 870.43 ms | 2686.14 ms | 8.91 MiB |
| P01 | N50000_E3x | MEASURED | 49236.61 ms | 1372.56 ms | 2444.37 ms | 51813.32 ms | 15.28 MiB |
| P02 | N10000_E10x | MEASURED | 602.28 ms | 257.73 ms | 420.49 ms | 1289.20 ms | 3.38 MiB |
| P02 | N10000_E1x | MEASURED | 77.86 ms | 48.55 ms | 73.50 ms | 302.36 ms | 944.0 KiB |
| P02 | N10000_E3x | MEASURED | 177.60 ms | 86.72 ms | 129.64 ms | 359.04 ms | 1.42 MiB |
| P02 | N1000_E10x | MEASURED | 52.21 ms | 19.51 ms | 33.79 ms | 165.03 ms | 408.0 KiB |
| P02 | N1000_E1x | MEASURED | 10.46 ms | 4.63 ms | 5.25 ms | 21.12 ms | 176.0 KiB |
| P02 | N1000_E3x | MEASURED | 15.83 ms | 7.60 ms | 9.85 ms | 32.46 ms | 224.0 KiB |
| P02 | N100_E10x | MEASURED | 6.41 ms | 1.83 ms | 6.75 ms | 9.60 ms | 120.0 KiB |
| P02 | N100_E1x | MEASURED | 15.87 ms | 0.81 ms | 1.19 ms | 15.45 ms | 96.0 KiB |
| P02 | N100_E3x | MEASURED | 6.63 ms | 0.99 ms | 1.73 ms | 7.49 ms | 104.0 KiB |
| P02 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Single-graph 50000 nodes x 10 edges exceeds 768m container R |
| P02 | N50000_E1x | MEASURED | 610.47 ms | 276.33 ms | 555.72 ms | 1700.68 ms | 4.20 MiB |
| P02 | N50000_E3x | MEASURED | 971.90 ms | 516.25 ms | 907.42 ms | 3868.59 ms | 6.79 MiB |
| P03 | N10000_E10x | MEASURED | 2644.62 ms | 1382.76 ms | 1906.53 ms | 1614.90 ms | 60.48 MiB |
| P03 | N10000_E1x | MEASURED | 406.87 ms | 168.14 ms | 206.78 ms | 244.74 ms | 14.09 MiB |
| P03 | N10000_E3x | MEASURED | 1162.40 ms | 349.21 ms | 387.75 ms | 450.94 ms | 24.47 MiB |
| P03 | N1000_E10x | MEASURED | 190.73 ms | 73.33 ms | 136.94 ms | 116.48 ms | 7.14 MiB |
| P03 | N1000_E1x | MEASURED | 52.41 ms | 18.21 ms | 5.49 ms | 61.99 ms | 2.05 MiB |
| P03 | N1000_E3x | MEASURED | 94.74 ms | 38.67 ms | 17.93 ms | 77.43 ms | 3.32 MiB |
| P03 | N100_E10x | MEASURED | 24.52 ms | 6.11 ms | 16.29 ms | 11.63 ms | 864.0 KiB |
| P03 | N100_E1x | MEASURED | 16.03 ms | 3.28 ms | 2.49 ms | 7.19 ms | 360.0 KiB |
| P03 | N100_E3x | MEASURED | 13.67 ms | 4.26 ms | 4.08 ms | 8.28 ms | 568.0 KiB |
| P03 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Single-graph 50000 nodes x 10 edges exceeds 768m container R |
| P03 | N50000_E1x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | P03 temporal row hashing & COPY for 50k+ nodes exceeds 768m  |
| P03 | N50000_E3x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | P03 temporal row hashing & COPY for 50k+ nodes exceeds 768m  |
| P07 | N10000_E10x | MEASURED | 646.26 ms | 365.47 ms | 664.74 ms | 1638.31 ms | 1.75 MiB |
| P07 | N10000_E1x | MEASURED | 110.44 ms | 85.54 ms | 107.37 ms | 292.43 ms | 520.0 KiB |
| P07 | N10000_E3x | MEASURED | 152.51 ms | 88.92 ms | 138.71 ms | 556.49 ms | 776.0 KiB |
| P07 | N1000_E10x | MEASURED | 76.66 ms | 37.83 ms | 67.19 ms | 177.64 ms | 264.0 KiB |
| P07 | N1000_E1x | MEASURED | 12.27 ms | 5.89 ms | 7.16 ms | 27.43 ms | 144.0 KiB |
| P07 | N1000_E3x | MEASURED | 20.72 ms | 10.75 ms | 12.44 ms | 44.80 ms | 168.0 KiB |
| P07 | N100_E10x | MEASURED | 7.36 ms | 2.93 ms | 9.13 ms | 13.27 ms | 120.0 KiB |
| P07 | N100_E1x | MEASURED | 7.83 ms | 1.49 ms | 2.19 ms | 8.23 ms | 80.0 KiB |
| P07 | N100_E3x | MEASURED | 5.30 ms | 1.78 ms | 2.80 ms | 8.34 ms | 112.0 KiB |
| P07 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Single-graph 50000 nodes x 10 edges exceeds 768m container R |
| P07 | N50000_E1x | MEASURED | 704.03 ms | 397.84 ms | 794.69 ms | 2372.44 ms | 2.16 MiB |
| P07 | N50000_E3x | MEASURED | 1106.75 ms | 786.34 ms | 1667.84 ms | 4350.23 ms | 3.45 MiB |
| P08 | N10000_E10x | MEASURED | 540.62 ms | 342.66 ms | 606.35 ms | 2104.53 ms | 2.09 MiB |
| P08 | N10000_E1x | MEASURED | 99.86 ms | 74.76 ms | 85.24 ms | 288.56 ms | 864.0 KiB |
| P08 | N10000_E3x | MEASURED | 123.13 ms | 113.64 ms | 182.06 ms | 862.42 ms | 1.09 MiB |
| P08 | N1000_E10x | MEASURED | 57.75 ms | 39.55 ms | 73.85 ms | 197.65 ms | 608.0 KiB |
| P08 | N1000_E1x | MEASURED | 18.61 ms | 8.82 ms | 10.89 ms | 61.54 ms | 488.0 KiB |
| P08 | N1000_E3x | MEASURED | 25.95 ms | 16.87 ms | 18.92 ms | 70.88 ms | 512.0 KiB |
| P08 | N100_E10x | MEASURED | 10.42 ms | 5.21 ms | 11.80 ms | 17.10 ms | 464.0 KiB |
| P08 | N100_E1x | MEASURED | 10.54 ms | 1.19 ms | 1.57 ms | 21.84 ms | 424.0 KiB |
| P08 | N100_E3x | MEASURED | 6.30 ms | 2.23 ms | 3.28 ms | 11.96 ms | 456.0 KiB |
| P08 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Single-graph 50000 nodes x 10 edges exceeds 768m container R |
| P08 | N50000_E1x | MEASURED | 529.22 ms | 376.35 ms | 713.30 ms | 2042.26 ms | 2.49 MiB |
| P08 | N50000_E3x | MEASURED | 1215.30 ms | 550.51 ms | 1027.17 ms | 3443.93 ms | 3.78 MiB |
| P10 | N10000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |
| P10 | N10000_E1x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |
| P10 | N10000_E3x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |
| P10 | N1000_E10x | MEASURED | 1404.07 ms | 383.99 ms | 56.86 ms | 1385.32 ms | 9.89 MiB |
| P10 | N1000_E1x | MEASURED | 932.48 ms | 140.65 ms | 19.70 ms | 582.07 ms | 2.66 MiB |
| P10 | N1000_E3x | MEASURED | 467.88 ms | 118.02 ms | 7.01 ms | 377.46 ms | 4.52 MiB |
| P10 | N100_E10x | MEASURED | 152.18 ms | 44.49 ms | 52.60 ms | 249.56 ms | 1.12 MiB |
| P10 | N100_E1x | MEASURED | 3287.09 ms | 40.53 ms | 17.62 ms | 70.31 ms | 448.0 KiB |
| P10 | N100_E3x | MEASURED | 239.88 ms | 22.93 ms | 7.94 ms | 69.59 ms | 632.0 KiB |
| P10 | N50000_E10x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |
| P10 | N50000_E1x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |
| P10 | N50000_E3x | RESOURCE_LIMIT | N/A | N/A | N/A | N/A | Neo4j 384m heap limit reached above 5k nodes / 15k edges (co |

![Case B Single Graph Scaling](../charts/04_case_b_single_graph_scaling.png)
