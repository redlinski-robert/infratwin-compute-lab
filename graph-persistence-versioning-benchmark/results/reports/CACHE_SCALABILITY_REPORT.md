# Stage V: Graph Cache Scalability & Memory Management Report

- **Profile:** `standard` | **Corpus:** `100` graphs x `500` nodes | **Reference Skew:** `zipf`

## Cache Strategy Comparison (`zipf` Activity Distribution, `MEASURED`)

| Strategy | Hit Ratio | Evictions | Stale Reads | Access p50 | Access p95 | Peak Cache RAM |
|---|---|---|---|---|---|---|
| no_cache | 0.0% | 0 | 0 | 8.550 ms | 23.375 ms | 0.00 MiB |
| on_demand | 0.0% | 0 | 0 | 8.785 ms | 27.872 ms | 0.00 MiB |
| full_ram | 95.2% | 0 | 98 | 0.007 ms | 0.043 ms | 236.43 MiB |
| lazy | 84.2% | 0 | 0 | 0.008 ms | 11.636 ms | 146.58 MiB |
| lru | 82.0% | 65 | 255 | 0.013 ms | 18.322 ms | 59.11 MiB |
| ttl | 48.8% | 206 | 31 | 8.749 ms | 29.990 ms | 118.21 MiB |
| revision_keyed | 77.6% | 87 | 0 | 0.011 ms | 14.128 ms | 59.11 MiB |
| memory_bounded_rev | 69.2% | 128 | 0 | 0.013 ms | 14.955 ms | 30.73 MiB |
| shared_serialized | 84.2% | 0 | 0 | 7.422 ms | 19.906 ms | 2.65 MiB |
| stampede_guarded | 78.8% | 65 | 0 | 0.011 ms | 14.040 ms | 59.11 MiB |

## Stampede Protection (16 Concurrent Cold-Miss Threads)
- **Unguarded (`revision_keyed` without single-flight):** `16` concurrent DB loads, p95 = `427.74 ms`.
- **Single-Flight Guarded (`stampede_guarded`):** `1` DB load (`15` coalesced requests), p95 = `30.01 ms`.

## Multi-Worker Process RAM Duplication (`MEASURED` OS RSS)

Holding active in-memory graphs independently inside each Uvicorn/Gunicorn worker multiplies RAM linearly (`Nx`):

| Worker Processes | Active Graphs / Worker | Combined OS RSS | Duplication Factor |
|---|---|---|---|
| 1 | 10 | 116.0 MiB | 1.00x |
| 2 | 10 | 231.5 MiB | 2.00x |
| 4 | 10 | 436.4 MiB | 3.97x |
| 8 | 10 | 872.2 MiB | 8.00x |

**Recommendation:** Use a memory-bounded, revision-keyed `(graph_id, revision)` LRU cache with single-flight coalescing (preventing stale reads and load stampedes) inside a single dedicated graph process, or a shared compressed serialized cache when running multiple API worker processes. A separate Redis/Memcached cluster is unnecessary while a single application node meets capacity.

![Cache Hit Ratio](../charts/13_cache_hit_ratio_by_strategy.png)
![Multi-Worker RAM](../charts/12_active_graphs_workers_vs_ram.png)
