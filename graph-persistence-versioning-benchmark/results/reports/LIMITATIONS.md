# GRAPH-BENCH-02: Hardware, Environmental & Methodological Limitations

1. **Docker Host RAM Headroom & Container Budgets:**
   - The experiment ran on a workstation with `15805.4 MiB` host RAM and a `7654.3 MiB` Docker Desktop VM shared with active local stacks (left untouched).
   - To maintain host stability, container limits were set to `768 MiB` for `gb02-postgres`, `768 MiB` for `gb02-neo4j` (`384m` heap / `128m` pagecache), `640 MiB` for `gb02-backend`, and `256 MiB` for `gb02-silo`.
   - Accordingly, `100,000`-`1,000,000` independent graphs (Case A), `1,000,000`-node single graphs (Case B), and `10,000`-revision single-graph sweeps are labeled `RESOURCE_LIMIT` or `EXTRAPOLATED` rather than measured. Larger servers can run the same scripts with `-Profile extended` or `-Profile stress`.
2. **Neo4j Heap Ceiling (`P10`):**
   - Under a `384 MiB` JVM heap, Neo4j hits resource ceilings above ~`5,000` nodes in Case B and ~`1,000` projected graphs in Case A. A dedicated 32-128 GB Neo4j host supports larger projections, while the architectural difference remains: Neo4j still holds no revision history in InfraTwin Studio and adds dual-database sync, RAM, backup, and operational costs.
3. **Production Code Reference vs Direct Modification:**
   - `infratwin-studio` was inspected locally read-only (`models.py`, `neo4j_graph.py`, `graph_worker.py`, `repository.py`, `api/v1/graph.py`, `api/v1/models.py`) and not modified. Stage XI reproduces its API/CAS/outbox/projection semantics in an isolated FastAPI harness without live production user traffic or frontend rendering.
4. **Economic & Monte Carlo Extrapolations:**
   - Multi-year (1m-5y) and 100k-1M-graph cost projections are `EXTRAPOLATED` from measured per-revision footprints using scenario rates in `configs/cost-model.yaml` (not live vendor quotes). Non-linear breakpoints (index working-set overflow, partitioning at 500 GB, cold tiering at 2 TB, Neo4j cluster RAM limits) are modeled and should be re-validated on target cloud hardware before multi-TB deployments.
5. **Decision Model Provenance:**
   - Four MCDA criteria (`write_perf`, `reconstruct_perf`, `storage_efficiency`, `ram_efficiency`) are directly `MEASURED`; `scalability` and `tco_economics` are `MODELED`; `consistency_recovery` and `local_sync_capability` are `ESTIMATED`; `ops_simplicity` and `impl_simplicity` are `EXPERT` rubrics subject to `±0.40-0.45` Monte Carlo score perturbation in `MC-02`/`MC-03`.
