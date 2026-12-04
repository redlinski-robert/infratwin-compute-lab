using System.Diagnostics;
using System.Text.Json;
using Neo4j.Driver;

namespace GraphBench;

public sealed class CypherSpec
{
    public List<string> SchemaStatements { get; set; } = new();
    public int BatchSize { get; set; } = 2000;
    public int PoolSize { get; set; } = 50;
    public Dictionary<string, string> Queries { get; set; } = new(StringComparer.Ordinal);
}

public sealed class CSharpNeo4jGraphEngine : IGraphEngine, IAsyncDisposable
{
    public string RuntimeName => "csharp-neo4j";
    public string Track { get; }

    private readonly CypherSpec _spec;
    private readonly IDriver _driver;
    private readonly object _deltaLock = new();
    private readonly Dictionary<string, List<GraphDelta>> _deltaLog = new(StringComparer.Ordinal);
    private bool _schemaReady;

    public CSharpNeo4jGraphEngine(string? uri = null, string? user = null, string? password = null, string track = "equiv", string? cypherSpecPath = null)
    {
        Track = track;
        var specPath = cypherSpecPath
            ?? Environment.GetEnvironmentVariable("GRAPH_CYPHER_SPEC")
            ?? "/app/contracts/cypher_queries.json";
        var raw = File.ReadAllText(specPath);
        using var doc = JsonDocument.Parse(raw);
        var root = doc.RootElement;
        _spec = new CypherSpec
        {
            SchemaStatements = root.GetProperty("schema_statements").EnumerateArray().Select(x => x.GetString()!).ToList(),
            BatchSize = root.GetProperty("batch_size").GetInt32(),
            PoolSize = root.GetProperty("pool_size").GetInt32(),
            Queries = root.GetProperty("queries").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()!, StringComparer.Ordinal)
        };

        var u = uri ?? Environment.GetEnvironmentVariable("GRAPH_NEO4J_URI") ?? "bolt://neo4j:7687";
        var usr = user ?? Environment.GetEnvironmentVariable("GRAPH_NEO4J_USER") ?? "neo4j";
        var pwd = password ?? Environment.GetEnvironmentVariable("GRAPH_NEO4J_PASSWORD") ?? "graphbenchpass";
        _driver = GraphDatabase.Driver(
            u,
            AuthTokens.Basic(usr, pwd),
            cfg =>
            {
                cfg.WithMaxConnectionPoolSize(_spec.PoolSize);
                cfg.WithConnectionTimeout(TimeSpan.FromSeconds(15));
                cfg.WithConnectionAcquisitionTimeout(TimeSpan.FromSeconds(30));
                cfg.WithFetchSize(track == "opt" ? 5000 : 1000);
            }
        );
    }

    public async ValueTask DisposeAsync() => await _driver.DisposeAsync();

    private async Task InitSchemaAsync()
    {
        if (_schemaReady) return;
        await using var session = _driver.AsyncSession();
        foreach (var stmt in _spec.SchemaStatements)
        {
            var res = await session.RunAsync(stmt);
            await res.ConsumeAsync();
        }
        _schemaReady = true;
    }

    private static Dictionary<string, object?> NodeToRow(GraphNode n)
    {
        n.Properties.TryGetValue("zone", out var z);
        n.Properties.TryGetValue("env", out var e);
        n.Properties.TryGetValue("criticality", out var c);
        return new Dictionary<string, object?>
        {
            ["id"] = n.Id,
            ["name"] = n.Name,
            ["type_key"] = n.TypeKey,
            ["layer"] = n.Layer,
            ["parent_id"] = n.ParentId,
            ["zone"] = z,
            ["env"] = e,
            ["criticality"] = c,
            ["properties_json"] = CanonicalHelper.SerializeCanonicalProps(n.Properties)
        };
    }

    private static Dictionary<string, object?> EdgeToRow(GraphEdge e) => new()
    {
        ["id"] = e.Id,
        ["source"] = e.Source,
        ["target"] = e.Target,
        ["rel_type"] = e.RelType,
        ["propagates_availability"] = e.PropagatesAvailability,
        ["properties_json"] = CanonicalHelper.SerializeCanonicalProps(e.Properties)
    };

    private static GraphNode RecordToNode(IRecord r)
    {
        var pjson = r["properties_json"]?.As<string>() ?? "{}";
        var rawProps = JsonSerializer.Deserialize<Dictionary<string, object?>>(pjson);
        return new GraphNode
        {
            Id = r["id"].As<string>(),
            Name = r["name"].As<string>(),
            TypeKey = r["type_key"].As<string>(),
            Layer = r["layer"].As<string>(),
            ParentId = r["parent_id"] is null ? null : r["parent_id"].As<string>(),
            Properties = CanonicalHelper.NormalizeProps(rawProps)
        };
    }

    private static GraphEdge RecordToEdge(IRecord r)
    {
        var pjson = r["properties_json"]?.As<string>() ?? "{}";
        var rawProps = JsonSerializer.Deserialize<Dictionary<string, object?>>(pjson);
        return new GraphEdge
        {
            Id = r["id"].As<string>(),
            Source = r["source"].As<string>(),
            Target = r["target"].As<string>(),
            RelType = r["rel_type"].As<string>(),
            PropagatesAvailability = r["propagates_availability"].As<bool>(),
            Properties = CanonicalHelper.NormalizeProps(rawProps)
        };
    }

    public async Task<Dictionary<string, object?>> BuildGraphAsync(string projectId, List<GraphNode> nodes, List<GraphEdge>? edges, List<RuleSpec>? rules, int version, bool atomicSwap)
    {
        await InitSchemaAsync();
        var swTotal = Stopwatch.StartNew();
        var normNodes = nodes.Select(CanonicalHelper.NormalizeNode).ToList();
        var nodeSet = new HashSet<string>(normNodes.Select(n => n.Id), StringComparer.Ordinal);
        var rawEdges = edges is not null ? new List<GraphEdge>(edges) : new List<GraphEdge>();
        if (rules is not null) rawEdges.AddRange(CanonicalHelper.DeriveEdgesFromRules(normNodes, rules));
        var normEdges = rawEdges.Select(CanonicalHelper.NormalizeEdge)
            .Where(e => nodeSet.Contains(e.Source) && nodeSet.Contains(e.Target))
            .ToList();

        var sh = CanonicalHelper.ComputeStateHash(normNodes, normEdges);
        var nodeRows = normNodes.Select(NodeToRow).ToList();
        var edgeRows = normEdges.Select(EdgeToRow).ToList();
        long updatedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        var swDb = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        await session.ExecuteWriteAsync(async tx =>
        {
            var r = await tx.RunAsync(_spec.Queries["delete_project_nodes"], new { pid = projectId });
            await r.ConsumeAsync();
        });

        for (int i = 0; i < nodeRows.Count; i += _spec.BatchSize)
        {
            var chunk = nodeRows.GetRange(i, Math.Min(_spec.BatchSize, nodeRows.Count - i));
            await session.ExecuteWriteAsync(async tx =>
            {
                var r = await tx.RunAsync(_spec.Queries["bulk_create_nodes"], new { pid = projectId, rows = chunk });
                await r.ConsumeAsync();
            });
        }
        for (int i = 0; i < edgeRows.Count; i += _spec.BatchSize)
        {
            var chunk = edgeRows.GetRange(i, Math.Min(_spec.BatchSize, edgeRows.Count - i));
            await session.ExecuteWriteAsync(async tx =>
            {
                var r = await tx.RunAsync(_spec.Queries["bulk_create_edges"], new { pid = projectId, rows = chunk });
                await r.ConsumeAsync();
            });
        }
        await session.ExecuteWriteAsync(async tx =>
        {
            var r = await tx.RunAsync(_spec.Queries["upsert_project_meta"], new
            {
                pid = projectId,
                version,
                updated_at_ms = updatedAt,
                state_hash = sh,
                node_count = normNodes.Count,
                edge_count = normEdges.Count
            });
            await r.ConsumeAsync();
        });
        swDb.Stop();
        swTotal.Stop();

        lock (_deltaLock) _deltaLog[projectId] = new List<GraphDelta>();
        return new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = version,
            ["node_count"] = normNodes.Count,
            ["edge_count"] = normEdges.Count,
            ["state_hash"] = sh,
            ["updated_at_ms"] = updatedAt,
            ["neo4j_ms"] = Math.Round(swDb.Elapsed.TotalMilliseconds, 4),
            ["engine_ms"] = Math.Round(swTotal.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> GetGraphVersionAsync(string projectId)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var rec = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var list = await cur.ToListAsync();
            return list.FirstOrDefault();
        });
        sw.Stop();
        if (rec is null) throw new KeyNotFoundException($"Project not found: {projectId}");
        return new Dictionary<string, object?>
        {
            ["project_id"] = rec["project_id"].As<string>(),
            ["version"] = rec["version"].As<int>(),
            ["node_count"] = rec["node_count"].As<int>(),
            ["edge_count"] = rec["edge_count"].As<int>(),
            ["updated_at_ms"] = rec["updated_at_ms"].As<long>(),
            ["state_hash"] = rec["state_hash"].As<string>(),
            ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> GetGraphAsync(string projectId)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var result = await session.ExecuteReadAsync(async tx =>
        {
            var mCur = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mCur.ToListAsync()).FirstOrDefault();
            if (meta is null) return (null, new List<GraphNode>(), new List<GraphEdge>());
            var nCur = await tx.RunAsync(_spec.Queries["get_all_nodes"], new { pid = projectId });
            var nodes = (await nCur.ToListAsync()).Select(RecordToNode).ToList();
            var eCur = await tx.RunAsync(_spec.Queries["get_all_edges"], new { pid = projectId });
            var edges = (await eCur.ToListAsync()).Select(RecordToEdge).ToList();
            return (meta, nodes, edges);
        });
        sw.Stop();
        if (result.meta is null) throw new KeyNotFoundException($"Project not found: {projectId}");
        return new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = result.meta["version"].As<int>(),
            ["state_hash"] = result.meta["state_hash"].As<string>(),
            ["nodes"] = result.Item2,
            ["edges"] = result.Item3,
            ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> GetNodeAsync(string projectId, string nodeId)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var rec = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(_spec.Queries["get_node"], new { pid = projectId, nid = nodeId });
            return (await cur.ToListAsync()).FirstOrDefault();
        });
        sw.Stop();
        if (rec is null)
            return new Dictionary<string, object?> { ["found"] = false, ["node"] = null, ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
        return new Dictionary<string, object?> { ["found"] = true, ["node"] = RecordToNode(rec), ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
    }

    public async Task<Dictionary<string, object?>> GetNeighborsAsync(string projectId, string nodeId, string direction, List<string>? relTypes)
    {
        var qkey = direction switch { "out" => "get_neighbors_out", "in" => "get_neighbors_in", _ => "get_neighbors_both" };
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var rec = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(_spec.Queries[qkey], new { pid = projectId, nid = nodeId, rel_types = relTypes });
            return (await cur.ToListAsync()).FirstOrDefault();
        });
        sw.Stop();
        if (rec is null || rec["found_id"] is null)
            return new Dictionary<string, object?> { ["found"] = false, ["neighbor_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>(), ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };

        var nbrs = rec["neighbor_ids"].As<List<object?>>().Where(x => x is not null).Select(x => x!.ToString()!).OrderBy(x => x, StringComparer.Ordinal).ToList();
        var eids = rec["edge_ids"].As<List<object?>>().Where(x => x is not null).Select(x => x!.ToString()!).OrderBy(x => x, StringComparer.Ordinal).ToList();
        return new Dictionary<string, object?> { ["found"] = true, ["neighbor_ids"] = nbrs, ["edge_ids"] = eids, ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
    }

    public async Task<Dictionary<string, object?>> GetDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly)
    {
        int depth = Math.Clamp(maxDepth, 1, 15);
        var cypher = _spec.Queries["get_dependencies_template"].Replace("__DEPTH__", depth.ToString());
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var items = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(cypher, new { pid = projectId, nid = nodeId, rel_types = relTypes, prop_only = propagatesOnly });
            return (await cur.ToListAsync()).Select(r => new Dictionary<string, object?> { ["id"] = r["id"].As<string>(), ["distance"] = r["distance"].As<int>() }).ToList();
        });
        sw.Stop();
        return new Dictionary<string, object?> { ["node_id"] = nodeId, ["count"] = items.Count, ["items"] = items, ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
    }

    public async Task<Dictionary<string, object?>> GetReverseDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly)
    {
        int depth = Math.Clamp(maxDepth, 1, 15);
        var cypher = _spec.Queries["get_reverse_dependencies_template"].Replace("__DEPTH__", depth.ToString());
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var items = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(cypher, new { pid = projectId, nid = nodeId, rel_types = relTypes, prop_only = propagatesOnly });
            return (await cur.ToListAsync()).Select(r => new Dictionary<string, object?> { ["id"] = r["id"].As<string>(), ["distance"] = r["distance"].As<int>() }).ToList();
        });
        sw.Stop();
        return new Dictionary<string, object?> { ["node_id"] = nodeId, ["count"] = items.Count, ["items"] = items, ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
    }

    public async Task<Dictionary<string, object?>> FindShortestPathAsync(string projectId, string sourceId, string targetId, int maxDepth, List<string>? relTypes)
    {
        if (sourceId == targetId)
        {
            var check = await GetNodeAsync(projectId, sourceId);
            if (!(bool)check["found"]!)
                return new Dictionary<string, object?> { ["found"] = false, ["length"] = -1, ["node_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>(), ["neo4j_ms"] = check["neo4j_ms"] };
            return new Dictionary<string, object?> { ["found"] = true, ["length"] = 0, ["node_ids"] = new[] { sourceId }, ["edge_ids"] = Array.Empty<string>(), ["neo4j_ms"] = check["neo4j_ms"] };
        }
        int depth = Math.Clamp(maxDepth, 1, 15);
        var cypher = _spec.Queries["shortest_path_template"].Replace("__DEPTH__", depth.ToString());
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var rec = await session.ExecuteReadAsync(async tx =>
        {
            var cur = await tx.RunAsync(cypher, new { pid = projectId, src = sourceId, tgt = targetId, rel_types = relTypes });
            return (await cur.ToListAsync()).FirstOrDefault();
        });
        sw.Stop();
        if (rec is null)
            return new Dictionary<string, object?> { ["found"] = false, ["length"] = -1, ["node_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>(), ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4) };
        return new Dictionary<string, object?>
        {
            ["found"] = true,
            ["length"] = rec["length"].As<int>(),
            ["node_ids"] = rec["node_ids"].As<List<string>>(),
            ["edge_ids"] = rec["edge_ids"].As<List<string>>(),
            ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> ExtractSubgraphAsync(string projectId, List<string> rootIds, int maxDepth, string direction, List<string>? relTypes)
    {
        int depth = Math.Clamp(maxDepth, 0, 10);
        var qkey = direction switch { "out" => "extract_subgraph_nodes_out_template", "in" => "extract_subgraph_nodes_in_template", _ => "extract_subgraph_nodes_both_template" };
        var cypher = _spec.Queries[qkey].Replace("__DEPTH__", depth.ToString());
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteReadAsync(async tx =>
        {
            var mCur = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mCur.ToListAsync()).FirstOrDefault();
            int ver = meta is null ? 1 : meta["version"].As<int>();
            var nCur = await tx.RunAsync(cypher, new { pid = projectId, roots = rootIds, rel_types = relTypes });
            var nodes = (await nCur.ToListAsync()).Select(RecordToNode).ToList();
            var nids = nodes.Select(n => n.Id).ToList();
            var edges = new List<GraphEdge>();
            if (nids.Count > 0)
            {
                var eCur = await tx.RunAsync(_spec.Queries["extract_subgraph_edges"], new { pid = projectId, node_ids = nids, rel_types = relTypes });
                edges = (await eCur.ToListAsync()).Select(RecordToEdge).ToList();
            }
            return (ver, nodes, edges);
        });
        sw.Stop();
        return new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = res.ver,
            ["node_count"] = res.nodes.Count,
            ["edge_count"] = res.edges.Count,
            ["nodes"] = res.nodes,
            ["edges"] = res.edges,
            ["state_hash"] = CanonicalHelper.ComputeStateHash(res.nodes, res.edges),
            ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> FilterGraphAsync(string projectId, string? nodeType, string? layer, Dictionary<string, object?>? propertyFilters, List<string>? relTypes)
    {
        var pf = CanonicalHelper.NormalizeProps(propertyFilters);
        pf.TryGetValue("zone", out var zone);
        pf.TryGetValue("env", out var env);
        pf.TryGetValue("criticality", out var crit);
        var extra = pf.Where(kv => kv.Key is not ("zone" or "env" or "criticality")).ToList();

        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteReadAsync(async tx =>
        {
            var nCur = await tx.RunAsync(_spec.Queries["filter_nodes"], new
            {
                pid = projectId,
                node_type = nodeType,
                layer,
                zone,
                env,
                criticality = crit
            });
            var nodes = (await nCur.ToListAsync()).Select(RecordToNode).ToList();
            if (extra.Count > 0)
            {
                nodes = nodes.Where(n => extra.All(kv => n.Properties.TryGetValue(kv.Key, out var actual) && CanonicalHelper.PropertyEquals(actual, kv.Value))).ToList();
            }
            var nids = nodes.Select(n => n.Id).ToList();
            var edges = new List<GraphEdge>();
            if (nids.Count > 0)
            {
                var eCur = await tx.RunAsync(_spec.Queries["extract_subgraph_edges"], new { pid = projectId, node_ids = nids, rel_types = relTypes });
                edges = (await eCur.ToListAsync()).Select(RecordToEdge).ToList();
            }
            return (nodes, edges);
        });
        sw.Stop();
        return new Dictionary<string, object?>
        {
            ["node_count"] = res.nodes.Count,
            ["edge_count"] = res.edges.Count,
            ["nodes"] = res.nodes,
            ["edges"] = res.edges,
            ["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        };
    }

    public async Task<Dictionary<string, object?>> DetectCyclesAsync(string projectId, List<string>? relTypes)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var data = await session.ExecuteReadAsync(async tx =>
        {
            var nCur = await tx.RunAsync(_spec.Queries["get_all_node_ids"], new { pid = projectId });
            var nids = (await nCur.ToListAsync()).Select(r => r["id"].As<string>()).ToList();
            var eCur = await tx.RunAsync(_spec.Queries["get_edges_for_cycles"], new { pid = projectId, rel_types = relTypes });
            var edges = (await eCur.ToListAsync()).Select(r => (r["source"].As<string>(), r["target"].As<string>())).ToList();
            return (nids, edges);
        });
        sw.Stop();
        var res = CSharpNativeGraphEngine.ComputeTarjanCycles(data.nids, data.edges);
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    private async Task<Dictionary<string, object?>> RecomputeMetaInTxAsync(IAsyncQueryRunner tx, string projectId, int newVersion)
    {
        var nCur = await tx.RunAsync(_spec.Queries["get_all_nodes"], new { pid = projectId });
        var nodes = (await nCur.ToListAsync()).Select(RecordToNode).ToList();
        var eCur = await tx.RunAsync(_spec.Queries["get_all_edges"], new { pid = projectId });
        var edges = (await eCur.ToListAsync()).Select(RecordToEdge).ToList();
        var sh = CanonicalHelper.ComputeStateHash(nodes, edges);
        long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var up = await tx.RunAsync(_spec.Queries["upsert_project_meta"], new
        {
            pid = projectId,
            version = newVersion,
            updated_at_ms = ts,
            state_hash = sh,
            node_count = nodes.Count,
            edge_count = edges.Count
        });
        await up.ConsumeAsync();
        return new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = newVersion,
            ["node_count"] = nodes.Count,
            ["edge_count"] = edges.Count,
            ["updated_at_ms"] = ts,
            ["state_hash"] = sh
        };
    }

    public async Task<Dictionary<string, object?>> AddNodeAsync(string projectId, GraphNode node)
    {
        var row = NodeToRow(CanonicalHelper.NormalizeNode(node));
        row["pid"] = projectId;
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault();
            int ver = (meta is null ? 0 : meta["version"].As<int>()) + 1;
            var r = await tx.RunAsync(_spec.Queries["add_node"], row);
            await r.ConsumeAsync();
            return await RecomputeMetaInTxAsync(tx, projectId, ver);
        });
        sw.Stop();
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    public async Task<Dictionary<string, object?>> RemoveNodeAsync(string projectId, string nodeId)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault();
            int ver = (meta is null ? 0 : meta["version"].As<int>()) + 1;
            var r = await tx.RunAsync(_spec.Queries["remove_node"], new { pid = projectId, id = nodeId });
            await r.ConsumeAsync();
            return await RecomputeMetaInTxAsync(tx, projectId, ver);
        });
        sw.Stop();
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    public async Task<Dictionary<string, object?>> AddEdgeAsync(string projectId, GraphEdge edge)
    {
        var row = EdgeToRow(CanonicalHelper.NormalizeEdge(edge));
        row["pid"] = projectId;
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault();
            int ver = (meta is null ? 0 : meta["version"].As<int>()) + 1;
            var r = await tx.RunAsync(_spec.Queries["add_edge"], row);
            var rec = (await r.ToListAsync()).FirstOrDefault();
            if (rec is null) throw new KeyNotFoundException($"Edge endpoints missing: {edge.Source} -> {edge.Target}");
            return await RecomputeMetaInTxAsync(tx, projectId, ver);
        });
        sw.Stop();
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    public async Task<Dictionary<string, object?>> RemoveEdgeAsync(string projectId, string edgeId)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault();
            int ver = (meta is null ? 0 : meta["version"].As<int>()) + 1;
            var r = await tx.RunAsync(_spec.Queries["remove_edge"], new { pid = projectId, id = edgeId });
            await r.ConsumeAsync();
            return await RecomputeMetaInTxAsync(tx, projectId, ver);
        });
        sw.Stop();
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    public async Task<Dictionary<string, object?>> UpdatePropertiesAsync(string projectId, string targetKind, string targetId, Dictionary<string, object?> patch)
    {
        var normPatch = CanonicalHelper.NormalizeProps(patch);
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault();
            int ver = (meta is null ? 0 : meta["version"].As<int>()) + 1;
            if (targetKind == "node")
            {
                var nc = await tx.RunAsync(_spec.Queries["get_node"], new { pid = projectId, nid = targetId });
                var rec = (await nc.ToListAsync()).FirstOrDefault() ?? throw new KeyNotFoundException($"Node not found: {targetId}");
                var props = CanonicalHelper.NormalizeProps(JsonSerializer.Deserialize<Dictionary<string, object?>>(rec["properties_json"].As<string>()));
                foreach (var kv in normPatch) props[kv.Key] = kv.Value;
                props.TryGetValue("zone", out var z);
                props.TryGetValue("env", out var ev);
                props.TryGetValue("criticality", out var c);
                var up = await tx.RunAsync(_spec.Queries["update_node_props"], new
                {
                    pid = projectId, id = targetId, zone = z, env = ev, criticality = c,
                    properties_json = CanonicalHelper.SerializeCanonicalProps(props)
                });
                await up.ConsumeAsync();
            }
            else
            {
                var ec = await tx.RunAsync(_spec.Queries["get_edges_by_ids"], new { pid = projectId, ids = new[] { targetId } });
                var rec = (await ec.ToListAsync()).FirstOrDefault() ?? throw new KeyNotFoundException($"Edge not found: {targetId}");
                var props = CanonicalHelper.NormalizeProps(JsonSerializer.Deserialize<Dictionary<string, object?>>(rec["properties_json"].As<string>()));
                foreach (var kv in normPatch) props[kv.Key] = kv.Value;
                var up = await tx.RunAsync(_spec.Queries["update_edge_props"], new
                {
                    pid = projectId, id = targetId,
                    properties_json = CanonicalHelper.SerializeCanonicalProps(props)
                });
                await up.ConsumeAsync();
            }
            return await RecomputeMetaInTxAsync(tx, projectId, ver);
        });
        sw.Stop();
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }

    public async Task<Dictionary<string, object?>> ApplyDeltaAsync(string projectId, GraphDelta delta, bool recomputeHash = true)
    {
        var sw = Stopwatch.StartNew();
        await using var session = _driver.AsyncSession();
        var res = await session.ExecuteWriteAsync(async tx =>
        {
            var mc = await tx.RunAsync(_spec.Queries["get_project_meta"], new { pid = projectId });
            var meta = (await mc.ToListAsync()).FirstOrDefault() ?? throw new KeyNotFoundException($"Project not found: {projectId}");
            int curV = meta["version"].As<int>();
            if (curV == delta.TargetVersion)
            {
                return new Dictionary<string, object?>
                {
                    ["project_id"] = projectId,
                    ["version"] = curV,
                    ["node_count"] = meta["node_count"].As<int>(),
                    ["edge_count"] = meta["edge_count"].As<int>(),
                    ["updated_at_ms"] = meta["updated_at_ms"].As<long>(),
                    ["state_hash"] = meta["state_hash"].As<string>(),
                    ["idempotent_duplicate"] = true
                };
            }
            if (curV != delta.BaseVersion)
                throw new InvalidOperationException($"Version mismatch: current={curV}, base_version={delta.BaseVersion}");

            if (delta.RemovedNodeIds.Count > 0)
            {
                for (int i = 0; i < delta.RemovedNodeIds.Count; i += _spec.BatchSize)
                {
                    var ch = delta.RemovedNodeIds.GetRange(i, Math.Min(_spec.BatchSize, delta.RemovedNodeIds.Count - i));
                    await (await tx.RunAsync(_spec.Queries["delta_remove_nodes"], new { pid = projectId, ids = ch })).ConsumeAsync();
                }
            }
            if (delta.AddedNodes.Count > 0)
            {
                var rows = delta.AddedNodes.Select(n => NodeToRow(CanonicalHelper.NormalizeNode(n))).ToList();
                for (int i = 0; i < rows.Count; i += _spec.BatchSize)
                {
                    var ch = rows.GetRange(i, Math.Min(_spec.BatchSize, rows.Count - i));
                    await (await tx.RunAsync(_spec.Queries["bulk_create_nodes"], new { pid = projectId, rows = ch })).ConsumeAsync();
                }
            }
            if (delta.UpdatedNodes.Count > 0)
            {
                var ids = delta.UpdatedNodes.Select(u => u.Id).ToList();
                var cur = await tx.RunAsync(_spec.Queries["get_nodes_by_ids"], new { pid = projectId, ids });
                var existing = (await cur.ToListAsync()).ToDictionary(
                    r => r["id"].As<string>(),
                    r => CanonicalHelper.NormalizeProps(JsonSerializer.Deserialize<Dictionary<string, object?>>(r["properties_json"].As<string>())),
                    StringComparer.Ordinal
                );
                var rows = new List<Dictionary<string, object?>>();
                foreach (var u in delta.UpdatedNodes)
                {
                    if (existing.TryGetValue(u.Id, out var props))
                    {
                        foreach (var kv in CanonicalHelper.NormalizeProps(u.PropertiesPatch)) props[kv.Key] = kv.Value;
                        props.TryGetValue("zone", out var z);
                        props.TryGetValue("env", out var ev);
                        props.TryGetValue("criticality", out var c);
                        rows.Add(new Dictionary<string, object?>
                        {
                            ["id"] = u.Id, ["zone"] = z, ["env"] = ev, ["criticality"] = c,
                            ["properties_json"] = CanonicalHelper.SerializeCanonicalProps(props)
                        });
                    }
                }
                for (int i = 0; i < rows.Count; i += _spec.BatchSize)
                {
                    var ch = rows.GetRange(i, Math.Min(_spec.BatchSize, rows.Count - i));
                    await (await tx.RunAsync(_spec.Queries["delta_update_nodes"], new { pid = projectId, rows = ch })).ConsumeAsync();
                }
            }
            if (delta.RemovedEdgeIds.Count > 0)
            {
                for (int i = 0; i < delta.RemovedEdgeIds.Count; i += _spec.BatchSize)
                {
                    var ch = delta.RemovedEdgeIds.GetRange(i, Math.Min(_spec.BatchSize, delta.RemovedEdgeIds.Count - i));
                    await (await tx.RunAsync(_spec.Queries["delta_remove_edges"], new { pid = projectId, ids = ch })).ConsumeAsync();
                }
            }
            if (delta.AddedEdges.Count > 0)
            {
                var rows = delta.AddedEdges.Select(e => EdgeToRow(CanonicalHelper.NormalizeEdge(e))).ToList();
                for (int i = 0; i < rows.Count; i += _spec.BatchSize)
                {
                    var ch = rows.GetRange(i, Math.Min(_spec.BatchSize, rows.Count - i));
                    await (await tx.RunAsync(_spec.Queries["bulk_create_edges"], new { pid = projectId, rows = ch })).ConsumeAsync();
                }
            }
            if (delta.UpdatedEdges.Count > 0)
            {
                var eids = delta.UpdatedEdges.Select(u => u.Id).ToList();
                var cur = await tx.RunAsync(_spec.Queries["get_edges_by_ids"], new { pid = projectId, ids = eids });
                var existing = (await cur.ToListAsync()).ToDictionary(
                    r => r["id"].As<string>(),
                    r => CanonicalHelper.NormalizeProps(JsonSerializer.Deserialize<Dictionary<string, object?>>(r["properties_json"].As<string>())),
                    StringComparer.Ordinal
                );
                var rows = new List<Dictionary<string, object?>>();
                foreach (var u in delta.UpdatedEdges)
                {
                    if (existing.TryGetValue(u.Id, out var props))
                    {
                        foreach (var kv in CanonicalHelper.NormalizeProps(u.PropertiesPatch)) props[kv.Key] = kv.Value;
                        rows.Add(new Dictionary<string, object?>
                        {
                            ["id"] = u.Id,
                            ["properties_json"] = CanonicalHelper.SerializeCanonicalProps(props)
                        });
                    }
                }
                for (int i = 0; i < rows.Count; i += _spec.BatchSize)
                {
                    var ch = rows.GetRange(i, Math.Min(_spec.BatchSize, rows.Count - i));
                    await (await tx.RunAsync(_spec.Queries["delta_update_edges"], new { pid = projectId, rows = ch })).ConsumeAsync();
                }
            }

            Dictionary<string, object?> outMeta;
            if (recomputeHash)
            {
                outMeta = await RecomputeMetaInTxAsync(tx, projectId, delta.TargetVersion);
            }
            else
            {
                var cntCur = await tx.RunAsync(_spec.Queries["count_nodes_edges"], new { pid = projectId });
                var cnt = (await cntCur.ToListAsync()).First();
                long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                string sh = $"incremental-v{delta.TargetVersion}";
                await (await tx.RunAsync(_spec.Queries["upsert_project_meta"], new
                {
                    pid = projectId,
                    version = delta.TargetVersion,
                    updated_at_ms = ts,
                    state_hash = sh,
                    node_count = cnt["node_count"].As<int>(),
                    edge_count = cnt["edge_count"].As<int>()
                })).ConsumeAsync();
                outMeta = new Dictionary<string, object?>
                {
                    ["project_id"] = projectId,
                    ["version"] = delta.TargetVersion,
                    ["node_count"] = cnt["node_count"].As<int>(),
                    ["edge_count"] = cnt["edge_count"].As<int>(),
                    ["updated_at_ms"] = ts,
                    ["state_hash"] = sh
                };
            }
            outMeta["idempotent_duplicate"] = false;
            return outMeta;
        });
        sw.Stop();
        if (!res.TryGetValue("idempotent_duplicate", out var dupObj) || dupObj is not true)
        {
            lock (_deltaLock)
            {
                if (!_deltaLog.TryGetValue(projectId, out var log)) { log = new List<GraphDelta>(); _deltaLog[projectId] = log; }
                log.Add(delta);
                if (log.Count > 200) log.RemoveRange(0, 100);
            }
        }
        res["neo4j_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        res["engine_ms"] = res["neo4j_ms"];
        return res;
    }

    public async Task<Dictionary<string, object?>> GetDeltasSinceAsync(string projectId, int sinceVersion)
    {
        var meta = await GetGraphVersionAsync(projectId);
        int curV = Convert.ToInt32(meta["version"]);
        List<GraphDelta> matching;
        bool contiguous = true;
        lock (_deltaLock)
        {
            var log = _deltaLog.GetValueOrDefault(projectId) ?? new List<GraphDelta>();
            matching = log.Where(d => d.BaseVersion >= sinceVersion).ToList();
            int expected = sinceVersion;
            foreach (var d in matching)
            {
                if (d.BaseVersion != expected) { contiguous = false; break; }
                expected = d.TargetVersion;
            }
            if (expected != curV) contiguous = false;
        }
        return new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["current_version"] = curV,
            ["since_version"] = sinceVersion,
            ["contiguous"] = contiguous,
            ["deltas"] = contiguous ? matching : new List<GraphDelta>()
        };
    }

    public Task<Dictionary<string, object?>> SaveGraphAsync(string projectId, string format, string? path) =>
        throw new InvalidOperationException("Neo4j persists graphs natively.");

    public Task<Dictionary<string, object?>> LoadGraphAsync(string projectId, string format, string? path) =>
        throw new InvalidOperationException("Neo4j loads graphs natively.");
}
