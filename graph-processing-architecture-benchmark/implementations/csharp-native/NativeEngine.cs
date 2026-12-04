using System.Diagnostics;
using System.IO.Compression;
using System.Text.Json;
using MessagePack;
using Microsoft.Data.Sqlite;

namespace GraphBench;

public interface IGraphEngine
{
    string RuntimeName { get; }
    string Track { get; }
    Task<Dictionary<string, object?>> BuildGraphAsync(string projectId, List<GraphNode> nodes, List<GraphEdge>? edges, List<RuleSpec>? rules, int version, bool atomicSwap);
    Task<Dictionary<string, object?>> GetGraphVersionAsync(string projectId);
    Task<Dictionary<string, object?>> GetGraphAsync(string projectId);
    Task<Dictionary<string, object?>> GetNodeAsync(string projectId, string nodeId);
    Task<Dictionary<string, object?>> GetNeighborsAsync(string projectId, string nodeId, string direction, List<string>? relTypes);
    Task<Dictionary<string, object?>> GetDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly);
    Task<Dictionary<string, object?>> GetReverseDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly);
    Task<Dictionary<string, object?>> FindShortestPathAsync(string projectId, string sourceId, string targetId, int maxDepth, List<string>? relTypes);
    Task<Dictionary<string, object?>> ExtractSubgraphAsync(string projectId, List<string> rootIds, int maxDepth, string direction, List<string>? relTypes);
    Task<Dictionary<string, object?>> FilterGraphAsync(string projectId, string? nodeType, string? layer, Dictionary<string, object?>? propertyFilters, List<string>? relTypes);
    Task<Dictionary<string, object?>> DetectCyclesAsync(string projectId, List<string>? relTypes);
    Task<Dictionary<string, object?>> AddNodeAsync(string projectId, GraphNode node);
    Task<Dictionary<string, object?>> RemoveNodeAsync(string projectId, string nodeId);
    Task<Dictionary<string, object?>> AddEdgeAsync(string projectId, GraphEdge edge);
    Task<Dictionary<string, object?>> RemoveEdgeAsync(string projectId, string edgeId);
    Task<Dictionary<string, object?>> UpdatePropertiesAsync(string projectId, string targetKind, string targetId, Dictionary<string, object?> patch);
    Task<Dictionary<string, object?>> ApplyDeltaAsync(string projectId, GraphDelta delta, bool recomputeHash = true);
    Task<Dictionary<string, object?>> GetDeltasSinceAsync(string projectId, int sinceVersion);
    Task<Dictionary<string, object?>> SaveGraphAsync(string projectId, string format, string? path);
    Task<Dictionary<string, object?>> LoadGraphAsync(string projectId, string format, string? path);
}

public sealed class CsrIndex
{
    public readonly Dictionary<string, int> IdToIdx;
    public readonly string[] IdxToId;
    public readonly int[] OutOffsets;
    public readonly int[] OutTargets;
    public readonly string[] OutRelTypes;
    public readonly bool[] OutPropAvail;
    public readonly int[] InOffsets;
    public readonly int[] InSources;
    public readonly string[] InRelTypes;
    public readonly bool[] InPropAvail;

    public CsrIndex(Dictionary<string, GraphNode> nodes, Dictionary<string, GraphEdge> edges)
    {
        IdxToId = nodes.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        int n = IdxToId.Length;
        IdToIdx = new Dictionary<string, int>(n, StringComparer.Ordinal);
        for (int i = 0; i < n; i++) IdToIdx[IdxToId[i]] = i;

        var outBuckets = new List<(int target, string eid, string rt, bool pa)>[n];
        var inBuckets = new List<(int source, string eid, string rt, bool pa)>[n];
        for (int i = 0; i < n; i++)
        {
            outBuckets[i] = new List<(int, string, string, bool)>();
            inBuckets[i] = new List<(int, string, string, bool)>();
        }

        int totalEdges = 0;
        foreach (var e in edges.Values)
        {
            if (IdToIdx.TryGetValue(e.Source, out int u) && IdToIdx.TryGetValue(e.Target, out int v))
            {
                outBuckets[u].Add((v, e.Id, e.RelType, e.PropagatesAvailability));
                inBuckets[v].Add((u, e.Id, e.RelType, e.PropagatesAvailability));
                totalEdges++;
            }
        }

        OutOffsets = new int[n + 1];
        OutTargets = new int[totalEdges];
        OutRelTypes = new string[totalEdges];
        OutPropAvail = new bool[totalEdges];
        int pos = 0;
        for (int i = 0; i < n; i++)
        {
            OutOffsets[i] = pos;
            var b = outBuckets[i];
            b.Sort((a, c) => a.target != c.target ? a.target.CompareTo(c.target) : string.CompareOrdinal(a.eid, c.eid));
            foreach (var item in b)
            {
                OutTargets[pos] = item.target;
                OutRelTypes[pos] = item.rt;
                OutPropAvail[pos] = item.pa;
                pos++;
            }
        }
        OutOffsets[n] = pos;

        InOffsets = new int[n + 1];
        InSources = new int[totalEdges];
        InRelTypes = new string[totalEdges];
        InPropAvail = new bool[totalEdges];
        pos = 0;
        for (int i = 0; i < n; i++)
        {
            InOffsets[i] = pos;
            var b = inBuckets[i];
            b.Sort((a, c) => a.source != c.source ? a.source.CompareTo(c.source) : string.CompareOrdinal(a.eid, c.eid));
            foreach (var item in b)
            {
                InSources[pos] = item.source;
                InRelTypes[pos] = item.rt;
                InPropAvail[pos] = item.pa;
                pos++;
            }
        }
        InOffsets[n] = pos;
    }
}

public sealed class NativeGraphSnapshot
{
    public string ProjectId { get; }
    public int Version { get; set; }
    public long UpdatedAtMs { get; set; }
    public Dictionary<string, GraphNode> Nodes { get; } = new(StringComparer.Ordinal);
    public Dictionary<string, GraphEdge> Edges { get; } = new(StringComparer.Ordinal);
    public Dictionary<string, List<string>> OutAdj { get; } = new(StringComparer.Ordinal);
    public Dictionary<string, List<string>> InAdj { get; } = new(StringComparer.Ordinal);
    public Dictionary<string, HashSet<string>> ByType { get; } = new(StringComparer.Ordinal);
    public Dictionary<string, HashSet<string>> ByLayer { get; } = new(StringComparer.Ordinal);
    public CsrIndex? Csr { get; set; }
    private string? _cachedHash;

    public NativeGraphSnapshot(string projectId, List<GraphNode> nodes, List<GraphEdge> edges, int version, bool buildCsr)
    {
        ProjectId = projectId;
        Version = version;
        UpdatedAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        foreach (var raw in nodes)
        {
            var n = CanonicalHelper.NormalizeNode(raw);
            Nodes[n.Id] = n;
            OutAdj[n.Id] = new List<string>();
            InAdj[n.Id] = new List<string>();
            if (!ByType.TryGetValue(n.TypeKey, out var ts)) { ts = new HashSet<string>(StringComparer.Ordinal); ByType[n.TypeKey] = ts; }
            ts.Add(n.Id);
            if (!ByLayer.TryGetValue(n.Layer, out var ls)) { ls = new HashSet<string>(StringComparer.Ordinal); ByLayer[n.Layer] = ls; }
            ls.Add(n.Id);
        }

        foreach (var raw in edges)
        {
            var e = CanonicalHelper.NormalizeEdge(raw);
            if (Nodes.ContainsKey(e.Source) && Nodes.ContainsKey(e.Target))
            {
                Edges[e.Id] = e;
                OutAdj[e.Source].Add(e.Id);
                InAdj[e.Target].Add(e.Id);
            }
        }

        if (buildCsr) Csr = new CsrIndex(Nodes, Edges);
    }

    public string StateHash()
    {
        _cachedHash ??= CanonicalHelper.ComputeStateHash(Nodes.Values, Edges.Values);
        return _cachedHash;
    }

    public void InvalidateDerived(bool rebuildCsr)
    {
        _cachedHash = null;
        UpdatedAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Csr = rebuildCsr ? new CsrIndex(Nodes, Edges) : null;
    }

    public void InvalidateHashOnly()
    {
        _cachedHash = null;
        UpdatedAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    }
}

[MessagePackObject(keyAsPropertyName: true)]
public sealed class SnapshotFilePayload
{
    [System.Text.Json.Serialization.JsonPropertyName("project_id")]
    public string ProjectId { get; set; } = "";
    [System.Text.Json.Serialization.JsonPropertyName("version")]
    public int Version { get; set; } = 1;
    [System.Text.Json.Serialization.JsonPropertyName("updated_at_ms")]
    public long UpdatedAtMs { get; set; }
    [System.Text.Json.Serialization.JsonPropertyName("nodes")]
    public List<GraphNode> Nodes { get; set; } = new();
    [System.Text.Json.Serialization.JsonPropertyName("edges")]
    public List<GraphEdge> Edges { get; set; } = new();
}

public sealed class CSharpNativeGraphEngine : IGraphEngine
{
    public string RuntimeName => "csharp-native";
    public string Track { get; }
    private readonly string _storageDir;
    private readonly object _lock = new();
    private readonly Dictionary<string, NativeGraphSnapshot> _graphs = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<GraphDelta>> _deltaLog = new(StringComparer.Ordinal);

    public CSharpNativeGraphEngine(string track = "equiv", string? storageDir = null)
    {
        Track = track;
        _storageDir = storageDir ?? "/tmp/graphbench_cs_store";
        Directory.CreateDirectory(_storageDir);
    }

    private NativeGraphSnapshot GetSnap(string projectId)
    {
        lock (_lock)
        {
            if (!_graphs.TryGetValue(projectId, out var snap))
                throw new KeyNotFoundException($"Project not found: {projectId}");
            return snap;
        }
    }

    public Task<Dictionary<string, object?>> BuildGraphAsync(string projectId, List<GraphNode> nodes, List<GraphEdge>? edges, List<RuleSpec>? rules, int version, bool atomicSwap)
    {
        var sw = Stopwatch.StartNew();
        var finalEdges = edges is not null ? new List<GraphEdge>(edges) : new List<GraphEdge>();
        if (rules is not null)
        {
            var normNodes = nodes.Select(CanonicalHelper.NormalizeNode).ToList();
            finalEdges.AddRange(CanonicalHelper.DeriveEdgesFromRules(normNodes, rules));
        }

        // Build completely outside lock (supports S08 Versioned Snapshot Swap natively)
        var snap = new NativeGraphSnapshot(projectId, nodes, finalEdges, version, buildCsr: Track == "opt");
        var sh = snap.StateHash();

        var swSwap = Stopwatch.StartNew();
        lock (_lock)
        {
            _graphs[projectId] = snap;
            _deltaLog[projectId] = new List<GraphDelta>();
        }
        swSwap.Stop();
        sw.Stop();

        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = snap.Version,
            ["node_count"] = snap.Nodes.Count,
            ["edge_count"] = snap.Edges.Count,
            ["state_hash"] = sh,
            ["updated_at_ms"] = snap.UpdatedAtMs,
            ["swap_lock_ms"] = Math.Round(swSwap.Elapsed.TotalMilliseconds, 4),
            ["engine_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        });
    }

    public Task<Dictionary<string, object?>> GetGraphVersionAsync(string projectId)
    {
        var snap = GetSnap(projectId);
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = snap.Version,
            ["node_count"] = snap.Nodes.Count,
            ["edge_count"] = snap.Edges.Count,
            ["updated_at_ms"] = snap.UpdatedAtMs,
            ["state_hash"] = snap.StateHash()
        });
    }

    public Task<Dictionary<string, object?>> GetGraphAsync(string projectId)
    {
        var snap = GetSnap(projectId);
        var nodes = snap.Nodes.Values.OrderBy(n => n.Id, StringComparer.Ordinal).ToList();
        var edges = snap.Edges.Values.OrderBy(e => e.Id, StringComparer.Ordinal).ToList();
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = snap.Version,
            ["state_hash"] = snap.StateHash(),
            ["nodes"] = nodes,
            ["edges"] = edges
        });
    }

    public Task<Dictionary<string, object?>> GetNodeAsync(string projectId, string nodeId)
    {
        var snap = GetSnap(projectId);
        if (!snap.Nodes.TryGetValue(nodeId, out var node))
            return Task.FromResult(new Dictionary<string, object?> { ["found"] = false, ["node"] = null });
        return Task.FromResult(new Dictionary<string, object?> { ["found"] = true, ["node"] = node });
    }

    public Task<Dictionary<string, object?>> GetNeighborsAsync(string projectId, string nodeId, string direction, List<string>? relTypes)
    {
        var snap = GetSnap(projectId);
        if (!snap.Nodes.ContainsKey(nodeId))
            return Task.FromResult(new Dictionary<string, object?> { ["found"] = false, ["neighbor_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>() });

        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;
        var nbrs = new HashSet<string>(StringComparer.Ordinal);
        var eids = new HashSet<string>(StringComparer.Ordinal);

        if (direction is "out" or "both" && snap.OutAdj.TryGetValue(nodeId, out var outList))
        {
            foreach (var eid in outList)
            {
                var e = snap.Edges[eid];
                if (allowed is null || allowed.Contains(e.RelType))
                {
                    nbrs.Add(e.Target);
                    eids.Add(eid);
                }
            }
        }
        if (direction is "in" or "both" && snap.InAdj.TryGetValue(nodeId, out var inList))
        {
            foreach (var eid in inList)
            {
                var e = snap.Edges[eid];
                if (allowed is null || allowed.Contains(e.RelType))
                {
                    nbrs.Add(e.Source);
                    eids.Add(eid);
                }
            }
        }

        return Task.FromResult(new Dictionary<string, object?>
        {
            ["found"] = true,
            ["neighbor_ids"] = nbrs.OrderBy(x => x, StringComparer.Ordinal).ToList(),
            ["edge_ids"] = eids.OrderBy(x => x, StringComparer.Ordinal).ToList()
        });
    }

    private List<(string id, int dist)> BfsDistances(NativeGraphSnapshot snap, string startId, string direction, int maxDepth, List<string>? relTypes, bool propagatesOnly)
    {
        if (!snap.Nodes.ContainsKey(startId)) return new List<(string, int)>();
        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;

        // Fast CSR BFS for `opt` track
        if (Track == "opt" && snap.Csr is not null && direction is "out" or "in")
        {
            var csr = snap.Csr;
            if (!csr.IdToIdx.TryGetValue(startId, out int sIdx)) return new List<(string, int)>();
            int n = csr.IdxToId.Length;
            var distArr = new int[n];
            Array.Fill(distArr, -1);
            distArr[sIdx] = 0;

            var offsets = direction == "out" ? csr.OutOffsets : csr.InOffsets;
            var targets = direction == "out" ? csr.OutTargets : csr.InSources;
            var rtypes = direction == "out" ? csr.OutRelTypes : csr.InRelTypes;
            var pavail = direction == "out" ? csr.OutPropAvail : csr.InPropAvail;

            var q = new Queue<int>();
            q.Enqueue(sIdx);
            var reached = new List<(string id, int dist)>();

            while (q.Count > 0)
            {
                int u = q.Dequeue();
                int d = distArr[u];
                if (d >= maxDepth) continue;
                int nd = d + 1;
                int end = offsets[u + 1];
                for (int pos = offsets[u]; pos < end; pos++)
                {
                    if (propagatesOnly && !pavail[pos]) continue;
                    if (allowed is not null && !allowed.Contains(rtypes[pos])) continue;
                    int v = targets[pos];
                    if (distArr[v] == -1)
                    {
                        distArr[v] = nd;
                        q.Enqueue(v);
                        reached.Add((csr.IdxToId[v], nd));
                    }
                }
            }
            reached.Sort((a, b) => a.dist != b.dist ? a.dist.CompareTo(b.dist) : string.CompareOrdinal(a.id, b.id));
            return reached;
        }

        // Standard dictionary/adjacency-list BFS (`equiv` track)
        var dist = new Dictionary<string, int>(StringComparer.Ordinal) { [startId] = 0 };
        var qs = new Queue<string>();
        qs.Enqueue(startId);
        while (qs.Count > 0)
        {
            var u = qs.Dequeue();
            int d = dist[u];
            if (d >= maxDepth) continue;
            if (direction is "out" or "both" && snap.OutAdj.TryGetValue(u, out var outList))
            {
                foreach (var eid in outList)
                {
                    var e = snap.Edges[eid];
                    if (propagatesOnly && !e.PropagatesAvailability) continue;
                    if (allowed is not null && !allowed.Contains(e.RelType)) continue;
                    if (!dist.ContainsKey(e.Target))
                    {
                        dist[e.Target] = d + 1;
                        qs.Enqueue(e.Target);
                    }
                }
            }
            if (direction is "in" or "both" && snap.InAdj.TryGetValue(u, out var inList))
            {
                foreach (var eid in inList)
                {
                    var e = snap.Edges[eid];
                    if (propagatesOnly && !e.PropagatesAvailability) continue;
                    if (allowed is not null && !allowed.Contains(e.RelType)) continue;
                    if (!dist.ContainsKey(e.Source))
                    {
                        dist[e.Source] = d + 1;
                        qs.Enqueue(e.Source);
                    }
                }
            }
        }
        dist.Remove(startId);
        return dist.OrderBy(kv => kv.Value).ThenBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => (kv.Key, kv.Value)).ToList();
    }

    public Task<Dictionary<string, object?>> GetDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly)
    {
        var snap = GetSnap(projectId);
        var reached = BfsDistances(snap, nodeId, "out", maxDepth, relTypes, propagatesOnly);
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["node_id"] = nodeId,
            ["count"] = reached.Count,
            ["items"] = reached.Select(r => new Dictionary<string, object?> { ["id"] = r.id, ["distance"] = r.dist }).ToList()
        });
    }

    public Task<Dictionary<string, object?>> GetReverseDependenciesAsync(string projectId, string nodeId, int maxDepth, List<string>? relTypes, bool propagatesOnly)
    {
        var snap = GetSnap(projectId);
        var reached = BfsDistances(snap, nodeId, "in", maxDepth, relTypes, propagatesOnly);
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["node_id"] = nodeId,
            ["count"] = reached.Count,
            ["items"] = reached.Select(r => new Dictionary<string, object?> { ["id"] = r.id, ["distance"] = r.dist }).ToList()
        });
    }

    public Task<Dictionary<string, object?>> FindShortestPathAsync(string projectId, string sourceId, string targetId, int maxDepth, List<string>? relTypes)
    {
        var snap = GetSnap(projectId);
        if (!snap.Nodes.ContainsKey(sourceId) || !snap.Nodes.ContainsKey(targetId))
            return Task.FromResult(new Dictionary<string, object?> { ["found"] = false, ["length"] = -1, ["node_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>() });
        if (sourceId == targetId)
            return Task.FromResult(new Dictionary<string, object?> { ["found"] = true, ["length"] = 0, ["node_ids"] = new[] { sourceId }, ["edge_ids"] = Array.Empty<string>() });

        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;
        var prev = new Dictionary<string, (string prevNode, string edgeId)>(StringComparer.Ordinal);
        var dist = new Dictionary<string, int>(StringComparer.Ordinal) { [sourceId] = 0 };
        var q = new Queue<string>();
        q.Enqueue(sourceId);
        bool found = false;

        while (q.Count > 0 && !found)
        {
            var u = q.Dequeue();
            int d = dist[u];
            if (d >= maxDepth) continue;
            foreach (var eid in snap.OutAdj[u])
            {
                var e = snap.Edges[eid];
                if (allowed is not null && !allowed.Contains(e.RelType)) continue;
                if (!dist.ContainsKey(e.Target))
                {
                    dist[e.Target] = d + 1;
                    prev[e.Target] = (u, eid);
                    if (e.Target == targetId) { found = true; break; }
                    q.Enqueue(e.Target);
                }
            }
        }

        if (!found)
            return Task.FromResult(new Dictionary<string, object?> { ["found"] = false, ["length"] = -1, ["node_ids"] = Array.Empty<string>(), ["edge_ids"] = Array.Empty<string>() });

        var pNodes = new List<string> { targetId };
        var pEdges = new List<string>();
        var cur = targetId;
        while (cur != sourceId)
        {
            var (pn, pe) = prev[cur];
            pNodes.Add(pn);
            pEdges.Add(pe);
            cur = pn;
        }
        pNodes.Reverse();
        pEdges.Reverse();
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["found"] = true,
            ["length"] = pEdges.Count,
            ["node_ids"] = pNodes,
            ["edge_ids"] = pEdges
        });
    }

    public Task<Dictionary<string, object?>> ExtractSubgraphAsync(string projectId, List<string> rootIds, int maxDepth, string direction, List<string>? relTypes)
    {
        var snap = GetSnap(projectId);
        var selected = new HashSet<string>(rootIds.Where(r => snap.Nodes.ContainsKey(r)), StringComparer.Ordinal);
        foreach (var r in selected.ToList())
        {
            foreach (var item in BfsDistances(snap, r, direction, maxDepth, relTypes, false))
                selected.Add(item.id);
        }
        var subNodes = selected.Select(id => snap.Nodes[id]).OrderBy(n => n.Id, StringComparer.Ordinal).ToList();
        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;
        var subEdges = new List<GraphEdge>();
        foreach (var nid in selected)
        {
            foreach (var eid in snap.OutAdj[nid])
            {
                var e = snap.Edges[eid];
                if (selected.Contains(e.Target) && (allowed is null || allowed.Contains(e.RelType)))
                    subEdges.Add(e);
            }
        }
        subEdges.Sort((a, b) => string.CompareOrdinal(a.Id, b.Id));
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["version"] = snap.Version,
            ["node_count"] = subNodes.Count,
            ["edge_count"] = subEdges.Count,
            ["nodes"] = subNodes,
            ["edges"] = subEdges,
            ["state_hash"] = CanonicalHelper.ComputeStateHash(subNodes, subEdges)
        });
    }

    public Task<Dictionary<string, object?>> FilterGraphAsync(string projectId, string? nodeType, string? layer, Dictionary<string, object?>? propertyFilters, List<string>? relTypes)
    {
        var snap = GetSnap(projectId);
        IEnumerable<string> cand;
        if (!string.IsNullOrEmpty(nodeType) && !string.IsNullOrEmpty(layer))
        {
            var tset = snap.ByType.GetValueOrDefault(nodeType) ?? new HashSet<string>();
            var lset = snap.ByLayer.GetValueOrDefault(layer) ?? new HashSet<string>();
            cand = tset.Intersect(lset);
        }
        else if (!string.IsNullOrEmpty(nodeType))
        {
            cand = snap.ByType.GetValueOrDefault(nodeType) ?? new HashSet<string>();
        }
        else if (!string.IsNullOrEmpty(layer))
        {
            cand = snap.ByLayer.GetValueOrDefault(layer) ?? new HashSet<string>();
        }
        else
        {
            cand = snap.Nodes.Keys;
        }

        var matchedNodes = new List<GraphNode>();
        foreach (var nid in cand.OrderBy(x => x, StringComparer.Ordinal))
        {
            var n = snap.Nodes[nid];
            if (propertyFilters is { Count: > 0 })
            {
                bool ok = true;
                foreach (var kv in propertyFilters)
                {
                    if (!n.Properties.TryGetValue(kv.Key, out var actual) || !CanonicalHelper.PropertyEquals(actual, kv.Value))
                    {
                        ok = false;
                        break;
                    }
                }
                if (!ok) continue;
            }
            matchedNodes.Add(n);
        }

        var mset = new HashSet<string>(matchedNodes.Select(n => n.Id), StringComparer.Ordinal);
        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;
        var matchedEdges = new List<GraphEdge>();
        foreach (var nid in mset)
        {
            foreach (var eid in snap.OutAdj[nid])
            {
                var e = snap.Edges[eid];
                if (mset.Contains(e.Target) && (allowed is null || allowed.Contains(e.RelType)))
                    matchedEdges.Add(e);
            }
        }
        matchedEdges.Sort((a, b) => string.CompareOrdinal(a.Id, b.Id));
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["node_count"] = matchedNodes.Count,
            ["edge_count"] = matchedEdges.Count,
            ["nodes"] = matchedNodes,
            ["edges"] = matchedEdges
        });
    }

    public static Dictionary<string, object?> ComputeTarjanCycles(IEnumerable<string> allNodeIds, IEnumerable<(string src, string tgt)> edges)
    {
        var sortedIds = allNodeIds.OrderBy(x => x, StringComparer.Ordinal).ToList();
        var adj = new Dictionary<string, List<string>>(sortedIds.Count, StringComparer.Ordinal);
        foreach (var id in sortedIds) adj[id] = new List<string>();
        var selfLoops = new HashSet<string>(StringComparer.Ordinal);

        foreach (var (u, v) in edges)
        {
            if (adj.TryGetValue(u, out var list)) list.Add(v);
            if (u == v) selfLoops.Add(u);
        }
        foreach (var id in sortedIds)
        {
            if (adj[id].Count > 1)
                adj[id] = adj[id].Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToList();
        }

        int idxCounter = 0;
        var indices = new Dictionary<string, int>(StringComparer.Ordinal);
        var lowlink = new Dictionary<string, int>(StringComparer.Ordinal);
        var onStack = new HashSet<string>(StringComparer.Ordinal);
        var stack = new Stack<string>();
        var cycleSccs = new List<List<string>>();

        foreach (var root in sortedIds)
        {
            if (indices.ContainsKey(root)) continue;
            var callStack = new Stack<(string v, int ni)>();
            indices[root] = lowlink[root] = idxCounter++;
            stack.Push(root);
            onStack.Add(root);
            callStack.Push((root, 0));

            while (callStack.Count > 0)
            {
                var (v, ni) = callStack.Pop();
                var nbrs = adj[v];
                if (ni < nbrs.Count)
                {
                    callStack.Push((v, ni + 1));
                    var w = nbrs[ni];
                    if (!indices.ContainsKey(w))
                    {
                        indices[w] = lowlink[w] = idxCounter++;
                        stack.Push(w);
                        onStack.Add(w);
                        callStack.Push((w, 0));
                    }
                    else if (onStack.Contains(w) && indices[w] < lowlink[v])
                    {
                        lowlink[v] = indices[w];
                    }
                }
                else
                {
                    if (callStack.Count > 0)
                    {
                        var p = callStack.Peek().v;
                        if (lowlink[v] < lowlink[p]) lowlink[p] = lowlink[v];
                    }
                    if (lowlink[v] == indices[v])
                    {
                        var comp = new List<string>();
                        while (true)
                        {
                            var w = stack.Pop();
                            onStack.Remove(w);
                            comp.Add(w);
                            if (w == v) break;
                        }
                        if (comp.Count > 1 || (comp.Count == 1 && selfLoops.Contains(comp[0])))
                        {
                            comp.Sort(StringComparer.Ordinal);
                            cycleSccs.Add(comp);
                        }
                    }
                }
            }
        }

        cycleSccs.Sort((a, b) => string.CompareOrdinal(a[0], b[0]));
        var cycleNodes = new HashSet<string>(cycleSccs.SelectMany(c => c), StringComparer.Ordinal);
        return new Dictionary<string, object?>
        {
            ["has_cycles"] = cycleSccs.Count > 0,
            ["cycle_scc_count"] = cycleSccs.Count,
            ["cycle_node_count"] = cycleNodes.Count,
            ["cycle_sccs"] = cycleSccs
        };
    }

    public Task<Dictionary<string, object?>> DetectCyclesAsync(string projectId, List<string>? relTypes)
    {
        var snap = GetSnap(projectId);
        HashSet<string>? allowed = relTypes is { Count: > 0 } ? new HashSet<string>(relTypes, StringComparer.Ordinal) : null;
        var filteredEdges = snap.Edges.Values
            .Where(e => allowed is null || allowed.Contains(e.RelType))
            .Select(e => (e.Source, e.Target));
        return Task.FromResult(ComputeTarjanCycles(snap.Nodes.Keys, filteredEdges));
    }

    public Task<Dictionary<string, object?>> AddNodeAsync(string projectId, GraphNode node)
    {
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            var nn = CanonicalHelper.NormalizeNode(node);
            if (snap.Nodes.ContainsKey(nn.Id)) throw new ArgumentException($"Duplicate node id: {nn.Id}");
            snap.Nodes[nn.Id] = nn;
            snap.OutAdj[nn.Id] = new List<string>();
            snap.InAdj[nn.Id] = new List<string>();
            if (!snap.ByType.TryGetValue(nn.TypeKey, out var ts)) { ts = new HashSet<string>(StringComparer.Ordinal); snap.ByType[nn.TypeKey] = ts; }
            ts.Add(nn.Id);
            if (!snap.ByLayer.TryGetValue(nn.Layer, out var ls)) { ls = new HashSet<string>(StringComparer.Ordinal); snap.ByLayer[nn.Layer] = ls; }
            ls.Add(nn.Id);
            snap.Version++;
            snap.InvalidateDerived(Track == "opt");
        }
        return GetGraphVersionAsync(projectId);
    }

    public Task<Dictionary<string, object?>> RemoveNodeAsync(string projectId, string nodeId)
    {
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            if (!snap.Nodes.Remove(nodeId, out var node)) throw new KeyNotFoundException($"Node not found: {nodeId}");
            snap.ByType.GetValueOrDefault(node.TypeKey)?.Remove(nodeId);
            snap.ByLayer.GetValueOrDefault(node.Layer)?.Remove(nodeId);
            var inc = new HashSet<string>(StringComparer.Ordinal);
            if (snap.OutAdj.Remove(nodeId, out var ol)) inc.UnionWith(ol);
            if (snap.InAdj.Remove(nodeId, out var il)) inc.UnionWith(il);
            foreach (var eid in inc)
            {
                if (snap.Edges.Remove(eid, out var e))
                {
                    if (e.Source != nodeId && snap.OutAdj.TryGetValue(e.Source, out var so)) so.Remove(eid);
                    if (e.Target != nodeId && snap.InAdj.TryGetValue(e.Target, out var ti)) ti.Remove(eid);
                }
            }
            snap.Version++;
            snap.InvalidateDerived(Track == "opt");
        }
        return GetGraphVersionAsync(projectId);
    }

    public Task<Dictionary<string, object?>> AddEdgeAsync(string projectId, GraphEdge edge)
    {
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            var ne = CanonicalHelper.NormalizeEdge(edge);
            if (snap.Edges.ContainsKey(ne.Id)) throw new ArgumentException($"Duplicate edge id: {ne.Id}");
            if (!snap.Nodes.ContainsKey(ne.Source) || !snap.Nodes.ContainsKey(ne.Target))
                throw new KeyNotFoundException($"Edge endpoints missing: {ne.Source} -> {ne.Target}");
            snap.Edges[ne.Id] = ne;
            snap.OutAdj[ne.Source].Add(ne.Id);
            snap.InAdj[ne.Target].Add(ne.Id);
            snap.Version++;
            snap.InvalidateDerived(Track == "opt");
        }
        return GetGraphVersionAsync(projectId);
    }

    public Task<Dictionary<string, object?>> RemoveEdgeAsync(string projectId, string edgeId)
    {
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            if (!snap.Edges.Remove(edgeId, out var e)) throw new KeyNotFoundException($"Edge not found: {edgeId}");
            if (snap.OutAdj.TryGetValue(e.Source, out var so)) so.Remove(edgeId);
            if (snap.InAdj.TryGetValue(e.Target, out var ti)) ti.Remove(edgeId);
            snap.Version++;
            snap.InvalidateDerived(Track == "opt");
        }
        return GetGraphVersionAsync(projectId);
    }

    public Task<Dictionary<string, object?>> UpdatePropertiesAsync(string projectId, string targetKind, string targetId, Dictionary<string, object?> patch)
    {
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            var normPatch = CanonicalHelper.NormalizeProps(patch);
            if (targetKind == "node")
            {
                if (!snap.Nodes.TryGetValue(targetId, out var n)) throw new KeyNotFoundException($"Node not found: {targetId}");
                foreach (var kv in normPatch) n.Properties[kv.Key] = kv.Value;
            }
            else if (targetKind == "edge")
            {
                if (!snap.Edges.TryGetValue(targetId, out var e)) throw new KeyNotFoundException($"Edge not found: {targetId}");
                foreach (var kv in normPatch) e.Properties[kv.Key] = kv.Value;
            }
            else throw new ArgumentException($"Invalid target_kind: {targetKind}");
            snap.Version++;
            snap.InvalidateHashOnly();
        }
        return GetGraphVersionAsync(projectId);
    }

    public Task<Dictionary<string, object?>> ApplyDeltaAsync(string projectId, GraphDelta delta, bool recomputeHash = true)
    {
        var sw = Stopwatch.StartNew();
        bool dup = false;
        lock (_lock)
        {
            var snap = GetSnap(projectId);
            if (delta.TargetVersion == snap.Version)
            {
                dup = true;
            }
            else if (delta.BaseVersion != snap.Version)
            {
                throw new InvalidOperationException($"Version mismatch: current={snap.Version}, base_version={delta.BaseVersion}");
            }
            else
            {
                bool topoChanged = false;
                if (delta.RemovedNodeIds.Count > 0)
                {
                    topoChanged = true;
                    var remSet = new HashSet<string>(delta.RemovedNodeIds, StringComparer.Ordinal);
                    foreach (var rid in remSet)
                    {
                        if (snap.Nodes.Remove(rid, out var node))
                        {
                            snap.ByType.GetValueOrDefault(node.TypeKey)?.Remove(rid);
                            snap.ByLayer.GetValueOrDefault(node.Layer)?.Remove(rid);
                        }
                        var inc = new HashSet<string>(StringComparer.Ordinal);
                        if (snap.OutAdj.Remove(rid, out var ol)) inc.UnionWith(ol);
                        if (snap.InAdj.Remove(rid, out var il)) inc.UnionWith(il);
                        foreach (var eid in inc)
                        {
                            if (snap.Edges.Remove(eid, out var e))
                            {
                                if (!remSet.Contains(e.Source) && snap.OutAdj.TryGetValue(e.Source, out var so)) so.Remove(eid);
                                if (!remSet.Contains(e.Target) && snap.InAdj.TryGetValue(e.Target, out var ti)) ti.Remove(eid);
                            }
                        }
                    }
                }
                foreach (var rawN in delta.AddedNodes)
                {
                    topoChanged = true;
                    var nn = CanonicalHelper.NormalizeNode(rawN);
                    snap.Nodes[nn.Id] = nn;
                    snap.OutAdj.TryAdd(nn.Id, new List<string>());
                    snap.InAdj.TryAdd(nn.Id, new List<string>());
                    if (!snap.ByType.TryGetValue(nn.TypeKey, out var ts)) { ts = new HashSet<string>(StringComparer.Ordinal); snap.ByType[nn.TypeKey] = ts; }
                    ts.Add(nn.Id);
                    if (!snap.ByLayer.TryGetValue(nn.Layer, out var ls)) { ls = new HashSet<string>(StringComparer.Ordinal); snap.ByLayer[nn.Layer] = ls; }
                    ls.Add(nn.Id);
                }
                foreach (var u in delta.UpdatedNodes)
                {
                    if (snap.Nodes.TryGetValue(u.Id, out var obj))
                    {
                        foreach (var kv in CanonicalHelper.NormalizeProps(u.PropertiesPatch))
                            obj.Properties[kv.Key] = kv.Value;
                    }
                }
                foreach (var reid in delta.RemovedEdgeIds)
                {
                    if (snap.Edges.Remove(reid, out var e))
                    {
                        topoChanged = true;
                        if (snap.OutAdj.TryGetValue(e.Source, out var so)) so.Remove(reid);
                        if (snap.InAdj.TryGetValue(e.Target, out var ti)) ti.Remove(reid);
                    }
                }
                foreach (var rawE in delta.AddedEdges)
                {
                    var ne = CanonicalHelper.NormalizeEdge(rawE);
                    if (snap.Nodes.ContainsKey(ne.Source) && snap.Nodes.ContainsKey(ne.Target))
                    {
                        topoChanged = true;
                        snap.Edges[ne.Id] = ne;
                        snap.OutAdj[ne.Source].Add(ne.Id);
                        snap.InAdj[ne.Target].Add(ne.Id);
                    }
                }
                foreach (var eu in delta.UpdatedEdges)
                {
                    if (snap.Edges.TryGetValue(eu.Id, out var eobj))
                    {
                        foreach (var kv in CanonicalHelper.NormalizeProps(eu.PropertiesPatch))
                            eobj.Properties[kv.Key] = kv.Value;
                    }
                }
                snap.Version = delta.TargetVersion;
                if (topoChanged && Track == "opt") snap.InvalidateDerived(true);
                else snap.InvalidateHashOnly();

                if (!_deltaLog.TryGetValue(projectId, out var log)) { log = new List<GraphDelta>(); _deltaLog[projectId] = log; }
                log.Add(delta);
                if (log.Count > 200) log.RemoveRange(0, 100);
            }
        }
        sw.Stop();
        var res = GetGraphVersionAsync(projectId).Result;
        res["idempotent_duplicate"] = dup;
        res["engine_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return Task.FromResult(res);
    }

    public Task<Dictionary<string, object?>> GetDeltasSinceAsync(string projectId, int sinceVersion)
    {
        var snap = GetSnap(projectId);
        List<GraphDelta> matching;
        bool contiguous = true;
        lock (_lock)
        {
            var log = _deltaLog.GetValueOrDefault(projectId) ?? new List<GraphDelta>();
            matching = log.Where(d => d.BaseVersion >= sinceVersion).ToList();
            int expected = sinceVersion;
            foreach (var d in matching)
            {
                if (d.BaseVersion != expected) { contiguous = false; break; }
                expected = d.TargetVersion;
            }
            if (expected != snap.Version) contiguous = false;
        }
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["current_version"] = snap.Version,
            ["since_version"] = sinceVersion,
            ["contiguous"] = contiguous,
            ["deltas"] = contiguous ? matching : new List<GraphDelta>()
        });
    }

    public Task<Dictionary<string, object?>> SaveGraphAsync(string projectId, string format, string? path)
    {
        var sw = Stopwatch.StartNew();
        var snap = GetSnap(projectId);
        var payload = new SnapshotFilePayload
        {
            ProjectId = snap.ProjectId,
            Version = snap.Version,
            UpdatedAtMs = snap.UpdatedAtMs,
            Nodes = snap.Nodes.Values.OrderBy(n => n.Id, StringComparer.Ordinal).ToList(),
            Edges = snap.Edges.Values.OrderBy(e => e.Id, StringComparer.Ordinal).ToList()
        };

        string target;
        string durability;
        long bytes;
        if (format == "json")
        {
            target = path ?? Path.Combine(_storageDir, $"{projectId}.snapshot.json");
            var tmp = target + ".tmp";
            var raw = JsonSerializer.SerializeToUtf8Bytes(payload);
            using (var fs = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                fs.Write(raw);
                fs.Flush(true);
            }
            File.Move(tmp, target, overwrite: true);
            bytes = new FileInfo(target).Length;
            durability = "D1_JSON_SNAPSHOT";
        }
        else if (format == "binary")
        {
            target = path ?? Path.Combine(_storageDir, $"{projectId}.snapshot.bin");
            var tmp = target + ".tmp";
            var packed = MessagePackSerializer.Serialize(payload);
            using (var fs = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                using (var zs = new ZLibStream(fs, CompressionLevel.Fastest, leaveOpen: true))
                {
                    zs.Write(packed);
                }
                fs.Flush(true);
            }
            File.Move(tmp, target, overwrite: true);
            bytes = new FileInfo(target).Length;
            durability = "D1_BINARY_MSGPACK_ZLIB";
        }
        else if (format == "sqlite")
        {
            target = path ?? Path.Combine(_storageDir, $"{projectId}.sqlite3");
            using var conn = new SqliteConnection($"Data Source={target}");
            conn.Open();
            using (var pragma = conn.CreateCommand())
            {
                pragma.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;";
                pragma.ExecuteNonQuery();
            }
            using (var ddl = conn.CreateCommand())
            {
                ddl.CommandText = @"
CREATE TABLE IF NOT EXISTS meta (project_id TEXT PRIMARY KEY, version INTEGER, updated_at_ms INTEGER, state_hash TEXT);
CREATE TABLE IF NOT EXISTS nodes (project_id TEXT, id TEXT, name TEXT, type_key TEXT, layer TEXT, parent_id TEXT, properties_json TEXT, PRIMARY KEY (project_id, id));
CREATE TABLE IF NOT EXISTS edges (project_id TEXT, id TEXT, source TEXT, target TEXT, rel_type TEXT, propagates_availability INTEGER, properties_json TEXT, PRIMARY KEY (project_id, id));";
                ddl.ExecuteNonQuery();
            }
            using (var tx = conn.BeginTransaction())
            {
                void Exec(string sql)
                {
                    using var c = conn.CreateCommand();
                    c.Transaction = tx;
                    c.CommandText = sql;
                    c.Parameters.AddWithValue("$pid", projectId);
                    c.ExecuteNonQuery();
                }
                Exec("DELETE FROM edges WHERE project_id = $pid");
                Exec("DELETE FROM nodes WHERE project_id = $pid");
                using (var cm = conn.CreateCommand())
                {
                    cm.Transaction = tx;
                    cm.CommandText = "INSERT OR REPLACE INTO meta VALUES ($p, $v, $t, $h)";
                    cm.Parameters.AddWithValue("$p", projectId);
                    cm.Parameters.AddWithValue("$v", snap.Version);
                    cm.Parameters.AddWithValue("$t", snap.UpdatedAtMs);
                    cm.Parameters.AddWithValue("$h", snap.StateHash());
                    cm.ExecuteNonQuery();
                }
                using (var cn = conn.CreateCommand())
                {
                    cn.Transaction = tx;
                    cn.CommandText = "INSERT INTO nodes VALUES ($p, $id, $nm, $tk, $ly, $par, $pr)";
                    var pp = cn.Parameters.Add("$p", SqliteType.Text);
                    var pidP = cn.Parameters.Add("$id", SqliteType.Text);
                    var pnm = cn.Parameters.Add("$nm", SqliteType.Text);
                    var ptk = cn.Parameters.Add("$tk", SqliteType.Text);
                    var ply = cn.Parameters.Add("$ly", SqliteType.Text);
                    var ppar = cn.Parameters.Add("$par", SqliteType.Text);
                    var ppr = cn.Parameters.Add("$pr", SqliteType.Text);
                    foreach (var n in payload.Nodes)
                    {
                        pp.Value = projectId;
                        pidP.Value = n.Id;
                        pnm.Value = n.Name;
                        ptk.Value = n.TypeKey;
                        ply.Value = n.Layer;
                        ppar.Value = (object?)n.ParentId ?? DBNull.Value;
                        ppr.Value = CanonicalHelper.SerializeCanonicalProps(n.Properties);
                        cn.ExecuteNonQuery();
                    }
                }
                using (var ce = conn.CreateCommand())
                {
                    ce.Transaction = tx;
                    ce.CommandText = "INSERT INTO edges VALUES ($p, $id, $s, $t, $rt, $pa, $pr)";
                    var pp = ce.Parameters.Add("$p", SqliteType.Text);
                    var peid = ce.Parameters.Add("$id", SqliteType.Text);
                    var ps = ce.Parameters.Add("$s", SqliteType.Text);
                    var pt = ce.Parameters.Add("$t", SqliteType.Text);
                    var prt = ce.Parameters.Add("$rt", SqliteType.Text);
                    var ppa = ce.Parameters.Add("$pa", SqliteType.Integer);
                    var ppr = ce.Parameters.Add("$pr", SqliteType.Text);
                    foreach (var e in payload.Edges)
                    {
                        pp.Value = projectId;
                        peid.Value = e.Id;
                        ps.Value = e.Source;
                        pt.Value = e.Target;
                        prt.Value = e.RelType;
                        ppa.Value = e.PropagatesAvailability ? 1 : 0;
                        ppr.Value = CanonicalHelper.SerializeCanonicalProps(e.Properties);
                        ce.ExecuteNonQuery();
                    }
                }
                tx.Commit();
            }
            using (var ck = conn.CreateCommand())
            {
                ck.CommandText = "PRAGMA wal_checkpoint(TRUNCATE);";
                ck.ExecuteNonQuery();
            }
            bytes = new FileInfo(target).Length;
            durability = "D2_SQLITE_WAL";
        }
        else throw new ArgumentException($"Unsupported format: {format}");

        sw.Stop();
        return Task.FromResult(new Dictionary<string, object?>
        {
            ["project_id"] = projectId,
            ["format"] = format,
            ["durability_class"] = durability,
            ["path"] = target,
            ["bytes"] = bytes,
            ["version"] = snap.Version,
            ["state_hash"] = snap.StateHash(),
            ["engine_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4)
        });
    }

    public async Task<Dictionary<string, object?>> LoadGraphAsync(string projectId, string format, string? path)
    {
        var sw = Stopwatch.StartNew();
        List<GraphNode> nodes;
        List<GraphEdge> edges;
        int version = 1;

        if (format == "json")
        {
            var src = path ?? Path.Combine(_storageDir, $"{projectId}.snapshot.json");
            var raw = await File.ReadAllBytesAsync(src);
            var payload = JsonSerializer.Deserialize<SnapshotFilePayload>(raw)!;
            nodes = payload.Nodes;
            edges = payload.Edges;
            version = payload.Version;
        }
        else if (format == "binary")
        {
            var src = path ?? Path.Combine(_storageDir, $"{projectId}.snapshot.bin");
            using var fs = File.OpenRead(src);
            using var zs = new ZLibStream(fs, CompressionMode.Decompress);
            using var ms = new MemoryStream();
            await zs.CopyToAsync(ms);
            var payload = MessagePackSerializer.Deserialize<SnapshotFilePayload>(ms.ToArray());
            nodes = payload.Nodes;
            edges = payload.Edges;
            version = payload.Version;
        }
        else if (format == "sqlite")
        {
            var src = path ?? Path.Combine(_storageDir, $"{projectId}.sqlite3");
            nodes = new List<GraphNode>();
            edges = new List<GraphEdge>();
            using var conn = new SqliteConnection($"Data Source={src};Mode=ReadOnly");
            conn.Open();
            using (var cm = conn.CreateCommand())
            {
                cm.CommandText = "SELECT version FROM meta WHERE project_id = $p";
                cm.Parameters.AddWithValue("$p", projectId);
                var obj = cm.ExecuteScalar();
                if (obj is long lv) version = (int)lv;
            }
            using (var cn = conn.CreateCommand())
            {
                cn.CommandText = "SELECT id, name, type_key, layer, parent_id, properties_json FROM nodes WHERE project_id = $p";
                cn.Parameters.AddWithValue("$p", projectId);
                using var r = cn.ExecuteReader();
                while (r.Read())
                {
                    nodes.Add(new GraphNode
                    {
                        Id = r.GetString(0),
                        Name = r.GetString(1),
                        TypeKey = r.GetString(2),
                        Layer = r.GetString(3),
                        ParentId = r.IsDBNull(4) ? null : r.GetString(4),
                        Properties = JsonSerializer.Deserialize<Dictionary<string, object?>>(r.GetString(5)) ?? new()
                    });
                }
            }
            using (var ce = conn.CreateCommand())
            {
                ce.CommandText = "SELECT id, source, target, rel_type, propagates_availability, properties_json FROM edges WHERE project_id = $p";
                ce.Parameters.AddWithValue("$p", projectId);
                using var r = ce.ExecuteReader();
                while (r.Read())
                {
                    edges.Add(new GraphEdge
                    {
                        Id = r.GetString(0),
                        Source = r.GetString(1),
                        Target = r.GetString(2),
                        RelType = r.GetString(3),
                        PropagatesAvailability = r.GetInt64(4) != 0,
                        Properties = JsonSerializer.Deserialize<Dictionary<string, object?>>(r.GetString(5)) ?? new()
                    });
                }
            }
        }
        else throw new ArgumentException($"Unsupported format: {format}");

        var res = await BuildGraphAsync(projectId, nodes, edges, null, version, atomicSwap: false);
        sw.Stop();
        res["load_total_ms"] = Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        return res;
    }
}
