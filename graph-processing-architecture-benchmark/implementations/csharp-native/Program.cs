using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using GraphBench;

// CLI local-engine benchmark mode (Stage I & II pure engine measurement without HTTP overhead)
if (args.Length >= 2 && args[0] == "--bench-local")
{
    await LocalBenchmarkCli.RunAsync(args);
    return;
}
if (args.Length >= 1 && args[0] == "--bench-xl-compact")
{
    XlCompactBenchmarkCli.Run(args);
    return;
}

var backendMode = Environment.GetEnvironmentVariable("GRAPH_BACKEND_MODE") ?? "csharp-native";
var track = Environment.GetEnvironmentVariable("GRAPH_TRACK") ?? "equiv";
var storageDir = Environment.GetEnvironmentVariable("GRAPH_STORAGE_DIR") ?? "/tmp/graphbench_cs_store";
var port = Environment.GetEnvironmentVariable("GRAPH_PORT") ?? "8000";

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddFilter(_ => false);
builder.WebHost.UseUrls($"http://0.0.0.0:{port}");
builder.WebHost.ConfigureKestrel(opt =>
{
    opt.Limits.MaxRequestBodySize = 256 * 1024 * 1024;
});

var app = builder.Build();
app.UseWebSockets();

IGraphEngine engine = backendMode == "csharp-neo4j"
    ? new CSharpNeo4jGraphEngine(track: track)
    : new CSharpNativeGraphEngine(track: track, storageDir: storageDir);

var startSw = Stopwatch.StartNew();
var jsonOpts = new JsonSerializerOptions
{
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.Never
};

var subscribers = new ConcurrentDictionary<string, ConcurrentDictionary<Guid, Channel<string>>>(StringComparer.Ordinal);

void PublishEvent(string projectId, int version, string stateHash)
{
    if (!subscribers.TryGetValue(projectId, out var dict)) return;
    var msg = JsonSerializer.Serialize(new
    {
        project_id = projectId,
        version,
        state_hash = stateHash,
        emitted_at_ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
    });
    foreach (var ch in dict.Values) ch.Writer.TryWrite(msg);
}

async Task WriteTimedJson(HttpContext ctx, object payload, Stopwatch swReq, double opMs, double neo4jMs = 0.0)
{
    var swSer = Stopwatch.StartNew();
    var raw = JsonSerializer.SerializeToUtf8Bytes(payload, jsonOpts);
    swSer.Stop();
    swReq.Stop();

    ctx.Response.ContentType = "application/json";
    ctx.Response.Headers["X-Backend-Runtime"] = engine.RuntimeName;
    ctx.Response.Headers["X-Backend-Track"] = engine.Track;
    ctx.Response.Headers["X-Backend-Total-Ms"] = swReq.Elapsed.TotalMilliseconds.ToString("F4", System.Globalization.CultureInfo.InvariantCulture);
    ctx.Response.Headers["X-Graph-Op-Ms"] = opMs.ToString("F4", System.Globalization.CultureInfo.InvariantCulture);
    ctx.Response.Headers["X-Neo4j-Ms"] = neo4jMs.ToString("F4", System.Globalization.CultureInfo.InvariantCulture);
    ctx.Response.Headers["X-Serialize-Ms"] = swSer.Elapsed.TotalMilliseconds.ToString("F4", System.Globalization.CultureInfo.InvariantCulture);
    await ctx.Response.Body.WriteAsync(raw);
}

static List<string>? ParseRelTypes(string? raw) =>
    string.IsNullOrWhiteSpace(raw) ? null : raw.Split(',', StringSplitOptions.RemoveEmptyEntries).ToList();

app.MapGet("/health", () =>
{
    using var p = Process.GetCurrentProcess();
    return Results.Json(new
    {
        status = "ok",
        runtime = engine.RuntimeName,
        track = engine.Track,
        uptime_s = Math.Round(startSw.Elapsed.TotalSeconds, 3),
        rss_mib = Math.Round(p.WorkingSet64 / (1024.0 * 1024.0), 2),
        cpu_time_s = Math.Round(p.TotalProcessorTime.TotalSeconds, 4)
    });
});

app.MapGet("/metrics", () =>
{
    using var p = Process.GetCurrentProcess();
    return Results.Json(new
    {
        runtime = engine.RuntimeName,
        track = engine.Track,
        rss_bytes = p.WorkingSet64,
        rss_mib = Math.Round(p.WorkingSet64 / (1024.0 * 1024.0), 3),
        cpu_user_s = Math.Round(p.UserProcessorTime.TotalSeconds, 6),
        cpu_system_s = Math.Round(p.PrivilegedProcessorTime.TotalSeconds, 6),
        cpu_total_s = Math.Round(p.TotalProcessorTime.TotalSeconds, 6),
        uptime_s = Math.Round(startSw.Elapsed.TotalSeconds, 4)
    });
});

app.MapPost("/api/v1/graphs/{projectId}/build", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<BuildReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.BuildGraphAsync(projectId, req!.Nodes, req.Edges, req.Rules, req.Version, req.AtomicSwap);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/save", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<SaveLoadReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.SaveGraphAsync(projectId, req?.Format ?? "json", req?.Path);
    swOp.Stop();
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds);
});

app.MapPost("/api/v1/graphs/{projectId}/load", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<SaveLoadReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.LoadGraphAsync(projectId, req?.Format ?? "json", req?.Path);
    swOp.Stop();
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds);
});

app.MapGet("/api/v1/graphs/{projectId}", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    try
    {
        var swOp = Stopwatch.StartNew();
        var res = await engine.GetGraphAsync(projectId);
        swOp.Stop();
        double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
        await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
    }
    catch (KeyNotFoundException ex) { ctx.Response.StatusCode = 404; await ctx.Response.WriteAsync(ex.Message); }
});

app.MapGet("/api/v1/graphs/{projectId}/version", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    try
    {
        var swOp = Stopwatch.StartNew();
        var res = await engine.GetGraphVersionAsync(projectId);
        swOp.Stop();
        double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
        await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
    }
    catch (KeyNotFoundException ex) { ctx.Response.StatusCode = 404; await ctx.Response.WriteAsync(ex.Message); }
});

app.MapGet("/api/v1/graphs/{projectId}/nodes/{nodeId}", async (HttpContext ctx, string projectId, string nodeId) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.GetNodeAsync(projectId, nodeId);
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapGet("/api/v1/graphs/{projectId}/nodes/{nodeId}/neighbors", async (HttpContext ctx, string projectId, string nodeId, string? direction, string? rel_types) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.GetNeighborsAsync(projectId, nodeId, direction ?? "out", ParseRelTypes(rel_types));
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapGet("/api/v1/graphs/{projectId}/nodes/{nodeId}/dependencies", async (HttpContext ctx, string projectId, string nodeId, int? max_depth, string? rel_types, bool? propagates_only) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.GetDependenciesAsync(projectId, nodeId, max_depth ?? 6, ParseRelTypes(rel_types), propagates_only ?? false);
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapGet("/api/v1/graphs/{projectId}/nodes/{nodeId}/reverse-dependencies", async (HttpContext ctx, string projectId, string nodeId, int? max_depth, string? rel_types, bool? propagates_only) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.GetReverseDependenciesAsync(projectId, nodeId, max_depth ?? 6, ParseRelTypes(rel_types), propagates_only ?? true);
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapGet("/api/v1/graphs/{projectId}/shortest-path", async (HttpContext ctx, string projectId, string source_id, string target_id, int? max_depth, string? rel_types) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.FindShortestPathAsync(projectId, source_id, target_id, max_depth ?? 10, ParseRelTypes(rel_types));
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/subgraph", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<SubgraphReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.ExtractSubgraphAsync(projectId, req!.RootIds, req.MaxDepth, req.Direction, req.RelTypes);
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/filter", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<FilterReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.FilterGraphAsync(projectId, req?.NodeType, req?.Layer, req?.PropertyFilters, req?.RelTypes);
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapGet("/api/v1/graphs/{projectId}/cycles", async (HttpContext ctx, string projectId, string? rel_types) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.DetectCyclesAsync(projectId, ParseRelTypes(rel_types));
    swOp.Stop();
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/nodes", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var node = await JsonSerializer.DeserializeAsync<GraphNode>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.AddNodeAsync(projectId, node!);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapDelete("/api/v1/graphs/{projectId}/nodes/{nodeId}", async (HttpContext ctx, string projectId, string nodeId) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.RemoveNodeAsync(projectId, nodeId);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/edges", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var edge = await JsonSerializer.DeserializeAsync<GraphEdge>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.AddEdgeAsync(projectId, edge!);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapDelete("/api/v1/graphs/{projectId}/edges/{edgeId}", async (HttpContext ctx, string projectId, string edgeId) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.RemoveEdgeAsync(projectId, edgeId);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPatch("/api/v1/graphs/{projectId}/properties", async (HttpContext ctx, string projectId) =>
{
    var swReq = Stopwatch.StartNew();
    var req = await JsonSerializer.DeserializeAsync<PropPatchReq>(ctx.Request.Body, jsonOpts);
    var swOp = Stopwatch.StartNew();
    var res = await engine.UpdatePropertiesAsync(projectId, req!.TargetKind, req.TargetId, req.PropertiesPatch);
    swOp.Stop();
    PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
    double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
});

app.MapPost("/api/v1/graphs/{projectId}/delta", async (HttpContext ctx, string projectId, bool? recompute_hash) =>
{
    var swReq = Stopwatch.StartNew();
    try
    {
        var delta = await JsonSerializer.DeserializeAsync<GraphDelta>(ctx.Request.Body, jsonOpts);
        var swOp = Stopwatch.StartNew();
        var res = await engine.ApplyDeltaAsync(projectId, delta!, recompute_hash ?? true);
        swOp.Stop();
        PublishEvent(projectId, Convert.ToInt32(res["version"]), res["state_hash"]?.ToString() ?? "");
        double neoMs = res.TryGetValue("neo4j_ms", out var nm) ? Convert.ToDouble(nm) : 0.0;
        await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds, neoMs);
    }
    catch (InvalidOperationException ex) { ctx.Response.StatusCode = 409; await ctx.Response.WriteAsync(ex.Message); }
});

app.MapGet("/api/v1/graphs/{projectId}/deltas", async (HttpContext ctx, string projectId, int? since_version) =>
{
    var swReq = Stopwatch.StartNew();
    var swOp = Stopwatch.StartNew();
    var res = await engine.GetDeltasSinceAsync(projectId, since_version ?? 1);
    swOp.Stop();
    await WriteTimedJson(ctx, res, swReq, swOp.Elapsed.TotalMilliseconds);
});

app.MapGet("/api/v1/graphs/{projectId}/events", async (HttpContext ctx, string projectId, CancellationToken ct) =>
{
    ctx.Response.Headers["Content-Type"] = "text/event-stream";
    ctx.Response.Headers["Cache-Control"] = "no-cache";
    var id = Guid.NewGuid();
    var ch = Channel.CreateBounded<string>(64);
    var dict = subscribers.GetOrAdd(projectId, _ => new ConcurrentDictionary<Guid, Channel<string>>());
    dict[id] = ch;
    try
    {
        await ctx.Response.WriteAsync($"data: {{\"event\":\"connected\",\"project_id\":\"{projectId}\"}}\n\n", ct);
        await ctx.Response.Body.FlushAsync(ct);
        await foreach (var msg in ch.Reader.ReadAllAsync(ct))
        {
            await ctx.Response.WriteAsync($"data: {msg}\n\n", ct);
            await ctx.Response.Body.FlushAsync(ct);
        }
    }
    catch (OperationCanceledException) { }
    finally { dict.TryRemove(id, out _); }
});

app.Map("/ws/v1/graphs/{projectId}/events", async (HttpContext ctx, string projectId) =>
{
    if (!ctx.WebSockets.IsWebSocketRequest) { ctx.Response.StatusCode = 400; return; }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
    var id = Guid.NewGuid();
    var ch = Channel.CreateBounded<string>(64);
    var dict = subscribers.GetOrAdd(projectId, _ => new ConcurrentDictionary<Guid, Channel<string>>());
    dict[id] = ch;
    try
    {
        var hello = Encoding.UTF8.GetBytes($"{{\"event\":\"connected\",\"project_id\":\"{projectId}\"}}");
        await ws.SendAsync(hello, WebSocketMessageType.Text, true, ctx.RequestAborted);
        await foreach (var msg in ch.Reader.ReadAllAsync(ctx.RequestAborted))
        {
            var bytes = Encoding.UTF8.GetBytes(msg);
            await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ctx.RequestAborted);
        }
    }
    catch { }
    finally { dict.TryRemove(id, out _); }
});

app.Run();

public sealed class BuildReq
{
    [JsonPropertyName("nodes")] public List<GraphNode> Nodes { get; set; } = new();
    [JsonPropertyName("edges")] public List<GraphEdge>? Edges { get; set; }
    [JsonPropertyName("rules")] public List<RuleSpec>? Rules { get; set; }
    [JsonPropertyName("version")] public int Version { get; set; } = 1;
    [JsonPropertyName("atomic_swap")] public bool AtomicSwap { get; set; }
}

public sealed class SubgraphReq
{
    [JsonPropertyName("root_ids")] public List<string> RootIds { get; set; } = new();
    [JsonPropertyName("max_depth")] public int MaxDepth { get; set; } = 3;
    [JsonPropertyName("direction")] public string Direction { get; set; } = "both";
    [JsonPropertyName("rel_types")] public List<string>? RelTypes { get; set; }
}

public sealed class FilterReq
{
    [JsonPropertyName("node_type")] public string? NodeType { get; set; }
    [JsonPropertyName("layer")] public string? Layer { get; set; }
    [JsonPropertyName("property_filters")] public Dictionary<string, object?>? PropertyFilters { get; set; }
    [JsonPropertyName("rel_types")] public List<string>? RelTypes { get; set; }
}

public sealed class PropPatchReq
{
    [JsonPropertyName("target_kind")] public string TargetKind { get; set; } = "node";
    [JsonPropertyName("target_id")] public string TargetId { get; set; } = "";
    [JsonPropertyName("properties_patch")] public Dictionary<string, object?> PropertiesPatch { get; set; } = new();
}

public sealed class SaveLoadReq
{
    [JsonPropertyName("format")] public string Format { get; set; } = "json";
    [JsonPropertyName("path")] public string? Path { get; set; }
}

public static class LocalBenchmarkCli
{
    public sealed class DatasetFile
    {
        [JsonPropertyName("project_id")] public string ProjectId { get; set; } = "";
        [JsonPropertyName("nodes")] public List<GraphNode> Nodes { get; set; } = new();
        [JsonPropertyName("edges")] public List<GraphEdge> Edges { get; set; } = new();
        [JsonPropertyName("query_samples")] public Dictionary<string, JsonElement> QuerySamples { get; set; } = new();
    }

    public static async Task RunAsync(string[] args)
    {
        // Usage: --bench-local <dataset.json> <engine:native|neo4j> <track:equiv|opt> <warmup> <repeats> [rule_dataset.json]
        string dsPath = args[1];
        string engKind = args.Length > 2 ? args[2] : "native";
        string track = args.Length > 3 ? args[3] : "equiv";
        int warmup = args.Length > 4 ? int.Parse(args[4]) : 2;
        int repeats = args.Length > 5 ? int.Parse(args[5]) : 10;
        string? ruleDsPath = args.Length > 6 && !string.IsNullOrEmpty(args[6]) ? args[6] : null;

        var swProc = Stopwatch.StartNew();
        var raw = await File.ReadAllBytesAsync(dsPath);
        var ds = JsonSerializer.Deserialize<DatasetFile>(raw)!;

        IGraphEngine eng = engKind == "neo4j"
            ? new CSharpNeo4jGraphEngine(track: track)
            : new CSharpNativeGraphEngine(track: track);

        var pid = ds.ProjectId;
        var pointId = ds.QuerySamples["point_node_id"].GetString()!;
        var hubId = ds.QuerySamples["hub_node_id"].GetString()!;
        var pathSrc = ds.QuerySamples["path_source_id"].GetString()!;
        var pathTgt = ds.QuerySamples["path_target_id"].GetString()!;
        var subRoots = ds.QuerySamples["subgraph_roots"].EnumerateArray().Select(e => e.GetString()!).ToList();

        var results = new Dictionary<string, object?>();
        var cold = new Dictionary<string, double>();
        var warm = new Dictionary<string, List<double>>();

        async Task<double> MeasureOnce(Func<Task> fn)
        {
            var sw = Stopwatch.StartNew();
            await fn();
            sw.Stop();
            return Math.Round(sw.Elapsed.TotalMilliseconds, 4);
        }

        // Cold build & cold reads (captures JIT + driver init + Neo4j cold pagecache)
        cold["build_graph"] = await MeasureOnce(async () => await eng.BuildGraphAsync(pid, ds.Nodes, ds.Edges, null, 1, false));
        cold["get_node"] = await MeasureOnce(async () => await eng.GetNodeAsync(pid, pointId));
        cold["get_neighbors"] = await MeasureOnce(async () => await eng.GetNeighborsAsync(pid, hubId, "both", null));
        cold["get_dependencies"] = await MeasureOnce(async () => await eng.GetDependenciesAsync(pid, pointId, 4, null, false));
        cold["get_reverse_dependencies"] = await MeasureOnce(async () => await eng.GetReverseDependenciesAsync(pid, hubId, 4, null, true));
        cold["shortest_path"] = await MeasureOnce(async () => await eng.FindShortestPathAsync(pid, pathSrc, pathTgt, 8, null));
        cold["extract_subgraph"] = await MeasureOnce(async () => await eng.ExtractSubgraphAsync(pid, subRoots, 2, "both", null));
        cold["filter_graph"] = await MeasureOnce(async () => await eng.FilterGraphAsync(pid, "app_basic", "application", new Dictionary<string, object?> { ["zone"] = "dmz" }, null));
        cold["detect_cycles"] = await MeasureOnce(async () => await eng.DetectCyclesAsync(pid, null));
        cold["get_graph"] = await MeasureOnce(async () => await eng.GetGraphAsync(pid));

        // Optional rule-based build
        if (ruleDsPath is not null && File.Exists(ruleDsPath))
        {
            var rRaw = await File.ReadAllBytesAsync(ruleDsPath);
            using var rDoc = JsonDocument.Parse(rRaw);
            var rNodes = JsonSerializer.Deserialize<List<GraphNode>>(rDoc.RootElement.GetProperty("nodes").GetRawText())!;
            var rRules = JsonSerializer.Deserialize<List<RuleSpec>>(rDoc.RootElement.GetProperty("rules").GetRawText())!;
            var rPid = rDoc.RootElement.GetProperty("project_id").GetString()!;
            var rSamples = new List<double>();
            cold["build_from_rules"] = await MeasureOnce(async () => await eng.BuildGraphAsync(rPid, rNodes, null, rRules, 1, false));
            for (int i = 0; i < Math.Min(repeats, 5); i++)
                rSamples.Add(await MeasureOnce(async () => await eng.BuildGraphAsync(rPid, rNodes, null, rRules, 1, false)));
            warm["build_from_rules"] = rSamples;
        }

        // Warmup + measured warm runs
        var ops = new (string name, Func<Task> fn, int maxRep)[]
        {
            ("build_graph", () => eng.BuildGraphAsync(pid, ds.Nodes, ds.Edges, null, 1, false), Math.Min(repeats, 5)),
            ("get_node", () => eng.GetNodeAsync(pid, pointId), repeats),
            ("get_neighbors", () => eng.GetNeighborsAsync(pid, hubId, "both", null), repeats),
            ("get_dependencies", () => eng.GetDependenciesAsync(pid, pointId, 4, null, false), repeats),
            ("get_reverse_dependencies", () => eng.GetReverseDependenciesAsync(pid, hubId, 4, null, true), repeats),
            ("shortest_path", () => eng.FindShortestPathAsync(pid, pathSrc, pathTgt, 8, null), repeats),
            ("extract_subgraph", () => eng.ExtractSubgraphAsync(pid, subRoots, 2, "both", null), repeats),
            ("filter_graph", () => eng.FilterGraphAsync(pid, "app_basic", "application", new Dictionary<string, object?> { ["zone"] = "dmz" }, null), repeats),
            ("detect_cycles", () => eng.DetectCyclesAsync(pid, null), Math.Min(repeats, 7)),
            ("get_graph", () => eng.GetGraphAsync(pid), Math.Min(repeats, 7)),
            ("update_properties", () => eng.UpdatePropertiesAsync(pid, "node", pointId, new Dictionary<string, object?> { ["criticality"] = 4L }), Math.Min(repeats, 7))
        };

        foreach (var (name, fn, maxRep) in ops)
        {
            for (int w = 0; w < warmup; w++) await fn();
            var list = new List<double>(maxRep);
            for (int r = 0; r < maxRep; r++) list.Add(await MeasureOnce(fn));
            warm[name] = list;
        }

        // Native persistence timings (Stage II)
        var persistence = new Dictionary<string, object?>();
        if (engKind == "native")
        {
            foreach (var fmt in new[] { "json", "binary", "sqlite" })
            {
                var saveRes = await eng.SaveGraphAsync(pid, fmt, null);
                var loadRes = await eng.LoadGraphAsync(pid, fmt, null);
                persistence[fmt] = new Dictionary<string, object?>
                {
                    ["save_ms"] = saveRes["engine_ms"],
                    ["load_ms"] = loadRes["load_total_ms"],
                    ["bytes"] = saveRes["bytes"],
                    ["durability_class"] = saveRes["durability_class"],
                    ["hash_match"] = string.Equals(saveRes["state_hash"]?.ToString(), loadRes["state_hash"]?.ToString(), StringComparison.Ordinal)
                };
            }
        }

        using var proc = Process.GetCurrentProcess();
        swProc.Stop();
        results["runtime"] = eng.RuntimeName;
        results["track"] = track;
        results["nodes"] = ds.Nodes.Count;
        results["edges"] = ds.Edges.Count;
        results["cold_ms"] = cold;
        results["warm_ms"] = warm;
        results["persistence"] = persistence;
        results["rss_mib"] = Math.Round(proc.WorkingSet64 / (1024.0 * 1024.0), 3);
        results["peak_rss_mib"] = Math.Round(proc.PeakWorkingSet64 / (1024.0 * 1024.0), 3);
        results["cpu_time_s"] = Math.Round(proc.TotalProcessorTime.TotalSeconds, 4);
        results["total_elapsed_s"] = Math.Round(swProc.Elapsed.TotalSeconds, 4);

        if (eng is IAsyncDisposable disp) await disp.DisposeAsync();
        Console.WriteLine(JsonSerializer.Serialize(results));
    }
}

public static class XlCompactBenchmarkCli
{
    private static ulong Rotl(ulong x, int k) => (x << k) | (x >> (64 - k));
    private static (ulong, ulong) SplitMix(ulong st)
    {
        st += 0x9E3779B97F4A7C15UL;
        ulong z = st;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        z ^= z >> 31;
        return (st, z);
    }

    public static void Run(string[] args)
    {
        int n = args.Length > 1 ? int.Parse(args[1]) : 1_000_000;
        int m = args.Length > 2 ? int.Parse(args[2]) : 3_000_000;
        ulong seed = 20261204UL;

        var swTotal = Stopwatch.StartNew();
        var swGen = Stopwatch.StartNew();
        // Deterministic Xoshiro256** edge generation matching Python xl_compact_probe.py
        ulong st = seed;
        ulong s0, s1, s2, s3;
        (st, s0) = SplitMix(st); (st, s1) = SplitMix(st); (st, s2) = SplitMix(st); (_, s3) = SplitMix(st);
        ulong NextU64()
        {
            ulong res = Rotl(s1 * 5UL, 7) * 9UL;
            ulong t = s1 << 17;
            s2 ^= s0; s3 ^= s1; s1 ^= s2; s0 ^= s3; s2 ^= t; s3 = Rotl(s3, 45);
            return res;
        }

        var src = new int[m];
        var dst = new int[m];
        int e = 0;
        // Hierarchical backbone + cross-tier dependencies
        for (int i = 1; i < n && e < m; i++)
        {
            src[e] = i;
            dst[e] = (i - 1) / 3;
            e++;
        }
        while (e < m)
        {
            int u = (int)(NextU64() % (ulong)n);
            int v = (int)(NextU64() % (ulong)n);
            if (u == v) v = (u + 1) % n;
            src[e] = u;
            dst[e] = v;
            e++;
        }
        swGen.Stop();

        // Build compact CSR (out & in adjacency)
        var swBuild = Stopwatch.StartNew();
        var outDeg = new int[n];
        var inDeg = new int[n];
        for (int i = 0; i < m; i++) { outDeg[src[i]]++; inDeg[dst[i]]++; }

        var outOff = new int[n + 1];
        var inOff = new int[n + 1];
        for (int i = 0; i < n; i++)
        {
            outOff[i + 1] = outOff[i] + outDeg[i];
            inOff[i + 1] = inOff[i] + inDeg[i];
        }
        var outTgt = new int[m];
        var inSrc = new int[m];
        var outCur = (int[])outOff.Clone();
        var inCur = (int[])inOff.Clone();
        for (int i = 0; i < m; i++)
        {
            outTgt[outCur[src[i]]++] = dst[i];
            inSrc[inCur[dst[i]]++] = src[i];
        }
        swBuild.Stop();

        int BfsCount(int start, int[] off, int[] nbrs, int maxDepth)
        {
            var dist = new int[n];
            Array.Fill(dist, -1);
            dist[start] = 0;
            var q = new int[n];
            int head = 0, tail = 0;
            q[tail++] = start;
            int cnt = 0;
            while (head < tail)
            {
                int u = q[head++];
                int d = dist[u];
                if (d >= maxDepth) continue;
                int nd = d + 1;
                int end = off[u + 1];
                for (int p = off[u]; p < end; p++)
                {
                    int v = nbrs[p];
                    if (dist[v] == -1) { dist[v] = nd; q[tail++] = v; cnt++; }
                }
            }
            return cnt;
        }

        int ShortestPathLen(int start, int target, int maxDepth)
        {
            var dist = new int[n];
            Array.Fill(dist, -1);
            dist[start] = 0;
            var q = new int[n];
            int head = 0, tail = 0;
            q[tail++] = start;
            while (head < tail)
            {
                int u = q[head++];
                int d = dist[u];
                if (d >= maxDepth) continue;
                int nd = d + 1;
                int end = outOff[u + 1];
                for (int p = outOff[u]; p < end; p++)
                {
                    int v = outTgt[p];
                    if (dist[v] == -1)
                    {
                        if (v == target) return nd;
                        dist[v] = nd;
                        q[tail++] = v;
                    }
                }
            }
            return -1;
        }

        // Warmup + 5 measured repeats
        _ = BfsCount(0, inOff, inSrc, 4);
        _ = BfsCount(n / 2, outOff, outTgt, 4);
        _ = ShortestPathLen(n / 2, 0, 12);

        var revTimes = new List<double>();
        var depTimes = new List<double>();
        var spTimes = new List<double>();
        int revCnt = 0, depCnt = 0, spLen = -1;

        for (int r = 0; r < 5; r++)
        {
            var sw = Stopwatch.StartNew();
            revCnt = BfsCount(0, inOff, inSrc, 4);
            sw.Stop();
            revTimes.Add(Math.Round(sw.Elapsed.TotalMilliseconds, 3));

            sw.Restart();
            depCnt = BfsCount(n / 2, outOff, outTgt, 4);
            sw.Stop();
            depTimes.Add(Math.Round(sw.Elapsed.TotalMilliseconds, 3));

            sw.Restart();
            spLen = ShortestPathLen(n / 2, 0, 12);
            sw.Stop();
            spTimes.Add(Math.Round(sw.Elapsed.TotalMilliseconds, 3));
        }

        using var proc = Process.GetCurrentProcess();
        swTotal.Stop();
        Console.WriteLine(JsonSerializer.Serialize(new
        {
            runtime = "csharp-native-compact-csr",
            nodes = n,
            edges = m,
            gen_ms = Math.Round(swGen.Elapsed.TotalMilliseconds, 3),
            build_csr_ms = Math.Round(swBuild.Elapsed.TotalMilliseconds, 3),
            rev_deps_d4_ms = revTimes,
            rev_deps_d4_reached = revCnt,
            deps_d4_ms = depTimes,
            deps_d4_reached = depCnt,
            shortest_path_ms = spTimes,
            shortest_path_len = spLen,
            rss_mib = Math.Round(proc.WorkingSet64 / (1024.0 * 1024.0), 2),
            peak_rss_mib = Math.Round(proc.PeakWorkingSet64 / (1024.0 * 1024.0), 2),
            total_s = Math.Round(swTotal.Elapsed.TotalSeconds, 3)
        }));
    }
}
