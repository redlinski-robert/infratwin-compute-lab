using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using MessagePack;

namespace GraphBench;

public static class ContractConstants
{
    public static readonly HashSet<string> AvailabilityPropagating = new(StringComparer.Ordinal)
    {
        "CONTAINS", "PART_OF", "HOSTED_ON", "DEPLOYED_ON", "POWERED_BY", "COOLED_BY",
        "REQUIRES", "CALLS_API", "CONNECTS_TO", "ROUTES_TO", "READS_FROM", "WRITES_TO",
        "READS_WRITES", "AUTHENTICATES_VIA"
    };
}

[MessagePackObject(keyAsPropertyName: true)]
public sealed class GraphNode
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = "";

    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    [JsonPropertyName("type_key")]
    public string TypeKey { get; set; } = "generic";

    [JsonPropertyName("layer")]
    public string Layer { get; set; } = "application";

    [JsonPropertyName("parent_id")]
    public string? ParentId { get; set; }

    [JsonPropertyName("properties")]
    public Dictionary<string, object?> Properties { get; set; } = new(StringComparer.Ordinal);
}

[MessagePackObject(keyAsPropertyName: true)]
public sealed class GraphEdge
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = "";

    [JsonPropertyName("source")]
    public string Source { get; set; } = "";

    [JsonPropertyName("target")]
    public string Target { get; set; } = "";

    [JsonPropertyName("rel_type")]
    public string RelType { get; set; } = "";

    [JsonPropertyName("propagates_availability")]
    public bool PropagatesAvailability { get; set; }

    [JsonPropertyName("properties")]
    public Dictionary<string, object?> Properties { get; set; } = new(StringComparer.Ordinal);
}

public sealed class NodePatch
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = "";

    [JsonPropertyName("properties_patch")]
    public Dictionary<string, object?> PropertiesPatch { get; set; } = new(StringComparer.Ordinal);
}

public sealed class GraphDelta
{
    [JsonPropertyName("delta_id")]
    public string DeltaId { get; set; } = "";

    [JsonPropertyName("base_version")]
    public int BaseVersion { get; set; }

    [JsonPropertyName("target_version")]
    public int TargetVersion { get; set; }

    [JsonPropertyName("mutation_kind")]
    public string MutationKind { get; set; } = "mixed";

    [JsonPropertyName("timestamp_ms")]
    public long TimestampMs { get; set; }

    [JsonPropertyName("added_nodes")]
    public List<GraphNode> AddedNodes { get; set; } = new();

    [JsonPropertyName("removed_node_ids")]
    public List<string> RemovedNodeIds { get; set; } = new();

    [JsonPropertyName("updated_nodes")]
    public List<NodePatch> UpdatedNodes { get; set; } = new();

    [JsonPropertyName("added_edges")]
    public List<GraphEdge> AddedEdges { get; set; } = new();

    [JsonPropertyName("removed_edge_ids")]
    public List<string> RemovedEdgeIds { get; set; } = new();

    [JsonPropertyName("updated_edges")]
    public List<NodePatch> UpdatedEdges { get; set; } = new();
}

public sealed class RuleSpec
{
    [JsonPropertyName("kind")]
    public string Kind { get; set; } = "";

    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; } = true;
}

public static class CanonicalHelper
{
    public static object? NormalizeJsonValue(object? val)
    {
        if (val is null) return null;
        if (val is JsonElement je)
        {
            return je.ValueKind switch
            {
                JsonValueKind.Null or JsonValueKind.Undefined => null,
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                JsonValueKind.String => je.GetString(),
                JsonValueKind.Number => je.TryGetInt64(out var l) ? (object)l : je.GetDouble(),
                JsonValueKind.Array => je.EnumerateArray().Select(e => NormalizeJsonValue(e)).ToList(),
                JsonValueKind.Object => je.EnumerateObject()
                    .ToDictionary(p => p.Name, p => NormalizeJsonValue(p.Value), StringComparer.Ordinal),
                _ => je.ToString()
            };
        }
        if (val is IDictionary<string, object?> d)
        {
            var res = new Dictionary<string, object?>(d.Count, StringComparer.Ordinal);
            foreach (var kv in d) res[kv.Key] = NormalizeJsonValue(kv.Value);
            return res;
        }
        if (val is IDictionary<object, object> objDict)
        {
            var res = new Dictionary<string, object?>(objDict.Count, StringComparer.Ordinal);
            foreach (var kv in objDict) res[kv.Key.ToString() ?? ""] = NormalizeJsonValue(kv.Value);
            return res;
        }
        if (val is IList<object?> list)
        {
            return list.Select(NormalizeJsonValue).ToList();
        }
        if (val is int iv) return (long)iv;
        return val;
    }

    public static Dictionary<string, object?> NormalizeProps(Dictionary<string, object?>? props)
    {
        var res = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (props is null) return res;
        foreach (var kv in props)
            res[kv.Key] = NormalizeJsonValue(kv.Value);
        return res;
    }

    public static GraphNode NormalizeNode(GraphNode n) => new()
    {
        Id = n.Id,
        Name = string.IsNullOrEmpty(n.Name) ? n.Id : n.Name,
        TypeKey = string.IsNullOrEmpty(n.TypeKey) ? "generic" : n.TypeKey,
        Layer = string.IsNullOrEmpty(n.Layer) ? "application" : n.Layer,
        ParentId = n.ParentId,
        Properties = NormalizeProps(n.Properties)
    };

    public static GraphEdge NormalizeEdge(GraphEdge e) => new()
    {
        Id = e.Id,
        Source = e.Source,
        Target = e.Target,
        RelType = e.RelType,
        PropagatesAvailability = e.PropagatesAvailability,
        Properties = NormalizeProps(e.Properties)
    };

    public static string SerializeCanonicalProps(Dictionary<string, object?> props)
    {
        var sb = new StringBuilder(128);
        WriteCanonicalJson(sb, props);
        return sb.ToString();
    }

    private static void WriteCanonicalJson(StringBuilder sb, object? value)
    {
        switch (value)
        {
            case null:
                sb.Append("null");
                break;
            case bool b:
                sb.Append(b ? "true" : "false");
                break;
            case string s:
                sb.Append(JsonSerializer.Serialize(s, _unescapedJsonOptions));
                break;
            case int i:
                sb.Append(i);
                break;
            case long l:
                sb.Append(l);
                break;
            case double d:
                sb.Append(d.ToString("R", System.Globalization.CultureInfo.InvariantCulture));
                break;
            case IDictionary<string, object?> dict:
                sb.Append('{');
                var keys = dict.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
                for (int i = 0; i < keys.Count; i++)
                {
                    if (i > 0) sb.Append(',');
                    sb.Append(JsonSerializer.Serialize(keys[i], _unescapedJsonOptions));
                    sb.Append(':');
                    WriteCanonicalJson(sb, dict[keys[i]]);
                }
                sb.Append('}');
                break;
            case System.Collections.IEnumerable seq:
                sb.Append('[');
                bool first = true;
                foreach (var item in seq)
                {
                    if (!first) sb.Append(',');
                    first = false;
                    WriteCanonicalJson(sb, item);
                }
                sb.Append(']');
                break;
            default:
                sb.Append(JsonSerializer.Serialize(value.ToString(), _unescapedJsonOptions));
                break;
        }
    }

    private static readonly JsonSerializerOptions _unescapedJsonOptions = new()
    {
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    public static string ComputeStateHash(IEnumerable<GraphNode> nodes, IEnumerable<GraphEdge> edges)
    {
        var sortedNodes = nodes.OrderBy(n => n.Id, StringComparer.Ordinal).ToList();
        var sortedEdges = edges.OrderBy(e => e.Id, StringComparer.Ordinal).ToList();

        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        void Feed(string s) => sha.AppendData(Encoding.UTF8.GetBytes(s));

        Feed($"N:{sortedNodes.Count}\n");
        foreach (var n in sortedNodes)
        {
            var pjson = SerializeCanonicalProps(n.Properties);
            var parent = n.ParentId ?? "";
            Feed($"{n.Id}|{n.Name}|{n.TypeKey}|{n.Layer}|{parent}|{pjson}\n");
        }
        Feed($"E:{sortedEdges.Count}\n");
        foreach (var e in sortedEdges)
        {
            var pjson = SerializeCanonicalProps(e.Properties);
            var pa = e.PropagatesAvailability ? "1" : "0";
            Feed($"{e.Id}|{e.Source}|{e.Target}|{e.RelType}|{pa}|{pjson}\n");
        }
        return Convert.ToHexString(sha.GetHashAndReset()).ToLowerInvariant();
    }

    public static List<GraphEdge> DeriveEdgesFromRules(List<GraphNode> nodes, List<RuleSpec>? rules)
    {
        var sortedNodes = nodes.OrderBy(n => n.Id, StringComparer.Ordinal).ToList();
        var nodeIds = new HashSet<string>(sortedNodes.Select(n => n.Id), StringComparer.Ordinal);
        var byServiceTag = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var n in sortedNodes)
        {
            if (n.Properties.TryGetValue("service_tag", out var tagObj) && tagObj is string tag && tag.Length > 0)
            {
                if (!byServiceTag.TryGetValue(tag, out var list))
                {
                    list = new List<string>();
                    byServiceTag[tag] = list;
                }
                list.Add(n.Id);
            }
        }

        HashSet<string>? enabled = null;
        if (rules is { Count: > 0 })
        {
            enabled = new HashSet<string>(rules.Where(r => r.Enabled).Select(r => r.Kind.ToUpperInvariant()), StringComparer.Ordinal);
        }
        bool Want(string kind) => enabled is null || enabled.Contains(kind);

        var derived = new List<GraphEdge>();
        var seen = new HashSet<(string, string, string)>();

        void Add(string src, string tgt, string relType, string ruleName)
        {
            if (src == tgt || !nodeIds.Contains(src) || !nodeIds.Contains(tgt)) return;
            if (!seen.Add((src, tgt, relType))) return;
            derived.Add(new GraphEdge
            {
                Id = $"rule:{relType}:{src}->{tgt}",
                Source = src,
                Target = tgt,
                RelType = relType,
                PropagatesAvailability = ContractConstants.AvailabilityPropagating.Contains(relType),
                Properties = new Dictionary<string, object?>(StringComparer.Ordinal) { ["derived_by"] = ruleName }
            });
        }

        foreach (var n in sortedNodes)
        {
            if (Want("CONTAINS") && !string.IsNullOrEmpty(n.ParentId))
                Add(n.ParentId!, n.Id, "CONTAINS", "parent_containment");
            if (Want("HOSTED_ON") && n.Properties.TryGetValue("host_id", out var hObj) && hObj is string hid && hid.Length > 0)
                Add(n.Id, hid, "HOSTED_ON", "host_placement");
            if (Want("LOCATED_IN") && n.Properties.TryGetValue("region_id", out var rObj) && rObj is string rid && rid.Length > 0)
                Add(n.Id, rid, "LOCATED_IN", "region_location");
            if (Want("MONITORED_BY") && n.Properties.TryGetValue("monitor_target_id", out var mObj) && mObj is string mid && mid.Length > 0)
                Add(n.Id, mid, "MONITORED_BY", "monitoring_binding");
            if (Want("BACKED_UP_BY") && n.Properties.TryGetValue("backup_target_id", out var bObj) && bObj is string bid && bid.Length > 0)
                Add(n.Id, bid, "BACKED_UP_BY", "backup_policy");
            if (Want("REQUIRES") && n.Properties.TryGetValue("depends_on_ids", out var depObj) && depObj is IEnumerable<object?> depList)
            {
                foreach (var item in depList)
                {
                    if (item is string did && did.Length > 0)
                        Add(n.Id, did, "REQUIRES", "explicit_dependency");
                }
            }
            if (Want("CALLS_API") && n.Properties.TryGetValue("calls_tag", out var cObj) && cObj is string ctag && ctag.Length > 0)
            {
                if (byServiceTag.TryGetValue(ctag, out var targets))
                {
                    foreach (var tgt in targets.Take(3))
                        Add(n.Id, tgt, "CALLS_API", "service_tag_match");
                }
            }
        }

        derived.Sort((a, b) => string.CompareOrdinal(a.Id, b.Id));
        return derived;
    }

    public static bool PropertyEquals(object? actual, object? expected)
    {
        var a = NormalizeJsonValue(actual);
        var b = NormalizeJsonValue(expected);
        if (a is null && b is null) return true;
        if (a is null || b is null) return false;
        if (a is long la && b is long lb) return la == lb;
        if (a is bool ba && b is bool bb) return ba == bb;
        return string.Equals(a.ToString(), b.ToString(), StringComparison.Ordinal);
    }
}
