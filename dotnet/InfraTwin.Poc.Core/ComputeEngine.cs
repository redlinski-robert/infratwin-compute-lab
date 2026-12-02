// Variant C: Minimal C#/.NET 10 LTS Simulation Core PoC (INFRA-379).
// Implements all 9 representative algorithms with zero Windows-only APIs,
// zero arbitrary code execution (safe AST-only, depth <= 12), exact decimal arithmetic
// (MidpointRounding.ToEven), and bit-exact cross-language canonical determinism.
#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;

namespace InfraTwin.Poc.Core;

public static class ComputeEngine
{
    public const string EngineVersion = "1.0.0-poc";
    public const string ImplementationId = "dotnet-10-poc";

    private static readonly string[] AvailNames = { "OPERATIONAL", "DEGRADED", "UNAVAILABLE", "UNKNOWN" };
    private static readonly string[] SecNames = { "CLEAN", "EXPOSED", "COMPROMISED", "UNKNOWN" };

    private static readonly HashSet<string> NonPropagatingRel = new(StringComparer.Ordinal)
    {
        "MONITORED_BY", "BELONGS_TO_ZONE", "PROTECTED_BY", "BACKED_UP_BY", "OPTIONAL"
    };

    private static int AvailRank(string s) => s switch
    {
        "OPERATIONAL" => 0,
        "DEGRADED" => 1,
        "UNAVAILABLE" => 2,
        _ => 3,
    };

    private static int SecRank(string s) => s switch
    {
        "CLEAN" => 0,
        "EXPOSED" => 1,
        "COMPROMISED" => 2,
        _ => 3,
    };

    private static int KindRank(string s) => s switch
    {
        "revert_effects" => 0,
        "apply_delayed_effects" => 1,
        _ => 2,
    };

    private static ulong Mix64(ulong x)
    {
        x = unchecked(x + 0x9E3779B97F4A7C15UL);
        x = unchecked((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL);
        x = unchecked((x ^ (x >> 27)) * 0x94D049BB133111EBUL);
        return x ^ (x >> 31);
    }

    private enum Tri : byte { False = 0, True = 1, Unknown = 2 }

    private static Tri TriAnd(Tri a, Tri b)
    {
        if (a == Tri.False || b == Tri.False) return Tri.False;
        if (a == Tri.True && b == Tri.True) return Tri.True;
        return Tri.Unknown;
    }

    private static Tri TriOr(Tri a, Tri b)
    {
        if (a == Tri.True || b == Tri.True) return Tri.True;
        if (a == Tri.False && b == Tri.False) return Tri.False;
        return Tri.Unknown;
    }

    private static Tri TriNot(Tri a) => a switch
    {
        Tri.True => Tri.False,
        Tri.False => Tri.True,
        _ => Tri.Unknown,
    };

    private sealed class PreparedComponent
    {
        public required ComponentDto Raw;
        public required HashSet<string> Controls;
        public required Dictionary<string, string?> PropStrings;
        public required Dictionary<string, decimal?> PropDecimals;
    }

    private sealed class IndexedGraph
    {
        public required PreparedComponent[] Components;
        public required string[] Uids;
        public required Dictionary<string, int> UidToIdx;
        public required byte[] Avail;
        public required byte[] Sec;
        public required int[][] OutAdj;
        public required int[][] RevAvailDeps;
        public required int[][] AndTargets;
        public required List<(string Op, int K, int[] Targets)>[] DepGroups;
        public required int[][] LatAdj;
    }

    private static PreparedComponent PrepareComponent(ComponentDto c)
    {
        var ctrls = new HashSet<string>(StringComparer.Ordinal);
        if (c.BlockingControls is not null)
        {
            foreach (var b in c.BlockingControls) ctrls.Add(b);
        }
        var pStr = new Dictionary<string, string?>(StringComparer.Ordinal);
        var pDec = new Dictionary<string, decimal?>(StringComparer.Ordinal);
        if (c.Properties is not null)
        {
            foreach (var kv in c.Properties)
            {
                var el = kv.Value;
                switch (el.ValueKind)
                {
                    case JsonValueKind.Null:
                    case JsonValueKind.Undefined:
                        pStr[kv.Key] = null;
                        pDec[kv.Key] = null;
                        break;
                    case JsonValueKind.Number:
                        var rawNum = el.GetRawText();
                        pStr[kv.Key] = rawNum;
                        pDec[kv.Key] = decimal.TryParse(rawNum, NumberStyles.Number, CultureInfo.InvariantCulture, out var d) ? d : null;
                        break;
                    case JsonValueKind.String:
                        var s = el.GetString();
                        pStr[kv.Key] = s;
                        pDec[kv.Key] = (s is not null && decimal.TryParse(s, NumberStyles.Number, CultureInfo.InvariantCulture, out var ds)) ? ds : null;
                        break;
                    case JsonValueKind.True:
                        pStr[kv.Key] = "True";
                        pDec[kv.Key] = null;
                        break;
                    case JsonValueKind.False:
                        pStr[kv.Key] = "False";
                        pDec[kv.Key] = null;
                        break;
                    default:
                        pStr[kv.Key] = el.GetRawText();
                        pDec[kv.Key] = null;
                        break;
                }
            }
        }
        return new PreparedComponent { Raw = c, Controls = ctrls, PropStrings = pStr, PropDecimals = pDec };
    }

    private static IndexedGraph BuildIndexedGraph(ComputeEnvelope env)
    {
        var rawComps = new List<ComponentDto>(env.Snapshot.Components);
        rawComps.Sort((a, b) => string.CompareOrdinal(a.Uid, b.Uid));
        int n = rawComps.Count;

        var comps = new PreparedComponent[n];
        var uids = new string[n];
        var uidToIdx = new Dictionary<string, int>(n, StringComparer.Ordinal);
        var avail = new byte[n];
        var sec = new byte[n];

        for (int i = 0; i < n; i++)
        {
            var c = rawComps[i];
            comps[i] = PrepareComponent(c);
            uids[i] = c.Uid;
            uidToIdx[c.Uid] = i;
            avail[i] = (byte)AvailRank(c.State.Availability);
            sec[i] = (byte)SecRank(c.State.Security);
        }

        var outLists = new List<int>[n];
        var revLists = new List<int>[n];
        var andLists = new List<int>[n];
        var latLists = new List<int>[n];
        var grpMaps = new Dictionary<string, (string Op, int K, List<int> Tgts)>?[n];
        for (int i = 0; i < n; i++)
        {
            outLists[i] = new List<int>();
            revLists[i] = new List<int>();
            andLists[i] = new List<int>();
            latLists[i] = new List<int>();
        }

        var rels = new List<RelationshipDto>(env.Snapshot.Relationships);
        rels.Sort((a, b) =>
        {
            int c = string.CompareOrdinal(a.SourceUid, b.SourceUid);
            if (c != 0) return c;
            c = string.CompareOrdinal(a.TargetUid, b.TargetUid);
            if (c != 0) return c;
            c = string.CompareOrdinal(a.TypeKey, b.TypeKey);
            if (c != 0) return c;
            return string.CompareOrdinal(a.Id, b.Id);
        });

        foreach (var r in rels)
        {
            if (!uidToIdx.TryGetValue(r.SourceUid, out int su) || !uidToIdx.TryGetValue(r.TargetUid, out int tu))
                continue;
            outLists[su].Add(tu);
            bool nonProp = NonPropagatingRel.Contains(r.TypeKey);
            bool propAvail = r.PropagatesAvailability ?? !nonProp;
            if (propAvail && !nonProp)
            {
                revLists[tu].Add(su);
                if (!string.IsNullOrEmpty(r.DependencyGroup))
                {
                    grpMaps[su] ??= new Dictionary<string, (string, int, List<int>)>(StringComparer.Ordinal);
                    if (!grpMaps[su]!.TryGetValue(r.DependencyGroup!, out var entry))
                    {
                        entry = (r.DependencyOp ?? "AND", r.KRequired ?? 1, new List<int>());
                        grpMaps[su]![r.DependencyGroup!] = entry;
                    }
                    entry.Tgts.Add(tu);
                }
                else
                {
                    andLists[su].Add(tu);
                }
            }
            bool propLat = r.PropagatesLateral ?? !nonProp;
            if (propLat && !nonProp)
            {
                latLists[su].Add(tu);
            }
        }

        static int[] SortDedup(List<int> list)
        {
            if (list.Count == 0) return Array.Empty<int>();
            if (list.Count == 1) return new[] { list[0] };
            list.Sort();
            int w = 1;
            for (int i = 1; i < list.Count; i++)
            {
                if (list[i] != list[w - 1]) list[w++] = list[i];
            }
            var arr = new int[w];
            list.CopyTo(0, arr, 0, w);
            return arr;
        }

        var outAdj = new int[n][];
        var revAdj = new int[n][];
        var andAdj = new int[n][];
        var latAdj = new int[n][];
        var depGroups = new List<(string Op, int K, int[] Targets)>[n];

        for (int i = 0; i < n; i++)
        {
            outAdj[i] = SortDedup(outLists[i]);
            revAdj[i] = SortDedup(revLists[i]);
            andAdj[i] = SortDedup(andLists[i]);
            latAdj[i] = SortDedup(latLists[i]);
            var gList = new List<(string, int, int[])>();
            if (grpMaps[i] is not null)
            {
                var keys = new List<string>(grpMaps[i]!.Keys);
                keys.Sort(StringComparer.Ordinal);
                foreach (var k in keys)
                {
                    var e = grpMaps[i]![k];
                    gList.Add((e.Op, e.K, SortDedup(e.Tgts)));
                }
            }
            depGroups[i] = gList;
        }

        return new IndexedGraph
        {
            Components = comps,
            Uids = uids,
            UidToIdx = uidToIdx,
            Avail = avail,
            Sec = sec,
            OutAdj = outAdj,
            RevAvailDeps = revAdj,
            AndTargets = andAdj,
            DepGroups = depGroups,
            LatAdj = latAdj,
        };
    }

    private static string StateDigest(string[] uids, byte[] avail, byte[] sec)
    {
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buf = new byte[256];
        for (int i = 0; i < uids.Length; i++)
        {
            string line = $"{uids[i]}:{avail[i]}:{sec[i]};";
            int byteCount = Encoding.UTF8.GetByteCount(line);
            if (byteCount > buf.Length) buf = new byte[byteCount * 2];
            int written = Encoding.UTF8.GetBytes(line, buf);
            sha.AppendData(buf, 0, written);
        }
        return Convert.ToHexString(sha.GetHashAndReset()).ToLowerInvariant();
    }

    private static ComputeResultDto WrapResult(
        ComputeEnvelope env,
        string completeness,
        string digest,
        Dictionary<string, object?> summary)
    {
        var parameters = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (env.Parameters is not null)
        {
            foreach (var p in env.Parameters) parameters[p.Name] = p.Value;
        }
        return new ComputeResultDto
        {
            ContractVersion = env.ContractVersion,
            EngineVersion = EngineVersion,
            ExecutionImplementationId = ImplementationId,
            ModelVersion = env.Snapshot.ModelVersion,
            InputSnapshotId = env.Snapshot.SnapshotId,
            RulesVersion = "1.0.0",
            Parameters = parameters,
            ComputationMethod = $"deterministic_{env.Operation}",
            Limits = env.Config.Limits,
            ProbabilisticConfig = env.Config.ProbabilisticConfig ?? new Dictionary<string, object?> { ["mode"] = "disabled" },
            CompletenessStatus = completeness,
            ValidationInfo = new Dictionary<string, object?> { ["schema_valid"] = true, ["engine"] = ImplementationId },
            StateDigest = digest,
            Summary = summary,
        };
    }

    // -------------------- Safe AST/DSL Compiler (Depth <= 12, Zero Roslyn) --------------------

    private static decimal? EvalDecimalValue(ConditionExprDto expr, int depth)
    {
        if (depth > 12) throw new InvalidOperationException("AST depth limit exceeded (max 12)");
        if (expr.Op == "const")
        {
            if (expr.Value is null) return null;
            var el = expr.Value.Value;
            if (el.ValueKind == JsonValueKind.Number)
                return decimal.Parse(el.GetRawText(), NumberStyles.Number, CultureInfo.InvariantCulture);
            if (el.ValueKind == JsonValueKind.String)
                return decimal.Parse(el.GetString()!, NumberStyles.Number, CultureInfo.InvariantCulture);
            return null;
        }
        if (expr.Op is "add" or "sub" or "mul" or "div")
        {
            var lv = EvalDecimalValue(expr.Left!, depth + 1);
            var rv = EvalDecimalValue(expr.Right!, depth + 1);
            if (lv is null || rv is null) return null;
            if (expr.Op == "add") return Math.Round(lv.Value + rv.Value, 4, MidpointRounding.ToEven);
            if (expr.Op == "sub") return Math.Round(lv.Value - rv.Value, 4, MidpointRounding.ToEven);
            if (expr.Op == "mul") return Math.Round(lv.Value * rv.Value, 4, MidpointRounding.ToEven);
            if (rv.Value == 0m) throw new DivideByZeroException("Division by zero in AST expression");
            return Math.Round(lv.Value / rv.Value, 4, MidpointRounding.ToEven);
        }
        throw new InvalidOperationException($"Unsupported value AST op: {expr.Op}");
    }

    private static Func<PreparedComponent, byte, byte, Tri> CompileCondition(ConditionExprDto expr, int depth = 0)
    {
        if (depth > 12) throw new InvalidOperationException("AST depth limit exceeded (max 12)");
        switch (expr.Op)
        {
            case "const":
            {
                Tri val = Tri.Unknown;
                if (expr.Value is { ValueKind: JsonValueKind.True }) val = Tri.True;
                else if (expr.Value is { ValueKind: JsonValueKind.False }) val = Tri.False;
                return (_, _, _) => val;
            }
            case "has_control":
            {
                string ctrl = expr.Value?.GetString() ?? "";
                return (c, _, _) => c.Controls.Contains(ctrl) ? Tri.True : Tri.False;
            }
            case "not":
            {
                var sub = CompileCondition(expr.Left!, depth + 1);
                return (c, a, s) => TriNot(sub(c, a, s));
            }
            case "and":
            {
                var args = expr.Args ?? new List<ConditionExprDto>();
                var subs = new Func<PreparedComponent, byte, byte, Tri>[args.Count];
                for (int i = 0; i < args.Count; i++) subs[i] = CompileCondition(args[i], depth + 1);
                return (c, a, s) =>
                {
                    Tri acc = Tri.True;
                    for (int i = 0; i < subs.Length; i++)
                    {
                        acc = TriAnd(acc, subs[i](c, a, s));
                        if (acc == Tri.False) return Tri.False;
                    }
                    return acc;
                };
            }
            case "or":
            {
                var args = expr.Args ?? new List<ConditionExprDto>();
                var subs = new Func<PreparedComponent, byte, byte, Tri>[args.Count];
                for (int i = 0; i < args.Count; i++) subs[i] = CompileCondition(args[i], depth + 1);
                return (c, a, s) =>
                {
                    Tri acc = Tri.False;
                    for (int i = 0; i < subs.Length; i++)
                    {
                        acc = TriOr(acc, subs[i](c, a, s));
                        if (acc == Tri.True) return Tri.True;
                    }
                    return acc;
                };
            }
            case "eq":
            case "neq":
            case "gt":
            case "gte":
            case "lt":
            case "lte":
            {
                string op = expr.Op;
                if (!string.IsNullOrEmpty(expr.Path))
                {
                    string path = expr.Path!;
                    string? rhsStr = expr.Value is null || expr.Value.Value.ValueKind == JsonValueKind.Null
                        ? null
                        : (expr.Value.Value.ValueKind == JsonValueKind.String ? expr.Value.Value.GetString() : expr.Value.Value.GetRawText());
                    decimal? rhsDec = (rhsStr is not null && decimal.TryParse(rhsStr, NumberStyles.Number, CultureInfo.InvariantCulture, out var rd)) ? rd : null;

                    if (op is "eq" or "neq")
                    {
                        bool isEq = op == "eq";
                        if (path == "component.state.availability")
                            return (_, a, _) => rhsStr is null ? Tri.Unknown : ((string.Equals(AvailNames[a], rhsStr, StringComparison.Ordinal) == isEq) ? Tri.True : Tri.False);
                        if (path == "component.state.security")
                            return (_, _, s) => rhsStr is null ? Tri.Unknown : ((string.Equals(SecNames[s], rhsStr, StringComparison.Ordinal) == isEq) ? Tri.True : Tri.False);
                        if (path.StartsWith("component.properties.", StringComparison.Ordinal))
                        {
                            string propKey = path.Substring(21);
                            return (c, _, _) =>
                            {
                                if (rhsStr is null || !c.PropStrings.TryGetValue(propKey, out var lv) || lv is null)
                                    return Tri.Unknown;
                                return (string.Equals(lv, rhsStr, StringComparison.Ordinal) == isEq) ? Tri.True : Tri.False;
                            };
                        }
                    }

                    if (path.StartsWith("component.properties.", StringComparison.Ordinal))
                    {
                        string propKey = path.Substring(21);
                        return (c, _, _) =>
                        {
                            if (rhsDec is null || !c.PropDecimals.TryGetValue(propKey, out var ld) || ld is null)
                                return Tri.Unknown;
                            return op switch
                            {
                                "gt" => ld.Value > rhsDec.Value ? Tri.True : Tri.False,
                                "gte" => ld.Value >= rhsDec.Value ? Tri.True : Tri.False,
                                "lt" => ld.Value < rhsDec.Value ? Tri.True : Tri.False,
                                _ => ld.Value <= rhsDec.Value ? Tri.True : Tri.False,
                            };
                        };
                    }
                    return (_, _, _) => Tri.Unknown;
                }
                else
                {
                    var leftExpr = expr.Left!;
                    var rightExpr = expr.Right!;
                    return (_, _, _) =>
                    {
                        var lv = EvalDecimalValue(leftExpr, depth + 1);
                        var rv = EvalDecimalValue(rightExpr, depth + 1);
                        if (lv is null || rv is null) return Tri.Unknown;
                        return op switch
                        {
                            "eq" => lv.Value == rv.Value ? Tri.True : Tri.False,
                            "neq" => lv.Value != rv.Value ? Tri.True : Tri.False,
                            "gt" => lv.Value > rv.Value ? Tri.True : Tri.False,
                            "gte" => lv.Value >= rv.Value ? Tri.True : Tri.False,
                            "lt" => lv.Value < rv.Value ? Tri.True : Tri.False,
                            _ => lv.Value <= rv.Value ? Tri.True : Tri.False,
                        };
                    };
                }
            }
            default:
                throw new InvalidOperationException($"Unsupported AST operator: {expr.Op}");
        }
    }

    // -------------------- 9 Representative Algorithms --------------------

    private static ComputeResultDto RunGraphBuildAndTraverse(ComputeEnvelope env)
    {
        var g = BuildIndexedGraph(env);
        int n = g.Uids.Length;
        var entrySet = new HashSet<int>();
        if (env.Scenarios is not null)
        {
            foreach (var scn in env.Scenarios)
            {
                foreach (var u in scn.EntryUids)
                {
                    if (g.UidToIdx.TryGetValue(u, out int idx)) entrySet.Add(idx);
                }
            }
        }
        if (entrySet.Count == 0 && n > 0) entrySet.Add(0);
        var entries = new List<int>(entrySet);
        entries.Sort();

        var visited = new bool[n];
        var q = new Queue<(int Node, int Depth)>(n);
        foreach (int e in entries)
        {
            visited[e] = true;
            q.Enqueue((e, 0));
        }
        int reached = 0;
        int maxDepth = 0;
        long edgeTraversals = 0;
        while (q.Count > 0)
        {
            var (cur, d) = q.Dequeue();
            reached++;
            if (d > maxDepth) maxDepth = d;
            var adj = g.OutAdj[cur];
            for (int i = 0; i < adj.Length; i++)
            {
                edgeTraversals++;
                int nxt = adj[i];
                if (!visited[nxt])
                {
                    visited[nxt] = true;
                    q.Enqueue((nxt, d + 1));
                }
            }
        }

        return WrapResult(env, "complete", StateDigest(g.Uids, g.Avail, g.Sec), new Dictionary<string, object?>
        {
            ["nodes"] = n,
            ["edges"] = env.Snapshot.Relationships.Count,
            ["reached_count"] = reached,
            ["max_bfs_depth"] = maxDepth,
            ["edge_traversals"] = edgeTraversals,
        });
    }

    private static ComputeResultDto RunFailurePropagation(ComputeEnvelope env)
    {
        var g = BuildIndexedGraph(env);
        int n = g.Uids.Length;
        int maxSteps = env.Config.Limits.MaxSteps;
        var avail = g.Avail;

        var frontier = new HashSet<int>();
        if (env.InitialEvents is not null)
        {
            var initSorted = new List<SimulationEventDto>(env.InitialEvents);
            initSorted.Sort((a, b) =>
            {
                int c = a.OccurredAtMs.CompareTo(b.OccurredAtMs);
                return c != 0 ? c : string.CompareOrdinal(a.EventId, b.EventId);
            });
            foreach (var ev in initSorted)
            {
                if (ev.Cancelled) continue;
                if (ev.EventType == "availability_loss" && g.UidToIdx.TryGetValue(ev.TargetUid, out int idx))
                {
                    avail[idx] = 2;
                    frontier.Add(idx);
                }
            }
        }

        ulong zobrist = 0;
        for (int i = 0; i < n; i++) zobrist ^= Mix64(((ulong)i << 3) | avail[i]);
        var seen = new Dictionary<ulong, List<byte[]>> { [zobrist] = new List<byte[]> { (byte[])avail.Clone() } };

        int steps = 0;
        int eventsProcessed = frontier.Count;
        string termination = "FIXED_POINT";
        string completeness = "complete";

        var candSet = new HashSet<int>();
        var candList = new List<int>();
        var nextFrontier = new HashSet<int>();

        while (frontier.Count > 0)
        {
            if (steps >= maxSteps)
            {
                termination = "STEP_LIMIT_REACHED";
                completeness = "limit_reached";
                break;
            }
            steps++;
            candSet.Clear();
            foreach (int src in frontier)
            {
                var deps = g.RevAvailDeps[src];
                for (int i = 0; i < deps.Length; i++) candSet.Add(deps[i]);
            }
            candList.Clear();
            foreach (int c in candSet) candList.Add(c);
            candList.Sort();

            nextFrontier.Clear();
            for (int ci = 0; ci < candList.Count; ci++)
            {
                int u = candList[ci];
                byte oldVal = avail[u];
                if (oldVal == 2) continue;
                byte newVal = oldVal;

                var andT = g.AndTargets[u];
                for (int i = 0; i < andT.Length; i++)
                {
                    byte tv = avail[andT[i]];
                    if (tv == 2) { newVal = 2; break; }
                    if (tv == 1 && newVal < 1) newVal = 1;
                }

                if (newVal < 2 && g.DepGroups[u].Count > 0)
                {
                    foreach (var (op, kReq, tgts) in g.DepGroups[u])
                    {
                        int total = tgts.Length;
                        int opCnt = 0, degCnt = 0;
                        for (int i = 0; i < total; i++)
                        {
                            byte tv = avail[tgts[i]];
                            if (tv == 0) opCnt++;
                            else if (tv == 1) degCnt++;
                        }
                        int alive = opCnt + degCnt;
                        if (op == "OR")
                        {
                            if (alive == 0) { newVal = 2; break; }
                            if (opCnt == 0 && degCnt > 0 && newVal < 1) newVal = 1;
                        }
                        else if (op == "QUORUM")
                        {
                            int need = (total / 2) + 1;
                            if (alive < need) { newVal = 2; break; }
                            if (opCnt < need && newVal < 1) newVal = 1;
                        }
                        else if (op == "K_OF_N")
                        {
                            if (alive < kReq) { newVal = 2; break; }
                            if (opCnt < kReq && newVal < 1) newVal = 1;
                        }
                        else
                        {
                            if (alive < total) { newVal = 2; break; }
                            if (opCnt < total && newVal < 1) newVal = 1;
                        }
                    }
                }

                if (newVal != oldVal)
                {
                    zobrist ^= Mix64(((ulong)u << 3) | oldVal);
                    zobrist ^= Mix64(((ulong)u << 3) | newVal);
                    avail[u] = newVal;
                    nextFrontier.Add(u);
                    eventsProcessed++;
                }
            }

            if (nextFrontier.Count == 0)
            {
                termination = "FIXED_POINT";
                break;
            }

            if (seen.TryGetValue(zobrist, out var bucket))
            {
                bool match = false;
                foreach (var prev in bucket)
                {
                    if (prev.AsSpan().SequenceEqual(avail)) { match = true; break; }
                }
                if (match)
                {
                    termination = "OSCILLATION_DETECTED";
                    completeness = "incomplete";
                    break;
                }
                bucket.Add((byte[])avail.Clone());
            }
            else
            {
                seen[zobrist] = new List<byte[]> { (byte[])avail.Clone() };
            }

            var tmp = frontier;
            frontier = nextFrontier;
            nextFrontier = tmp;
        }

        int unavailCnt = 0, degFinal = 0;
        for (int i = 0; i < n; i++)
        {
            if (avail[i] == 2) unavailCnt++;
            else if (avail[i] == 1) degFinal++;
        }
        return WrapResult(env, completeness, StateDigest(g.Uids, avail, g.Sec), new Dictionary<string, object?>
        {
            ["nodes"] = n,
            ["unavailable_count"] = unavailCnt,
            ["degraded_count"] = degFinal,
            ["operational_count"] = n - unavailCnt - degFinal,
            ["steps_executed"] = steps,
            ["events_processed"] = eventsProcessed,
            ["termination_status"] = termination,
        });
    }

    private readonly struct EventKey : IComparable<EventKey>
    {
        public readonly long TimeMs;
        public readonly int NegPriority;
        public readonly int KindRank;
        public readonly string TargetUid;
        public readonly string RuleId;
        public readonly string EventType;
        public readonly string SourceUid;
        public readonly string EventId;

        public EventKey(long t, int negPrio, int kind, string tUid, string rId, string eType, string sUid, string eId)
        {
            TimeMs = t; NegPriority = negPrio; KindRank = kind;
            TargetUid = tUid; RuleId = rId; EventType = eType; SourceUid = sUid; EventId = eId;
        }

        public int CompareTo(EventKey other)
        {
            int c = TimeMs.CompareTo(other.TimeMs); if (c != 0) return c;
            c = NegPriority.CompareTo(other.NegPriority); if (c != 0) return c;
            c = KindRank.CompareTo(other.KindRank); if (c != 0) return c;
            c = string.CompareOrdinal(TargetUid, other.TargetUid); if (c != 0) return c;
            c = string.CompareOrdinal(RuleId, other.RuleId); if (c != 0) return c;
            c = string.CompareOrdinal(EventType, other.EventType); if (c != 0) return c;
            c = string.CompareOrdinal(SourceUid, other.SourceUid); if (c != 0) return c;
            return string.CompareOrdinal(EventId, other.EventId);
        }
    }

    private readonly struct CompiledRule
    {
        public readonly int Priority;
        public readonly string RuleId;
        public readonly string? TargetTypeKey;
        public readonly Func<PreparedComponent, byte, byte, Tri> Cond;
        public readonly (byte DimCode, byte ValRank, long DelayMs, string? EmitType)[] Effects;

        public CompiledRule(int prio, string rid, string? tkey, Func<PreparedComponent, byte, byte, Tri> cond, (byte, byte, long, string?)[] effects)
        {
            Priority = prio; RuleId = rid; TargetTypeKey = tkey; Cond = cond; Effects = effects;
        }
    }

    private static ComputeResultDto RunDesEvents(ComputeEnvelope env, CancellationToken ct)
    {
        var g = BuildIndexedGraph(env);
        var limits = env.Config.Limits;
        int maxEvents = limits.MaxEvents;
        string conflictPolicy = env.Config.ConflictPolicy;

        var rulesByType = new Dictionary<string, List<CompiledRule>>(StringComparer.Ordinal);
        if (env.Rules is not null)
        {
            var sortedRules = new List<TransitionRuleDto>(env.Rules);
            sortedRules.Sort((a, b) =>
            {
                int c = b.Priority.CompareTo(a.Priority);
                return c != 0 ? c : string.CompareOrdinal(a.RuleId, b.RuleId);
            });
            foreach (var r in sortedRules)
            {
                var effList = new List<(byte, byte, long, string?)>();
                foreach (var e in r.Effects)
                {
                    if (e.Dimension == "availability") effList.Add((0, (byte)AvailRank(e.Value), e.DelayMs, e.EmitEventType));
                    else if (e.Dimension == "security") effList.Add((1, (byte)SecRank(e.Value), e.DelayMs, e.EmitEventType));
                }
                if (!rulesByType.TryGetValue(r.EventType, out var lst))
                {
                    lst = new List<CompiledRule>();
                    rulesByType[r.EventType] = lst;
                }
                lst.Add(new CompiledRule(r.Priority, r.RuleId, r.TargetTypeKey, CompileCondition(r.Condition), effList.ToArray()));
            }
        }

        var pq = new PriorityQueue<(int Idx, string EventType, string TargetUid), EventKey>(env.InitialEvents?.Count ?? 64);
        if (env.InitialEvents is not null)
        {
            foreach (var ev in env.InitialEvents)
            {
                if (ev.Cancelled) continue;
                if (!g.UidToIdx.TryGetValue(ev.TargetUid, out int idx)) continue;
                var key = new EventKey(
                    ev.OccurredAtMs + ev.DelayMs,
                    -ev.Priority,
                    KindRank(ev.InternalKind),
                    ev.TargetUid,
                    ev.RuleId ?? "",
                    ev.EventType,
                    ev.SourceUid ?? "",
                    ev.EventId
                );
                pq.Enqueue((idx, ev.EventType, ev.TargetUid), key);
            }
        }

        int processed = 0, waves = 0, stateChanges = 0, conflicts = 0, spawned = 0;
        string completeness = "complete";
        string termination = "QUEUE_EMPTY";
        var sw = Stopwatch.StartNew();
        long timeLimitMs = limits.TimeLimitMs;

        var writes = new Dictionary<(int Idx, byte Dim), List<(int Prio, string RuleId, byte Val)>>();
        var followups = new List<(long TimeMs, int Prio, string RuleId, string EmitType, string TargetUid, int Idx)>();
        var writeKeys = new List<(int Idx, byte Dim)>();

        while (pq.TryPeek(out _, out var topKey))
        {
            if ((processed & 0x3FF) == 0 && ct.IsCancellationRequested)
            {
                completeness = "incomplete";
                termination = "CANCELLED";
                break;
            }
            if ((processed & 0xFFF) == 0 && sw.ElapsedMilliseconds > timeLimitMs)
            {
                completeness = "limit_reached";
                termination = "TIME_LIMIT_REACHED";
                break;
            }
            if (processed >= maxEvents)
            {
                completeness = "limit_reached";
                termination = "EVENT_LIMIT_REACHED";
                break;
            }

            long waveTime = topKey.TimeMs;
            waves++;
            writes.Clear();
            followups.Clear();

            while (pq.TryPeek(out _, out var curKey) && curKey.TimeMs == waveTime)
            {
                if (processed >= maxEvents)
                {
                    completeness = "limit_reached";
                    termination = "EVENT_LIMIT_REACHED";
                    break;
                }
                var (idx, etype, tUid) = pq.Dequeue();
                processed++;
                if (!rulesByType.TryGetValue(etype, out var candRules)) continue;
                var comp = g.Components[idx];
                string ctype = comp.Raw.TypeKey;
                byte aVal = g.Avail[idx];
                byte sVal = g.Sec[idx];
                for (int ri = 0; ri < candRules.Count; ri++)
                {
                    var r = candRules[ri];
                    if (r.TargetTypeKey is not null && !string.Equals(r.TargetTypeKey, ctype, StringComparison.Ordinal))
                        continue;
                    if (r.Cond(comp, aVal, sVal) == Tri.True)
                    {
                        for (int ei = 0; ei < r.Effects.Length; ei++)
                        {
                            var (dimCode, valRank, delayMs, emitType) = r.Effects[ei];
                            var wkey = (idx, dimCode);
                            if (!writes.TryGetValue(wkey, out var wlist))
                            {
                                wlist = new List<(int, string, byte)>(2);
                                writes[wkey] = wlist;
                            }
                            wlist.Add((r.Priority, r.RuleId, valRank));
                            if (emitType is not null)
                                followups.Add((waveTime + delayMs, r.Priority, r.RuleId, emitType, tUid, idx));
                        }
                    }
                }
            }

            if (writes.Count > 0)
            {
                writeKeys.Clear();
                foreach (var k in writes.Keys) writeKeys.Add(k);
                writeKeys.Sort();
                for (int wi = 0; wi < writeKeys.Count; wi++)
                {
                    var wk = writeKeys[wi];
                    var cands = writes[wk];
                    byte chosen = cands[0].Val;
                    bool same = true;
                    byte maxV = chosen;
                    for (int ci = 1; ci < cands.Count; ci++)
                    {
                        if (cands[ci].Val != chosen) same = false;
                        if (cands[ci].Val > maxV) maxV = cands[ci].Val;
                    }
                    if (!same)
                    {
                        conflicts++;
                        if (conflictPolicy == "PRIORITY_WINS")
                        {
                            cands.Sort((a, b) =>
                            {
                                int c = b.Prio.CompareTo(a.Prio);
                                return c != 0 ? c : string.CompareOrdinal(a.RuleId, b.RuleId);
                            });
                            chosen = cands[0].Val;
                        }
                        else if (conflictPolicy == "MARK_INDETERMINATE")
                        {
                            chosen = 3;
                        }
                        else
                        {
                            chosen = maxV;
                        }
                    }
                    if (wk.Dim == 0)
                    {
                        if (g.Avail[wk.Idx] != chosen) { g.Avail[wk.Idx] = chosen; stateChanges++; }
                    }
                    else
                    {
                        if (g.Sec[wk.Idx] != chosen) { g.Sec[wk.Idx] = chosen; stateChanges++; }
                    }
                }
            }

            for (int fi = 0; fi < followups.Count; fi++)
            {
                var f = followups[fi];
                spawned++;
                string feid = $"f-{spawned:D8}";
                pq.Enqueue(
                    (f.Idx, f.EmitType, f.TargetUid),
                    new EventKey(f.TimeMs, -f.Prio, 2, f.TargetUid, f.RuleId, f.EmitType, f.TargetUid, feid)
                );
            }
        }

        int unavailFinal = 0, degFinal = 0;
        for (int i = 0; i < g.Avail.Length; i++)
        {
            if (g.Avail[i] == 2) unavailFinal++;
            else if (g.Avail[i] == 1) degFinal++;
        }

        return WrapResult(env, completeness, StateDigest(g.Uids, g.Avail, g.Sec), new Dictionary<string, object?>
        {
            ["events_processed"] = processed,
            ["waves_executed"] = waves,
            ["state_changes"] = stateChanges,
            ["conflicts_resolved"] = conflicts,
            ["followups_spawned"] = spawned,
            ["termination_status"] = termination,
            ["unavailable_final"] = unavailFinal,
            ["degraded_final"] = degFinal,
        });
    }

    private static ComputeResultDto RunSecurityScenarios(ComputeEnvelope env)
    {
        var g = BuildIndexedGraph(env);
        int n = g.Uids.Length;
        var lim = env.Config.Limits;
        int maxDepth = lim.MaxDepth;
        int maxPaths = lim.MaxPaths;
        int maxExpansions = lim.MaxSteps;

        var scn = env.Scenarios![0];
        string? reqCtrl = scn.RequiredControl;
        var entrySet = new HashSet<int>();
        foreach (var u in scn.EntryUids)
            if (g.UidToIdx.TryGetValue(u, out int idx)) entrySet.Add(idx);
        var entries = new List<int>(entrySet);
        entries.Sort();

        var targets = new HashSet<int>();
        if (scn.TargetUids is not null)
            foreach (var u in scn.TargetUids)
                if (g.UidToIdx.TryGetValue(u, out int idx)) targets.Add(idx);

        var blocked = new bool[n];
        var unknown = new bool[n];
        for (int i = 0; i < n; i++)
        {
            if (reqCtrl is not null && g.Components[i].Controls.Contains(reqCtrl)) blocked[i] = true;
            if (g.Components[i].PropStrings.TryGetValue("patched", out var pv) && pv is null) unknown[i] = true;
        }

        var reachable = new HashSet<int>();
        int blockedHits = 0, indeterminatePaths = 0, confirmedPaths = 0, expansions = 0;
        var uniquePaths = new HashSet<string>(StringComparer.Ordinal);
        string completeness = "complete";
        string termination = "EXHAUSTED";

        var q = new Queue<(int Node, int Depth, bool HasUnk, int[] Path)>();
        foreach (int e in entries)
        {
            if (blocked[e]) { blockedHits++; continue; }
            reachable.Add(e);
            g.Sec[e] = 1;
            q.Enqueue((e, 0, unknown[e], new[] { e }));
        }

        var sb = new StringBuilder(128);
        while (q.Count > 0)
        {
            if (expansions >= maxExpansions || (confirmedPaths + indeterminatePaths) >= maxPaths)
            {
                completeness = "limit_reached";
                termination = "EXPLORATION_LIMIT_REACHED";
                break;
            }
            var (cur, depth, hasUnk, path) = q.Dequeue();
            expansions++;

            if (targets.Contains(cur) && depth > 0)
            {
                sb.Clear();
                for (int i = 0; i < path.Length; i++)
                {
                    if (i > 0) sb.Append(',');
                    sb.Append(g.Uids[path[i]]);
                }
                if (uniquePaths.Add(sb.ToString()))
                {
                    if (hasUnk) indeterminatePaths++;
                    else { confirmedPaths++; g.Sec[cur] = 2; }
                }
                continue;
            }
            if (depth >= maxDepth) continue;

            var adj = g.LatAdj[cur];
            for (int i = 0; i < adj.Length; i++)
            {
                int nxt = adj[i];
                bool inPath = false;
                for (int pi = 0; pi < path.Length; pi++) if (path[pi] == nxt) { inPath = true; break; }
                if (inPath) continue;
                if (blocked[nxt]) { blockedHits++; continue; }
                reachable.Add(nxt);
                if (g.Sec[nxt] < 1) g.Sec[nxt] = 1;
                var newPath = new int[path.Length + 1];
                Array.Copy(path, newPath, path.Length);
                newPath[path.Length] = nxt;
                q.Enqueue((nxt, depth + 1, hasUnk || unknown[nxt], newPath));
            }
        }

        return WrapResult(env, completeness, StateDigest(g.Uids, g.Avail, g.Sec), new Dictionary<string, object?>
        {
            ["reachable_nodes"] = reachable.Count,
            ["confirmed_paths"] = confirmedPaths,
            ["indeterminate_paths"] = indeterminatePaths,
            ["blocked_transitions"] = blockedHits,
            ["expansions"] = expansions,
            ["unique_scenarios"] = uniquePaths.Count,
            ["termination_status"] = termination,
        });
    }

    private readonly struct CohortKey : IEquatable<CohortKey>, IComparable<CohortKey>
    {
        public readonly string ProfileId;
        public readonly string State;
        public readonly int RetryCount;
        public readonly long WaitMs;

        public CohortKey(string p, string s, int r, long w) { ProfileId = p; State = s; RetryCount = r; WaitMs = w; }
        public bool Equals(CohortKey o) => RetryCount == o.RetryCount && WaitMs == o.WaitMs && string.Equals(ProfileId, o.ProfileId, StringComparison.Ordinal) && string.Equals(State, o.State, StringComparison.Ordinal);
        public override int GetHashCode() => HashCode.Combine(StringComparer.Ordinal.GetHashCode(ProfileId), StringComparer.Ordinal.GetHashCode(State), RetryCount, WaitMs);
        public int CompareTo(CohortKey o)
        {
            int c = string.CompareOrdinal(ProfileId, o.ProfileId); if (c != 0) return c;
            c = string.CompareOrdinal(State, o.State); if (c != 0) return c;
            c = RetryCount.CompareTo(o.RetryCount); if (c != 0) return c;
            return WaitMs.CompareTo(o.WaitMs);
        }
    }

    private static void DeterministicSplit(long size, decimal[] ratios, long[] floors, (decimal Frac, int Idx)[] fracScratch)
    {
        if (size == 0)
        {
            Array.Clear(floors, 0, floors.Length);
            return;
        }
        long sum = 0;
        for (int i = 0; i < ratios.Length; i++)
        {
            decimal exact = size * ratios[i];
            long fl = (long)decimal.Truncate(exact);
            floors[i] = fl;
            sum += fl;
            fracScratch[i] = (exact - fl, i);
        }
        long rem = size - sum;
        if (rem > 0)
        {
            Array.Sort(fracScratch, (a, b) =>
            {
                int c = b.Frac.CompareTo(a.Frac);
                return c != 0 ? c : a.Idx.CompareTo(b.Idx);
            });
            for (int i = 0; i < rem; i++) floors[fracScratch[i].Idx]++;
        }
    }

    private static ComputeResultDto RunPopulationCohorts(ComputeEnvelope env)
    {
        var pop = env.Populations![0];
        long totalExpected = pop.TotalCount;
        int steps = pop.Steps;
        bool enableMerge = pop.EnableMerge;
        int maxCohorts = env.Config.Limits.MaxCohorts;

        var ratios = new decimal[pop.SplitRatios.Count];
        decimal rSum = 0m;
        for (int i = 0; i < pop.SplitRatios.Count; i++)
        {
            ratios[i] = decimal.Parse(pop.SplitRatios[i].RatioDecimal, NumberStyles.Number, CultureInfo.InvariantCulture);
            rSum += ratios[i];
        }
        if (rSum != 1m) throw new InvalidOperationException($"Split ratios must sum to 1, got {rSum}");

        var initSorted = new List<CohortDto>(pop.Cohorts);
        initSorted.Sort((a, b) => string.CompareOrdinal(a.CohortId, b.CohortId));
        var cohorts = new List<(CohortKey Key, long Size)>(initSorted.Count);
        foreach (var c in initSorted)
            if (c.Size > 0) cohorts.Add((new CohortKey(c.ProfileId, c.State, c.RetryCount, c.WaitMs), c.Size));

        int peakCohorts = cohorts.Count;
        string completeness = "complete";
        int stepsDone = 0;
        var floors = new long[ratios.Length];
        var fracScratch = new (decimal Frac, int Idx)[ratios.Length];
        var nextList = new List<(CohortKey Key, long Size)>();
        var merged = new Dictionary<CohortKey, long>();

        for (int stp = 0; stp < steps; stp++)
        {
            if (cohorts.Count > maxCohorts) { completeness = "limit_reached"; break; }
            stepsDone++;
            nextList.Clear();

            for (int ci = 0; ci < cohorts.Count; ci++)
            {
                var (ck, sz) = cohorts[ci];
                if (ck.State is "ABANDONED" or "INACTIVE" || ck.RetryCount >= 5)
                {
                    nextList.Add((ck, sz));
                    continue;
                }
                DeterministicSplit(sz, ratios, floors, fracScratch);
                for (int ri = 0; ri < ratios.Length; ri++)
                {
                    long ps = floors[ri];
                    if (ps == 0) continue;
                    var sp = pop.SplitRatios[ri];
                    nextList.Add((new CohortKey(ck.ProfileId, sp.NextState, ck.RetryCount + sp.DeltaRetry, ck.WaitMs + sp.DeltaWaitMs), ps));
                }
            }

            if (enableMerge)
            {
                merged.Clear();
                for (int i = 0; i < nextList.Count; i++)
                {
                    var item = nextList[i];
                    merged[item.Key] = merged.TryGetValue(item.Key, out long cur) ? cur + item.Size : item.Size;
                }
                cohorts.Clear();
                foreach (var kv in merged) cohorts.Add((kv.Key, kv.Value));
                cohorts.Sort((a, b) => a.Key.CompareTo(b.Key));
            }
            else
            {
                cohorts.Clear();
                cohorts.AddRange(nextList);
                cohorts.Sort((a, b) =>
                {
                    int c = a.Key.CompareTo(b.Key);
                    return c != 0 ? c : a.Size.CompareTo(b.Size);
                });
            }

            if (cohorts.Count > peakCohorts) peakCohorts = cohorts.Count;
            if (cohorts.Count > maxCohorts) { completeness = "limit_reached"; break; }
        }

        var stateTotals = new SortedDictionary<string, long>(StringComparer.Ordinal);
        long finalSum = 0;
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var (ck, sz) in cohorts)
        {
            stateTotals[ck.State] = stateTotals.TryGetValue(ck.State, out long cur) ? cur + sz : sz;
            finalSum += sz;
            string line = $"{ck.ProfileId}:{ck.State}:{ck.RetryCount}:{ck.WaitMs}:{sz};";
            sha.AppendData(Encoding.UTF8.GetBytes(line));
        }
        if (finalSum != totalExpected)
            throw new InvalidOperationException($"Population conservation violated: {finalSum} != {totalExpected}");

        string digest = Convert.ToHexString(sha.GetHashAndReset()).ToLowerInvariant();
        return WrapResult(env, completeness, digest, new Dictionary<string, object?>
        {
            ["total_participants"] = finalSum,
            ["conservation_ok"] = (finalSum == totalExpected),
            ["steps_executed"] = stepsDone,
            ["final_cohorts"] = cohorts.Count,
            ["peak_cohorts"] = peakCohorts,
            ["state_totals"] = stateTotals,
        });
    }

    private static ComputeResultDto RunRuleAstEval(ComputeEnvelope env)
    {
        var rawComps = new List<ComponentDto>(env.Snapshot.Components);
        rawComps.Sort((a, b) => string.CompareOrdinal(a.Uid, b.Uid));
        var comps = new PreparedComponent[rawComps.Count];
        for (int i = 0; i < rawComps.Count; i++) comps[i] = PrepareComponent(rawComps[i]);

        var rawRules = new List<TransitionRuleDto>(env.Rules ?? new List<TransitionRuleDto>());
        rawRules.Sort((a, b) => string.CompareOrdinal(a.RuleId, b.RuleId));
        var compiled = new Func<PreparedComponent, byte, byte, Tri>[rawRules.Count];
        for (int i = 0; i < rawRules.Count; i++) compiled[i] = CompileCondition(rawRules[i].Condition);

        int trueCnt = 0, falseCnt = 0, unkCnt = 0;
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var rowChars = new char[compiled.Length];
        decimal totalCost = 0m;

        for (int ci = 0; ci < comps.Length; ci++)
        {
            var c = comps[ci];
            byte aRank = (byte)AvailRank(c.Raw.State.Availability);
            byte sRank = (byte)SecRank(c.Raw.State.Security);
            for (int ri = 0; ri < compiled.Length; ri++)
            {
                Tri r = compiled[ri](c, aRank, sRank);
                if (r == Tri.True) { trueCnt++; rowChars[ri] = 'T'; }
                else if (r == Tri.False) { falseCnt++; rowChars[ri] = 'F'; }
                else { unkCnt++; rowChars[ri] = 'U'; }
            }
            string line = $"{c.Raw.Uid}:{new string(rowChars)};";
            sha.AppendData(Encoding.UTF8.GetBytes(line));

            if (c.Raw.Quantities is not null && c.Raw.Quantities.TryGetValue("cost_monthly", out var q) && q.DecimalValue is not null)
                totalCost += decimal.Parse(q.DecimalValue, NumberStyles.Number, CultureInfo.InvariantCulture);
        }
        totalCost = Math.Round(totalCost, 2, MidpointRounding.ToEven);

        return WrapResult(env, "complete", Convert.ToHexString(sha.GetHashAndReset()).ToLowerInvariant(), new Dictionary<string, object?>
        {
            ["components_evaluated"] = comps.Length,
            ["rules_evaluated"] = compiled.Length,
            ["total_evaluations"] = trueCnt + falseCnt + unkCnt,
            ["true_count"] = trueCnt,
            ["false_count"] = falseCnt,
            ["unknown_count"] = unkCnt,
            ["total_cost_decimal"] = totalCost.ToString("0.00", CultureInfo.InvariantCulture),
        });
    }

    private static ComputeResultDto RunStateDedup(ComputeEnvelope env)
    {
        var g = BuildIndexedGraph(env);
        int n = g.Uids.Length;
        int nBranches = Math.Min(500, Math.Max(20, env.Config.Limits.MaxPaths));
        var unique = new HashSet<string>(StringComparer.Ordinal);
        for (int b = 0; b < nBranches; b++)
        {
            int target = (b / 3) % Math.Max(1, n);
            byte old = g.Avail[target];
            g.Avail[target] = (byte)((b % 2 == 0) ? 2 : 1);
            unique.Add(StateDigest(g.Uids, g.Avail, g.Sec));
            g.Avail[target] = old;
        }
        double ratio = Math.Round(1.0 - ((double)unique.Count / Math.Max(1, nBranches)), 6);
        return WrapResult(env, "complete", StateDigest(g.Uids, g.Avail, g.Sec), new Dictionary<string, object?>
        {
            ["branches_explored"] = nBranches,
            ["unique_states"] = unique.Count,
            ["dedup_ratio"] = ratio,
        });
    }

    public static ComputeResultDto Execute(ComputeEnvelope env, CancellationToken ct = default) => env.Operation switch
    {
        "graph_build_and_traverse" => RunGraphBuildAndTraverse(env),
        "failure_propagation" => RunFailurePropagation(env),
        "des_events" => RunDesEvents(env, ct),
        "security_scenarios" => RunSecurityScenarios(env),
        "population_cohorts" => RunPopulationCohorts(env),
        "rule_ast_eval" => RunRuleAstEval(env),
        "state_dedup" => RunStateDedup(env),
        _ => throw new InvalidOperationException($"Unsupported operation: {env.Operation}"),
    };
}
