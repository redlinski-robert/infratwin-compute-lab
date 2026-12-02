// Minimal cross-platform .NET 10 CLI Runner supporting:
// 1. --file <in.json> --out <out.json> (on-demand file IPC)
// 2. --stdin (on-demand stdin->stdout JSON IPC)
// 3. --worker (persistent warm stdin/stdout NDJSON framing for warm vs cold pool benchmark)
// 4. --bench <in.json> --warmup <W> --iters <N> (Release in-process benchmark with 17 metrics)
// 5. --prng-check <seed> <stream> <count> (cross-language PRNG verification)
#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.Json;
using System.Threading;
using InfraTwin.Poc.Core;

internal static class Program
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = false,
        MaxDepth = 32,
        WriteIndented = false,
    };

    private static int Main(string[] args)
    {
        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

        try
        {
            if (args.Length == 0)
            {
                Console.Error.WriteLine("Usage: InfraTwin.Poc.Runner [--file <in> --out <out> | --stdin | --worker | --bench <in> --warmup W --iters N | --prng-check <seed> <stream> <count>]");
                return 2;
            }

            if (args[0] == "--prng-check" && args.Length >= 4)
            {
                ulong seed = ulong.Parse(args[1]);
                ulong stream = ulong.Parse(args[2]);
                int count = int.Parse(args[3]);
                var rngU = new Xoshiro256StarStar(seed, stream);
                var valsU = new ulong[count];
                for (int i = 0; i < count; i++) valsU[i] = rngU.NextU64();
                var rngF = new Xoshiro256StarStar(seed, stream);
                var valsF = new double[count];
                for (int i = 0; i < count; i++) valsF[i] = rngF.NextF64();
                var outObj = new Dictionary<string, object> { ["u64"] = valsU, ["f64"] = valsF };
                Console.WriteLine(JsonSerializer.Serialize(outObj, JsonOpts));
                return 0;
            }

            if (args[0] == "--stdin")
            {
                string raw = Console.In.ReadToEnd();
                var env = JsonSerializer.Deserialize<ComputeEnvelope>(raw, JsonOpts)
                    ?? throw new InvalidDataException("Empty compute envelope");
                var res = ComputeEngine.Execute(env, cts.Token);
                Console.WriteLine(JsonSerializer.Serialize(res, JsonOpts));
                return 0;
            }

            if (args[0] == "--file")
            {
                string? inPath = null, outPath = null;
                for (int i = 0; i < args.Length - 1; i++)
                {
                    if (args[i] == "--file") inPath = args[i + 1];
                    else if (args[i] == "--out") outPath = args[i + 1];
                }
                if (string.IsNullOrEmpty(inPath) || string.IsNullOrEmpty(outPath))
                    throw new ArgumentException("--file and --out are required");

                var swTotal = Stopwatch.StartNew();
                string raw = File.ReadAllText(inPath);
                var env = JsonSerializer.Deserialize<ComputeEnvelope>(raw, JsonOpts)
                    ?? throw new InvalidDataException("Empty compute envelope");
                var swCompute = Stopwatch.StartNew();
                var res = ComputeEngine.Execute(env, cts.Token);
                swCompute.Stop();
                string outJson = JsonSerializer.Serialize(res, JsonOpts);
                File.WriteAllText(outPath, outJson);
                swTotal.Stop();

                using var proc = Process.GetCurrentProcess();
                var diag = new Dictionary<string, object?>
                {
                    ["compute_ms"] = swCompute.Elapsed.TotalMilliseconds,
                    ["runner_total_ms"] = swTotal.Elapsed.TotalMilliseconds,
                    ["peak_rss_bytes"] = proc.PeakWorkingSet64,
                    ["working_set_bytes"] = proc.WorkingSet64,
                    ["managed_heap_bytes"] = GC.GetTotalMemory(false),
                    ["allocated_bytes"] = GC.GetAllocatedBytesForCurrentThread(),
                    ["state_digest"] = res.StateDigest,
                    ["completeness_status"] = res.CompletenessStatus,
                };
                Console.WriteLine(JsonSerializer.Serialize(diag, JsonOpts));
                return 0;
            }

            if (args[0] == "--worker")
            {
                // Persistent warm worker protocol: supports direct NDJSON ComputeEnvelope or {cmd: "quit"} / __QUIT__
                string? line;
                using var proc = Process.GetCurrentProcess();
                while ((line = Console.In.ReadLine()) is not null)
                {
                    if (string.IsNullOrWhiteSpace(line)) continue;
                    if (line == "__QUIT__") break;
                    using var doc = JsonDocument.Parse(line);
                    var root = doc.RootElement;
                    if (root.TryGetProperty("cmd", out var cmdEl) && cmdEl.GetString() == "quit")
                        break;
                    if (root.TryGetProperty("input_file", out var inEl) && root.TryGetProperty("output_file", out var outEl))
                    {
                        string inPath = inEl.GetString()!;
                        string outPath = outEl.GetString()!;
                        var swTotal = Stopwatch.StartNew();
                        long allocBefore = GC.GetAllocatedBytesForCurrentThread();
                        string raw = File.ReadAllText(inPath);
                        var env = JsonSerializer.Deserialize<ComputeEnvelope>(raw, JsonOpts)!;
                        var swCompute = Stopwatch.StartNew();
                        var res = ComputeEngine.Execute(env, cts.Token);
                        swCompute.Stop();
                        File.WriteAllText(outPath, JsonSerializer.Serialize(res, JsonOpts));
                        long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
                        swTotal.Stop();
                        proc.Refresh();

                        var resp = new Dictionary<string, object?>
                        {
                            ["ok"] = true,
                            ["compute_ms"] = swCompute.Elapsed.TotalMilliseconds,
                            ["runner_total_ms"] = swTotal.Elapsed.TotalMilliseconds,
                            ["peak_rss_bytes"] = proc.PeakWorkingSet64,
                            ["working_set_bytes"] = proc.WorkingSet64,
                            ["managed_heap_bytes"] = GC.GetTotalMemory(false),
                            ["allocated_bytes"] = allocDelta,
                            ["state_digest"] = res.StateDigest,
                            ["completeness_status"] = res.CompletenessStatus,
                        };
                        Console.WriteLine(JsonSerializer.Serialize(resp, JsonOpts));
                        Console.Out.Flush();
                    }
                    else
                    {
                        var env = JsonSerializer.Deserialize<ComputeEnvelope>(line, JsonOpts)
                            ?? throw new InvalidDataException("Empty compute envelope");
                        var res = ComputeEngine.Execute(env, cts.Token);
                        Console.WriteLine(JsonSerializer.Serialize(res, JsonOpts));
                        Console.Out.Flush();
                    }
                }
                return 0;
            }

            if (args[0] == "--bench")
            {
                string inPath = args[1];
                int warmup = 2, iters = 7;
                for (int i = 2; i < args.Length - 1; i++)
                {
                    if (args[i] == "--warmup") warmup = int.Parse(args[i + 1]);
                    else if (args[i] == "--iters") iters = int.Parse(args[i + 1]);
                }

                var swDeser = Stopwatch.StartNew();
                string raw = File.ReadAllText(inPath);
                var env = JsonSerializer.Deserialize<ComputeEnvelope>(raw, JsonOpts)!;
                swDeser.Stop();

                // Measure cold (first JIT) execution separately!
                var swCold = Stopwatch.StartNew();
                var firstRes = ComputeEngine.Execute(env, cts.Token);
                swCold.Stop();

                for (int w = 1; w < warmup; w++)
                    ComputeEngine.Execute(env, cts.Token);

                var wallMs = new double[iters];
                var cpuMs = new double[iters];
                long totalAlloc = 0;
                using var proc = Process.GetCurrentProcess();
                ComputeResultDto lastRes = firstRes;

                for (int it = 0; it < iters; it++)
                {
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                    long a0 = GC.GetAllocatedBytesForCurrentThread();
                    var c0 = proc.TotalProcessorTime;
                    var sw = Stopwatch.StartNew();
                    lastRes = ComputeEngine.Execute(env, cts.Token);
                    sw.Stop();
                    var c1 = proc.TotalProcessorTime;
                    totalAlloc += (GC.GetAllocatedBytesForCurrentThread() - a0);
                    wallMs[it] = sw.Elapsed.TotalMilliseconds;
                    cpuMs[it] = (c1 - c0).TotalMilliseconds;
                }

                var swSer = Stopwatch.StartNew();
                string serialized = JsonSerializer.Serialize(lastRes, JsonOpts);
                swSer.Stop();

                Array.Sort(wallMs);
                Array.Sort(cpuMs);
                proc.Refresh();

                static double Pct(double[] sorted, double p)
                {
                    if (sorted.Length == 0) return 0;
                    double idx = (sorted.Length - 1) * p;
                    int lo = (int)Math.Floor(idx);
                    int hi = (int)Math.Ceiling(idx);
                    return lo == hi ? sorted[lo] : sorted[lo] + (sorted[hi] - sorted[lo]) * (idx - lo);
                }

                var report = new Dictionary<string, object?>
                {
                    ["implementation"] = ComputeEngine.ImplementationId,
                    ["operation"] = env.Operation,
                    ["task_id"] = env.TaskId,
                    ["deserialize_ms"] = swDeser.Elapsed.TotalMilliseconds,
                    ["serialize_ms"] = swSer.Elapsed.TotalMilliseconds,
                    ["input_bytes"] = raw.Length,
                    ["output_bytes"] = serialized.Length,
                    ["cold_first_exec_ms"] = swCold.Elapsed.TotalMilliseconds,
                    ["samples_ms"] = wallMs,
                    ["wall_p50_ms"] = Pct(wallMs, 0.50),
                    ["wall_p95_ms"] = Pct(wallMs, 0.95),
                    ["wall_p99_ms"] = Pct(wallMs, 0.99),
                    ["wall_min_ms"] = wallMs[0],
                    ["wall_max_ms"] = wallMs[^1],
                    ["cpu_p50_ms"] = Pct(cpuMs, 0.50),
                    ["peak_rss_mb"] = Math.Round(proc.PeakWorkingSet64 / (1024.0 * 1024.0), 2),
                    ["managed_heap_mb"] = Math.Round(GC.GetTotalMemory(false) / (1024.0 * 1024.0), 2),
                    ["avg_allocated_kb"] = Math.Round((totalAlloc / (double)iters) / 1024.0, 2),
                    ["gc_gen0"] = GC.CollectionCount(0),
                    ["gc_gen1"] = GC.CollectionCount(1),
                    ["gc_gen2"] = GC.CollectionCount(2),
                    ["state_digest"] = lastRes.StateDigest,
                    ["completeness_status"] = lastRes.CompletenessStatus,
                    ["summary"] = lastRes.Summary,
                };
                Console.WriteLine(JsonSerializer.Serialize(report, JsonOpts));
                return 0;
            }

            Console.Error.WriteLine($"Unknown mode: {args[0]}");
            return 2;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"{ex.GetType().Name}: {ex.Message}");
            return 1;
        }
    }
}
