"""Compact-CSR XL (1,000,000 nodes / 3,000,000 edges) Python stress probe.

Strictly matches C# XlCompactBenchmarkCli (same Xoshiro256** seed=20261204 edge stream,
same CSR build, same BFS depth=4 & shortest-path queries) to evaluate pure topology scaling
at XL without JSON property dictionaries (reported separately from the full-property contract).
"""
from __future__ import annotations

import json
import os
import resource
import sys
import time
from array import array
from collections import deque

import psutil

MASK64 = (1 << 64) - 1


def _rotl(x: int, k: int) -> int:
    return ((x << k) & MASK64) | (x >> (64 - k))


def _splitmix(st: int) -> tuple[int, int]:
    st = (st + 0x9E3779B97F4A7C15) & MASK64
    z = st
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    z = z ^ (z >> 31)
    return st, z & MASK64


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    m = int(sys.argv[2]) if len(sys.argv) > 2 else 3_000_000
    t_total0 = time.perf_counter()

    t_gen0 = time.perf_counter()
    st = 20261204
    st, s0 = _splitmix(st)
    st, s1 = _splitmix(st)
    st, s2 = _splitmix(st)
    _, s3 = _splitmix(st)

    src = array("I", [0]) * m
    dst = array("I", [0]) * m
    e = 0
    for i in range(1, min(n, m + 1)):
        src[e] = i
        dst[e] = (i - 1) // 3
        e += 1
    while e < m:
        res = (_rotl((s1 * 5) & MASK64, 7) * 9) & MASK64
        t = (s1 << 17) & MASK64
        s2 ^= s0
        s3 ^= s1
        s1 ^= s2
        s0 ^= s3
        s2 ^= t
        s3 = _rotl(s3, 45)
        u = res % n
        res2 = (_rotl((s1 * 5) & MASK64, 7) * 9) & MASK64
        t = (s1 << 17) & MASK64
        s2 ^= s0
        s3 ^= s1
        s1 ^= s2
        s0 ^= s3
        s2 ^= t
        s3 = _rotl(s3, 45)
        v = res2 % n
        if u == v:
            v = (u + 1) % n
        src[e] = u
        dst[e] = v
        e += 1
    gen_ms = (time.perf_counter() - t_gen0) * 1000.0

    t_b0 = time.perf_counter()
    out_deg = array("I", [0]) * n
    in_deg = array("I", [0]) * n
    for i in range(m):
        out_deg[src[i]] += 1
        in_deg[dst[i]] += 1

    out_off = array("I", [0]) * (n + 1)
    in_off = array("I", [0]) * (n + 1)
    acc_o = 0
    acc_i = 0
    for i in range(n):
        acc_o += out_deg[i]
        out_off[i + 1] = acc_o
        acc_i += in_deg[i]
        in_off[i + 1] = acc_i

    out_tgt = array("I", [0]) * m
    in_src = array("I", [0]) * m
    out_cur = array("I", out_off)
    in_cur = array("I", in_off)
    for i in range(m):
        u = src[i]
        v = dst[i]
        p = out_cur[u]
        out_tgt[p] = v
        out_cur[u] = p + 1
        q = in_cur[v]
        in_src[q] = u
        in_cur[v] = q + 1
    build_ms = (time.perf_counter() - t_b0) * 1000.0

    def bfs_count(start: int, off: array, nbrs: array, max_depth: int) -> int:
        visited = {start: 0}
        q = deque([start])
        cnt = 0
        while q:
            u = q.popleft()
            d = visited[u]
            if d >= max_depth:
                continue
            nd = d + 1
            for p in range(off[u], off[u + 1]):
                v = nbrs[p]
                if v not in visited:
                    visited[v] = nd
                    q.append(v)
                    cnt += 1
        return cnt

    def shortest_path_len(start: int, target: int, max_depth: int) -> int:
        visited = {start: 0}
        q = deque([start])
        while q:
            u = q.popleft()
            d = visited[u]
            if d >= max_depth:
                continue
            nd = d + 1
            for p in range(out_off[u], out_off[u + 1]):
                v = out_tgt[p]
                if v not in visited:
                    if v == target:
                        return nd
                    visited[v] = nd
                    q.append(v)
        return -1

    # Warmup
    bfs_count(0, in_off, in_src, 4)
    bfs_count(n // 2, out_off, out_tgt, 4)
    shortest_path_len(n // 2, 0, 12)

    rev_times, dep_times, sp_times = [], [], []
    rev_cnt = dep_cnt = sp_len = 0
    for _ in range(5):
        t0 = time.perf_counter()
        rev_cnt = bfs_count(0, in_off, in_src, 4)
        rev_times.append(round((time.perf_counter() - t0) * 1000.0, 3))

        t0 = time.perf_counter()
        dep_cnt = bfs_count(n // 2, out_off, out_tgt, 4)
        dep_times.append(round((time.perf_counter() - t0) * 1000.0, 3))

        t0 = time.perf_counter()
        sp_len = shortest_path_len(n // 2, 0, 12)
        sp_times.append(round((time.perf_counter() - t0) * 1000.0, 3))

    proc = psutil.Process(os.getpid())
    print(
        json.dumps(
            {
                "runtime": "python-native-compact-csr",
                "nodes": n,
                "edges": m,
                "gen_ms": round(gen_ms, 3),
                "build_csr_ms": round(build_ms, 3),
                "rev_deps_d4_ms": rev_times,
                "rev_deps_d4_reached": rev_cnt,
                "deps_d4_ms": dep_times,
                "deps_d4_reached": dep_cnt,
                "shortest_path_ms": sp_times,
                "shortest_path_len": sp_len,
                "rss_mib": round(proc.memory_info().rss / (1024 * 1024), 2),
                "peak_rss_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2),
                "total_s": round(time.perf_counter() - t_total0, 3),
            }
        )
    )


if __name__ == "__main__":
    main()
