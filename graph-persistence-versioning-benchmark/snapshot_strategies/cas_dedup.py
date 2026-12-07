"""Content-Addressed Storage (CAS) chunking & deduplication helper for P11.

Explicitly measures SHA-256 hashing overhead, deduplication hit rate, and manifest size
so that CPU & metadata costs are never ignored.
"""
from __future__ import annotations

import time
from typing import Any

from snapshot_strategies.codec import (
    decode_binary_compressed,
    encode_binary_compressed,
    entity_content_hash,
)


def prepare_cas_entities(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
) -> tuple[list[tuple[str, str, bytes, int]], list[str], list[str], float]:
    """Compute content hashes and compressed payloads for every node and edge.

    Returns:
      - `entries`: list of `(content_hash, entity_kind, compressed_bytes, raw_bytes)` (deduplicated within batch)
      - `node_hashes`: ordered list of node content hashes (manifest)
      - `edge_hashes`: ordered list of edge content hashes (manifest)
      - `hash_and_pack_ms`: measured CPU time spent hashing & encoding
    """
    t0 = time.perf_counter()
    unique_blobs: dict[str, tuple[str, bytes, int]] = {}
    node_hashes: list[str] = []
    edge_hashes: list[str] = []

    for n in sorted(nodes, key=lambda x: x["id"]):
        ch = entity_content_hash(n)
        node_hashes.append(ch)
        if ch not in unique_blobs:
            comp, raw_len, _ = encode_binary_compressed(n, level=3)
            unique_blobs[ch] = ("node", comp, raw_len)

    for e in sorted(edges, key=lambda x: x["id"]):
        ch = entity_content_hash(e)
        edge_hashes.append(ch)
        if ch not in unique_blobs:
            comp, raw_len, _ = encode_binary_compressed(e, level=3)
            unique_blobs[ch] = ("edge", comp, raw_len)

    entries = [(ch, kind, comp, raw_len) for ch, (kind, comp, raw_len) in unique_blobs.items()]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return entries, node_hashes, edge_hashes, elapsed_ms


def encode_cas_manifest(node_hashes: list[str], edge_hashes: list[str]) -> tuple[bytes, int, float]:
    return encode_binary_compressed({"n": node_hashes, "e": edge_hashes}, level=6)


def decode_cas_manifest(blob: bytes | memoryview) -> tuple[list[str], list[str], float]:
    obj, ms = decode_binary_compressed(blob)
    return list(obj["n"]), list(obj["e"]), ms
