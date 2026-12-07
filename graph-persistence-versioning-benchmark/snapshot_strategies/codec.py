"""Deterministic serialization, compression, and hashing codecs for GRAPH-BENCH-02."""
from __future__ import annotations

import hashlib
import json
import time
import zlib
from typing import Any

try:
    import msgpack
except ImportError:  # pragma: no cover
    msgpack = None

try:
    import orjson
except ImportError:  # pragma: no cover
    orjson = None


def encode_json_bytes(obj: Any) -> tuple[bytes, float]:
    t0 = time.perf_counter()
    if orjson is not None:
        raw = orjson.dumps(obj, option=orjson.OPT_SORT_KEYS)
    else:
        raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return raw, (time.perf_counter() - t0) * 1000.0


def decode_json_bytes(raw: bytes | str) -> tuple[Any, float]:
    t0 = time.perf_counter()
    if isinstance(raw, str):
        raw_b = raw.encode("utf-8")
    else:
        raw_b = raw
    if orjson is not None:
        obj = orjson.loads(raw_b)
    else:
        obj = json.loads(raw_b.decode("utf-8"))
    return obj, (time.perf_counter() - t0) * 1000.0


def encode_binary_compressed(obj: Any, *, level: int = 6) -> tuple[bytes, int, float]:
    """Encode object via msgpack (or canonical JSON fallback) + zlib compression.

    Returns `(compressed_bytes, raw_uncompressed_bytes, encode_ms)`.
    """
    t0 = time.perf_counter()
    if msgpack is not None:
        raw = msgpack.packb(obj, use_bin_type=True)
    else:
        raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    comp = zlib.compress(raw, level=level)
    return comp, len(raw), (time.perf_counter() - t0) * 1000.0


def decode_binary_compressed(blob: bytes | memoryview) -> tuple[Any, float]:
    t0 = time.perf_counter()
    raw = zlib.decompress(bytes(blob))
    if msgpack is not None:
        obj = msgpack.unpackb(raw, raw=False)
    else:
        obj = json.loads(raw.decode("utf-8"))
    return obj, (time.perf_counter() - t0) * 1000.0


def entity_content_hash(entity: dict[str, Any]) -> str:
    """Stable SHA-256 hash of a normalized node or edge for P11 CAS deduplication and P03 change detection."""
    if orjson is not None:
        raw = orjson.dumps(entity, option=orjson.OPT_SORT_KEYS)
    else:
        raw = json.dumps(entity, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()
