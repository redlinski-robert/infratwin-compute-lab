"""Composable Strategy interfaces for snapshot codecs and checkpoint policies (GRAPH-BENCH-02)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from snapshot_strategies.adaptive_policy import (
    AdaptiveCheckpointConfig,
    AdaptiveCheckpointPolicy,
    AdaptiveDecision,
)
from snapshot_strategies.codec import (
    decode_binary_compressed,
    decode_json_bytes,
    encode_binary_compressed,
    encode_json_bytes,
)


@dataclass(frozen=True)
class EncodedPayload:
    """Serialized snapshot/delta payload with byte-size and timing metadata."""

    codec_name: str
    data: bytes
    raw_bytes: int
    stored_bytes: int
    serialize_ms: float


@runtime_checkable
class SnapshotCodec(Protocol):
    """Strategy interface separating snapshot serialization/compression from store SQL."""

    name: str

    def encode(self, obj: dict[str, Any]) -> EncodedPayload: ...

    def decode(self, blob: bytes | str | memoryview) -> tuple[dict[str, Any], float]: ...


class JsonbSnapshotCodec:
    """Canonical UTF-8 JSON codec (mirrors P01)."""

    name = "jsonb"

    def encode(self, obj: dict[str, Any]) -> EncodedPayload:
        raw, ser_ms = encode_json_bytes(obj)
        return EncodedPayload(
            codec_name=self.name,
            data=raw,
            raw_bytes=len(raw),
            stored_bytes=len(raw),
            serialize_ms=ser_ms,
        )

    def decode(self, blob: bytes | str | memoryview) -> tuple[dict[str, Any], float]:
        payload = bytes(blob) if isinstance(blob, memoryview) else blob
        return decode_json_bytes(payload)


class MsgpackZlibSnapshotCodec:
    """Canonical msgpack + zlib binary codec (mirrors P02 / P07 / P09 / P12)."""

    def __init__(self, *, level: int = 6) -> None:
        self.level = int(level)
        self.name = f"msgpack+zlib(level={self.level})"

    def encode(self, obj: dict[str, Any]) -> EncodedPayload:
        comp, raw_b, ser_ms = encode_binary_compressed(obj, level=self.level)
        return EncodedPayload(
            codec_name=self.name,
            data=comp,
            raw_bytes=raw_b,
            stored_bytes=len(comp),
            serialize_ms=ser_ms,
        )

    def decode(self, blob: bytes | str | memoryview) -> tuple[dict[str, Any], float]:
        if isinstance(blob, str):
            blob = blob.encode("utf-8")
        return decode_binary_compressed(blob)


@runtime_checkable
class CheckpointPolicyStrategy(Protocol):
    """Strategy interface deciding whether the next revision emits a checkpoint or a delta."""

    def should_checkpoint(
        self,
        *,
        revision: int,
        chain_len: int,
        cum_delta_bytes: int = 0,
        last_checkpoint_bytes: int = 0,
        est_replay_ms: float = 0.0,
        historical_read_ratio: float = 0.0,
        node_count: int = 0,
    ) -> AdaptiveDecision: ...


class FixedIntervalCheckpointPolicy:
    """Emit a full checkpoint every `interval` revisions (mirrors P07 / P08 / P09)."""

    def __init__(self, interval: int = 25) -> None:
        self.interval = max(1, int(interval))

    def should_checkpoint(
        self,
        *,
        revision: int,
        chain_len: int,
        cum_delta_bytes: int = 0,
        last_checkpoint_bytes: int = 0,
        est_replay_ms: float = 0.0,
        historical_read_ratio: float = 0.0,
        node_count: int = 0,
    ) -> AdaptiveDecision:
        if revision <= 1 or chain_len <= 0:
            return AdaptiveDecision(True, "initial_checkpoint", self.interval)
        if chain_len >= self.interval:
            return AdaptiveDecision(True, "fixed_interval", self.interval)
        return AdaptiveDecision(False, "delta", self.interval)


class AdaptiveCheckpointPolicyStrategy:
    """Adapter exposing `AdaptiveCheckpointPolicy` (P12) through `CheckpointPolicyStrategy`."""

    def __init__(self, config: AdaptiveCheckpointConfig | None = None) -> None:
        self._policy = AdaptiveCheckpointPolicy(config)

    def should_checkpoint(
        self,
        *,
        revision: int,
        chain_len: int,
        cum_delta_bytes: int = 0,
        last_checkpoint_bytes: int = 0,
        est_replay_ms: float = 0.0,
        historical_read_ratio: float = 0.0,
        node_count: int = 0,
    ) -> AdaptiveDecision:
        return self._policy.decide(
            chain_len=chain_len,
            cum_delta_bytes=cum_delta_bytes,
            last_checkpoint_bytes=last_checkpoint_bytes,
            est_replay_ms=est_replay_ms,
            historical_read_ratio=historical_read_ratio,
            node_count=node_count,
        )
