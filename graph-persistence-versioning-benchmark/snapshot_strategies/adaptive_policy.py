"""Adaptive checkpointing policy (P12) balancing write, disk, and reconstruction cost."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class AdaptiveCheckpointConfig:
    """Parameters controlling adaptive checkpoint emission."""

    min_chain_len: int = 4
    max_chain_len: int = 60
    cum_delta_ratio_threshold: float = 0.65  # Trigger checkpoint once sum(delta_bytes) >= 0.65 * base_checkpoint_bytes
    target_reconstruct_budget_ms: float = 25.0
    read_pressure_high_threshold: float = 0.35  # Fraction of historical reads shortening max chain
    large_graph_node_threshold: int = 5000


@dataclass
class AdaptiveDecision:
    should_checkpoint: bool
    reason: str
    effective_max_chain: int


class AdaptiveCheckpointPolicy:
    """Evaluates whether revision `r` should emit a checkpoint or an incremental delta.

    Factors considered:
    1. Current delta chain length since last checkpoint.
    2. Cumulative compressed delta size vs last checkpoint size (avoids storing >100% of checkpoint in deltas).
    3. Estimated replay reconstruction cost relative to latency budget.
    4. Observed historical read frequency (tightens chain bound for read-heavy histories).
    5. Graph size (relaxes checkpoint cadence slightly on very large graphs with tiny deltas to limit write amplification).
    """

    def __init__(self, config: AdaptiveCheckpointConfig | None = None) -> None:
        self.cfg = config or AdaptiveCheckpointConfig()

    def decide(
        self,
        *,
        chain_len: int,
        cum_delta_bytes: int,
        last_checkpoint_bytes: int,
        est_replay_ms: float,
        historical_read_ratio: float,
        node_count: int,
    ) -> AdaptiveDecision:
        if chain_len <= 0:
            return AdaptiveDecision(True, "initial_checkpoint", self.cfg.max_chain_len)

        # Dynamically tighten chain bound under heavy historical reads, relax slightly for huge graphs with small deltas
        eff_max = self.cfg.max_chain_len
        if historical_read_ratio >= self.cfg.read_pressure_high_threshold:
            eff_max = max(self.cfg.min_chain_len, int(round(eff_max * 0.45)))
        elif node_count >= self.cfg.large_graph_node_threshold and last_checkpoint_bytes > 0:
            if cum_delta_bytes < 0.20 * last_checkpoint_bytes:
                eff_max = int(round(eff_max * 1.5))

        if chain_len < self.cfg.min_chain_len:
            # Guard against huge mass refactor (>85% of checkpoint size in 1-3 steps)
            if last_checkpoint_bytes > 0 and cum_delta_bytes >= 0.90 * last_checkpoint_bytes:
                return AdaptiveDecision(True, "mass_change_ratio", eff_max)
            return AdaptiveDecision(False, "delta", eff_max)

        if last_checkpoint_bytes > 0 and cum_delta_bytes >= int(last_checkpoint_bytes * self.cfg.cum_delta_ratio_threshold):
            return AdaptiveDecision(True, "cum_delta_ratio", eff_max)

        if est_replay_ms >= self.cfg.target_reconstruct_budget_ms:
            return AdaptiveDecision(True, "reconstruct_budget", eff_max)

        if chain_len >= eff_max:
            return AdaptiveDecision(True, "max_chain_len", eff_max)

        return AdaptiveDecision(False, "delta", eff_max)
