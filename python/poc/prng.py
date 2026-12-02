"""Cross-language bit-exact PRNG: SplitMix64 seeding Xoshiro256** (INFRA-378 Section 13).

Identical unsigned 64-bit integer arithmetic across Python and C#/.NET so the same
seed + stream_id produces bit-for-bit identical uint64 and float64 sequences in both runtimes.
"""
from __future__ import annotations

MASK64 = (1 << 64) - 1


def _rotl64(x: int, k: int) -> int:
    return ((x << k) & MASK64) | (x >> (64 - k))


def _splitmix64_next(state: int) -> tuple[int, int]:
    state = (state + 0x9E3779B97F4A7C15) & MASK64
    z = state
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    z = z ^ (z >> 31)
    return state, z & MASK64


class Xoshiro256StarStar:
    """Bit-exact cross-language PRNG matching dotnet/InfraTwin.Poc.Core/Prng.cs."""

    __slots__ = ("s0", "s1", "s2", "s3")

    def __init__(self, seed: int, stream_id: int = 0) -> None:
        st = (seed ^ ((stream_id * 0x9E3779B97F4A7C15) & MASK64)) & MASK64
        st, self.s0 = _splitmix64_next(st)
        st, self.s1 = _splitmix64_next(st)
        st, self.s2 = _splitmix64_next(st)
        _, self.s3 = _splitmix64_next(st)

    def next_u64(self) -> int:
        s0, s1, s2, s3 = self.s0, self.s1, self.s2, self.s3
        result = (_rotl64((s1 * 5) & MASK64, 7) * 9) & MASK64
        t = (s1 << 17) & MASK64
        s2 ^= s0
        s3 ^= s1
        s1 ^= s2
        s0 ^= s3
        s2 ^= t
        s3 = _rotl64(s3, 45)
        self.s0, self.s1, self.s2, self.s3 = s0, s1, s2, s3
        return result

    def next_f64(self) -> float:
        # Exact IEEE-754 double in [0, 1) using top 53 bits
        return (self.next_u64() >> 11) * (1.0 / (1 << 53))
