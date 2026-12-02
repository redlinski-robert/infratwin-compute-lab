// Cross-language bit-exact PRNG: SplitMix64 seeding Xoshiro256** (INFRA-378 Section 13).
#nullable enable
using System;
using System.Numerics;

namespace InfraTwin.Poc.Core;

public struct Xoshiro256StarStar
{
    private ulong _s0, _s1, _s2, _s3;

    private static ulong SplitMix64Next(ref ulong state)
    {
        state = unchecked(state + 0x9E3779B97F4A7C15UL);
        ulong z = state;
        z = unchecked((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL);
        z = unchecked((z ^ (z >> 27)) * 0x94D049BB133111EBUL);
        return z ^ (z >> 31);
    }

    public Xoshiro256StarStar(ulong seed, ulong streamId = 0)
    {
        ulong st = unchecked(seed ^ (streamId * 0x9E3779B97F4A7C15UL));
        _s0 = SplitMix64Next(ref st);
        _s1 = SplitMix64Next(ref st);
        _s2 = SplitMix64Next(ref st);
        _s3 = SplitMix64Next(ref st);
    }

    public ulong NextU64()
    {
        ulong result = unchecked(BitOperations.RotateLeft(unchecked(_s1 * 5UL), 7) * 9UL);
        ulong t = _s1 << 17;
        _s2 ^= _s0;
        _s3 ^= _s1;
        _s1 ^= _s2;
        _s0 ^= _s3;
        _s2 ^= t;
        _s3 = BitOperations.RotateLeft(_s3, 45);
        return result;
    }

    public double NextF64() => (NextU64() >> 11) * (1.0 / (1UL << 53));
}
