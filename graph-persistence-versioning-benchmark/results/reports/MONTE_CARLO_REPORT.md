# Dual Monte Carlo Report (Data Growth Forecast + Architectural Decision Stability)

> **Interpretation Note:** Monte Carlo win-share frequencies measure ranking stability of the multi-criteria decision model under weight and score perturbations, not an objective probability of production outcomes.

## Part A: Data Growth & Resource Consumption Uncertainty (`N = 10,000` draws, 3-Year Horizon, `EXTRAPOLATED`)

| Variant | 3y Disk p50 | 3y Disk p95 | Peak RAM p95 | 3y Cost p50 | 3y Cost p95 | P(PG > 1 TB) |
|---|---|---|---|---|---|---|
| P01 (PG Full JSONB) | 13612.8 GB | 94078.1 GB | 7557.9 GB | \$346,187 | \$2,364,686 | 97.5% |
| P02 (PG Binary Compressed) | 6731.0 GB | 46517.9 GB | 3838.9 GB | \$196,661 | \$1,255,720 | 92.6% |
| P03 (PG Relational Temporal) | 12805.5 GB | 103051.8 GB | 8126.0 GB | \$339,414 | \$2,569,264 | 96.8% |
| P07 (PG Checkpoint + Delta) | 930.6 GB | 7488.7 GB | 748.8 GB | \$70,269 | \$343,898 | 47.4% |
| P09 (PG + Cold Object Storage) | 890.1 GB | 7163.2 GB | 278.8 GB | \$51,693 | \$213,391 | 6.6% |
| P10 (PG + Neo4j Reference) | 15803.0 GB | 108306.2 GB | 9223.5 GB | \$423,086 | \$2,784,272 | 98.0% |

## Part B: Architectural Decision Stability (`MC-03` Joint Weight + Score Uncertainty, `N = 10,000` draws)

Hard qualification gates (`Q-01` Semantic Parity, `Q-02` Durability RPO=0) are applied before scoring; disqualified variants cannot rank regardless of weight perturbations.

| Variant | MC-03 ±25% Win% | 95% Wilson CI | MC-03 Dir(25) Win% | Mean Rank | Score [p05 - p95] |
|---|---|---|---|---|---|
| P07 | 98.99% | [98.77%, 99.17%] | 91.49% | 1.01 | 4.637 - 4.735 |
| P12 | 1.01% | [0.83%, 1.23%] | 6.84% | 1.99 | 4.541 - 4.644 |
| P08 | 0.00% | [0.00%, 0.04%] | 0.36% | 3.05 | 4.416 - 4.531 |
| P09 | 0.00% | [0.00%, 0.04%] | 1.31% | 3.96 | 4.328 - 4.449 |
| P05 | 0.00% | [0.00%, 0.04%] | 0.00% | 4.99 | 4.177 - 4.315 |
| P04 | 0.00% | [0.00%, 0.04%] | 0.00% | 6.40 | 3.786 - 3.934 |
| P02 | 0.00% | [0.00%, 0.04%] | 0.00% | 6.60 | 3.751 - 3.947 |
| P03 | 0.00% | [0.00%, 0.04%] | 0.00% | 8.03 | 3.384 - 3.575 |
| P01 | 0.00% | [0.00%, 0.04%] | 0.00% | 9.46 | 3.260 - 3.490 |
| P06 | 0.00% | [0.00%, 0.04%] | 0.00% | 9.84 | 3.233 - 3.469 |
| P11 | 0.00% | [0.00%, 0.04%] | 0.00% | 10.68 | 3.194 - 3.416 |
| P10 | 0.00% | [0.00%, 0.04%] | 0.00% | 12.00 | 2.027 - 2.217 |

![Monte Carlo Distributions](../charts/26_monte_carlo_distributions.png)
