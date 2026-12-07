# One-at-a-Time (OAT) Sensitivity, Criterion Correlation & Pareto Report

- **Baseline Winner:** **`P07`** (`4.6880`) | **Runner-Up:** `P12` (`4.5933`)

## Exact Analytical OAT Crossover Points & Stability Intervals

| Criterion | Baseline Weight | Winner Stability Interval | Exact Crossover Threshold(s) |
|---|---|---|---|
| consistency_recovery | 11.0% | [0.0%, 100.0%] | No flip in [0%, 100%] |
| impl_simplicity | 6.0% | [0.0%, 67.2%] | 67.2%→P01 |
| local_sync_capability | 7.0% | [0.0%, 100.0%] | No flip in [0%, 100%] |
| ops_simplicity | 9.0% | [0.0%, 90.3%] | 90.3%→P02 |
| ram_efficiency | 10.0% | [0.0%, 100.0%] | No flip in [0%, 100%] |
| reconstruct_perf | 12.0% | [0.0%, 78.9%] | 78.9%→P02 |
| scalability | 12.0% | [0.0%, 33.1%] | 33.1%→P12, 44.7%→P08 |
| storage_efficiency | 13.0% | [0.0%, 36.4%] | 36.4%→P09 |
| tco_economics | 9.0% | [0.0%, 86.1%] | 86.1%→P05 |
| write_perf | 11.0% | [0.0%, 100.0%] | No flip in [0%, 100%] |

## Criterion Correlation Check (Anti-Double-Counting Audit)

Strongly correlated criterion pairs (`|r| >= 0.80`) surfaced transparently so decision-makers see where correlated dimensions reinforce a variant:
- `storage_efficiency` ↔ `tco_economics`: `r = 0.961`
- `ram_efficiency` ↔ `consistency_recovery`: `r = 0.953`
- `ram_efficiency` ↔ `ops_simplicity`: `r = 0.935`
- `write_perf` ↔ `consistency_recovery`: `r = 0.898`
- `consistency_recovery` ↔ `ops_simplicity`: `r = 0.867`

## Multi-Objective Pareto Frontiers
- **4D Macro-Objective Pareto Frontier:** `P05, P07, P08, P12`
- **Full 10D Criterion Pareto Frontier:** `P01, P02, P05, P07, P08, P09, P12`

![OAT Tornado Chart](../charts/25_oat_tornado_chart.png)
![Pareto Frontier](../charts/24_pareto_frontier.png)
