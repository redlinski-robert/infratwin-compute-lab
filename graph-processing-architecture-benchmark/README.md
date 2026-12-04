# Graph Processing Architecture Benchmark

**Comparative Evaluation of Local and Distributed Graph Processing Architectures with Periodic Graph Synchronization** (Eksperyment 04 w `infratwin-compute-lab`).

Niezależny moduł badawczy porównujący empirycznie własne algorytmy grafowe w RAM oraz bazę `Neo4j 5.26` w Pythonie 3.12 i C#/.NET 10 w trybie lokalnym i klient-serwer, wraz z okresową i przyrostową synchronizacją grafów, kontrolowaną emulacją sieci (`tc/netem`) oraz obciążeniem wieloużytkownikowym (`1-100` klientów).

---

## Główne dokumenty i artefakty

- **Zamrożona metodologia i kryteria (Pre-Registered):** [PRE_REGISTERED_METHODOLOGY.md](PRE_REGISTERED_METHODOLOGY.md)
- **Pełny raport badawczy (Etapy I-VII, H01-H11, punkty przecięcia, 12 wykresów):** [results/reports/BENCHMARK_REPORT.md](results/reports/BENCHMARK_REPORT.md)
- **Projekt decyzji architektonicznej (`Status: Proposed`):** [results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md](results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md)
- **Instrukcja odtworzenia eksperymentów:** [results/reports/METHODOLOGY_AND_REPRODUCTION.md](results/reports/METHODOLOGY_AND_REPRODUCTION.md)
- **Tabele CSV i dane zagregowane:** [results/processed/](results/processed/) (`local_performance_summary.csv`, `remote_decomposition_summary.csv`, `csharp_attenuation_by_rtt.csv`, `crossover_points.csv`, `decision_matrix_scores.csv`, `consolidated_analysis.json`)
- **Wszystkie 12 wykresów PNG:** [results/reports/charts/](results/reports/charts/)
- **Surowe dane pomiarowe (JSON):** [results/raw/](results/raw/)

---

## Struktura modułu

```text
graph-processing-architecture-benchmark/
├── contracts/                      # Kontrakt JSON Schema, kanoniczny hash, wspólny cypher_queries.json
├── generators/                     # Deterministyczny PRNG Xoshiro256**, 7 topologii, reguły, strumienie delt
├── datasets/                       # Manifest SHA-256 i deterministyczne przypadki brzegowe
├── implementations/
│   ├── python-native/              # A: Python RAM (equiv + opt), JSON/msgpack/SQLite, FastAPI + SSE/WS
│   ├── csharp-native/              # B: C#/.NET 10 RAM (equiv + opt), JSON/MessagePack/SQLite, ASP.NET Core
│   ├── python-neo4j/               # C: Oficjalny sterownik neo4j Python + wspólny Cypher
│   └── csharp-neo4j/               # D: Oficjalny sterownik Neo4j.Driver .NET + wspólny Cypher
├── synchronization/                # Silnik synchronizacji klienta C01-C07 + SSE push
├── network/                        # Dwułączowy kontroler jądrowego tc/netem (client<->backend, backend<->neo4j)
├── load-testing/                   # Wspólny asynchroniczny generator obciążenia (1-100 klientów)
├── scenarios/                      # Konfiguracja scenariuszy JSON (default_config.json)
├── oracles/                        # Niezależny orakiel referencyjny (BFS, semantyczny shortest path, Tarjan SCC)
├── validation/                     # Testy jednostkowe, właściwościowe Hypothesis i 4-stronna walidacja API
├── benchmarks/                     # Orkiestrator z checkpointami, sterowniki etapów, analiza statystyczna i wykresy
├── infrastructure/                 # Dockerfile (Python, C#, Neo4j) i izolowany compose.yaml (0 portów na hoście)
├── scripts/                        # Skrypty PowerShell (run-benchmark.ps1, teardown.ps1)
└── results/                        # raw/, processed/, reports/ (raport, ADR, metodologia, 12 wykresów)
```

---

## Szybkie uruchomienie (PowerShell)

```powershell
.\scripts\run-benchmark.ps1 -Action init
.\scripts\run-benchmark.ps1 -Action validate
.\scripts\run-benchmark.ps1 -Action standard
.\scripts\run-benchmark.ps1 -Action analyze
.\scripts\teardown.ps1
```
