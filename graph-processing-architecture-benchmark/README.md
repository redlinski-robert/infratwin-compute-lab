# Graph Processing Architecture Benchmark

**Comparative Evaluation of Local and Distributed Graph Processing Architectures with Periodic Graph Synchronization** (Eksperyment 04 w `infratwin-compute-lab`).

Niezależny moduł badawczy porównujący empirycznie własne algorytmy grafowe w RAM oraz bazę `Neo4j 5.26` w Pythonie 3.12 i C#/.NET 10 w trybie lokalnym i klient-serwer, wraz z okresową i przyrostową synchronizacją grafów, kontrolowaną emulacją sieci (`tc/netem`) oraz obciążeniem wieloużytkownikowym (`1-100` klientów). Warstwa analityczna korzysta ze współdzielonego pakietu `analysis/` w katalogu głównym repozytorium oraz deklaratywnej konfiguracji `GRAPH-BENCH-01-v1.0`.

---

## Główne dokumenty i artefakty

- **Zarejestrowana metodologia i hipotezy (H01-H11):** [PRE_REGISTERED_METHODOLOGY.md](PRE_REGISTERED_METHODOLOGY.md)
- **Pełny raport badawczy:** [results/reports/BENCHMARK_REPORT.md](results/reports/BENCHMARK_REPORT.md)
- **Projekt decyzji architektonicznej (`Status: Proposed`):** [results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md](results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md)
- **Instrukcja reprodukcji i automatyzacji:** [results/reports/METHODOLOGY_AND_REPRODUCTION.md](results/reports/METHODOLOGY_AND_REPRODUCTION.md)
- **Deklaratywna konfiguracja analizy:** [scenarios/analysis_config.json](scenarios/analysis_config.json)
- **Surowe wyniki pomiarowe (Etapy I-VII + L/XL):** [results/raw/](results/raw/)
- **Przetworzone dane (JSON + 7 tabel CSV):** [results/processed/](results/processed/)
- **15 wykresów badawczych (PNG + SVG + manifest):** [results/reports/charts/](results/reports/charts/)
- **Manifest SHA-256 artefaktów:** [results/manifest.json](results/manifest.json)

---

## Struktura modułu

```text
infratwin-compute-lab/
├── analysis/                           # Współdzielony pakiet analityczny (validation, config, stats, MC, OAT, Pareto, charts)
├── tests/analysis/                     # Deterministyczne testy jednostkowe, orakli i spójności wykresów
└── graph-processing-architecture-benchmark/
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
    ├── load-testing/                   # Wspólny asynchroniczny generator obciążenia (1-100 klientów, interpolacja liniowa)
    ├── scenarios/                      # Konfiguracja scenariuszy (default_config.json) i analizy (analysis_config.json)
    ├── oracles/ & validation/          # Niezależny orakiel referencyjny, 14 testów pytest i 4-stronna walidacja API
    ├── benchmarks/                     # Orkiestrator z checkpointami, adapter exp04_adapter.py, exp04_charts.py, stats_and_analysis.py
    ├── infrastructure/                 # Dockerfile (Python, C#, Neo4j) i izolowany compose.yaml (0 portów na hoście)
    ├── scripts/                        # Skrypty PowerShell (run-benchmark.ps1, teardown.ps1)
    └── results/
        ├── raw/                        # Surowe wyniki JSON Etapów I-VII, smoke, walidacji i L/XL
        ├── processed/                  # Skonsolidowany JSON oraz 7 tabel CSV
        ├── manifest.json               # Manifest SHA-256 plików wynikowych
        └── reports/                    # Raport badawczy, ADR, instrukcja reprodukcji i 15 wykresów PNG+SVG w charts/
```

---

## Szybkie uruchomienie (PowerShell)

```powershell
# Testy jednostkowe, walidacja danych oraz regeneracja analizy i wykresów bez uruchamiania benchmarków
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action unit-tests
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action validate-data
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action analyze
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action mc
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action charts

# Pełne uruchomienie benchmarku w Dockerze
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action smoke
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action standard
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action teardown
```
