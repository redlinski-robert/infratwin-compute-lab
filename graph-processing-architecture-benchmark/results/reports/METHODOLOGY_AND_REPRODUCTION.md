# Metodologia pomiarów i instrukcja odtworzenia eksperymentu

Dokumentacja odtwarzalności modułu `graph-processing-architecture-benchmark` (Eksperyment 04 w `infratwin-compute-lab`).

---

## 1. Środowisko i przypięte wersje zależności

- **System hosta:** Windows 11 (`10.0.26300`) + WSL2 (`6.18.58.1-microsoft-standard-WSL2`), 18 logicznych CPU, Docker Desktop `4.98.0`, Docker Engine `29.9.2`, Docker Compose `v5.6.1`, `.NET SDK 10.0.403`, Python host `.venv` `3.13.17`.
- **Przypięte obrazy kontenerowe (`scenarios/default_config.json`):**
  - `python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016` (obraz `infratwin-graph-bench-python:latest`: Python `3.12.16`, `numpy==2.2.4`, `matplotlib==3.10.1`, `pytest==8.3.5`, `hypothesis==6.130.12`, `PyYAML==6.0.4`, `fastapi==0.115.12`, `httpx==0.28.1`, `neo4j==5.28.1`)
  - `mcr.microsoft.com/dotnet/sdk:10.0` (obraz `infratwin-graph-bench-csharp:latest`: `Neo4j.Driver 5.28.1`, `MessagePack 3.1.3`, `Microsoft.Data.Sqlite 9.0.4`)
  - `neo4j:5.26-community@sha256:c5fd91e41d44858ea678813fd53f8e60602e771a7656c502385247ffbcb0aec0` (obraz `infratwin-graph-bench-neo4j:latest`)
  - `postgres:17-alpine@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b`
- **Konfiguracja scenariuszy benchmarkowych:** [scenarios/default_config.json](../../scenarios/default_config.json)
- **Deklaratywna konfiguracja analityczna (`GRAPH-BENCH-01-v1.0`):** [scenarios/analysis_config.json](../../scenarios/analysis_config.json)
- **Manifest SHA-256 wyników i wykresów:** [results/manifest.json](../manifest.json), [results/reports/charts/charts_manifest.json](charts/charts_manifest.json)

---

## 2. Izolacja i architektura warstwy analitycznej

1. **Izolacja Dockera:** Wszystkie kontenery uruchamiane są wyłącznie w projekcie `infratwin-graph-bench` na dedykowanych podsieciach `10.244.10.0/24` i `10.244.20.0/24`, bez publikowania portów hosta i bez ingerencji w inne projekty.
2. **Wspólny pakiet analityczny `analysis/`:** Walidacja braków danych (`None`/`NaN` bez zamiany na `0.0`), statystyka (mediana liniowa, bootstrap i.i.d. i blokowy, Cliff's Delta, przedziały Wilsona i Cloppera-Pearsona), macierz decyzyjna w pełnej precyzji `float64` z jawną obsługą remisów, analityczne OAT, front Pareto (11D, 4D makro, 2D), 5 scenariuszy Monte Carlo (`MC-01` do `MC-05`) oraz wizualizacja PNG+SVG są wydzielone od adaptera `benchmarks/exp04_adapter.py`.
3. **Regeneracja analizy bez ponownego uruchamiania benchmarków:** Walidacja danych surowych, symulacje Monte Carlo oraz generowanie wykresów PNG+SVG działają niezależnie na zapisanych plikach w `results/raw/` i `results/processed/`.

---

## 3. Instrukcja odtworzenia (PowerShell / Docker / Python)

Polecenia należy uruchamiać z katalogu `graph-processing-architecture-benchmark/`. Jeśli lokalna polityka PowerShell blokuje uruchamianie niepodpisanych skryptów `.ps1`, należy użyć `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 ...`.

### 3.1 Testy jednostkowe, walidacja danych i analiza na zapisanych wynikach

```powershell
# 1. Testy jednostkowe, orakli i spójności wykresów SVG/CSV/JSON (37 testów w Dockerze)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action unit-tests

# 2. Walidacja surowych danych pomiarowych (results/raw/)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action validate-data

# 3. Pełna regeneracja tabel CSV, JSON oraz 15 wykresów PNG+SVG
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action analyze

# 4. Niezależne przeliczenie Monte Carlo lub samych wykresów PNG+SVG
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action mc
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action charts
```

### 3.2 Pełne ponowne wykonanie benchmarku (Docker Desktop wymagany)

```powershell
# 1. Zbudowanie obrazów kontenerowych
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action init

# 2. Smoke test i kalibracja jądrowego tc/netem
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action smoke

# 3. 4-stronna walidacja live API przeciwko niezależnemu oraklowi
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action validate

# 4. Etap I oraz rozszerzony pomiar L (3584m), Neo4j 1536m (M/L) i kompaktowy CSR XL (1M/3M)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action stage1
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action extended-l-xl

# 5. Etapy II do VII oraz końcowa analiza (z obsługą checkpointów --resume)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action resume

# 6. Bezpieczne usunięcie wyłącznie zasobów projektu infratwin-graph-bench
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-benchmark.ps1 -Action teardown
```
