# Metodologia pomiarów i instrukcja odtworzenia eksperymentów

Dokumentacja odtwarzalności modułu `graph-processing-architecture-benchmark` (Sekcja 26).

---

## 1. Środowisko i przypięte wersje zależności

- **System hosta:** Windows 11 + WSL2 (`6.18.58.1-microsoft-standard-WSL2`), 18 logicznych CPU (Intel64 Family 6 Model 170), `15.43 GiB` RAM fizycznej, Docker Engine `29.9.2`, Docker Compose `v5.6.1`, Docker VM `7.47 GiB` RAM.
- **Przypięte obrazy kontenerowe (`scenarios/default_config.json`):**
  - `python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016`
  - `mcr.microsoft.com/dotnet/sdk:10.0` (`.NET SDK 10.0.404`)
  - `neo4j:5.26-community@sha256:c5fd91e41d44858ea678813fd53f8e60602e771a7656c502385247ffbcb0aec0` (z dodanym `iproute2`/`iputils-ping` wyłącznie dla administracyjnego `tc/netem`, uruchamiany jako standardowy użytkownik `neo4j`)
  - `postgres:17-alpine@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b`
- **Przypięte pakiety Python (`infrastructure/requirements.txt`):** `fastapi==0.115.12`, `uvicorn==0.34.0`, `httpx==0.28.1`, `neo4j==5.28.1`, `pydantic==2.11.3`, `orjson==3.10.16`, `msgpack==1.1.0`, `psutil==7.0.0`, `numpy==2.2.4`, `matplotlib==3.10.1`, `pytest==8.3.5`, `hypothesis==6.130.12`, `psycopg==3.2.6`.
- **Przypięte pakiety .NET (`implementations/csharp-native/GraphBench.csproj`):** `Neo4j.Driver 5.28.1`, `MessagePack 3.1.3`, `Microsoft.Data.Sqlite 9.0.4`.
- **Wspólny seed deterministyczny:** `20261204` (`SplitMix64 + Xoshiro256**`).

---

## 2. Gwarancje metodologiczne i izolacja

1. **Izolacja Dockera:** Wszystkie kontenery uruchamiane są wyłącznie pod projektem `infratwin-graph-bench` na dedykowanych podsieciach `10.244.10.0/24` (`client_net`) i `10.244.20.0/24` (`db_net`), bez publikowania portów na hoście i bez ingerencji w inne projekty użytkownika.
2. **Wspólny kontrakt Cypher:** Oba warianty Neo4j (`C` i `D`) ładują identyczne zapytania Cypher 5, ograniczenia integralności, indeksy, rozmiar paczki (`batch_size=2000`) oraz pulę połączeń (`pool_size=50`) z jednego pliku [cypher_queries.json](../../contracts/cypher_queries.json).
3. **Rozdzielenie faz i klas trwałości:** Osobno mierzono `cold start` i `warm start`, osobno warianty `equiv` i `opt`, osobno czysty silnik i loopback API, a każda strategia trwałości oznaczona jest klasą `D0` (RAM), `D1` (atomic snapshot), `D2` (lokalny SQLite WAL / PostgreSQL ACID) lub `D3` (Neo4j ACID).
4. **Rzeczywista emulacja sieci w jądrze Linux:** Zamiast `sleep()` w kodzie aplikacji zastosowano jądrowe `tc qdisc replace ... root netem` nakładane symetrycznie (`RTT / 2` na wyjściu obu końców łącza) oraz niezależnie na łącza `client <-> backend` i `backend <-> neo4j`, z weryfikacją rzeczywistego RTT i przepustowości przed pomiarem.
5. **Statystyka:** Mediana (`P50`), `P95`, `P99`, średnia, odchylenie standardowe, `CV%`, flagowanie outlierów Tukeya (`1.5xIQR` bez ich usuwania) oraz 2000-próbkowe bootstrapowe przedziały ufności 95% CI.

---

## 3. Instrukcja odtworzenia eksperymentów (PowerShell)

Wszystkie polecenia należy uruchamiać z katalogu `graph-processing-architecture-benchmark/` przy włączonym Docker Desktop:

```powershell
# 1. Zbudowanie dedykowanych obrazów (Python, Neo4j, C#/.NET 10)
.\scripts\run-benchmark.ps1 -Action init

# 2. Wygenerowanie deterministycznych datasetów i manifestu SHA-256
.\scripts\run-benchmark.ps1 -Action datasets

# 3. Smoke test i weryfikacja jądrowego tc/netem
.\scripts\run-benchmark.ps1 -Action smoke

# 4. Pełna walidacja poprawności (pytest + 4-stronna zgodność live z niezależnym oraklem)
.\scripts\run-benchmark.ps1 -Action validate

# 5. Wykonanie wybranego etapu (stage1..stage7) lub całego badania
.\scripts\run-benchmark.ps1 -Action stage1
.\scripts\run-benchmark.ps1 -Action stage2
.\scripts\run-benchmark.ps1 -Action stage3
.\scripts\run-benchmark.ps1 -Action stage4
.\scripts\run-benchmark.ps1 -Action stage5
.\scripts\run-benchmark.ps1 -Action stage6
.\scripts\run-benchmark.ps1 -Action stage7

# Skrócony / standardowy / rozszerzony przebieg całego laboratorium
.\scripts\run-benchmark.ps1 -Action short
.\scripts\run-benchmark.ps1 -Action standard
.\scripts\run-benchmark.ps1 -Action extended

# Wznowienie przerwanego badania od ostatniego checkpointu (results/raw/checkpoint.json)
.\scripts\run-benchmark.ps1 -Action resume

# Przetworzenie surowych wyników, eksport CSV i wygenerowanie wszystkich 12 wykresów PNG
.\scripts\run-benchmark.ps1 -Action analyze

# Rozszerzony pomiar skali L (100k/300k @ 3584 MiB), Neo4j 1536m heap (M/L) oraz kompaktowy CSR XL (1M/3M)
python .\benchmarks\run_extended_L_and_XL.py

# Bezpieczne zatrzymanie i usunięcie wyłącznie zasobów projektu infratwin-graph-bench
.\scripts\teardown.ps1
```

---

## 4. Konfiguracja bez edycji kodu

Parametry rozmiarów, topologii, gęstości, profili właściwości, interwałów odświeżania, intensywności zmian, profili sieciowych RTT/BW/Loss oraz trybów `short`/`standard`/`extended` można modyfikować w pliku [scenarios/default_config.json](../../scenarios/default_config.json).
