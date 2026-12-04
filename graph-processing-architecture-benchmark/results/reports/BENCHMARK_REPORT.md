# Comparative Evaluation of Local and Distributed Graph Processing Architectures with Periodic Graph Synchronization

**Moduł badawczy:** `graph-processing-architecture-benchmark` (Eksperyment 04 w `infratwin-compute-lab`)  
**Data badania:** `2026-12-04`  
**Konfiguracja analityczna:** `GRAPH-BENCH-01-v1.0` ([analysis_config.json](../../scenarios/analysis_config.json))  
**Metodologia zarejestrowana przed uruchomieniem:** [PRE_REGISTERED_METHODOLOGY.md](../../PRE_REGISTERED_METHODOLOGY.md)  
**Status walidacji:** 100% zgodności funkcjonalnej i semantycznej wszystkich 4 implementacji (`A`, `B`, `C`, `D`) z niezależnym oraklem referencyjnym (`14/14` testów `pytest` + 4-stronna walidacja live API + `23/23` deterministyczne testy pakietu `analysis/`)  
**Projekt decyzji architektonicznej (`Proposed`):** [ADR-GRAPH-PROCESSING-ARCHITECTURE.md](ADR-GRAPH-PROCESSING-ARCHITECTURE.md)  
**Instrukcja reprodukcji:** [METHODOLOGY_AND_REPRODUCTION.md](METHODOLOGY_AND_REPRODUCTION.md)

---

## 1. Streszczenie wykonawcze

Badanie porównuje empirycznie własne silniki grafowe w pamięci RAM oraz bazę `Neo4j 5.26-community` w Pythonie 3.12 i C#/.NET 10 w trybie lokalnym (`L01-L04`) oraz klient-serwer (`R01-R04`), wraz z ośmioma strategiami odświeżania po stronie serwera (`S01-S08`), siedmioma strategiami synchronizacji klienta (`C01-C07`), kontrolowanym kształtowaniem sieci jądrowym `tc/netem` (`0` do `200 ms` RTT, `10` do `1000 Mb/s`, `0` do `1%` strat pakietów) oraz obciążeniem wieloużytkownikowym (`1` do `100` klientów). Cała warstwa statystyczna, normalizacyjna i wrażliwościowa korzysta ze współdzielonego, niezależnego od eksperymentu pakietu `analysis/`.

### Główne ustalenia

1. **Usunięcie lokalnego Neo4j (H02, H03): potwierdzone jednoznacznie.** Lokalne Neo4j (`L03`/`L04`, heap `128-256m`) zużywa `413.8-472.7 MiB` RAM w spoczynku (wobec `28.7-43.7 MiB` dla silników natywnych, spadek o `90.8%-93.1%`), uruchamia się w `24.89-24.94 s` (wobec `2.90-3.41 s`), odzyskuje gotowość po restarcie w `26.15-31.76 s` (wobec `2.50-3.40 s`), zajmuje `546.1 MB` na dysku dla grafu `M` (wobec `0.87 MB` snapshotu binarnego lub `9.12 MB` SQLite WAL) oraz kończy pomiar `M` błędem pamięci (`FAILED`) w lokalnym limicie `256m`.
2. **Python vs C# lokalnie (H01): wyraźna zależność od skali i modelu pamięci.** Dla `XS`/`S` (100 do 1k węzłów) Python Native buduje graf szybciej (`21.44` vs `47.90 ms` na `S`) i osiąga porównywalne czasy zapytań (`0.0112` vs `0.0249 ms`). C# przejmuje przewagę obliczeniową od skali `M` (`Build M`: `226.59` vs `533.42 ms`, `2.35x`, `Filter M`: `1.701` vs `2.699 ms`, `1.59x`) oraz dominuje w kompaktowym CSR `XL` (`1M/3M` bez słowników JSON: `Build CSR` `107.09` vs `3161.98 ms`, `29.5x`, `shortest_path` `6.689` vs `50.246 ms`, `7.5x`). Na pełnym kontrakcie `L` (`100k/300k` w limicie `3584 MiB`) Python Native ukończył pomiar (`2026.8 MiB` `equiv`, `2199.5 MiB` `opt`), podczas gdy C# uległ OOM (`rc=139`).
3. **Zanikanie przewagi C# w sieci WAN i w Neo4j (H07, H08, H11):** Dla operacji `get_reverse_dependencies` względna redukcja opóźnienia E2E przez C# spada z `+28.32%` przy `5 ms` RTT do `+4.76%` przy `20 ms`, `+5.27%` przy `50 ms`, `-0.52%` (`Cliff's Delta = +0.080`, efekt pomijalny) przy `100 ms` oraz `+0.03%` (`Cliff's Delta = +0.100`, 95% CI obejmuje zero) przy `200 ms`. Dla pary Neo4j przy `50-200 ms` różnice mieszczą się w zakresie `-1.72%` do `+1.11%`. Przy obciążeniu wieloużytkownikowym (`c=25..100`) przepustowość LAN i WAN jest zbliżona (`96.8` vs `95.8 RPS` w LAN `c=25`, `71.39` vs `71.45 RPS` w WAN `50 ms`), natomiast C# trwale redukuje koszt CPU serwera o `38.0%-41.2%` na 1 000 żądań (`826.1` vs `1333.3 ms/1k` w WAN `c=25`) kosztem ok. `2x` wyższego zużycia RAM.
4. **Lokalny cache klienta i synchronizacja delta (H09):** Pod `50 ms` WAN strategia `C05` skraca medianę zapytania z `52.90 ms` (`C02`) do `0.018 ms`, zmniejsza łączny transfer w 5 cyklach o `82.0%` (`1047` vs `5810 KiB`) i osiąga próg zwrotu już przy `>= 4` zapytaniach na załadowanie grafu.
5. **Macierz wielokryterialna, Pareto, OAT i Monte Carlo:** Architektura `ARCH-I` zajmuje 1. miejsce w rankingu bazowym (`4.5175` wobec `ARCH-A 3.8416`, `ARCH-H 3.6624` i `ARCH-B 3.4878`), we wszystkich 6 profilach decyzyjnych i wszystkich 3 metodach normalizacji (`log_minmax`, `linear_minmax`, `rank`). W symulacji Monte Carlo `ARCH-I` wygrywa `100.00%` losowań `MC-03 ±25%` i `99.32%` w szerokim modelu Dirichleta `MC-03 Dir(25)` (wobec `0.46%` dla `ARCH-B` i `0.22%` dla `ARCH-A`). Najbliższy analityczny punkt zmiany zwycięzcy w OAT wypada dla kryterium `freshness` przy wadze `30.32%` (`ARCH-I -> ARCH-B`). W pełnej przestrzeni 11 kryteriów wszystkie 9 architektur jest niezdominowanych (Pareto-optymalnych), natomiast w 4 makrocelach na froncie Pareto pozostają wyłącznie `ARCH-I`, `ARCH-A` i `ARCH-B`.

---

## 2. Weryfikacja hipotez badawczych (H01 do H11)

| ID | Hipoteza | Werdykt | Kluczowy dowód empiryczny |
|---|---|---|---|
| **H01** | C# zapewnia większą wydajność własnych algorytmów grafowych niż Python. | **CZĘŚCIOWO POTWIERDZONA** | Python szybszy na `XS`/`S` (`Build S`: `21.44` vs `47.90 ms`). C# szybszy na `M` (`Build M`: `226.59` vs `533.42 ms`, `2.35x`, `Filter M`: `1.701` vs `2.699 ms`) i w kompaktowym CSR `XL` (`Build`: `107.09` vs `3161.98 ms`, `29.5x`). Na pełnym `L` (`3584 MiB`) C# OOM, Python OK (`2026.8 MiB`). |
| **H02** | Lokalne algorytmy w RAM mogą zastąpić Neo4j bez istotnej utraty funkcjonalności. | **POTWIERDZONA** | `100%` zgodności z oraklem (`14/14` pytest + 4-stronna walidacja live API) oraz trwałość `D1`/`D2` (snapshot binarny `0.87 MB`, SQLite WAL `9.12 MB`, odbudowa z PG `713.0 ms`). Jedyną nieodtwarzaną funkcją jest ad-hoc Cypher. |
| **H03** | Rezygnacja z lokalnego Neo4j ogranicza zasoby, czas uruchamiania i złożoność. | **POTWIERDZONA** | Idle RAM: `43.72 MiB` (`L01`) / `28.71 MiB` (`L02`) vs `472.72` / `413.75 MiB` (`L03`/`L04`). Cold ready: `2.90-3.41 s` vs `24.89-24.94 s`. Recovery: `2.50-3.40 s` vs `26.15-31.76 s`. Dysk `M`: `0.87-9.12 MB` vs `546.1 MB`. |
| **H04** | Neo4j może zapewniać przewagę w środowisku wieloużytkownikowym dzięki współdzieleniu i trwałości. | **CZĘŚCIOWO POTWIERDZONA** | Eliminuje liniową duplikację RAM wieloprocesowego Pythona (`1w=73.94 MiB`, `2w=148.63 MiB`, `4w=300.44 MiB`, `4.06x`), lecz dla 25 grafów `S` zużywa `715.4-889.7 MiB` (vs `150.3-308.3 MiB` native) i osiąga `1.59-21.88 RPS` w `full_graph_10c` (vs `65.06-68.94 RPS` native). |
| **H05** | Okresowe aktualizowanie grafu ogranicza całkowity koszt udostępniania. | **POTWIERDZONA** | Dla pojedynczego klienta `S01` on-demand wymaga `83.22 ms` (`63 750 ms` CPU na 1k zapytań) wobec `4.15 ms` dla współdzielonego grafu (`1 374 ms` CPU/1k w `S02`). Próg opłacalności występuje od `>= 2` zapytań na mutację. |
| **H06** | Aktualizacja przyrostowa może być korzystniejsza od pełnej przebudowy. | **POTWIERDZONA** | Aktualizacja przyrostowa `S04` pozostała szybsza od pełnej przebudowy `S03` w całym badanym zakresie zmian `0-50%` zarówno dla Native (`25.2-41.0` vs `47.7-98.6 ms`), jak i dla Neo4j (`27.8-128.6` vs `296.1-574.9 ms` topologia, `48.8-276.2` vs `331.7-804.5 ms` właściwości). |
| **H07** | Wzrost opóźnienia sieciowego zmniejsza względną przewagę C# nad Pythonem. | **POTWIERDZONA** | Native `get_reverse_dependencies`: spadek redukcji E2E z `+28.32%` (`5 ms`) do `+5.27%` (`50 ms`), `-0.52%` (`100 ms`, `Cliff=+0.080`) i `+0.03%` (`200 ms`, `Cliff=+0.100`, 95% CI obejmuje zero). |
| **H08** | W przypadku Neo4j wybór języka backendu ma niewielkie znaczenie dla czasu zapytań. | **CZĘŚCIOWO POTWIERDZONA** | Przy `50-200 ms` RTT różnice `R03` vs `R04` na zapytaniach mieszczą się w zakresie `-1.72%` do `+1.11%` (`50 ms`: `63.35` vs `64.44 ms`, `100 ms`: `113.15` vs `112.55 ms`). Wyjątkiem jest masowy odczyt `full_graph_10c` (`21.88` vs `1.59 RPS` na korzyść C#). |
| **H09** | Lokalny cache grafu i synchronizacja różnicowa ograniczają wpływ opóźnień sieciowych. | **POTWIERDZONA** | Pod `50 ms` WAN `C05` redukuje medianę zapytania z `52.90 ms` (`C02`) do `0.018 ms` i zmniejsza transfer o `82.0%` (`1047` vs `5810 KiB`), z progiem zwrotu `>= 4` zapytania na załadowanie grafu. |
| **H10** | Architektura heterogeniczna może być efektywniejsza od jednolitego stosu. | **ODRZUCONA (`ARCH-E`/`ARCH-G`), WARUNKOWA (`ARCH-H`)** | Jednolite `ARCH-I` (`4.5175`) i `ARCH-A` (`3.8416`) wyprzedzają warianty heterogeniczne (`ARCH-H 3.6624`, `ARCH-F 3.0721`, `ARCH-E 2.6050`). `ARCH-H` wygrywa w OAT dopiero przy wadze `durability > 71.00%` lub przy twardym wymogu serwerowego Cypher. |
| **H11** | C# może poprawiać przepustowość i zasoby serwera nawet przy pomijalnym wpływie na czas odpowiedzi użytkownika. | **CZĘŚCIOWO POTWIERDZONA** | Potwierdzona dla **CPU serwera** (`-38.0%` w WAN `c=25`: `826.1` vs `1333.3 ms/1k`, `-41.2%` w WAN `c=50`: `883.4` vs `1503.1 ms/1k`, podobnie `-47.7%` dla Neo4j). Niepotwierdzona dla **RAM serwera** (`308.3` vs `150.3 MiB` dla 25 grafów) oraz **RPS przy `c=25..100`**, gdzie `R01` i `R02` osiągają zbliżone wartości (`96.8` vs `95.8` LAN, `71.39` vs `71.45` WAN). |

---

## 3. Wyniki empiryczne (Etapy I do VII)

### 3.1 Etap I i II: Wydajność lokalna, zasoby spoczynkowe i trwałość

Pomiary w tabeli przedstawiają mediany liniowe dla toru `equiv`. Przypadki przekroczenia limitu pamięci lub czasu oznaczono jawnie jako `FAILED` / `N/A`, bez podstawiania wartości zerowych.

| Rozmiar | Wariant | Status | Build (ms) | RevDeps (ms) | ShortestPath (ms) | Filter (ms) | Cycles (ms) | Peak RSS (MiB) |
|---|---|---|---:|---:|---:|---:|---:|---:|
| **XS** (100/300) | `L01` Py Native | OK | `2.78` | `0.0127` | `0.001` | `0.008` | `0.17` | `28.9` |
| **XS** | `L02` C# Native | OK | `3.41` | `0.0301` | `0.001` | `0.005` | `0.20` | `83.8` |
| **XS** | `L03` Py+Neo4j | OK | `418.43` | `13.5759` | `11.093` | `14.844` | `28.92` | `69.3` (+JVM) |
| **XS** | `L04` C#+Neo4j | OK | `393.32` | `8.6829` | `9.219` | `13.042` | `13.31` | `114.1` (+JVM) |
| **S** (1k/3k) | `L01` Py Native | OK | `21.44` | `0.0112` | `0.065` | `0.089` | `1.90` | `52.3` |
| **S** | `L02` C# Native | OK | `47.90` | `0.0249` | `0.096` | `0.081` | `3.63` | `203.7` |
| **S** | `L03` Py+Neo4j | OK | `1012.86` | `10.9496` | `9.518` | `21.816` | `158.82` | `83.0` (+JVM) |
| **S** | `L04` C#+Neo4j | OK | `1212.20` | `12.8887` | `8.863` | `18.832` | `77.37` | `182.5` (+JVM) |
| **M** (10k/30k) | `L01` Py Native | OK | `533.42` | `0.0048` | `5.689` | `2.699` | `58.19` | `301.5` |
| **M** | `L02` C# Native | OK | **`226.59`** | `0.0040` | **`3.560`** | **`1.701`** | `64.55` | `646.5` |
| **M** | `L03`/`L04` Local Neo4j (`256m`) | `FAILED` | N/A | N/A | N/A | N/A | N/A | OOM `256m` heap |
| **M** | `L03` Py+Neo4j (`1536m` heap) | OK | `4480.98` | `7.6822` | `5.551` | `30.582` | `607.86` | `176.9` (+1.5G JVM) |
| **M** | `L04` C#+Neo4j (`1536m` heap) | OK | `2320.11` | `5.1325` | `5.739` | `33.304` | `157.09` | `724.6` (+1.5G JVM) |
| **L** (100k/300k, `3584m`) | `L01` Py Native (`equiv`) | OK | `5657.03` | `0.0012` | `22.355` | `45.813` | `1359.45` | `2026.8` |
| **L** | `L02` C# Native (`3584m`) | `FAILED` | N/A | N/A | N/A | N/A | N/A | OOM (`rc=139`) |
| **L** | `L03`/`L04` Neo4j (`1536m`) | `FAILED` | N/A | N/A | N/A | N/A | N/A | TX pool OOM / OOM |
| **XL CSR** (1M/3M) | `python-compact-csr` | OK | `3161.98` | `0.138` (d=4) | `50.246` | N/A | N/A | `97.6` |
| **XL CSR** (1M/3M) | `csharp-compact-csr` | OK | **`107.09`** | `1.812` (d=4) | **`6.689`** | N/A | N/A | `117.6` |

**Zasoby spoczynkowe i uruchamianie (Etap I):**
- `L01` Python Native: `43.72 MiB` idle RAM, `3.411 s` cold ready, `3.399 s` restart recovery.
- `L02` C# Native: `28.71 MiB` idle RAM, `2.895 s` cold ready, `2.496 s` restart recovery.
- `L03` Python + Neo4j: `472.72 MiB` idle RAM, `24.890 s` cold ready, `31.756 s` restart recovery.
- `L04` C# + Neo4j: `413.75 MiB` idle RAM, `24.942 s` cold ready, `26.149 s` restart recovery.

**Trwałość na grafie `M` (Etap II, 100% zgodności `state_hash`):**
- Python Native: JSON (`108.2` zapis / `882.5 ms` odczyt, `9.98 MB`), binarny `msgpack+zlib` (`102.7` / `896.4 ms`, `0.87 MB`), SQLite WAL (`263.9` / `681.1 ms`, `9.12 MB`).
- C# Native: JSON (`119.3` / `514.1 ms`, `9.98 MB`), binarny (`196.3` / `565.3 ms`, `1.11 MB`), SQLite WAL (`413.8` / `431.7 ms`, `9.12 MB`).
- Odbudowa z PostgreSQL 17: `208.7 ms` zapis, `713.0 ms` odczyt do RAM, `15.23 MB` relacji.
- Lokalne Neo4j (`M`): `546.1 MB` dysku, `590.0 MiB` RAM kontenera, `22.01 s` recovery po restarcie.

![Python Native vs C# Native wg rozmiaru](charts/01_python_vs_csharp_by_size.png)
![Native RAM vs Neo4j wg rozmiaru](charts/02_native_vs_neo4j_by_size.png)
![Zasoby lokalne i czas startu](charts/07_local_resources_and_startup.png)
![Rozkłady empiryczne operacji z jawnym oznaczeniem N/A](charts/08_empirical_distributions.png)

### 3.2 Etapy III, IV i V: Pamięć serwerowa, odświeżanie i synchronizacja klienta

- **Skalowanie RAM dla 25 równoczesnych grafów `S` (Etap III):** `R01 150.3 MiB`, `R02 308.3 MiB`, `R03 715.4 MiB`, `R04 889.7 MiB`.
- **Duplikacja RAM wielu procesów `uvicorn` (Etap III, graf `M` w Pythonie):** `1` worker `73.94 MiB`, `2` workery `148.63 MiB`, `4` workery `300.44 MiB` (`4.06x`), co uzasadnia wydzielenie jednego procesu grafowego w pamięci RAM zamiast powielania kopii w wielu workerach HTTP.
- **Odświeżanie przyrostowe `S04` vs pełna przebudowa `S03` (Etap IV, `0-50%` zmian):** `S04` utrzymuje przewagę w całym badanym zakresie dla Native (`25.2-41.0 ms` vs `47.7-98.6 ms`) oraz Neo4j (`27.8-128.6 ms` vs `296.1-574.9 ms` dla topologii i `48.8-276.2 ms` vs `331.7-804.5 ms` dla właściwości). Czas propagacji zdarzeniowej `S05`: `R02 19.12 ms`, `R01 53.94 ms`, `R04 100.09 ms`, `R03 125.27 ms`.
- **Synchronizacja klienta pod `50 ms` WAN (Etap V):** `C05` (lokalny cache + delta) obniża medianę zapytania z `52.90 ms` (`C02`) do `0.018 ms` oraz transfer z `5810 KiB` (`C01`) do `1047 KiB` (`-82.0%`), z opóźnieniem odświeżenia delty `69.49 ms` i progiem zwrotu `>= 4` zapytania. Tryb hybrydowy `C07` (80% zapytań lokalnie, 20% autorytatywnie zdalnie) osiąga medianę `0.319 ms`.

![Skalowanie RAM serwera i duplikacja procesów](charts/05_ram_multi_graph_and_processes.png)
![Koszty odświeżania, churn S03 vs S04 oraz synchronizacja delta C01 vs C05](charts/06_refresh_and_sync_tradeoffs.png)

### 3.3 Etapy VI i VII: Kontrolowany `tc/netem` (Bootstrap 95% CI + Cliff's Delta) oraz obciążenie

**Niezależny wpływ RTT (`get_reverse_dependencies`, rozmiar `S`, mediana liniowa, `n=10`, 3 żądania rozgrzewki):**

| RTT (ms) | `R01` Py (ms) | `R02` C# (ms) | Redukcja Native (%) [95% CI] | Cliff's Delta Native | `R03` Py+Neo4j (ms) | `R04` C#+Neo4j (ms) | Redukcja Neo4j (%) | Cliff's Delta Neo4j |
|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `0` | `3.66` | `3.87` | `-5.68%` `[-53.0, +5.5]` | `-0.380` (medium) | `21.27` | `16.62` | `+21.82%` | `+0.540` (large) |
| `1` | `5.35` | `6.79` | `-26.83%` `[-41.0, -0.5]` | `-0.700` (large) | `14.11` | `14.55` | `-3.15%` | `-0.100` (negligible) |
| `5` | `14.37` | `10.30` | `+28.32%` `[+14.5, +35.4]` | `+0.880` (large) | `16.17` | `17.35` | `-7.28%` | `-0.380` (medium) |
| `10` | `17.26` | `16.16` | `+6.38%` `[-6.4, +17.3]` | `+0.360` (medium) | `23.01` | `21.62` | `+6.03%` | `+0.460` (medium) |
| `20` | `26.65` | `25.38` | `+4.76%` `[+2.6, +7.1]` | `+0.840` (large) | `43.07` | `33.23` | `+22.85%` | `+1.000` (large) |
| `50` | `59.94` | `56.78` | `+5.27%` `[+2.5, +8.8]` | `+0.940` (large) | `63.35` | `64.44` | `-1.72%` | `-0.320` (small) |
| `100` | `108.10` | `108.67` | `-0.52%` `[-1.5, +2.1]` | `+0.080` (negligible) | `113.15` | `112.55` | `+0.53%` | `+0.400` (medium) |
| `200` | `207.25` | `207.19` | `+0.03%` `[-0.9, +1.0]` | `+0.100` (negligible) | `213.31` | `210.95` | `+1.11%` | `+0.720` (large) |

Dodatkowe opóźnienie łącza `backend <-> Neo4j` równe `10 ms` w architekturze 3-warstwowej zwiększa czas odpowiedzi o `+27.8` do `+42.6 ms` (`R03`: `64.0 -> 91.8 ms`, `R04`: `61.7 -> 104.3 ms`) przez wielokrotne rundy Bolt.

**Obciążenie wieloużytkownikowe (Etap VII, `0.0%` błędów we wszystkich wariantach):**
- Open-loop `50 RPS` (`p95`): `R02 11.15 ms`, `R01 13.34 ms`, `R03 28.66 ms`, `R04 29.60 ms`.
- LAN `c=1 / c=25 / c=100`: `R01 164.9 / 96.8 / 61.6 RPS`, `R02 194.7 / 95.8 / 61.6 RPS`, `R03 23.4 / 73.3 / 51.3 RPS`, `R04 19.0 / 65.0 / 55.6 RPS`.
- Odczyt pełnego grafu `full_graph_10c`: `R01 68.94 RPS`, `R02 65.06 RPS`, `R04 21.88 RPS`, `R03 1.59 RPS`.
- WAN `50 ms`, `c=25` (`RPS / CPU ms na 1k żądań`): `R01 71.39 / 1333.3`, `R02 71.45 / 826.1` (`-38.0%` CPU), `R03 60.95 / 4802.4`, `R04 62.60 / 2513.3` (`-47.7%` CPU).

![Przedziały ufności Bootstrap i Cliff's Delta w funkcji RTT](charts/03_csharp_vs_python_by_rtt_and_cliffs_delta.png)
![Przepustowość i p95 w funkcji liczby klientów](charts/04_latency_and_rps_by_clients.png)

---

## 4. Macierz decyzyjna, wrażliwość (MC-01 do MC-05, OAT) i front Pareto

Wszystkie kryteria mierzalne (`local_perf`, `remote_perf`, `client_res`, `server_res`, `freshness`) oraz modelowane (`scalability`) wyprowadzono bezpośrednio z surowych plików JSON bez przedwczesnego zaokrąglania, rozdzielając je jawnie od kryteriów rubrykowych (`durability`, `reliability`) oraz eksperckich (`deploy_cx`, `maint_cx`, `migration_cost`).

### 4.1 Ranking bazowy, Pareto i udział w zwycięstwach Monte Carlo

| Pozycja | Architektura | Wynik bazowy | Pareto 11D | Pareto 4D makro | Pareto 2D | `MC-03 ±25%` (%) | `MC-03 Dir(25)` (%) | `MC-01 Dir(10)` (%) |
|---:|---|---:|---|---|---|---:|---:|---:|
| 1 | **`ARCH-I`** | **`4.5175`** | Tak | **Tak** | **Tak** | `100.00` | `99.32` | `95.16` |
| 2 | **`ARCH-A`** | `3.8416` | Tak | **Tak** | **Tak** | `0.00` | `0.22` | `1.84` |
| 3 | `ARCH-H` | `3.6624` | Tak | Nie | Nie | `0.00` | `0.00` | `0.02` |
| 4 | **`ARCH-B`** | `3.4878` | Tak | **Tak** | Nie | `0.00` | `0.46` | `2.98` |
| 5 | `ARCH-F` | `3.0721` | Tak | Nie | Nie | `0.00` | `0.00` | `0.00` |
| 6 | `ARCH-G` | `2.6675` | Tak | Nie | Nie | `0.00` | `0.00` | `0.00` |
| 7 | `ARCH-E` | `2.6050` | Tak | Nie | Nie | `0.00` | `0.00` | `0.00` |
| 8 | `ARCH-C` | `2.2134` | Tak | Nie | Nie | `0.00` | `0.00` | `0.00` |
| 9 | `ARCH-D` | `2.0764` | Tak | Nie | Nie | `0.00` | `0.00` | `0.00` |

### 4.2 Zbieżność Monte Carlo, profile decyzyjne, normalizacja i OAT

- **Dobór liczby iteracji na podstawie zbieżności (`1 000` do `50 000`, 5 niezależnych seedów):** Dla `MC-01 Dir(25)` kryteria zbieżności (`max MCSE <= 0.50 pp`, `max |delta| <= 0.50 pp`) spełniono przy `N = 5 000` (`ARCH-I = 99.56%`, 95% Wilson CI `[99.33%, 99.71%]`, `max MCSE = 0.094 pp`, rozrzut międzysieedowy `0.200 pp`). Przedziały ufności częstości zwycięstw opisują wyłącznie błąd symulacji przy przyjętym modelu niepewności, a nie obiektywne prawdopodobieństwo przewagi w środowisku produkcyjnym.
- **Scenariusze `MC-01` do `MC-05`:** W `MC-01` (wyłącznie wagi `±10%` do `±50%`), `MC-02` (niepewność kryteriów eksperckich/rubrykowych), `MC-04` (propagacja empirycznego bootstrapu pomiarów bez podwójnego modelowania) oraz `MC-03 ±25%`/`±50%` architektura `ARCH-I` wygrywa `100.00%` losowań (`0.00%` remisów, mediana oceny `4.5081`, przedział `[p05, p95] = [4.4304, 4.5847]`). Przy szerokim rozkładzie Dirichleta (`MC-03 Dir(25)`) stabilność dokładnej kolejności pierwszej trójki wynosi `43.46%` (`ARCH-B` wygrywa `0.46%`, `ARCH-A` `0.22%`).
- **6 profili decyzyjnych i 3 metody normalizacji:** `ARCH-I` wygrywa we wszystkich 6 profilach (przewaga nad 2. miejscem od `+0.2830` w `Local-First Desktop` do `+1.0306` w `Enterprise Multi-User Server`) oraz w `log_minmax` (`+0.6759`), `linear_minmax` (`+0.5829`) i `rank` (`+0.2140`, gdzie `ARCH-B` awansuje na 3. miejsce przed `ARCH-H`).
- **Dokładne punkty crossover OAT (7 przecięć na przestrzeni `[0%, 100%]`):** `freshness @30.32%` (`ARCH-I -> ARCH-B`), `local_perf @68.36%` (`ARCH-I -> ARCH-B`), `durability @71.00%` (`ARCH-I -> ARCH-H`), `maint_cx @71.41%` (`ARCH-I -> ARCH-A`), `migration_cost @78.54%` (`ARCH-I -> ARCH-A`) oraz `@81.46%` (`ARCH-A -> ARCH-C`), `deploy_cx @88.01%` (`ARCH-I -> ARCH-A`).
- **Korelacje między kryteriami (ograniczenie macierzy):** Cztery pary kryteriów wykazują silną współliniowość (`|r| >= 0.85`): `remote_perf <-> scalability` (`r = 0.992`), `client_res <-> deploy_cx` (`r = 0.909`), `reliability <-> maint_cx` (`r = 0.908`) oraz `server_res <-> reliability` (`r = 0.892`). Jest to naturalna cecha badanych architektur (brak JVM/Neo4j i obecność cache klienta poprawiają jednocześnie kilka wymiarów), jednak wymaga ostrożności przy interpretacji samej różnicy punktowej.

![Zbieżność Monte Carlo](charts/09_mc_convergence.png)
![Rozkład pozycji rankingowych](charts/10_rank_distribution.png)
![Rozkład ocen końcowych](charts/11_score_distributions.png)
![Heatmapa stabilności rankingu](charts/12_ranking_stability_heatmap.png)
![Analiza OAT i dokładne punkty crossover](charts/13_oat_sensitivity_crossovers.png)
![Porównanie modeli niepewności](charts/14_uncertainty_models_comparison.png)
![Front Pareto: 2D vs 4D makro vs 11D](charts/15_pareto_frontier.png)

Pełne zbiory danych, tabele CSV i manifest SHA-256 znajdują się w [results/processed/](../processed/) oraz [results/manifest.json](../manifest.json).
