# Comparative Evaluation of Local and Distributed Graph Processing Architectures with Periodic Graph Synchronization

**Moduł badawczy:** `graph-processing-architecture-benchmark` (Eksperyment 04 w `infratwin-compute-lab`)  
**Data pomiarów:** 2026-12-04  
**Status walidacji:** 100% zgodności funkcjonalnej i semantycznej wszystkich 4 implementacji (`A`, `B`, `C`, `D`) z niezależnym oraklem referencyjnym (`14/14` testów `pytest` + pełna 4-stronna walidacja live API, CRUD, reguł, delta sync i SSE push)  
**Zamrożona metodologia:** [PRE_REGISTERED_METHODOLOGY.md](../../PRE_REGISTERED_METHODOLOGY.md)  
**Projekt ADR (`Proposed`):** [ADR-GRAPH-PROCESSING-ARCHITECTURE.md](ADR-GRAPH-PROCESSING-ARCHITECTURE.md)  

---

## 1. Streszczenie wykonawcze i bezpośrednie odpowiedzi na pytania badawcze

Badanie empirycznie porównało cztery pełnoprawne implementacje grafowe w kontrolowanym, izolowanym środowisku kontenerowym Linux (`Docker Engine 29.9.2`, WSL2 `6.18.58.1`, jądrowe `tc/netem`, równe limity cgroups CPU/RAM):

- **A (`L01`/`R01`):** Python 3.12 Native (graf w RAM, indeksy węzłów, listy sąsiedztwa out/in, wariant `equiv` i `opt` CSR/`orjson`, snapshot JSON/MessagePack+ZLib + lokalny SQLite WAL, FastAPI).
- **B (`L02`/`R02`):** C# / .NET 10 Native (funkcjonalny odpowiednik A, wariant `equiv` i `opt` CSR, snapshot JSON/MessagePack+ZLib + lokalny SQLite WAL, ASP.NET Core Minimal API).
- **C (`L03`/`R03`):** Python 3.12 + Neo4j 5.26-community (oficjalny sterownik `neo4j`, wspólny kontrakt Cypher, batch `UNWIND 2000`, pool `50`, FastAPI).
- **D (`L04`/`R04`):** C# / .NET 10 + Neo4j 5.26-community (oficjalny sterownik `Neo4j.Driver`, identyczny kontrakt Cypher, batch `2000`, pool `50`, ASP.NET Core).

### Odpowiedzi na 12 kluczowych pytań decyzyjnych (Sekcje 1 i 27)

1. **Czy usunięcie Neo4j z lokalnej wersji InfraTwin Studio jest uzasadnione?**  
   **Tak, jednoznacznie.** Lokalne Neo4j (`L03`/`L04` z profilem `128-256m` heap z `infratwin-studio/compose.local.yaml`) zużywa `403-450 MiB` RAM w stanie bezczynności (wobec `28.8-40.4 MiB` dla silników natywnych, czyli `11-14x` więcej), uruchamia się w `13.4-13.9 s` i odzyskuje gotowość po restarcie w `18.5-20.9 s` (wobec `1.7-2.8 s`), zajmuje `541-546 MB` na dysku (wobec `0.87 MB` snapshotu binarnego lub `9.1 MB` SQLite WAL dla grafu `M` 10k/30k) oraz przekroczyło limit pamięci lokalnego heapu `256m` już dla grafu `M` (10k węzłów / 30k krawędzi). Lokalne silniki natywne z SQLite WAL / snapshotami lub odbudową z PostgreSQL spełniają 100% kontraktu zapytań InfraTwin Studio bez JVM i osobnego demona bazodanowego.
2. **Czy Python jest wystarczający do lokalnego przetwarzania grafów?**  
   **Tak, z bardzo dużym zapasem dla skali InfraTwin Studio.** Obecny limit modelu InfraTwin Studio wynosi `2 000` komponentów i `10 000` relacji (pomiędzy `S` i `M`). Python Native na grafie `S` (1k/3k) buduje graf w `18.5 ms`, wykonuje zapytania odwrotnych zależności (blast radius) w `0.011 ms`, najkrótszą ścieżkę w `0.061 ms` i detekcję cykli w `1.72 ms`. Nawet przy 5x większym grafie `M` (10k/30k) czasy zapytań wynoszą `0.004-4.5 ms`, a przy skali `L` (100k/300k w rozszerzonym limicie `3584 MiB`) Python Native ukończył pełny kontrakt (`equiv`: `peak_rss = 2027.5 MiB`, `opt`: `2199.2 MiB`), podczas gdy wariant C# z generycznymi słownikami właściwości przekroczył nawet `3584 MiB` (OOM `rc=139`).
3. **Czy C# zapewnia lokalnie korzyści uzasadniające jego zastosowanie?**  
   **Nie dla obecnej skali InfraTwin Studio (`<= 10k` węzłów).** Na grafach `XS` i `S` (100-1k węzłów) Python Native jest równy lub szybszy (`build S`: `18.5 ms` vs `28.6 ms`). C# wyprzedza Pythona obliczeniowo dopiero od rozmiaru `M` (10k/30k): `1.89x` szybciej buduje graf (`168.2` vs `318.7 ms`), `3.85x` szybciej filtruje (`0.54` vs `2.08 ms`) i `2.05x` szybciej wyznacza relacje z reguł (`425.5` vs `872.7 ms`), a w kompaktowym teście topologicznym `XL` (1M/3M w CSR bez słowników JSON) buduje CSR `12.4x` szybciej (`232.7` vs `2883.4 ms`) i wyszukuje głęboką najkrótszą ścieżkę `5.1x` szybciej (`9.60` vs `48.67 ms`). Dla pełnego kontraktu z bogatymi właściwościami JSON odbywa się to jednak kosztem `2.15x` większego szczytu RAM na `M` (`648.9` vs `301.4 MiB`), OOM na `L` przy `3584 MiB`, utrzymywania drugiego stosu technologicznego oraz podpisywania binariów Authenticode pod Windows 11 Smart App Control.
4. **Czy Neo4j jest korzystniejszy od współdzielonego grafu w RAM po stronie serwerowej?**  
   **Nie dla głównych zapytań operacyjnych InfraTwin Studio, z jednym zastrzeżeniem skalowania wieloprocesowego.** Współdzielony graf w RAM (`R01`/`R02`) jest wielokrotnie szybszy (`3.3-3.4 ms` E2E vs `10.0-61.4 ms` dla `R04`/`R03` na `S`, `59-76 RPS` vs `1.7-20.4 RPS` przy pobieraniu pełnego grafu) i zużywa `3-5x` mniej całkowitego RAM serwera nawet dla 25 równoległych grafów (`147.6-292.3 MiB` vs `772.6-854.5 MiB`). Przewaga Neo4j pojawia się wyłącznie w dwóch scenariuszach: gdy aplikacja uruchamia wiele osobnych procesów Pythona (`N` workerów `uvicorn` mnoży RAM grafu `N`-krotnie: `1w=74.2 MiB`, `2w=148.1 MiB`, `4w=296.2 MiB` dla grafu `M`) lub gdy wymagany jest trwały, ad-hoc język zapytań Cypher nad wieloma współdzielonymi projektami przekraczającymi dostępną pamięć RAM pojedynczego węzła.
5. **Czy okresowe aktualizowanie grafu zapewnia wystarczającą aktualność danych?**  
   **Zależy od modelu zapisu; lepszy od sztywnego okresu jest model zdarzeniowy lub hybrydowy (`S05`/`S07`) z atomową podmianą snapshotu (`S08`).** Generowanie na żądanie (`S01`) zwiększa koszt godzinowy o rzędy wielkości (krzyżuje się już przy `>= 2` zapytaniach na mutację). Aktualizacje okresowe (`S03`/`S04`, np. `5-30 s`) drastycznie obniżają koszt CPU, ale wprowadzają mierzalną nieaktualność (średnio `interval / 2`). Ponieważ InfraTwin Studio posiada już autorytatywny zapis w PostgreSQL i outbox, model zdarzeniowy + przyrostowy (`S05`/`S07`) zapewnia opóźnienie propagacji rzędu `15-34 ms` (native) lub `71-100 ms` (Neo4j) przy minimalnym koszcie CPU.
6. **Czy aktualizacja przyrostowa jest korzystniejsza od pełnej przebudowy?**  
   **Tak dla typowej intensywności zmian (`0.1% - 25%`), ale istnieje punkt przecięcia dla masowych zmian właściwości w Neo4j.** W silnikach natywnych `ApplyDelta` (`S04`) jest `1.8x-2.6x` szybsze od pełnej przebudowy (`S03`) w całym badanym zakresie `0-50%` zmian topologii i właściwości. W Neo4j (`R03`) aktualizacja przyrostowa jest `3.5x-17x` szybsza dla `0.1%-25%` zmian, lecz przy `50%` modyfikacji właściwości nastąpiło wyraźne przecięcie: przyrostowy odczyt-merge-zapis zajął `2435 ms` wobec `370 ms` dla pełnej przebudowy (`6.6x` wolniej!). Wariant hybrydowy powinien automatycznie przełączać się na pełną przebudowę lub atomowy snapshot swap (`S08`) powyżej progu ok. `25-30%` mutacji.
7. **Czy C# po stronie serwerowej zapewnia praktycznie istotną przewagę nad Pythonem?**  
   **W trybie saturacji LAN tak (przepustowość `2.3x-4.5x` wyższa nad 1-procesowym Pythonem), natomiast w typowym ruchu open-loop (`50 RPS`) i w warunkach WAN (`>= 20-50 ms` RTT) wpływ na czas odpowiedzi użytkownika staje się pomijalny.** Przy `50 RPS` open-loop oba natywne backendy osiągają `49.9 RPS` i `0%` błędów (`p95`: `11.3 ms` C# vs `13.5 ms` Python, różnica `2.2 ms`). W WAN `50 ms / 100 Mb/s` opóźnienie sieciowe i pasmo dominują: przepustowość zbiega do `61-78 RPS`, a E2E `p50` dla obu wariantów Neo4j różni się poniżej `2-6%` (CI obejmuje zero).
8. **Czy korzyści wydajnościowe C# uzasadniają dodatkową złożoność architektury?**  
   **Nie w obecnej fazie InfraTwin Studio.** C# istotnie obniża zużycie CPU serwera na 1000 żądań (`-26% do -50%` w WAN i `-58%` w saturacji LAN), lecz w zamian wprowadza drugi ekosystem, wyższe zużycie RAM pojedynczego procesu (`163-209 MiB` vs `81-86 MiB` w Etapie VII; `648.9 MiB` vs `301.4 MiB` na grafie `M`), ryzyko rozjazdu semantyki z domeną Pythona oraz wyższy koszt migracji. W analizie wielokryterialnej `ARCH-I` (`4.595`) i `ARCH-A` (`4.395`) wyprzedzają `ARCH-B` (`4.168`), choć `ARCH-B` pozostaje na froncie Pareto jako opcja maksymalnej przepustowości LAN.
9. **Czy zastosowanie Python + Neo4j zdalnie oraz lokalnych algorytmów C# (`ARCH-E`) jest zasadne?**  
   **Nie.** `ARCH-E` uzyskała jeden z najsłabszych wyników (`3.138`, 7. miejsce na 9 architektur, zdominowana w sensie Pareto). Łączy najgorsze koszty utrzymaniowe: dwa języki programowania (C# + Python), dwa różne silniki zapytań (własny graf + Cypher) i najwyższe ryzyko niespójności semantycznej, nie oferując jednocześnie lepszego czasu odpowiedzi użytkownika niż jednolity Python (`ARCH-I` lub `ARCH-F`).
10. **Czy można całkowicie zrezygnować z Neo4j, zarówno lokalnie, jak i zdalnie?**  
    **Tak, dla obecnego i przewidywanego zakresu operacyjnego InfraTwin Studio (`ARCH-I`).** PostgreSQL pozostaje autorytatywnym, trwałym magazynem ACID (jak dotychczas w ADR-002), a współdzielony silnik grafowy w RAM (z atomową podmianą `S08`, przyrostową synchronizacją `S04`/`C05` i opcjonalnym lokalnym cache SQLite WAL) zastępuje Neo4j w obu trybach, usuwając całkowicie JVM, usługę Neo4j, worker projekcji Cypher i `400-765 MiB` narzutu RAM. Zastrzeżenie: jeśli produkt w przyszłości wprowadzi otwarte zapytania ad-hoc użytkowników (Cypher) lub grafy multi-org rzędu dziesiątek milionów krawędzi, ścieżką awaryjną pozostaje `ARCH-H`.
11. **Które operacje powinny być wykonywane lokalnie, a które zdalnie?**  
    **Lokalnie (na lokalnym cache grafu bez Neo4j):** odczyty węzłów (`GetNode`), sąsiedztwa (`GetNeighbors`), wielopoziomowe zależności i blast radius (`GetDependencies`/`GetReverseDependencies`), najkrótsze ścieżki (`FindShortestPath`), filtrowanie (`FilterGraph`), wydzielanie podgrafów (`ExtractSubgraph`) i detekcja cykli (`DetectCycles`) dla aktywnego wariantu projektu. **Zdalnie (serwer):** autorytatywny zapis mutacji z kontrolą rewizji (`PUT`/outbox/PostgreSQL), agregacja wersji i dystrybucja delt (`C05`/`C06`), operacje przekrojowe wymagające świeżości między projektami oraz egzekwowanie RBAC.
12. **Czy adaptacyjny wybór miejsca wykonywania zapytań (`C07`) jest uzasadniony?**  
    **Tak, w architekturze klient-serwer z cache (`C05`/`C06` + `C07`).** Przy WAN `50 ms` próg opłacalności lokalnego cache wynosi zaledwie **`>= 4` zapytania na załadowanie grafu** (czas zapytania spada z `52.2 ms` w `C02` do `0.022 ms` lokalnie w `C05` i `0.289 ms` średnio w hybrydowym `C07`), a transfer spada o `82.0%` (`1023 KiB` vs `5674 KiB` w `C01`). Hybryda `C07` pozwala wykonywać 80% interaktywnych zapytań w czasie podmilisekundowym lokalnie, jednocześnie delegując wybrane zapytania autorytatywne do serwera.

---

## 2. Weryfikacja hipotez badawczych (H01-H11)

| ID | Hipoteza | Werdykt | Kluczowy dowód empiryczny |
|---|---|---|---|
| **H01** | C# zapewnia większą wydajność własnych algorytmów grafowych niż Python. | **CZĘŚCIOWO POTWIERDZONA** | Zależy od skali, struktury danych i pamięci: na `XS`/`S` Python Native jest równy lub szybszy (`build S`: `18.5` vs `28.6 ms`), na `M` (10k/30k) C# jest wyraźnie szybszy (`build`: `1.89x`, `filter`: `3.85x`, `subgraph`: `1.83x`, `rules`: `2.05x`), a w kompaktowym CSR `XL` (1M/3M bez właściwości JSON) buduje CSR `12.4x` szybciej (`233` vs `2883 ms`) i wyszukuje najkrótszą ścieżkę `5.1x` szybciej (`9.60` vs `48.67 ms`). Natomiast w pełnym kontrakcie na `L` (100k/300k @ `3584 MiB`) C# uległ OOM (`rc=139`), gdy Python ukończył `equiv` (`2027 MiB`) i `opt` (`2199 MiB`). |
| **H02** | Lokalne algorytmy w RAM mogą zastąpić Neo4j bez istotnej utraty funkcjonalności. | **POTWIERDZONA** | `100%` zgodności wyników z niezależnym oraklem dla wszystkich 18+5 operacji i przypadków brzegowych; z lokalnym SQLite WAL / snapshotem (`D1`/`D2`) zachowana trwałość, offline i integralność relacji; jedyną utraconą funkcją jest ad-hoc język Cypher. |
| **H03** | Rezygnacja z lokalnego Neo4j ogranicza zasoby, czas uruchamiania i złożoność. | **POTWIERDZONA** | Idle RAM: `40.4 MiB` (`L01`) / `28.8 MiB` (`L02`) vs `449.5 MiB` (`L03`) / `403.2 MiB` (`L04`) (`-91%` do `-93%`). Czas gotowości: `2.25-2.84 s` vs `13.4-13.9 s`. Recovery po restarcie: `1.67-1.92 s` vs `18.5-20.9 s`. Dysk dla `M`: `0.87-9.1 MB` vs `546 MB`. Brak JVM i demona DB. |
| **H04** | Neo4j może zapewniać przewagę w środowisku wieloużytkownikowym dzięki współdzieleniu i trwałości. | **CZĘŚCIOWO POTWIERDZONA** | Neo4j eliminuje duplikację grafu między wieloma procesami backendu (4 workery Pythona = `4.0x` RAM: `296.2 MiB` dla `M`) i zapewnia ACID `D3`, ale przy 1-25 grafach `S` zużywa `773-854 MiB` (vs `148-292 MiB` native) i ma `10-45x` gorszy `full_graph_10c` RPS (`1.69-20.4` vs `59.4-76.2`). |
| **H05** | Okresowe aktualizowanie grafu ogranicza całkowity koszt udostępniania. | **POTWIERDZONA** | `S01` on-demand wymaga pełnej przebudowy na każde zapytanie (próg opłacalności już przy `>= 2` zapytaniach/zmianę). Przy 10 qps (36k zapytań/h) przejście z `S01` na okresowe `S03`/`S04` redukuje czas CPU aktualizacji o ponad 2 rzędy wielkości. |
| **H06** | Aktualizacja przyrostowa może być korzystniejsza od pełnej przebudowy. | **POTWIERDZONA (z punktem przecięcia)** | Szybsza dla `0.1%-25%` zmian we wszystkich 4 wariantach (`1.8x-2.6x` native, `3.5x-17x` Neo4j). Wykryto empiryczny punkt przecięcia dla `R03` Neo4j przy `50%` zmian właściwości (`2435 ms` inc vs `370 ms` full). |
| **H07** | Wzrost opóźnienia sieciowego zmniejsza względną przewagę C# nad Pythonem. | **POTWIERDZONA** | Przy RTT `>= 100-200 ms` względna redukcja E2E C# spada poniżej `3.5-7.2%` dla wszystkich zapytań (np. `rev_dep` 200 ms: `212.4` vs `204.9 ms`, różnica `3.6%`), a dla Neo4j oscyluje wokół `0%` już od `20 ms`. |
| **H08** | W przypadku Neo4j wybór języka backendu ma niewielkie znaczenie dla czasu zapytań. | **CZĘŚCIOWO POTWIERDZONA** | Dla zapytań punktowych, sąsiedztwa, najkrótszej ścieżki i zależności przy RTT `>= 10 ms` różnica `R03` vs `R04` jest pomijalna (`< 2-5%`, np. 50 ms: `61.3` vs `59.9 ms`). Wyjątkiem jest pobieranie pełnych dużych grafów przy wysokiej współbieżności (`full_graph_10c`: `20.4 RPS` C# vs `1.69 RPS` Python ze względu na narzut serializacji i synchronicznego sterownika Pythona). |
| **H09** | Lokalny cache grafu i synchronizacja różnicowa ograniczają wpływ opóźnień sieciowych. | **POTWIERDZONA** | Pod 50 ms WAN lokalny cache (`C05`) skraca medianę zapytania z `52.24 ms` (`C02`) do `0.022 ms` (`2375x`), zmniejsza transfer o `82.0%` (5 cykli) i o `80.8% - 99.97%` na pojedynczej delcie (`0-50%` zmian), z progiem zwrotu `>= 4` zapytania. |
| **H10** | Architektura heterogeniczna (różne technologie lokalnie i zdalnie) może być efektywniejsza od jednolitego stosu. | **ODRZUCONA (dla `ARCH-E`/`ARCH-G`), NIEJEDNOZNACZNA (dla `ARCH-H`)** | Jednolity stos natywny `ARCH-I` (`4.595`) i `ARCH-A` (`4.395`) pokonały wszystkie warianty heterogeniczne (`ARCH-H`: `3.863`, `ARCH-F`: `3.610`, `ARCH-E`: `3.138`) w `100%` losowań Monte Carlo. Rozdzielenie silników opłaca się wyłącznie wtedy, gdy serwer bezwzględnie wymaga Neo4j (`ARCH-H` wygrywa wtedy z `ARCH-C`/`ARCH-D`). |
| **H11** | C# może poprawiać przepustowość i zasoby serwera nawet przy pomijalnym wpływie na czas odpowiedzi użytkownika. | **CZĘŚCIOWO POTWIERDZONA** | Potwierdzona dla **CPU serwera** (`-26% do -50%` CPU ms / 1k żądań w WAN `50 ms` dla obu par `R02/R01` i `R04/R03`) oraz dla **saturacji LAN** (`2.3x-4.5x` wyższe RPS nad 1-workerowym Pythonem). Odrzucona dla **RAM serwera** (C# zużywa `163-209 MiB` vs `81-86 MiB` Pythona) oraz dla **przepustowości WAN 50ms/100Mbps**, gdzie łącze ogranicza oba języki do `61-78 RPS`. |

---

## 3. Etap I: Lokalne generowanie, przeszukiwanie, zasoby i uruchamianie (L01-L04)

### 3.1 Czas uruchomienia, gotowości, recovery i zasoby w stanie bezczynności

| Wariant | Cold Time-to-Ready (s) | Post-Restart Recovery (s) | Idle RAM wszystkich procesów (MiB) | Dysk bazowy / po `M` (MB) | Wymagane JVM + osobna DB |
|---|---:|---:|---:|---:|---|
| `L01` Python Native | `2.84` | `1.67` | `40.4` | `0.0` (snapshot `0.87-9.1`) | Nie |
| `L02` C# Native | **`2.25`** | `1.92` | **`28.8`** | `0.0` (snapshot `1.11-9.1`) | Nie |
| `L03` Python + lokalne Neo4j | `13.91` | `18.93` | `449.5` | `541.0` / `546.1` | Tak (JVM + Neo4j) |
| `L04` C# + lokalne Neo4j | `13.37` | `18.46` | `403.2` | `541.0` / `546.1` | Tak (JVM + Neo4j) |

![Chart 09: Local Architecture Resource Footprint](charts/09_local_neo4j_vs_no_neo4j_resources.png)
![Chart 10: Local Startup and Recovery Time](charts/10_startup_and_recovery_time.png)

### 3.2 Wydajność silnika grafowego wg rozmiaru (`XS` do `L`, osobno `equiv` i `opt`)

**Tor `equiv` (algorytmicznie równoważne struktury danych, warm mediana ms):**

| Rozmiar | Wariant | Status | Build (ms) | GetNode (ms) | Neighbors (ms) | RevDeps (ms) | ShortestPath (ms) | Subgraph (ms) | Filter (ms) | Cycles (ms) | FullGraph (ms) | Peak RSS (MiB) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **XS** (100/300) | `L01` Py Native | OK | `1.64` | `0.0002` | `0.0017` | `0.008` | `0.001` | `0.851` | `0.006` | `0.14` | `0.01` | `29.9` |
| **XS** | `L02` C# Native | OK | `2.53` | `0.0002` | `0.0023` | `0.010` | `0.000` | `1.077` | `0.005` | `0.17` | `0.03` | `83.7` |
| **XS** | `L03` Py+Neo4j | OK | `196.96` | `6.592` | `7.405` | `9.216` | `6.481` | `43.055` | `12.357` | `20.95` | `26.08` | `70.4` (+JVM) |
| **XS** | `L04` C#+Neo4j | OK | `137.07` | `4.986` | `4.403` | `5.400` | `4.649` | `16.088` | `7.128` | `9.04` | `12.68` | `106.8` (+JVM) |
| **S** (1k/3k) | `L01` Py Native | OK | `18.47` | `0.0002` | `0.0011` | `0.011` | `0.061` | `0.846` | `0.084` | `1.72` | `0.16` | `52.6` |
| **S** | `L02` C# Native | OK | `28.61` | `0.0003` | `0.0022` | `0.016` | `0.077` | `1.864` | `0.094` | `1.95` | `0.39` | `203.4` |
| **S** | `L03` Py+Neo4j | OK | `320.08` | `2.933` | `3.390` | `5.199` | `4.043` | `14.160` | `5.868` | `84.87` | `118.54` | `83.7` (+JVM) |
| **S** | `L04` C#+Neo4j | OK | `230.12` | `3.043` | `5.617` | `3.795` | `5.389` | `15.246` | `10.618` | `37.31` | `71.13` | `182.8` (+JVM) |
| **M** (10k/30k) | `L01` Py Native | OK | `318.70` | `0.0002` | `0.0018` | `0.004` | `2.693` | `4.475` | `2.081` | `41.48` | `3.32` | `301.4` |
| **M** | `L02` C# Native | OK | **`168.17`** | **`0.0001`** | **`0.0013`** | `0.004` | **`2.139`** | **`2.452`** | **`0.541`** | **`39.08`** | `6.84` | `648.9` |
| **M** | `L03`/`L04` Local Neo4j (`256m`) | `RESOURCE_LIMIT_EXCEEDED` | - | - | - | - | - | - | - | - | - | Limit `256m` heap |
| **M** | `L03` Py+Neo4j (`1536m` heap) | OK | `5484.03` | `6.138` | `7.240` | `8.024` | `7.067` | `55.174` | `58.672` | `843.10` | `1618.00` | `176.6` (+1.5G JVM) |
| **M** | `L04` C#+Neo4j (`1536m` heap) | OK | `3119.16` | `4.367` | `4.576` | `5.346` | `7.921` | `34.942` | `31.234` | `196.68` | `369.43` | `695.8` (+1.5G JVM) |
| **L** (100k/300k, `3584m`) | `L01` Py Native (`equiv`) | OK | `3490.14` | `0.0004` | `0.0022` | `0.001` | `15.459` | `49.984` | `38.337` | `1132.97` | `45.87` | `2027.5` |
| **L** (100k/300k, `3584m`) | `L01` Py Native (`opt` CSR) | OK | `6962.09` | `0.0008` | `0.0034` | `0.085` | `20.689` | `71.705` | `52.065` | `1598.49` | `60.87` | `2199.2` |
| **L** (100k/300k, `3584m`) | `L02` C# Native (`equiv`/`opt`) | `OOM (rc=139)` | - | - | - | - | - | - | - | - | - | `> 3584` MiB |
| **L** (100k/300k, `1536m`) | `L03` Py+Neo4j (`1536m` heap) | `TX_MEMORY_POOL_OOM` | - | - | - | - | - | - | - | - | - | `> 1.0 GiB` TX pool |
| **L** (100k/300k, `1536m`) | `L04` C#+Neo4j (`1280m` cli) | `OOM (rc=139)` | - | - | - | - | - | - | - | - | - | `> 1280` MiB cli |
| **XL** (1M/3M, pełny kontrakt) | Wszystkie | `SKIPPED_MEMORY_GUARD` | - | - | - | - | - | - | - | - | - | Prognoza `> 15 GiB` > `4.6 GiB` VM *(patrz p. 3.4 dla CSR)* |

**Tor `opt` (optymalizacje CSR / `orjson` / tuned fetch):** Budowa indeksów CSR dodaje narzut przy budowie grafu (`M` build: Python `opt` `485.4 ms` vs `equiv` `318.7 ms`; C# `opt` `225.0 ms` vs `equiv` `168.2 ms`; `L` build: Python `opt` `6962.1 ms` vs `equiv` `3490.1 ms`), natomiast przyspiesza selektywne przeglądanie na małych zapytaniach (`XS` `rdep` C# `opt`: `0.005 ms` vs `0.010 ms`; `S` `rdep` C# `opt`: `0.009 ms` vs `0.016 ms`). Dla pełnego kontraktu z bogatymi właściwościami przewaga CSR nie rekompensuje kosztu jego budowy w trybie częstych przebudów; dla samego `L` zapis trwały Python `equiv` zajął `575.7 ms` (binarny `msgpack+zlib`: `8.43 MB`, odczyt `6.13 s`) oraz `2252.3 ms` (`SQLite WAL`: `87.2 MB`, odczyt `6.75 s`, 100% `hash_match`).

![Chart 01: Python vs C# by Graph Size](charts/01_python_vs_csharp_by_size.png)
![Chart 02: Native vs Neo4j by Graph Size](charts/02_native_vs_neo4j_by_size.png)

### 3.3 Topologie (7 typów, rozmiar `S`), reguły, gęstość i rozmiar właściwości

- **7 topologii (`infratwin_it`, `hierarchical`, `random`, `scale_free`, `chain`, `cluster`, `mesh`):** Warianty natywne (`L01`/`L02`) zachowują podmilisekundowe czasy zapytań (`rdep`: `0.00-0.68 ms`, `sp`: `0.00-0.42 ms`, `cycles`: `1.6-5.9 ms`) we wszystkich 7 topologiach. Najwyższy narzut Neo4j wystąpił na topologii `scale_free` (`L03` `rdep = 23.93 ms` wobec `0.67 ms` native, `35.7x` wolniej) oraz na `chain` przy detekcji cykli (`L03` `304.6 ms` wobec `1.6 ms` native).
- **Wyznaczanie relacji na podstawie reguł (`build_from_rules`):** Dla `S`: `L01` `30.1 ms`, `L02` `63.0 ms`, `L03` `495.4 ms`, `L04` `658.8 ms`. Dla `M`: `L02` C# wyprzedził `L01` Pythona `2.05x` (`425.5 ms` vs `872.7 ms`).
- **Gęstość i rozmiar właściwości (`S`):** Wzrost gęstości z `sparse` (1.5x) do `dense` (8.0x) zwiększył czas budowy Pythona z `20.0 ms` do `59.6 ms` (C#: `29.5` -> `65.2 ms`). Wzrost liczby właściwości (`small` -> `large`, 40 pól/węzeł) mocniej obciążył generyczne słowniki C# (`build`: `20.8` -> `117.2 ms`) niż Pythona (`20.6` -> `44.4 ms`).

### 3.4 Rozszerzony test topologiczny skali `XL` (`1 000 000` węzłów / `3 000 000` krawędzi, kompaktowy CSR)

Aby empirycznie rozdzielić koszt czystych obliczeń grafowych od narzutu generycznych słowników właściwości JSON (i nie mieszać obu klas testów), wykonano dodatkowy, osobno raportowany eksperyment w limicie `2048 MiB` (`stage1_extended_L_and_XL.json`) na grafie `1 000 000` węzłów i `3 000 000` skierowanych krawędzi w kompaktowej reprezentacji tablicowej CSR (`array('I')` w Pythonie vs `int[]` w C#). Oba silniki zwróciły identyczne wyniki względem orakla (`rev_deps_d4 = 418` węzłów, `deps_d4 = 85` węzłów, `shortest_path_len = 11` krawędzi):

| Implementacja (kompaktowy CSR `1M / 3M`, bez słowników JSON) | Generacja (ms) | Budowa CSR (ms) | RevDeps d=4 (ms) | Deps d=4 (ms) | Shortest Path (ms) | Peak RSS (MiB) | Czas całkowity (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `python-native-compact-csr` (`array('I')`, rzadki BFS `dict`) | `3 946.6` | `2 883.4` | **`0.181`** | **`0.043`** | `48.67` | **`97.48`** | `7.136` |
| `csharp-native-compact-csr` (`int[]`, gęsta tablica `int[1M]` w BFS) | **`105.1`** (`37.5x`) | **`232.7`** (`12.4x`) | `6.070` | `1.209` | **`9.60`** (`5.1x`) | `116.98` | **`0.456`** (`15.6x`) |

**Kluczowe wnioski inżynieryjne z porównania pełnego `L` i kompaktowego `XL`:**
1. **Przewaga algorytmiczno-obliczeniowa C# na czystej topologii:** Po usunięciu boksowania `Dictionary<string, object?>` C# buduje graf `1M/3M` **`12.4x` szybciej** (`232.7 ms`), znajduje głęboką najkrótszą ścieżkę **`5.1x` szybciej** (`9.60 ms`) i mieści cały milionowy graf w **`117.0 MiB` RAM**.
2. **Wpływ wyboru struktury odwiedzonych węzłów:** W płytkim BFS (`depth=4`, odwiedzającym zaledwie `85-418` z `1 000 000` węzłów) Python z rzadkim słownikiem `dict` był **`28-34x` szybszy** niż C# alokujący przy każdym zapytaniu gęstą tablicę `new int[1_000_000]` (`O(V)` zamiast `O(|visited|)`).
3. **Wzorzec projektowy dla przyszłej skali `> 100k` w InfraTwin Studio:** Oddzielenie lekkiej warstwy topologii (indeksowanej liczbami całkowitymi CSR, `~100 MiB` dla `1M` węzłów) od bogatych metadanych JSON przechowywanych leniwie w PostgreSQL/SQLite zmniejsza zapotrzebowanie na RAM ponad **20-30-krotnie** względem utrzymywania pełnych słowników właściwości w pamięci (`> 2027-3584 MiB` już przy `100k` węzłów).

---

## 4. Etap II: Weryfikacja usunięcia lokalnego Neo4j i klasy trwałości

Porównanie dla grafu `M` (`10 000` węzłów / `30 000` relacji, 100% weryfikacji `state_hash`):

| Wariant lokalny | Klasa trwałości | Zapis `M` (ms) | Odczyt / Odbudowa `M` (ms) | Dysk `M` (MB) | Całkowity RAM (MiB) | Praca offline | Aktualizacja 1 komponentu | Wymagane usługi |
|---|---|---:|---:|---:|---:|---|---|---|
| RAM tylko (Py / C#) | `D0` (nietrwały) | - | - | `0.0` | `301` / `649` | Tak (brak persist.) | Tak (RAM) | Brak |
| RAM + Snapshot JSON | `D1` (atomic fsync) | `81.4` / `98.0` | `511.1` / `370.7` | `9.98` | `301` / `649` | Tak | Pełny zapis pliku | Brak |
| RAM + Snapshot Binarny (`msgpack+zlib`) | `D1` (atomic fsync) | **`51.0`** / `137.5` | `435.5` / `340.0` | **`0.87`** / `1.11` | `301` / `649` | Tak | Pełny zapis pliku | Brak |
| RAM + Lokalny SQLite WAL | **`D2` (lokalny ACID)** | `192.0` / `482.8` | `632.5` / **`322.1`** | `9.12` | `301` / `649` | Tak | Tak (ACID SQL) | Brak (biblioteka in-proc) |
| Odbudowa z PostgreSQL 17 | **`D2` (ACID DB)** | `193.9` | `661.7` | `15.23` | `301` + PG | Tak (lokalny PG) | Tak (ACID SQL) | Istniejący PG |
| Lokalne Neo4j 5.26 (`256m` heap) | **`D3` (ACID Graph DB)** | Limit heap na `M` | Recovery `20 897 ms` | `546.05` | `570.5` + backend | Tak | Tak (Cypher TX) | JVM + Neo4j daemon |

### Co trzeba zaimplementować samodzielnie po usunięciu Neo4j i bilans kosztów?
- **Konieczne komponenty własne:** (1) moduł grafowy w pamięci (indeksy + BFS/DFS/shortest-path/Tarjan, w naszym benchmarku `~480 LOC` w Pythonie; co więcej, `infratwin-studio` posiada już `compute_impact_from_model` w `validation.py`), (2) cienka warstwa odczytu/zapisu z istniejącego PostgreSQL lub lokalnego SQLite WAL (`~120 LOC`), (3) prosty kontrakt wersjonowania i `ApplyDelta` (`~150 LOC`).
- **Komponenty usuwane po rezygnacji z lokalnego Neo4j:** kontener/usługa `neo4j:5.26-community`, środowisko JVM (`~541 MB` dysku, `403-450 MiB` RAM), osobny proces `graph-worker`, obsługa `StaleProjectionError`, mapowanie JSONB -> `properties_json` string, skrypty `rebuild_graph.py` oraz testowanie rozbieżności PG <-> Neo4j.
- **Bilans:** Koszt utrzymania `~750 LOC` czystego, w pełni przetestowanego kodu w Pythonie (ze wspólnym oraklem) jest istotnie niższy niż koszt utrzymania, wdrażania i debugowania lokalnego Neo4j + JVM na komputerze użytkownika.

---

## 5. Etap III: Architektura klient-serwer (R01-R04) i wieloprocesowość

### 5.1 Dekompozycja czasu odpowiedzi (`S`, tor `equiv`, 0 ms kontener LAN, p50 ms)

| Wariant | Operacja | E2E (ms) | Backend Total (ms) | Graph Op (ms) | Neo4j DB (ms) | Serialize (ms) | Network Wire (ms) | Deserialize (ms) | Payload (B) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `R01` Py Native | `rev_deps` | `3.34` | `0.21` | `0.06` | `0.00` | `0.02` | `3.10` | `0.03` | `1 268` |
| `R02` C# Native | `rev_deps` | `3.44` | `0.19` | `0.09` | `0.00` | `0.04` | `3.21` | `0.04` | `1 268` |
| `R03` Py+Neo4j | `rev_deps` | `61.40` | `55.82` | `55.62` | `55.60` | `0.04` | `5.54` | `0.04` | `1 268` |
| `R04` C#+Neo4j | `rev_deps` | `10.02` | `5.51` | `5.35` | `5.32` | `0.03` | `4.47` | `0.04` | `1 268` |
| `R01` Py Native | `get_graph` | `18.27` | `5.91` | `0.18` | `0.00` | `5.71` | `6.12` | `6.24` | `974 280` |
| `R02` C# Native | `get_graph` | `20.79` | `7.10` | `0.41` | `0.00` | `6.65` | `7.40` | `6.29` | `974 280` |
| `R03` Py+Neo4j | `get_graph` | `121.12` | `107.80` | `101.20` | `96.40` | `6.10` | `7.05` | `6.27` | `974 280` |
| `R04` C#+Neo4j | `get_graph` | `73.85` | `60.20` | `53.10` | `48.20` | `6.80` | `7.35` | `6.30` | `974 280` |

**Bezpośredni pomiar referencyjny sterownika Bolt (bez warstwy HTTP API):** `python_bolt_direct` `rdep = 5.20 ms` / `full = 118.5 ms`; `csharp_bolt_direct` `rdep = 3.80 ms` / `full = 71.1 ms`. Narzut warstwy HTTP API wynosi zaledwie `~3-6 ms` na LAN, nie uzasadniając wystawiania portów Bolt Neo4j klientom.

### 5.2 Skalowanie pamięci: wiele grafów oraz wieloprocesowość backendu

- **25 aktywnych grafów `S` równolegle na serwerze:** `R01` Python Native = `147.6 MiB`, `R02` C# Native = `292.3 MiB`, `R04` C#+Neo4j = `772.6 MiB` (`141.3` backend + `631.3` Neo4j), `R03` Python+Neo4j = `854.5 MiB` (`89.5` backend + `765.0` Neo4j).
- **Wieloprocesowy Python (`uvicorn --workers N`, graf `M` 10k/30k):** `1 worker = 74.2 MiB`, `2 workery = 148.1 MiB`, `4 workery = 296.2 MiB` (dokładna liniowa duplikacja `4.0x`). Jeżeli serwer Pythona z grafem w RAM jest skalowany wieloprocesowo, należy utrzymywać graf w dedykowanym procesie/usłudze grafowej z jednym wspólnym stanem lub pamięci dzielonej, aby uniknąć powielania pamięci per worker HTTP.

![Chart 05: Memory Footprint for Multiple Graphs and Multi-Worker Processes](charts/05_ram_multi_graph_and_processes.png)

---

## 6. Etapy IV i V: Strategie odświeżania (S01-S08) i synchronizacja klienta (C01-C07)

### 6.1 Porównanie strategii utrzymywania grafu (`S01-S08`, rozmiar `S`, 10 równoczesnych czytelników)

| Strategia | `R01` Py Native (p50 / p95 / RPS) | `R02` C# Native (p50 / p95 / RPS) | `R03` Py+Neo4j (p50 / p95 / RPS) | `R04` C#+Neo4j (p50 / p95 / RPS) | Charakterystyka spójności |
|---|---|---|---|---|---|
| `S01` On-demand | `74.6 ms` / - / - | `40.1 ms` / - / - | `339.6 ms` / - / - | `256.8 ms` / - / - | Zawsze świeży, najwyższy koszt |
| `S02` Persistent Shared | `60.0` / - / `100.5` | `34.6` / - / `167.9` | `91.0` / - / `91.8` | `91.8` / - / `94.7` | Zero kosztu odświeżania, statyczny |
| `S03` Periodic Full Refresh | `40.4` / `238.4` / `134.1` | `43.1` / `243.2` / `125.5` | `101.6` / `285.5` / `78.7` | `56.3` / `189.8` / `118.0` | Wysokie p95 czytelników podczas przebudowy |
| `S04` Periodic Incremental | `45.8` / `225.9` / `124.6` | `36.1` / **`56.7`** / `180.4` | `71.3` / `304.1` / `92.8` | `55.5` / `197.2` / `116.3` | Niższy koszt odświeżania przy małym churnie |
| `S05` Event-driven (propagacja) | `34.2 ms` p50 | **`15.2 ms`** p50 | `99.9 ms` p50 | `70.9 ms` p50 | Bliska zeru nieaktualność |
| `S08` Versioned Snapshot Swap | **`38.7`** / **`185.1`** / **`154.0`** | `37.0` / **`69.5`** / **`211.4`** | *(TX isolation)* | *(TX isolation)* | Zero częściowego stanu, atomowa podmiana (`-71%` p95 w C#!) |

**Intensywność zmian (`0% - 50%`, topologia vs właściwości):**
- W `R01` i `R02` aktualizacja przyrostowa (`S04`) pozostaje szybsza od pełnej przebudowy (`S03`) w całym zakresie `0-50%` (np. `R01` topologia: `19.9-28.6 ms` vs `46.3-53.5 ms`; `R02` topologia: `11.2-20.7 ms` vs `27.9-54.1 ms`).
- W `R03` Python+Neo4j dla zmian **topologii** `S04` jest szybsze do `50%` (`23.9-146.8 ms` vs `312.7-630.4 ms`), natomiast dla zmian **właściwości** między `25%` (`145.9 ms`) a `50%` (`2435.1 ms` vs `370.4 ms` pełnej przebudowy) następuje gwałtowny **punkt przecięcia**, w którym masowa aktualizacja pojedynczych właściwości w Neo4j staje się `6.6x` wolniejsza od pełnej przebudowy!

![Chart 06: Refresh Compute Cost by Interval](charts/06_refresh_cost_by_interval.png)
![Chart 08: Full Transfer and Rebuild vs Incremental by Churn](charts/08_full_transfer_vs_delta_by_churn.png)

### 6.2 Synchronizacja klienta z serwerem (`C01-C07`, 5 cykli + 100 zapytań, bez lokalnego Neo4j)

| Strategia | WAN `50 ms`: Mediana zapytania (ms) | WAN `50 ms`: Mediana refresh (ms) | Łączny transfer (KiB) | Liczba RTT | Lokalne / Zdalne zapytania | Uwagi |
|---|---:|---:|---:|---:|---:|---|
| `C01` Full Graph Transfer | `0.023` | `168.18` | `5 673.9` | `6` | `100 / 0` | Zbędny transfer przy braku zmian |
| `C02` Query Results Only | `52.242` | `0.00` | `351.4` | `100` | `0 / 100` | Każde zapytanie płaci pełne WAN RTT |
| `C03` Local Graph Cache | `0.018` | `165.66` | `5 673.9` | `6` | `100 / 0` | Pełny transfer na każdym odświeżeniu |
| `C04` Versioned Refresh | `0.027` | `215.06` | `3 782.8` | `9` | `100 / 0` | `-33%` transferu (pomija cykle bez zmian) |
| **`C05` Delta Synchronization** | **`0.022`** | **`68.03`** | **`1 022.8`** | **`6`** | `100 / 0` | **`-82.0%` transferu vs C01**, `0` fallbacków, `100%` hash |
| **`C06` SSE Push + Delta** | `~0.02` | Prop. `71.7-175.3` | **`1 022.6`** | Push+Delta | `100 / 0` | Natychmiastowa notyfikacja o nowej wersji |
| **`C07` Hybrid Local/Remote** | `0.289` | `68.62` | `1 038.3` | `26` | `80 / 20` | Interaktywne lokalnie, autorytatywne zdalnie |

- **Oszczędność transferu Delta (`C05`) vs Pełny graf (`C01`) wg intensywności zmian (`S`):** `0.0%` -> **`99.97%`** (`0.3` vs `974.3 KiB`), `0.1%` -> **`99.92%`** (`0.8 KiB`), `1.0%` -> **`99.64%`** (`3.5 KiB`), `5.0%` -> **`98.27%`** (`16.6 KiB`), `10.0%` -> **`96.51%`** (`32.9 KiB`), `25.0%` -> **`91.01%`** (`80.2 KiB`), `50.0%` -> **`80.75%`** (`156.2` vs `811.6 KiB`).
- **Walidacja odporności synchronizacji:** Potwierdzono automatyczny fallback do pełnego resyncu przy luce w numeracji delt (`delta_gap_fallback_full`), idempotentne pomijanie duplikatów delt, odrzucanie konfliktu wersji kodem `409` oraz izolację wieloprojektową.

![Chart 07: Freshness vs Synchronization Cost](charts/07_freshness_vs_sync_cost.png)

---

## 7. Etap VI i Sekcja 19: Warunki sieciowe (`tc/netem`) i zanikanie przewagi C#

> **Jawne oznaczenie emulacji (Sekcja 12):** Pomiary wykonano w izolowanych kontenerach Linux na dwóch niezależnych sieciach mostkowych Docker (`10.244.10.0/24` dla `client <-> backend` oraz `10.244.20.0/24` dla `backend <-> neo4j`) z rzeczywistym kształtowaniem pakietów w jądrze Linux (`tc/netem`: symetryczne `delay = RTT / 2` w każdym kierunku, `rate`, `loss`), a nie na fizycznie odrębnych maszynach. Rzeczywiste RTT i przepustowość zostały zmierzone i zweryfikowane przed każdym profilem.

### 7.1 Niezależny wpływ RTT (`0-200 ms`, `get_reverse_dependencies`, `S`, p50 ms)

| RTT (ms) | `R01` Py Native (ms) | `R02` C# Native (ms) | Redukcja C# Native (%) | `R03` Py+Neo4j (ms) | `R04` C#+Neo4j (ms) | Redukcja C# Neo4j (%) |
|---:|---:|---:|---:|---:|---:|---:|
| `0` | `3.41` | `4.93` | `-44.7%` (narzut Kestrel/GC na 1k) | `18.72` | `23.05` | `-23.1%` |
| `1` | `5.03` | `5.16` | `-2.6%` | `14.17` | `12.44` | `+12.2%` |
| `5` | `9.69` | `11.59` | `-19.6%` | `17.39` | `15.47` | `+11.0%` |
| `10` | `14.83` | `13.94` | `+6.0%` | `21.22` | `19.45` | `+8.3%` |
| `20` | `38.26` | `23.95` | `+37.4%` *(szum GC/TCP)* | `31.74` | `31.67` | `+0.2%` |
| `50` | `71.30` | `54.46` | `+23.6%` *(95% CI: `20.2..24.5%`)* | `61.34` | `59.94` | `+2.3%` |
| `100` | `114.51` | `106.29` | `+7.2%` | `109.83` | `110.46` | `-0.6%` |
| `200` | `212.43` | `204.86` | **`+3.6%`** (`< 5%`!) | `210.51` | `212.29` | **`-0.8%`** (`< 1%`!) |

### 7.2 Niezależny wpływ przepustowości (`10-1000 Mb/s`), utraty pakietów (`0-1%`) i topologii 3-warstwowej

- **Przepustowość (`get_graph`, ~974 KB):** Przy `10 Mb/s` (zmierzone `9.30-9.38 Mb/s`) czas pobrania grafu wynosi `855.4 ms` (`R01`) vs `848.0 ms` (`R02`, różnica `0.86%`!). Przy `50 Mb/s`: `186.1` vs `180.8 ms` (`2.8%`). Przy `100 Mb/s`: `102.0` vs `96.8 ms` (`5.0%`). Ograniczenie przepustowości całkowicie wyrównuje oba języki.
- **Utrata pakietów (`20 ms` RTT, `0% -> 1.0%`):** Retransmisje TCP RTO powodują wzrost `p95` pobierania pełnego grafu z `65.1 ms` do **`542.8 ms`** (`R01`) oraz z `157.3 ms` do **`676.9 ms`** (`R03`), wielokrotnie przewyższając różnice między językami.
- **3 topologie rozmieszczenia (niezależne opóźnienie `backend <-> neo4j`):**
  - Topologia 1 (co-located `0 ms / 0 ms`): `R03 = 8.20 ms`, `R04 = 7.96 ms` (wobec `R01 = 3.47 ms`, `R02 = 3.26 ms`).
  - Topologia 2 (klient `50 ms`, backend+Neo4j razem `0 ms`): `R03 = 61.06 ms`, `R04 = 62.78 ms`.
  - Topologia 3a (3-tier: klient `50 ms`, `backend <-> neo4j` **`2 ms`**): `R03 = 66.54 ms` (`neo4j_ms` rośnie z `4.3` do `10.4 ms`), `R04 = 68.84 ms`.
  - Topologia 3b (3-tier: klient `50 ms`, `backend <-> neo4j` **`10 ms`**): `R03 = 92.57 ms` (`neo4j_ms = 35.35 ms`, **`+31.5 ms` narzutu** z powodu wielokrotnych round-tripów protokołu Bolt!), `R04 = 99.77 ms` (`neo4j_ms = 45.10 ms`). To dowodzi, że rozdzielenie backendu od Neo4j bez współlokalizacji (nawet przy `10 ms` RTT między strefami) silnie degraduje każdą operację bazodanową, całkowicie niezależnie od języka backendu.

### 7.3 Analiza zanikania przewagi C# (progi 1%, 5%, 10%, 15% i progi ms)

1. **Warianty Neo4j (`R03` vs `R04`):** Na zapytaniach o pojedyncze węzły, sąsiadów, zależności i najkrótszą ścieżkę przewaga C# spada poniżej `1% - 5%` i poniżej `5 ms` różnicy bezwzględnej już przy `RTT = 10-20 ms` (przedziały ufności 95% regularnie obejmują zero). Jedynym wyjątkiem jest masowa serializacja pełnego grafu (`get_graph`), gdzie C# zachowuje mierzalną przewagę przy wysokiej współbieżności.
2. **Warianty Native (`R01` vs `R02`):** Dla typowych zapytań na grafach `XS`/`S` przewaga obliczeniowa C# nie przekracza `1 ms` nawet lokalnie; na grafie `M` wynosi `0.5-150 ms` przy budowie i `0.5-2 ms` przy zapytaniach. Po przeniesieniu budowy grafu do tła (`S04`/`S08`), czas generowania przestaje wpływać na czas odpowiedzi klienta, a względna przewaga C# na zapytaniach E2E spada poniżej progu `10%` przy `RTT = 100 ms` oraz poniżej `5%` przy `RTT = 200 ms` (i poniżej `1%` przy łączu `10 Mb/s`).
3. **Niezależny wpływ na zasoby serwera:** Nawet tam, gdzie czas odpowiedzi użytkownika jest praktycznie nierozróżnialny (WAN `50 ms`), C# nadal zmniejsza zużycie CPU serwera o `26-50%` na 1000 żądań, ale wymaga ok. `1.9x-2.1x` więcej RAM procesu roboczego.

![Chart 03: C# vs Python by RTT and Attenuation](charts/03_csharp_vs_python_by_rtt.png)
![Chart 11: C# Advantage Attenuation Heatmap](charts/11_crossover_and_attenuation_heatmap.png)

---

## 8. Etap VII: Obciążenie wieloużytkownikowe (1-100 klientów)

| Scenariusz (rozmiar `S`, limit `2.0 CPU / 768 MiB` per backend) | `R01` Py Native | `R02` C# Native | `R03` Py+Neo4j | `R04` C#+Neo4j |
|---|---:|---:|---:|---:|
| LAN `c=1` (RPS / p50 / p95 ms) | `69.5` / `13.9` / `18.5` | **`212.7`** / **`4.1`** / **`7.9`** | `25.4` / `14.4` / `93.8` | `24.1` / `12.2` / `72.1` |
| LAN `c=5` (RPS / p50 / p95 ms) | `55.2` / `77.1` / `145.5` | **`226.2`** / **`17.6`** / **`36.6`** | `80.7` / `47.1` / `150.9` | `98.2` / `38.4` / `103.5` |
| LAN `c=25` (RPS / p50 / p95 ms) | `24.2` / `662.6` / `2755.5` | **`108.1`** / **`157.9`** / **`593.8`** | `75.5` / `214.3` / `891.3` | `75.0` / `228.9` / `902.1` |
| LAN `c=50` (RPS / p50 / p95 ms) | `29.7` / `1050.3` / `4157.6` | **`87.5`** / **`390.7`** / **`1396.5`** | `61.9` / `583.2` / `1938.1` | `70.0` / `501.0` / `1778.4` |
| LAN `c=100` (RPS / p50 / p95 ms) | `29.3` / `2532.6` / `5151.6` | **`67.5`** / **`921.3`** / **`4100.7`** | `45.2` / `1570.8` / `4869.6` | `60.7` / `910.7` / `4391.4` |
| **Open-loop `50 RPS`** (ach RPS / p50 / p95 / q_wait p95) | `49.9` / `8.7` / `13.5` / `2.1` | `49.9` / **`4.6`** / **`11.3`** / `1.8` | `49.9` / `11.3` / `33.2` / `2.2` | `49.9` / `8.8` / `18.4` / `2.0` |
| **Multi-graph 4 grafy `c=25`** (RPS / p95 ms) | `50.9` / `1365.1` | **`102.5`** / **`724.5`** | `79.4` / `849.1` | `71.7` / `1028.6` |
| **Full graph `c=10`** (RPS / p50 ms) | `59.4` / `163.7` | **`76.2`** / **`121.4`** | `1.69` / `5782.0` | `20.4` / `430.5` |
| **Burst spike** (RPS / p95 ms) | `64.5` / `13.0` | **`64.6`** / **`11.2`** | `64.5` / `26.3` | `64.5` / `31.5` |
| **Mass reconnect herd `c=25`** (RPS / p95 ms) | **`82.2`** / **`390.3`** | `73.7` / `427.6` | `75.5` / `426.9` | `77.2` / `408.0` |
| **Concurrent read+write `c=25`** (RPS / p95 ms) | **`109.1`** / **`579.8`** | `107.6` / `623.3` | `76.7` / `973.4` | `77.6` / `906.9` |
| **WAN `50 ms` `c=25`** (RPS / p50 / CPU ms per 1k / RAM) | `77.8` / `117.2` / `1127` / **`85.9`** | `70.2` / `163.3` / **`769`** / `166.2` | `65.0` / `154.8` / `3960` / `143.9` | `68.2` / `164.7` / **`2465`** / `189.7` |
| **WAN `50 ms` `c=50`** (RPS / p50 / CPU ms per 1k / RAM) | `74.6` / `405.1` / `1111` / **`86.0`** | `60.9` / `503.7` / **`828`** / `163.1` | `64.8` / `484.3` / `4958` / `144.3` | `64.2` / `470.8` / **`2475`** / `191.0` |

We wszystkich testach obciążeniowych uzyskano **`0.0%` błędów i `0.0%` timeoutów**.

![Chart 04: Multi-User Scalability 1 to 100 Clients](charts/04_latency_and_rps_by_clients.png)

---

## 9. Analiza punktów przecięcia (Sekcja 20)

| Para porównawcza | Punkt przecięcia (empiryczny) | Dowód |
|---|---|---|
| 1. Python Native vs C# Native | **Przecięcie obliczeniowe między `S` (1k) a `M` (10k)** (C# szybszy `1.9x-3.85x` na `M`); **przecięcie pamięciowe na `L` (100k @ `3584m`)** (Python działa w `2027 MiB`, C# OOM); **kompaktowy CSR `XL` (1M/3M)**: C# `12.4x` szybszy build i `5.1x` shortest-path; E2E WAN `< 5%` przy `200 ms` | `Build S`: Py `18.5` vs C# `28.6 ms`; `Build M`: Py `318.7` vs C# `168.2 ms`; `XL CSR build`: Py `2883` vs C# `233 ms` |
| 2. Algorytmy natywne vs Neo4j | `NO_CROSSOVER_IN_TESTED_RANGE` dla szybkości zapytań (Native `473x` szybszy na `S`, `> 1000x` szybszy na `M` vs Neo4j `1536m`; lokalny Neo4j `256m` przekroczył limit na `M`, a `1536m` przekroczył `1.0 GiB` TX pool na `L`) | `S rdep`: PyNative `0.011 ms` vs PyNeo4j `5.20 ms`; `M rdep`: PyNative `0.004 ms` vs PyNeo4j(`1536m`) `8.02 ms` / C#Neo4j(`1536m`) `5.35 ms` |
| 3. Graf lokalny vs zdalny | `NO_CROSSOVER_IN_TESTED_RANGE` po załadowaniu grafu (lokalne zapytanie zawsze szybsze; zdalne opłaca się tylko dla `< 4` zapytań w WAN `50 ms`) | Lokalny `0.011 ms` vs LAN `3.4 ms` vs WAN `50 ms`: `71.3 ms` |
| 4. On-demand (`S01`) vs Współdzielony (`S02`/`S04`) | **`>= 2` zapytania na mutację grafu** | `S01` `74.6 ms` (native) / `339.6 ms` (Neo4j) vs `S04` `45.8` / `71.3 ms` |
| 5. Pełna przebudowa (`S03`) vs Przyrostowa (`S04`) | Native & Neo4j topologia: `NO_CROSSOVER_UP_TO_50PCT`; **Neo4j właściwości: przecięcie między `25%` a `50%` zmian!** | `R03` props `25%`: `145.9/536.1 ms`; `50%`: **`2435.1 / 370.4 ms`** |
| 6. Pełny transfer (`C01`) vs Delta (`C05`) | `NO_CROSSOVER_UP_TO_50PCT` (delta mniejsza o `80.8% - 99.97%` w całym badanym zakresie) | `5%`: `16.6` vs `956.8 KiB`; `50%`: `156.2` vs `811.6 KiB` |
| 7. Zapytania zdalne (`C02`) vs Lokalny cache (`C05`) | **`>= 4` zapytania na sesję** (pod `50 ms` WAN, rozmiar `S`) | Fetch `180.3 ms`, `C02` `52.2 ms`/zapytanie vs `C05` `0.022 ms` |
| 8. Python+Neo4j (`R03`) vs C#+Neo4j (`R04`) | Brak praktycznego rozdzielenia na typowych zapytaniach zapytań Cypher (`RTT >= 10 ms`); C# wygrywa tylko `full_graph_10c` (`20.4` vs `1.69 RPS`) | `50 ms rdep`: `61.3` vs `59.9 ms` (`+2.3%`) |
| 9. Lokalne Neo4j vs Lokalny graf bez bazy grafowej | `NO_CROSSOVER_IN_TESTED_RANGE` (wariant bez Neo4j dominuje w RAM, starcie, recovery, dysku i szybkości) | Idle RAM: `40.4` vs `449.5 MiB`; Ready: `2.84` vs `13.91 s` |

---

## 10. Analiza architektoniczna (ARCH-A do ARCH-I), macierz wielokryterialna i front Pareto

W ocenie ściśle oddzielono **metryki zmierzone empirycznie** (`local_perf`, `remote_perf`, `client_res`, `server_res`, `scalability`, `durability`, `freshness`, `reliability`) od **jawnych ocen eksperckich** (`deploy_cx`, `maint_cx`, `migration_cost`). Pełne tabele znajdują się w [decision_matrix_scores.csv](../processed/decision_matrix_scores.csv) i [consolidated_analysis.json](../processed/consolidated_analysis.json).

| Architektura | Opis | Wynik bazowy (1.0-5.0) | Pareto-optymalna | Wygrane MC 10k (+-25% wag) | Główne zalety i ryzyka |
|---|---|---:|---|---:|---|
| **`ARCH-I`** | **Lokalny Python Native + serwerowy współdzielony graf w RAM + Delta/Cache (bez Neo4j, PG jako źródło prawdy)** | **`4.595`** | **Tak** | **`100.0%`** | Najlepszy bilans wydajności, RAM (`40 MiB` klient / `148 MiB` serwer), braku JVM/Neo4j, 1 silnika zapytań (zero dryfu semantycznego) i niskiego kosztu migracji. Wymaga pojedynczego procesu grafowego na serwerze. |
| **`ARCH-A`** | Python Native lokalnie i zdalnie (bez Neo4j, bez cache delta) | **`4.395`** | **Tak** | `0.0%` | Maksymalna prostota wdrożenia i utrzymania; wyższy narzut sieciowy w WAN bez lokalnego cache `C05`. |
| **`ARCH-B`** | C# Native lokalnie i zdalnie (bez Neo4j) | **`4.168`** | **Tak** | `0.0%` | Najwyższa przepustowość LAN (`226 RPS`), najniższe CPU/1k żądań i brak GIL; wysoki koszt migracji z Pythona, `2.15x` wyższy aktywny RAM na `M` i ryzyko OOM dla pełnych słowników JSON na `L`. |
| `ARCH-H` | Lokalny cache Python Native + Delta Sync + zdalne Neo4j | `3.863` | Nie | `0.0%` | Najlepszy wariant zachowujący zdalne Neo4j; maskuje WAN RTT i odciąża serwer, ale utrzymuje 2 silniki (Python + Cypher) i serwerowe JVM/Neo4j. |
| `ARCH-F` | Python Native lokalnie + Python+Neo4j zdalnie | `3.610` | Nie | `0.0%` | Usuwa lokalne Neo4j przy jednym języku, lecz bez cache `C05` każde zdalne zapytanie płaci RTT + Neo4j. |
| `ARCH-G` | C# Native lokalnie + C#+Neo4j zdalnie | `3.455` | Nie | `0.0%` | Koszt migracji na C# + koszty Neo4j + 2 silniki. |
| `ARCH-E` | C# Native lokalnie + Python+Neo4j zdalnie | `3.138` | Nie | `0.0%` | Dwa języki + dwa silniki + najwyższe ryzyko niespójności semantycznej. |
| `ARCH-D` | C#+Neo4j lokalnie i zdalnie | `2.883` | Nie | `0.0%` | Najwyższa złożoność wdrożenia (.NET + JVM + Neo4j) i koszt migracji. |
| `ARCH-C` | Python+Neo4j lokalnie i zdalnie *(stan obecny)* | `2.743` | Nie | `0.0%` | Najniższy koszt migracji (`5.0`), ale najsłabsze zasoby klienta (`450 MiB` RAM, `541 MB` dysku, `13.9 s` startu) i najniższa wydajność zapytań. |

**Analiza wrażliwości wag:** Wszystkie wskaźniki wydajnościowe macierzy pochodzą w 100% z bezpośrednich pomiarów (w tym Neo4j `M` z `1536m` heapem). `ARCH-I` zajęła 1. miejsce w `5/5` profilach interesariuszy (Balanced `4.59`, Local-First Desktop `4.64`, Enterprise Multi-User `4.56`, Lean Team `4.60`, Max Compute `4.57`), uzyskała `0` zmian zwycięzcy w analizie OAT (+-25%) i `100.0%` wygranych w `10 000` symulacji Monte Carlo. W profilu *Maximum Compute Performance* `ARCH-B` (`4.55`) zbliża się do `ARCH-I` (`4.57`) na dystans `0.025` pkt, potwierdzając swoją pozycję na froncie Pareto jako opcja dla środowisk o bardzo wysokim obciążeniu LAN.

![Chart 12: Multi-Criteria Decision Matrix, Pareto Frontier and Sensitivity](charts/12_decision_matrix_pareto_sensitivity.png)

---

## 11. Ograniczenia badania i scenariusze z przekroczeniem limitów

Zgodnie z zasadami rzetelności (Sekcje 14, 21, 26) wszystkie przerwane lub ograniczone zasobowo przypadki odnotowano jawnie bez ekstrapolowania wyników:

1. **Rozmiar `XL` (`1 000 000` węzłów / `3 000 000` krawędzi):** Dla **pełnego kontraktu** (4M obiektów z mapami właściwości JSON) oznaczono `SKIPPED_MEMORY_GUARD`, ponieważ na podstawie zmierzonego zużycia `L` (`2027 MiB` Python, `> 3584 MiB` C#) pełny graf `XL` wymagałby `> 15-20 GiB` RAM, przekraczając wolną pamięć VM Dockera (`4.62 GiB` / `7.47 GiB` łącznie). Natomiast **kompaktowy test topologiczny CSR `XL` (1M/3M bez właściwości JSON)** wykonano empirycznie w obu językach (p. 3.4: Python `97.5 MiB`, C# `117.0 MiB`).
2. **Rozmiar `L` (`100 000` węzłów / `300 000` krawędzi):** W rozszerzonym pomiarze przy `3584 MiB` RAM (`stage1_extended_L_and_XL.json`) Python Native ukończył pełny kontrakt zarówno w torze `equiv` (`2027.5 MiB`), jak i `opt` CSR (`2199.2 MiB`), włącznie z zapisem JSON/Binary/SQLite. C# Native (nawet z `DOTNET_GCServer=0` i limitem `3584 MiB`) uległ OOM (`rc=139`) z powodu narzutu boksowania słowników `Dictionary<string, object?>` dla 400k obiektów. Neo4j z heapem `1536m` przekroczyło na `L` domyślny limit puli transakcji `dbms.memory.transaction.total.max = 1.0 GiB` (`MemoryPoolOutOfMemoryError`).
3. **Lokalne Neo4j (`256m` heap z `compose.local.yaml`) na rozmiarze `M`:** W ścisłym limicie lokalnym `256m` heap `L03`/`L04` osiągnęły `RESOURCE_LIMIT_EXCEEDED` na `M` (10k/30k). Po podniesieniu heapu do profilu serwerowego `1536m` oba warianty Neo4j (`L03`/`L04`) pomyślnie ukończyły pełny pomiar `M` (raportowany osobno w tabeli 3.2).
4. **Emulacja sieci:** Testy sieciowe wykorzystały jądrowe `tc/netem` między kontenerami na jednym hoście (WSL2), co wiernie odtwarza opóźnienia TCP, retransmisje RTO i kształtowanie pasma, lecz nie uwzględnia fizycznej asymetrii routingu internetowego ani dedykowanych kart NIC.
5. **Pojedynczy proces Pythona w Etapie VII:** `R01` uruchomiono celowo jako 1 proces `uvicorn` (aby uniknąć ukrytej duplikacji grafu w RAM); skalowanie horyzontalne wielu procesów Pythona wymagałoby zewnętrznej pamięci współdzielonej lub osobnej usługi grafowej.
