# ADR-GRAPH-001: Architektura przetwarzania, przechowywania i synchronizacji grafów w InfraTwin Studio

- **Status:** `Proposed` *(nie wdrożono automatycznie do kodu produkcyjnego `infratwin-studio`)*
- **Data:** `2026-12-04`
- **Kontekst badawczy:** `graph-processing-architecture-benchmark` (Eksperyment 04 w `infratwin-compute-lab`, konfiguracja `GRAPH-BENCH-01-v1.0`)
- **Raport empiryczny:** [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)
- **Instrukcja odtworzenia:** [METHODOLOGY_AND_REPRODUCTION.md](METHODOLOGY_AND_REPRODUCTION.md)

---

## 1. Kontekst i problem

Obecna architektura InfraTwin Studio (`ARCH-C`) utrzymuje kanoniczny model infrastruktury w PostgreSQL 17 (ADR-002), a równolegle utrzymuje projekcję grafową w `Neo4j 5.26-community` poprzez asynchroniczny `graph-worker`. Neo4j obsługuje wyłącznie dwa endpointy (`GET /twins/{id}/graph` oraz `GET /twins/{id}/components/{cid}/impact`, przy czym drugi posiada już fallback w Pythonie `compute_impact_from_model`), natomiast wymaga uruchamiania kontenera Neo4j oraz JVM także w trybie lokalnym.

Badanie `GRAPH-BENCH-01` zweryfikowało empirycznie 9 architektur (`ARCH-A` do `ARCH-I`) na 4 w pełni zweryfikowanych implementacjach referencyjnych (`Python Native`, `C#/.NET 10 Native`, `Python+Neo4j`, `C#+Neo4j`) w 7 etapach pomiarowych oraz w analizie wrażliwości (OAT, 5 scenariuszy Monte Carlo z rozkładem jednorodnym i Dirichleta oraz front Pareto 11D/4D/2D).

---

## 2. Rozważane alternatywy

1. **`ARCH-I` (Rekomendowana, wynik: `4.5175`, 4D/11D Pareto, `100.00%` w `MC-03 ±25%`, `99.32%` w `MC-03 Dir(25)`):** Jednolity silnik grafowy Python Native (lokalnie z SQLite WAL / snapshotem binarnym lub odbudową z lokalnego PostgreSQL, na serwerze współdzielony graf w RAM w jednym dedykowanym procesie z atomową podmianą `S08`, aktualizacją zdarzeniowo-przyrostową `S05`/`S07` oraz synchronizacją różnicową klienta `C05`/`C06`/`C07`), **całkowite usunięcie Neo4j**. Głównym mierzalnym kompromisem jest opóźnienie świeżości cache klienta (`freshness = 1.786` w skali 1..5 przez ok. `69.5 ms` synchronizacji delty pod `50 ms` WAN).
2. **`ARCH-A` (wynik: `3.8416`, 4D/11D Pareto):** Python Native lokalnie i zdalnie bez lokalnego cache/delt klienta (wyższa świeżość bezpośrednia `3.213` i najniższa złożoność, lecz płaci pełne RTT na każdym zapytaniu WAN).
3. **`ARCH-H` (wynik: `3.6624`, 11D Pareto):** Lokalny cache Python Native + synchronizacja delta + zdalne Neo4j (najlepsza opcja zachowująca serwerowe Neo4j i trwałość `D3`, ale obciążona utrzymaniem dwóch silników zapytań: Python + Cypher).
4. **`ARCH-B` (wynik: `3.4878`, 4D/11D Pareto, wygrywa `0.46%-2.98%` w szerokim Dirichlecie oraz OAT przy `freshness > 30.32%`):** C# / .NET 10 Native bez Neo4j. Zapewnia najwyższą szybkość czystych obliczeń od skali `M` (`2.35x` szybszy build `M`, `29.5x` kompaktowy CSR `XL`), najkrótszy czas propagacji zdarzeniowej (`19.12 ms`) i redukcję CPU serwera w WAN o `38.0%-41.2%`, lecz podnosi zużycie RAM (`2.0x-2.1x`), osiąga OOM dla pełnych słowników JSON na `L` (`3584 MiB`), wymaga utrzymania drugiego ekosystemu i podpisywania Authenticode na Windows 11.
5. **`ARCH-C` (stan obecny, wynik: `2.2134`, 11D Pareto wyłącznie dzięki `migration_cost = 5.0`):** Python + Neo4j lokalnie i zdalnie.
6. **Pozostałe warianty (`ARCH-D`, `ARCH-E`, `ARCH-F`, `ARCH-G`, wyniki `2.0764-3.0721`):** Zdominowane w 4D makro Pareto. W szczególności heterogeniczne `ARCH-E` (`2.6050`) łączy dwa języki i dwa silniki bez korzyści dla użytkownika końcowego.

---

## 3. Proponowana decyzja

**Przyjąć etapowo architekturę `ARCH-I`:**

1. **Etap wdrożenia 1 (wersja lokalna):**
   - Usunąć kontener `neo4j` i proces `graph-worker` z lokalnego profilu InfraTwin Studio (`compose.local.yaml` / desktop).
   - Zastąpić odczyt grafu i analizę `impact` jednym silnikiem grafowym Python Native w RAM, zasilanym z lokalnego PostgreSQL lub SQLite WAL (`D2`) z opcjonalnym snapshotem `msgpack+zlib` (`0.87 MB` dla grafu 10k/30k).
2. **Etap wdrożenia 2 (architektura klient-serwer):**
   - Zachować PostgreSQL 17 jako autorytatywne źródło prawdy (`D2`), a na serwerze uruchamiać współdzielony graf w RAM w dedykowanym procesie grafowym (eliminując liniową duplikację `4.06x` przy 4 workerach `uvicorn`), odświeżany zdarzeniowo-przyrostowo (`S05`/`S07`) z atomową podmianą snapshotu (`S08`).
   - Wdrożyć synchronizację klienta opartą o wersjonowane delty (`C05`), powiadomienia SSE (`C06`) i hybrydowe wykonywanie zapytań (`C07`: interaktywne zapytania lokalnie w `0.018 ms`, zapisy i operacje autorytatywne na serwerze).
   - Pozostawić czysty interfejs adaptera repozytorium grafowego, aby w razie zmiany wymagań umożliwić przejście do `ARCH-H` lub kompaktowego silnika CSR w C#/Rust.

---

## 4. Podstawa empiryczna

- **Redukcja zasobów lokalnych (H03):** Idle RAM spada z `472.72 MiB` (`L03`) do `43.72 MiB` (`L01`, `-90.8%`), cold ready z `24.890 s` do `3.411 s` (`-86.3%`), recovery z `31.756 s` do `3.399 s` (`-89.3%`), dysk dla `M` z `546.1 MB` do `0.87 MB` (`msgpack+zlib`) lub `9.12 MB` (`SQLite WAL`).
- **Odporność na limity pamięci:** Lokalne Neo4j (`256m` heap) nie ukończyło grafu `M` (`FAILED`). Python Native obsłużył pełny kontrakt `M` (`301.5 MiB`) i `L` (`2026.8 MiB`), a kompaktowy CSR `XL` (`1M/3M`) zmieścił się w `97.6 MiB` (Python) i `117.6 MiB` (C#).
- **Zanikanie przewagi C# w WAN (H07, H08, H11):** Przy `100-200 ms` RTT różnica E2E między Python Native i C# Native jest bliska zera (`-0.52%` / `+0.03%`, `Cliff's Delta = +0.080..+0.100`), a przy `c=25..100` przepustowość LAN i WAN jest zbliżona (`96.8` vs `95.8 RPS` LAN, `71.39` vs `71.45 RPS` WAN). C# zachowuje stabilną redukcję CPU serwera (`-38.0%` do `-41.2%`), lecz kosztem `2x` RAM i drugiego stosu.
- **Efektywność synchronizacji `C05`/`C07` (H09):** Redukcja transferu o `82.0%` w 5 cyklach, lokalny czas zapytania `0.018 ms` wobec `52.90 ms` w `C02` pod `50 ms` WAN, próg opłacalności `>= 4` zapytania.

---

## 5. Zastrzeżenia metodologiczne i warunki ponownej oceny decyzji

- Cztery pary z 11 kryteriów macierzy wykazują silną korelację (`|r| >= 0.89`: `remote_perf <-> scalability`, `client_res <-> deploy_cx`, `reliability <-> maint_cx`, `server_res <-> reliability`), co wzmacnia punktację wariantów bez JVM/Neo4j z cache klienta.
- W pełnej przestrzeni 11 kryteriów każda z 9 architektur jest niezdominowana (Pareto-optymalna), więc wybór `ARCH-I` wynika z profilu wag InfraTwin Studio, a nie z absolutnej dominacji we wszystkich wymiarach.
- `ARCH-I` ponosi mierzalny koszt opóźnienia synchronizacji lokalnego cache (`~69.5 ms` pod `50 ms` WAN).

Decyzję należy zrewidować (kierunek `ARCH-B` lub `ARCH-H`), jeżeli zajdzie którykolwiek z warunków:
1. Wymóg natychmiastowej spójności bez lokalnego cache klienta (waga `freshness > 25%-30%` w OAT) przy wysokim obciążeniu obliczeniowym (`ARCH-B`).
2. Wzrost pojedynczego grafu powyżej `50 000` węzłów z wymogiem budowy poniżej `200 ms` (gdzie kompaktowy CSR w C# lub Rust daje `10x-29x` przyspieszenia).
3. Priorytet minimalizacji rachunku za vCPU serwera przy bardzo dużym ruchu WAN/LAN, gdzie `-38%` do `-41%` CPU na 1 000 żądań kompensuje koszt drugiego stosu i wyższego RAM.
4. Wymaganie produktowe na otwarte zapytania ad-hoc użytkowników w języku Cypher/GQL lub przekrojowe transakcyjne zapytania między wieloma organizacjami przekraczające RAM pojedynczego węzła (`ARCH-H`).
