# ADR-GRAPH-001: Architektura przetwarzania, przechowywania i synchronizacji grafów w InfraTwin Studio

- **Status:** `Proposed` *(nie wdrożono automatycznie do kodu produkcyjnego `infratwin-studio`)*
- **Data:** 2026-12-04
- **Kontekst badawczy:** `graph-processing-architecture-benchmark` (Eksperyment 04 w `infratwin-compute-lab`)
- **Pełny raport empiryczny:** [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)

---

## 1. Kontekst i problem

Obecna architektura InfraTwin Studio (`ARCH-C`) utrzymuje kanoniczny model infrastruktury w PostgreSQL 17 (ADR-002), a równolegle synchronizuje projekcję grafową do bazy `Neo4j 5.26-community` poprzez asynchroniczny `graph-worker`. Audyt kodu źródłowego `infratwin-studio` (wyłącznie do odczytu) wykazał, że Neo4j obsługuje jedynie dwa endpointy (`GET /twins/{id}/graph` oraz `GET /twins/{id}/components/{cid}/impact`, przy czym ten drugi ma już czysty fallback w Pythonie `compute_impact_from_model`), natomiast wymaga uruchamiania osobnego kontenera Neo4j i maszyny wirtualnej JVM również w trybie lokalnym.

Celem decyzji jest wybór docelowej architektury przetwarzania grafów dla wersji lokalnej oraz klient-serwer na podstawie zweryfikowanych danych empirycznych.

---

## 2. Rozważane alternatywy

Przeanalizowano dziewięć wariantów architektonicznych (`ARCH-A` do `ARCH-I`):

1. **`ARCH-I` (Rekomendowana, wynik `4.595`, Pareto-optymalna, `100%` wygranych w 10k MC):** Jednolity silnik grafowy Python Native (lokalnie z SQLite WAL / snapshotem binarnym lub odbudową z lokalnego PG; na serwerze współdzielony graf w RAM z atomową podmianą `S08`, aktualizacją zdarzeniowo-przyrostową `S05`/`S07` z PG outbox oraz synchronizacją różnicową klienta `C05`/`C06`/`C07`), **całkowite usunięcie Neo4j**.
2. **`ARCH-A` (wynik `4.395`, Pareto-optymalna):** Python Native lokalnie i zdalnie bez lokalnego cache/delt klienta (prostsza, ale wrażliwa na WAN RTT).
3. **`ARCH-B` (wynik `4.168`, Pareto-optymalna):** C# / .NET 10 Native lokalnie i zdalnie bez Neo4j (najwyższa przepustowość LAN `226 RPS`, `12.4x` szybsza budowa kompaktowego CSR `1M/3M` i najniższe CPU/1k żądań, ale wysoki koszt migracji z Pythona, `2.15x` wyższy aktywny RAM na grafie `M`, OOM pełnych słowników JSON na `L` przy `3584m` oraz wymagania podpisywania Authenticode na Windows 11).
4. **`ARCH-H` (wynik `3.863`):** Lokalny silnik/cache Python Native + synchronizacja delta + zdalne Neo4j (najlepsza opcja zachowująca Neo4j po stronie serwerowej, lecz obciążona utrzymywaniem dwóch silników zapytań: Python + Cypher).
5. **`ARCH-C` (stan obecny, wynik `2.743`):** Python + Neo4j lokalnie i zdalnie.
6. **Pozostałe warianty (`ARCH-D`, `ARCH-E`, `ARCH-F`, `ARCH-G`, wyniki `2.88-3.61`):** Zdominowane w sensie Pareto; w szczególności heterogeniczne łączenie C# lokalnie z Python+Neo4j zdalnie (`ARCH-E`, `3.138`) wprowadza dwa języki i dwa silniki zapytań bez korzyści odczuwalnej przez użytkownika.

---

## 3. Proponowana decyzja

**Przyjąć etapowo architekturę `ARCH-I`:**

1. **Etap wdrożenia 1 (wersja lokalna, natychmiastowa wartość):**
   - Usunąć całkowicie kontener `neo4j` i proces `graph-worker` z lokalnego profilu InfraTwin Studio (`compose.local.yaml` / desktop).
   - Zastąpić odczyt grafu i analizę `impact` jednym, wspólnym silnikiem grafowym Python Native w RAM, zasilanym z istniejącego lokalnego magazynu (PostgreSQL lub lokalny SQLite WAL `D2`) z opcjonalnym szybkim cache binarnym `msgpack+zlib` (`0.87 MB` dla grafu 10k/30k, odbudowa `435 ms`).
   - Zachować istniejący kontrakt API i 100% zgodności z niezależnym oraklem referencyjnym.
2. **Etap wdrożenia 2 (architektura klient-serwer):**
   - Utrzymywać PostgreSQL 17 jako autorytatywne źródło prawdy (ACID `D2`), a po stronie serwerowej utrzymywać współdzielony graf w RAM (w jednym dedykowanym procesie grafowym, aby uniknąć wieloprocesowej duplikacji RAM workerów `uvicorn`) odświeżany zdarzeniowo-przyrostowo (`S05`/`S07`) z atomową podmianą snapshotu (`S08`) przy większych przebudowach (`> 25%` zmian).
   - Wdrożyć synchronizację klienta opartą o wersjonowane delty (`C05`) z powiadomieniami SSE (`C06`) i hybrydowym wykonywaniem zapytań (`C07`: interaktywne zapytania na lokalnym cache w `0.02 ms`, operacje autorytatywne/zapisowe na serwerze).
   - Wyłączyć Neo4j również w domyślnym wdrożeniu serwerowym (zachowując interfejs adaptera, gdyby przyszłe wymagania uzasadniły opcjonalny plugin `ARCH-H`).

---

## 4. Podstawa empiryczna (kluczowe pomiary)

- **Redukcja zasobów lokalnych (H03):** Idle RAM spada z `449.5 MiB` (`L03`) do `40.4 MiB` (`L01`, **`-91.0%`**); czas gotowości z `13.91 s` do `2.84 s` (`-79.6%`); recovery po restarcie z `18.93 s` do `1.67 s` (`-91.2%`); dysk dla grafu `M` (10k/30k) z `546.1 MB` do `0.87 MB` (`msgpack+zlib`) lub `9.12 MB` (`SQLite WAL`).
- **Niezawodność na limicie pamięci i skalowalność `M`/`L`/`XL`:** Lokalne Neo4j (`256m` heap) przekroczyło limit pamięci na grafie `M` (10k/30k); dopiero po podniesieniu heapu do `1536m` ukończyło `M` (`5484 ms` build / `8.02 ms` rev_deps w Pythonie; `3119 ms` / `5.35 ms` w C#), nadal przekraczając pulę transakcji `1.0 GiB` na `L` (100k/300k). Python Native obsłużył pełny kontrakt `M` (`301 MiB`) oraz `L` (`2027 MiB` `equiv`, `2199 MiB` `opt`), a przy oddzieleniu samej topologii w kompaktowym CSR skala `XL` (`1M/3M`) zajęła jedynie `97.5 MiB` w Pythonie i `117.0 MiB` w C#.
- **Szybkość zapytań (H02):** Lokalny Python Native jest **`473x` szybszy** w analizie blast radius na `S` (`0.011 ms` vs `5.20 ms` Neo4j) i ponad **`1000x` szybszy** na `M` (`0.004 ms` vs `8.02 ms` Neo4j `1536m`) bez narzutu protokołu Bolt.
- **Zanikanie przewagi C# w WAN i w Neo4j (H07, H08, H11):** Przy realistycznym open-loop `50 RPS` różnica `p95` między Python Native a C# Native wynosi jedynie `2.2 ms` (`13.5` vs `11.3 ms`). W WAN `50 ms / 100 Mb/s` przepustowość wszystkich 4 wariantów zbiega do `61-78 RPS`, a na zapytaniach Neo4j wybór języka ma wpływ `< 2-3%` przy `RTT >= 20 ms`. W topologii 3-warstwowej już `10 ms` RTT między backendem a Neo4j dodaje `+31.5 ms` do każdego zapytania niezależnie od języka.
- **Efektywność synchronizacji delta i cache (H05, H06, H09):** `C05` oszczędza `82.0%` transferu w 5 cyklach (`80.8% - 99.97%` na pojedynczej delcie) i skraca medianę zapytań pod `50 ms` WAN z `52.24 ms` (`C02`) do `0.022 ms` przy progu zwrotu zaledwie `>= 4` zapytań. Atomowa podmiana `S08` eliminuje odczyt częściowych stanów i obniża ogon `p95` czytelników o `22-71%`.

---

## 5. Konsekwencje i kompromisy

### Pozytywne
- Jeden język (Python) i jeden silnik grafowy dla trybu lokalnego i serwerowego: **zero rozjazdu semantyki zapytań**.
- Całkowite usunięcie JVM, kontenera Neo4j, workera projekcji i błędów desynchronizacji PG <-> Neo4j.
- Natychmiastowa praca offline i podmilisekundowa responsywność UI nawet przy słabym łączu WAN.
- Mniejsze zużycie RAM zarówno na komputerze użytkownika (`-409 MiB`), jak i na serwerze (`-707 MiB` przy 25 grafach `S`).

### Negatywne i wymagane zabezpieczenia
- **Brak języka Cypher:** Ewentualne przyszłe ad-hoc zapytania analityczne będą wymagać zdefiniowania jawnych operacji w kontrakcie Pythona (lub dedykowanego eksportu).
- **Wieloprocesowość Pythona:** Uruchamianie wielu niezależnych workerów HTTP `uvicorn` z kopią grafu w każdym procesie powiela RAM liniowo (`4 workery = 4.0x RAM`). Wymaga utrzymywania współdzielonego grafu w dedykowanym procesie/serwisie grafowym (lub pamięci współdzielonej / 1 procesie async z zadaniami CPU delegowanymi poza pętlę zdarzeń).
- **Własny kod silnika i protokołu delt:** Wymaga pokrycia testami właściwościowymi i oraklem referencyjnym (wzorzec gotowy w `validation/`).

---

## 6. Ograniczenia badania i warunki rewizji decyzji w przyszłości

Niniejszą decyzję należy ponownie rozważyć (przejście ku `ARCH-B` dla serwera lub `ARCH-H` z opcjonalnym Neo4j), jeżeli wystąpi którykolwiek z poniższych warunków:

1. **Wzrost skali pojedynczego projektu powyżej `50 000` węzłów / `150 000` krawędzi** przy jednoczesnym wymogu czasu budowy `< 200 ms` lub utrzymywania setek wielkich grafów przekraczających RAM pojedynczego węzła serwerowego.
2. **Stałe obciążenie serwerowe przekraczające `150-200 RPS` ciężkich zapytań wielopoziomowych na węzeł w sieci LAN**, gdzie pojedynczy proces Pythona osiąga saturację CPU/GIL i uzasadnia wyodrębnienie wielowątkowego silnika obliczeniowego (np. C#/.NET lub Rust) za tym samym kontraktem.
3. **Pojawienie się wymagania produktowego na otwarte, definiowane przez użytkownika zapytania grafowe ad-hoc (Cypher/GQL)** lub zaawansowane algorytmy grafowe z ekosystemu Neo4j GDS wykraczające poza katalog operacji InfraTwin Studio.
4. **Konieczność jednoczesnych transakcyjnych zapytań grafowych przekrojowych pomiędzy wieloma organizacjami/projektami**, których łączny rozmiar wyklucza materializację w RAM.
