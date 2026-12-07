# ADR-GRAPH-002: Architektura trwałego przechowywania, wersjonowania i snapshotowania grafów w InfraTwin Studio

- **Status:** `Proposed` *(brak automatycznych zmian w kodzie produkcyjnym `infratwin-studio`)*
- **Data:** `2026-12-07`
- **Kontekst badawczy:** `GRAPH-BENCH-02` (`EXP-05`, profil `standard`, config `GRAPH-BENCH-02-v1.0`, SHA-256 `d98690f204cbdd49`)
- **Poprzedzające ADR:** [ADR-GRAPH-001 (`GRAPH-BENCH-01`)](../../../graph-processing-architecture-benchmark/results/reports/ADR-GRAPH-PROCESSING-ARCHITECTURE.md)
- **Raport empiryczny:** [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)

---

## 1. Streszczenie decyzji architektonicznej

Na podstawie wyników `GRAPH-BENCH-01` (przetwarzanie i synchronizacja) oraz `GRAPH-BENCH-02` (trwałość, wersjonowanie, snapshotowanie, skalowalność bazy, cache, utrzymanie, recovery i TCO):

1. **Rekomendowana strategia główna:** `P07` (`wynik MCDA = 4.6880`, `#2 = P12: 4.5933`, architektura referencyjna `P10` PG+Neo4j: `2.1191`). PostgreSQL 17 jako jedyne źródło prawdy ze strategią hybrydowych skompresowanych checkpointów i delt przyrostowych (`msgpack+zlib`), z pamięcią podręczną grafów w RAM indeksowaną parą `(graph_id, revision)`, ochroną single-flight przed stampede oraz przyrostową synchronizacją klientów.
2. **Usunięcie Neo4j:** Uzasadnione pomiarami dla wersji desktopowej oraz dla większości wdrożeń webowych i serwerowych InfraTwin Studio (małych, średnich i dużych wieloużytkownikowych). Neo4j w obecnej architekturze nie przechowuje historii rewizji, zwiększa zużycie RAM (`829.3 MiB` vs `214.7 MiB`, redukcja `74.1%`), wydłuża zapis o synchronizację outbox i komplikuje backup/recovery bez mierzalnej korzyści w docelowym profilu obciążenia.

---

## 2. Odpowiedzi na 20 pytań decyzyjnych (Section 19)

1. **Czy usunąć Neo4j z wersji desktopowej InfraTwin Studio?**
   Tak. Wersja lokalna zyskuje redukcję RAM o `74.1%` (oraz `-91%` idle RAM w `GRAPH-BENCH-01`), brak zależności od JVM, krótszy start i prostszy backup pojedynczej bazy.
2. **Czy usunąć Neo4j z wersji serwerowej?**
   Tak, dla standardowych wdrożeń InfraTwin Studio (małych, średnich i dużych wieloużytkownikowych z niezależnymi modelami projektów i środowisk). Warto pozostawić interfejs adaptera zapytań grafowych na wypadek przyszłych wymagań ad-hoc Cypher/GQL.
3. **Czy PostgreSQL wystarcza do trwałego przechowywania grafów?**
   Tak. W Stage I (Case A) obecność tysięcy nieaktywnych grafów nie degraduje istotnie obsługi aktywnego zbioru roboczego (B-tree `O(log N)`), a w Case B pojedyncze grafy do `50 000` węzłów mieszczą się w skompresowanych rekordach `BYTEA` bez limitów sterty JVM.
4. **Czy PostgreSQL wystarcza do przechowywania historii grafów?**
   Tak, pod warunkiem zastąpienia pełnych snapshotów JSONB (`P01`) strategią checkpoint + delta (`P07`/`P08`/`P12`). Redukuje to przyrost dysku o `95.4%` przy zachowaniu `RPO = 0` i ograniczonego kosztu rekonstrukcji `O(k)`.
5. **Jaki model danych zastosować?**
   Hybrydowy model w PostgreSQL 17:
   - tabela rejestru grafów (`digital_twins` z optymistycznym CAS na `revision` i `latest_hash`),
   - tabele bieżącego stanu (`components`, `relationships`) dla spójności relacyjnej, walidacji FK/RBAC i zapytań SQL katalogowych,
   - tabela historii rewizji (`graph_revisions`: `checkpoint` / `delta` / `noop`, `checkpoint_revision`, `state_hash`, skompresowany `BYTEA` `msgpack+zlib`).
   - Opcjonalnie przy wymaganiach audytowych punktowych zapytań SQL na pojedynczych komponentach w przeszłości: dodatkowa tabela temporalna `P03` (`valid_from_rev`, `valid_to_rev`) bez duplikacji dużych obiektów JSONB.
6. **Którą strategię snapshotowania wybrać?**
   Hybrydowe Checkpoint + Delta (`P07` na małej i średniej skali, `P08` z partycjonowaniem powyżej 500 GB / 50k grafów) z detekcją no-op (porównanie kanonicznego SHA-256 zapobiegające zapisywaniu identycznych snapshotów).
7. **Jak często wykonywać checkpointy?**
   Domyślnie co `k = 25` rewizji (punkt na froncie Pareto ze Stage IV równoważący przyrost dysku i czas losowej rekonstrukcji). Dla grafów z częstymi drobnymi edycjami (`<= 1%` zmian) optymalny zakres to `k = 25..50`; dla dużych edycji (`>= 25%` zmian) `k = 5..10`.
8. **Czy stosować adaptacyjne checkpointy (`P12`)?**
   Opcjonalnie w drugim etapie dla wdrożeń średnich i dużych o zmiennym profilu edycji. Mechanizm `P12` (limit długości łańcucha, próg skumulowanego rozmiaru delt `0.65 x checkpoint`, skracanie łańcucha przy wysokim udziale odczytów historycznych) ogranicza degradację przy dużych refaktoryzacjach (25-50% zmian) bez ręcznego strojenia `k`. Na start wystarczy stałe `k = 25`.
9. **Czy stosować deduplikację content-addressed (`P11`)?**
   Nie jako strategię domyślną. Stage II pokazuje, że mimo deduplikacji niezmienionych węzłów `P11` ponosi koszt CPU hashowania elementów przy zapisie, narzut rozmiaru manifestów referencyjnych (`99.8 KiB/rev` przy 500 węzłach) oraz złożoność garbage collection (ref-counting). Kompresja `msgpack+zlib` w `P07` jest szybsza, mniejsza i prostsza w utrzymaniu; `P11` ma sens głównie przy masowym klonowaniu współdzielonych bibliotek szablonów.
10. **Czy stosować partycjonowanie (`P08`)?**
    Nie na małej skali (`< 100 GB` / `< 10k` grafów) ze względu na zbędną złożoność operacyjną. Tak od ~`500 GB` lub `> 50k-100k` grafów / `> 10M` rewizji: deklaratywne `HASH(graph_id)` (16-64 partycji, bez tworzenia osobnej partycji na graf) do równomiernego rozłożenia I/O i `VACUUM`, lub `RANGE(created_at)` (partycje miesięczne/kwartalne), gdy priorytetem jest szybka retencja (`DROP/DETACH PARTITION`) i archiwizacja.
11. **Przy jakiej skali stosować object storage (`P09`)?**
    Powyżej ~`500 GB-2 TB` historii w PostgreSQL (w modelu ekonomicznym zwykle od `>= 50 000-100 000` grafów z retencją 3-5 lat). Stage IX potwierdził redukcję rozmiaru tabel PG o `65.1%` przy 100% integralności SHA-256 i czasie zimnego odtworzenia `20.46 ms`.
12. **Jak zarządzać cache grafów?**
    In-process cache indeksowany niemutowalnym kluczem `(graph_id, revision)` z twardym limitem pamięci (`memory_bounded_rev`) oraz ochroną single-flight przed cache stampede (Stage V). Na serwerze uruchamiać cache w dedykowanym procesie grafowym (unika liniowej duplikacji RSS `Nx` przy 2-8 workerach API); przy wielu workerach bez dedykowanego procesu użyć współdzielonego skompresowanego cache serializowanego (`shared_serialized`). Osobny klaster Redis dla cache grafów nie jest potrzebny przy jednym węźle aplikacyjnym.
13. **Jak synchronizować grafy z klientami?**
    Wersjonowana synchronizacja przyrostowa (`GET /deltas?since_revision=r`) z powiadomieniami push/SSE i weryfikacją ciągłości rewizji. Gdy starsze delty zostały usunięte lub zarchiwizowane (klient długo offline), serwer zwraca `contiguous: false` i klient pobiera skompresowany pakiet checkpoint+delta (zweryfikowane w Stage X).
14. **Czy rekonstrukcję wykonywać lokalnie, czy zdalnie?**
    Hybrydowo: dla interaktywnych sesji edycji i analizy preferować transfer skompresowanego pakietu (checkpoint + delty) i lokalną rekonstrukcję po stronie klienta (Stage X: redukcja transferu sieciowego o 91%, odciążenie CPU serwera, lokalny Blast Radius w `< 0.1 ms` niezależnie od RTT `0-200 ms`). Zdalną rekonstrukcję na serwerze zachować dla lekkich klientów webowych bez lokalnego silnika oraz dla pojedynczych wywołań API i raportów.
15. **Kiedy należy ponownie rozważyć zastosowanie Neo4j?**
    Przy spełnieniu co najmniej jednego z mierzalnych progów:
    - pojedynczy spójny graf produkcyjny przekracza `100 000-500 000` węzłów i nie mieści się w budżecie RAM procesu Python/CSR oraz wymaga wieloskokowych zapytań przekrojowych w czasie rzeczywistym;
    - produkt wprowadzi otwarte zapytania ad-hoc użytkowników w języku Cypher/GQL ponad wieloma organizacjami;
    - wymagana jest natywna analityka GDS (Graph Data Science) na wielomilionowych grafach przekraczających pamięć pojedynczego serwera.
16. **Jakie elementy obecnej architektury można bezpiecznie usunąć?**
    - Kontener i usługę `neo4j` (najpierw profil desktop/local, następnie serwerowy);
    - proces `graph-worker` oraz kod projekcji `app/persistence/neo4j_graph.py`;
    - tabelę `outbox_events` (jeśli służy wyłącznie projekcji Neo4j; jeśli zasila inne integracje, zachować jako ogólny outbox) oraz kolumnę `digital_twins.graph_revision` i błędy `HTTP 409` wynikające z opóźnienia projekcji;
    - pełne niekompresowane snapshoty JSONB (`P01`) zastąpione przez `P07`.
17. **Jakie elementy należy zachować?**
    - PostgreSQL 17 jako jedyne autorytatywne źródło prawdy (`ACID`, `fsync=on`, `synchronous_commit=on`);
    - optymistyczną kontrolę współbieżności CAS na `digital_twins.revision` (`expected_revision` -> `HTTP 409`);
    - deterministyczny, kanoniczny hash stanu SHA-256 i niezależny orakl weryfikacyjny;
    - Pythonowy silnik grafowy (`compute_impact_from_model` rozbudowany o strukturę CSR/indeks sąsiedztwa z `GRAPH-BENCH-01`) oraz interfejs repozytorium pozwalający na przyszłą wymianę backendu.
18. **Jakie warunki muszą zostać spełnione przed migracją?**
    - Przejście testów parzystości kanonicznego hasha i Blast Radius między starym API Neo4j a nowym silnikiem Python + `P07` na rzeczywistych modelach z `infratwin-studio`;
    - pełna izolacja rewizyjna (żadna symulacja ani widok nie miesza danych z dwóch różnych rewizji);
    - potwierdzone testy odzyskiwania `pg_dump`/`pg_restore` oraz weryfikacja retencji historii;
    - test obciążeniowy Stage XI dla docelowej liczby równoczesnych użytkowników.
19. **Jak przeprowadzić migrację bez utraty danych i historii?**
    1. Dodać nową tabelę `graph_revisions` (`P07`) obok istniejącej `snapshots` (zero downtime).
    2. Uruchomić dual-write w `save_model` i `create_snapshot` (zapis do nowej historii z kanonicznym SHA-256).
    3. Wykonać jednorazowy backfill istniejących wierszy z `snapshots` do skompresowanych checkpointów `P07`, weryfikując SHA-256 każdego przeniesionego snapshotu.
    4. Przełączyć odczyty `/graph` i `/impact` na silnik Python + revision cache za flagą funkcyjną (`GRAPH_ENGINE=pg_native`), porównując w trybie shadow wyniki z Neo4j przez ustalony okres karencji.
    5. Po potwierdzeniu 0 niezgodności wyłączyć `graph-worker` i kontener Neo4j, a stare tabele usunąć po wykonaniu pełnego backupu.
20. **Jakie mechanizmy rollbacku są potrzebne?**
    - Flaga konfiguracyjna `GRAPH_ENGINE=neo4j | pg_native` utrzymywana przez 1 cykl wydawniczy;
    - zachowanie niezmodyfikowanych tabel `snapshots` oraz `components`/`relationships` do czasu akceptacji produkcyjnej (ponieważ PostgreSQL jest źródłem prawdy, Neo4j można odbudować z PG skryptem `rebuild_graph.py`, co zweryfikowano w Stage VIII z 100% parzystością);
    - wersjonowane migracje Alembic z jawną procedurą `downgrade` oraz pełny snapshot bazy przed usunięciem kolumn.

---

## 3. Rozdzielone rekomendacje według profilu wdrożenia

| Profil wdrożenia | Zmierzona granica (lab) | Prognozowana granica (produkcja) | Rekomendowany stos | Neo4j |
|---|---|---|---|---|
| **Wersja desktopowa (Local-First)** | Do 10k-50k węzłów w `< 250 MiB` RAM | Do 50k węzłów / 1k lokalnych projektów | Local PG/SQLite + `P07` (`k=25`) + in-process `(id, rev)` cache | **Usunąć** |
| **Aplikacja webowa (SaaS / SPA)** | `c=1..100` klientów, WAN `0-200 ms` RTT | Tysiące użytkowników, cienki lub gruby klient | PG 17 + `P07` + dedykowany proces cache + delta sync / SSE | **Usunąć** |
| **Mały serwer (1-20 zespołów, <10k grafów)** | `10 000` grafów w PG przy stabilnym odczycie | `< 100 GB` PG, `< 8 GB` RAM | PG 17 (bez partycjonowania) + `P07` (`k=25`) + single-flight rev cache | **Usunąć** |
| **Średnie wdrożenie (10k-100k grafów)** | Przetestowane mechanizmy `P08`/`P09`/`P12` | `100 GB - 2 TB`, `16-64 GB` RAM | PG 17 + `P08` (`HASH(graph_id)` 16-32 part.) + `P12` adaptacyjne + dedykowany graph-cache | **Usunąć** |
| **Duże wdrożenie wieloużytkownikowe (>100k-1M grafów)** | Ekstrapolacja z pomiarów jednostkowych + MC | `> 2 TB` łącznej historii, wieloletnia retencja | PG 17 (`P08` `RANGE(created_at)` + `HASH`) + `P09` (S3 cold tier po 6 mies.) + read replicas | **Usunąć** *(chyba że spełnione warunki z pkt 15)* |
