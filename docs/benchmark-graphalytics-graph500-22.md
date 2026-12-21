# LDBC Graphalytics on graph500-22 (derived `graph500-22-w`), warm and validated, compute-only timing re-measured 2026-10-07

Dataset: `graph500-22` as `graph500-22-w` (2,396,657 vertices, 64,155,735 undirected edges, stored once; ids 6 and 248533 swapped, constant weight 1.0). Official algorithms BFS, CDLP, LCC, PR, WCC.
Machine: MacBook Pro M5 Pro, 48 GB, AC power, Docker Desktop 32 GB, 5-minute limit per operation, 12 GB heap for JVM systems, ArcadeDB `26.11.1-SNAPSHOT`
(ArcadeDB `main` @ `cbf701d66e`, with the Q9 fix #9282 and the CDLP tie-break #9285), Temurin 25 with `-XX:+UseCompactObjectHeaders`. Raw logs: `weekly-results/20261006-graph500-22-w/` (validation), `weekly-results/20261007-compute-only*/` (timings, see DECISIONS-2026-10-07.md).
This replaces the cold, unvalidated single-run table of 2026-10-03 in [`results-m5-multivendor-2026-10-03.md`](../results-m5-multivendor-2026-10-03.md).

| System | Load | PageRank | WCC | BFS | LCC | CDLP | Peak memory (GiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| ArcadeDB embedded | 114.5 | **0.268** | **0.013** | 0.076 | **46.9** | **1.78** | 1.6\*\* |
| ArcadeDB Docker | 101† | 0.362 | 0.014 | **0.039** | 48.6 | 3.58 | 12.9 |
| Neo4j | 2017† | 13.1 | 0.060 | 1.08ʷ | 229ʷ | N/A | 13.3 |
| Kuzu | 53.8† | 3.30 | 0.854 | 0.161 | N/A | N/A | 1.6 |
| LadybugDB | 10.1† | N/A | N/A | 16.6 | N/A | N/A | 1.7 |
| DuckPGQ | 0.57† | 16.5✗ | 5.15 | timeout‡ | 119 | N/A | 12.2 |
| Memgraph | 932§ | 19.0 | OOM | 10.2 | N/A | timeout | 30.3 |
| ArangoDB 3.11.14 | 1700† | 252ʷ◊ | 83.0 | OOM¶ | N/A | timeout | 30.4 |
| FalkorDB | 348.5 | 2.19✗ | 2.03 | 0.163 | N/A | 20.8✗ | 15.7 |
| HugeGraph | 34.2† | 7.08 | 0.706 | 0.418 | timeout | 22.6✗ | 7.8 |

- Seconds, warm medians (the first call of every algorithm is an untimed warm-up; median of 3 timed runs, 5 in the embedded ArcadeDB JVM which is launched 3 times and the median of those is shown; when the warm-up call takes longer than 60 s there is a single timed run). Bold = fastest valid result in the column.
- **✗** = the output was exported in full and **failed** the check against the official `graph500-22` reference outputs, so the time is shown for completeness and is not ranked. **N/A** = the system has no implementation (or its extension does not load). **timeout** = the 5-minute limit per operation. **OOM** = the system ran out of memory inside Docker Desktop's 32 GB.
- Every other cell was validated at 100% against the official reference (BFS and CDLP exact, WCC same partition, PageRank and LCC within 1e-4), after swapping ids 6 and 248533 back (the derived `graph500-22-w` swaps them so that the official BFS source 248533 is the vertex 6 the drivers use, and it carries a constant edge weight of 1.0). SSSP is not part of `graph500-22` (no weights, no reference output) and was skipped for every system.
- \*\* The embedded benchmark is launched as a plain Java process without the memory sampler of the multi-vendor harness, so the process peak was not measured; the table shows its live heap after a full GC (1.6 GiB, 3.6 GiB in the first launch). It uses a fixed 12 GB heap.
- † The load time is the remembered original load of the same database (2026-10-03 / 2026-10-04); the data was reused in this run. The ArcadeDB Docker database was built on 2026-10-03 by the 26.10.1-era embedded loader; the embedded benchmark loaded its own database in this run. Load times are not like for like (ArcadeDB loads with its embedded Java loader, the other server systems through Python batches over the network, FalkorDB with its bulk loader).
- ‡ DuckPGQ's BFS ran for 20 minutes without finishing (DuckDB does not honour the in-process interrupt while its shortest-path operator runs); the run was ended by hand. The same happens on `datagen-7_5-fb`.
- § Memgraph stores every edge in both directions (128M edge records): the load includes the one-off reverse-edge step (553 s). WCC and CDLP exceed the 31-32 GiB the engine may use in Docker's 32 GB; they fail inside the engine.
- ¶ ArangoDB's container was killed by the out-of-memory limit (peak 30.6 GiB) during BFS, after PageRank (261.9 s, one timed run) and WCC (106.4 s, one timed run); CDLP hit the 5-minute limit and the AQL LCC query is rejected.
- OrientDB and YouTrackDB are not run on `graph500-22` (decision 2026-12-20): on `datagen-7_5-fb`, with about half the edges, their BFS already takes minutes (OrientDB 253 s, YouTrackDB over the 5-minute limit) and each load takes 26 to 34 minutes, so on this graph they would take hours without a result worth comparing. The default vendors leave them out for this dataset; name them to run them anyway.

Reproduce: `cd ldbc-native && GRAPHALYTICS_DATASET=graph500-22-w GRAPHALYTICS_SKIP=sssp python3 benchmark.py <vendor>` (add `GRAPHALYTICS_DUMP_DIR=<dir>` to export and validate the outputs, and `--vendor-timeout 5400` for the slow loaders); embedded ArcadeDB: `java ... -Dgraph=graph500-22-w -Dskip.sssp=true -Ddb.path=<dir> ArcadeDBEmbeddedBenchmark`. Docker Desktop needs 32 GB for the in-memory systems.

## Per system

- **ArcadeDB embedded** (Graph Analytical View): all five algorithms valid. CDLP uses the tie-break by vertex id from [ArcadeData/arcadedb#9285](https://github.com/ArcadeData/arcadedb/issues/9285) (rank built once, outside the timed call). 22 vertices (the community of vertex 6) settle on label 17 instead of 6 because ids 6 and 248533 are swapped in the derived dataset, which changes the "smallest id" tie-break for that community; `validate_outputs.py` counts these as `swap_tie_break`, not as mismatches. LCC is the slow one (46.9 s), as in the earlier cold run (44.3 s).
- **ArcadeDB Docker**: all five valid (CDLP with the same 22 swap tie-break vertices). The server needs `-Darcadedb.server.httpQueryMaxResultRows=5000000` for the full 2.4M-row exports (the default cap is 1,000,000 rows); the timed calls are compute only (a summary row, see the method note in [the datagen page](benchmark-graphalytics-multivendor.md)); re-measured 2026-10-07 (the earlier row used a bare `count(*)`: PageRank 0.59, WCC 0.09, BFS 0.24, LCC 60.1, CDLP 4.33). The CDLP summary has one label fewer than the reference (the 22 swap tie-break vertices). The GraalVM native-image build of the same server was measured against a same-commit JVM image on this graph (compute equal to 1.6x slower, 4.5x faster start, 20% less memory): [benchmark-arcadedb-native-image.md](benchmark-arcadedb-native-image.md); that series gave higher JVM times than this row (LCC 91 s against 48.6 s) for a reason that is not known, so the two are not mixed.
- **Neo4j (GDS)**: PageRank, WCC and BFS valid; LCC exceeds 5 minutes (15 s on `datagen-7_5-fb`); no CDLP in the driver.
- **Kuzu**: PageRank, WCC and BFS valid; no LCC or CDLP. **LadybugDB**: only BFS runs (the `algo` extension for macOS arm64 fails to load), valid.
- **DuckPGQ**: WCC valid; PageRank fails validation (`pagerank()` has no iteration or damping parameter); LCC timeout; BFS does not finish.
- **Memgraph**: PageRank and BFS valid; WCC and CDLP run out of memory.
- **ArangoDB**: PageRank and WCC were timed (single runs); see the table for their validation state.
- **FalkorDB**: WCC and BFS valid; PageRank fails (no parameters); CDLP finds the same communities as the reference with other label values, which the exact-match rule rejects.
- **HugeGraph (Vermeer)**: PageRank, WCC and BFS valid; CDLP returns other label values; LCC timeout.

## Harness problems found and fixed during this run

- ArcadeDB Docker: the server capped HTTP result sets at 1,000,000 rows, so the validation exports failed; raised for the benchmark container.
- Memgraph: the one-off reverse-edge load step ran under the 5-minute per-operation limit, was cut off, and the algorithms then ran on a graph with only some reverse edges (PageRank 0.04% valid). The step now has a 40-minute bound and stops the vendor if it still fails; the database was reloaded (`--reset`).
- FalkorDB: the bulk loader's Redis client timed out sending the 128M edge records (`Timeout writing to socket`); the loader now gets `socket_timeout=3600`.
- Exports that hang (HugeGraph and Neo4j LCC re-run the slow algorithm for the export): every export is now bounded to 10 minutes (`DUMP_TIMEOUT`), and an algorithm listed in `GRAPHALYTICS_SKIP` is neither timed nor exported. Two vendor children (DuckPGQ BFS, HugeGraph LCC export) had to be ended by hand because their clients ignore the alarm.
- Validator: for derived datasets with swapped ids, CDLP labels equal to a swapped id can legitimately differ (see above); they are counted as `swap_tie_break`.
- Embedded Java benchmark: `-Dgraph=<dataset>` and `-Dskip.sssp=true`.

## Client view: wall-clock time of the same calls (seconds)

The tables above show the engine-reported compute time (rule and per-engine definitions in [the datagen page](benchmark-graphalytics-multivendor.md)); ʷ = the engine reports no time, wall-clock shown; ◊ = timed out in the last pass, the value is the wall-clock of an earlier pass (ArangoDB varies by 1.5x between passes). ArcadeDB Docker is the median of three runs on image `753d7332` (`26.11.1-SNAPSHOT` built after #9443; the tag moves, the datagen page uses the later image `00d42e12`).

| System (client view) | PageRank | WCC | BFS | LCC | CDLP |
|---|---:|---:|---:|---:|---:|
| ArcadeDB Docker | 1.68 | 0.76 | 0.93 | 49.9 | 4.46 |
| Neo4j | 13.6 | 0.29 | 1.08 | 229 | N/A |
| Kuzu | 3.30 | 0.85 | 0.16 | N/A | N/A |
| LadybugDB | N/A | N/A | 16.6 | N/A | N/A |
| DuckPGQ | 12.9 | 7.24 | timeout | 114 | N/A |
| Memgraph | 21.6 | N/A | 10.8 | N/A | timeout |
| ArangoDB | timeout | 124 | timeout | N/A | timeout |
| FalkorDB | 2.19 | 2.03 | 0.16 | N/A | 20.8 |
| HugeGraph | 7.10 | 0.72 | 0.44 | timeout | 22.6 |
