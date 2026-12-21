# Mode 3: LSQB (Labelled Subgraph Query Benchmark)

The [LSQB benchmark](https://github.com/ldbc/lsqb) is a lightweight microbenchmark from the LDBC council that focuses on **subgraph pattern matching** — counting how many times a given labelled graph pattern appears in the dataset. It tests the query optimizer's ability to handle multi-way joins, anti-patterns (NOT EXISTS), and type hierarchy (Message supertype with Post/Comment subtypes).

The benchmark uses the LDBC SNB social network dataset (SF1: ~3.9M vertices, ~17.9M edges) and runs 9 Cypher queries (Q1–Q9) covering patterns from simple 2-hop paths to complex 8-hop chains and triangle patterns.

## Dataset

LSQB datasets come in two formats (both contain the same data):

| Format | Entity CSVs | Relationships | Best for |
|--------|-------------|---------------|----------|
| **merged-fk** | ID + FK columns (e.g. `City.csv` has `ispartof_country`) | FKs in entity rows + separate CSVs for M:N | SQL databases (DuckDB, PostgreSQL), ArcadeDB, Neo4j |
| **projected-fk** | ID only | Every relationship in a separate edge CSV (e.g. `City_isPartOf_Country.csv`) | Graph DB bulk loaders (Kuzu) |

```bash
# Download LSQB SF1 (both merged-fk and projected-fk formats)
python3 datasets.py download lsqb-sf1

# Or download only the format you need
python3 datasets.py download lsqb-sf1 --format merged-fk    # for ArcadeDB, DuckDB, PostgreSQL, Neo4j
python3 datasets.py download lsqb-sf1 --format projected-fk # for Kuzu
```

## Run ArcadeDB (Java, embedded)

```bash
cd lsqb
LDBC_JAR=../target/graphalytics-platforms-arcadedb-0.1-SNAPSHOT-default.jar

# Compile
javac -cp "$LDBC_JAR" ArcadeDBEmbeddedLSQB.java

# Run (first run loads data, subsequent runs reuse the database)
java -Xms4g -Xmx4g --add-modules jdk.incubator.vector -cp ".:$LDBC_JAR" ArcadeDBEmbeddedLSQB

# Force reload from scratch
java -Xms4g -Xmx4g --add-modules jdk.incubator.vector -cp ".:$LDBC_JAR" ArcadeDBEmbeddedLSQB --reset
```

## Run DuckDB (Python)

```bash
pip install -e ".[duckdb]"
cd lsqb
python3 lsqb_benchmark.py duckdb
```

## Run All Systems (Kuzu, DuckDB, Neo4j, FalkorDB, ...)

```bash
cd lsqb
python3 lsqb_benchmark.py              # Run all systems
python3 lsqb_benchmark.py --reset      # Delete all data and reload
python3 lsqb_benchmark.py kuzu duckdb  # Run specific systems only
```

## LSQB Queries

| Query | Pattern | Description |
|-------|---------|-------------|
| **Q1** | 8-hop chain | Country←City←Person←Forum→Post←Comment→Tag→TagClass |
| **Q2** | Diamond | Person-KNOWS-Person with Comment→Post creator path |
| **Q3** | Triangle | 3 Persons in same Country, all connected by KNOWS |
| **Q4** | Star | Message with Tag, Creator, Likes, and Replies (inner join) |
| **Q5** | Fork | Message←Reply with different Tags |
| **Q6** | 2-hop + interest | Person-KNOWS-Person-KNOWS-Person→Tag |
| **Q7** | Star (optional) | Same as Q4 but with OPTIONAL MATCH for Likes and Replies |
| **Q8** | Anti-pattern | Like Q5 but Comment must NOT have the parent's Tag |
| **Q9** | Anti-pattern | Like Q6 but Person1 must NOT know Person3 |

## LSQB Results

Dataset: **LDBC SNB SF1** (3,947,829 vertices, 17,882,623 edges)

*Benchmarks run on a MacBook Pro 16" (2026), Apple M5 Pro, 48GB RAM, 1TB SSD, macOS, AC power. Measured 2026-10-05, one system at a time, 12 GB heap for JVM systems, Docker Desktop with 36 GB. Warm numbers: each query runs once as an untimed warm-up and the reported value is the median of 3 timed runs (a single timed run when the warm-up call took longer than 30 s); the embedded ArcadeDB numbers are the median of 3 JVM launches.*

Systems and versions: see the "Systems and versions" table in [benchmark-graphalytics-multivendor.md](benchmark-graphalytics-multivendor.md#systems-and-versions-both-suites) (the only place versions are listed).

Seconds. ArcadeDB Embedded (Temurin 25, compact object headers) is shown with the Graph Analytical View (OLAP) and without it (OLTP). Load times are one-off and remembered from the original load of each database; peak memory is in GiB (process RSS for embedded engines, container working set for Docker systems; the JVM rows are dominated by the fixed 12 GB heap).

| System | Load | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 | Q7 | Q8 | Q9 | Peak GiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ArcadeDB OLAP | 119.5 | **0.08** | 0.13 | 0.05 | **0.04** | 0.17 | **0.07** | **0.04** | 0.11 | 0.30 | 4.3 |
| ArcadeDB OLTP | 159.2 | 2.45 | 4.40 | 3.17 | 1.06 | 11.39 | 11.00 | 1.07 | 6.91 | 0.87 | 12.0 |
| ArcadeDB Docker | 99.4 | 0.17 | 0.17 | 0.06 | 0.05 | 0.25 | 0.13 | 0.06 | 0.14 | 0.33 | 12.9 |
| DuckDB | **0.46** | 0.11 | **0.01** | **0.04** | 0.06 | **0.04** | 1.84 | 0.07 | **0.07** | 6.03 | 0.9 |
| Kuzu | 2.44 | 4.61 | 0.15 | 2.30 | N/A | N/A | 1.38 | N/A | N/A | 6.39 | 5.1 |
| LadybugDB | 2.95 | 0.12 | 0.10 | 10.44 | 0.17 | 0.18 | 0.66 | 0.41 | 0.32 | **0.07** | 8.8 |
| Neo4j | 252.0 | 4.99 | 1.63 | 10.76 | 6.28 | 5.66 | 28.49 | 8.04 | 12.39 | 254.29 | 13.3 |
| PostgreSQL | 15.1 | 9.17 | 0.65 | 1.60 | 6.35 | 2.17 | 15.50 | 11.16 | 3.39 | 50.62 | 0.5 |
| Memgraph | 222.2 | 58.06 | timeout | timeout | 4.30 | 3.54 | 121.15 | 4.92 | 3.02 | timeout | 3.1 |
| FalkorDB | 659.3 | 36.43 | 53.78 | 4.59 | 3.53 | 3.93 | 40.93 | 47.96 | 4.90 | 225.22 | 2.4 |
| OrientDB 3.2.59 † ‡ | 676.2 | 1240.30 | 107.42 | timeout | 67.94 | 93.88 | 2555.14 | 106.85 | 122.71 | timeout | 11.2 |
| YouTrackDB 0.5.0-beta † ‡ | 606.4 | 277.38 | 26.86 | 1135.56 | 20.09 | 22.68 | 750.53 | 38.33 | 32.66 | timeout | 14.9 |

† Embedded engines run through SQL `MATCH` (neither has Cypher), both on Temurin 21 (OrientDB measured on 2026-12-20, YouTrackDB on 2026-12-19) with the same method on the same machine; see [OrientDB and YouTrackDB](#orientdb-and-youtrackdb-lsqb) below and [vendor-notes.md](vendor-notes.md#orientdb-and-youtrackdb).

‡ **These two rows were measured with a 50-minute limit per query call (3000 s) instead of the 5 minutes (300 s) of every other row**: a one-off experiment on 2026-12-21, on the data loaded earlier (load times and peak memory are from the original loads of 2026-12-19/20). At 5 minutes OrientDB timed out on Q1, Q3, Q6 and Q9 and YouTrackDB on Q3, Q6 and Q9; with 50 minutes OrientDB answers Q1 and Q6 and YouTrackDB Q3 and Q6, and `timeout` means no answer within 50 minutes (OrientDB Q3 and Q9, YouTrackDB Q9). Every answered count matches the official one. Each cell is the single timed run after the warm-up call (the warm-up takes longer than 30 s); the queries that already fit in 5 minutes repeat within 14% of the first runs (largest change: OrientDB Q4, 78.86 to 67.94 s). Raw numbers: [results-lsqb-orientdb-youtrackdb-50min-2026-12-21.md](../results-lsqb-orientdb-youtrackdb-50min-2026-12-21.md).

Expected counts (every system matches them) and the fastest system per query:

| Query | Expected count | Fastest |
|---|---:|---|
| Q1 | 221,636,419 | ArcadeDB |
| Q2 | 1,085,627 | DuckDB |
| Q3 | 753,570 | DuckDB |
| Q4 | 14,836,038 | ArcadeDB |
| Q5 | 13,824,510 | DuckDB |
| Q6 | 1,668,134,320 | ArcadeDB |
| Q7 | 26,190,133 | ArcadeDB |
| Q8 | 6,907,213 | DuckDB |
| Q9 | 1,596,153,418 | LadybugDB |

Fastest load: DuckDB.

All counts reported by every system match the [official LSQB expected output](https://github.com/ldbc/lsqb/blob/main/expected-output/expected-output.csv). Kuzu skips Q4/Q5/Q7/Q8 (its driver has no `:Message` supertype support yet; LadybugDB's driver runs each of them as a Post part plus a Comment part and adds the counts, so all nine queries are covered). Memgraph times out (5 min) on Q2, Q3 and Q9. Dgraph and SurrealDB are excluded by default (see below). The embedded ArcadeDB live heap after a full GC is 0.67 GiB (OLAP) and 1.4 GiB (OLTP).

**Analysis:**

- **DuckDB is the fastest on 4 of 9 queries** (Q2, Q3, Q5, Q8) with the fastest load by far (0.46 s). **ArcadeDB (OLAP) is fastest on 4 of 9** (Q1 0.08 s vs 0.11 s for DuckDB, Q4, Q6 0.07 s vs 0.66 s for LadybugDB and 1.84 s for DuckDB, and Q7), and **LadybugDB on Q9**.
- **Q9** is the one where LadybugDB is far ahead: 0.07 s against 0.30 s for ArcadeDB with the GAV (0.87 s without it; 1.78 s on 26.10.1 before [#9282](https://github.com/ArcadeData/arcadedb/issues/9282)) and 6.03 s for DuckDB. Q9 is the anti-pattern variant of the two-hop Person-KNOWS query, so LadybugDB's plan for it is much better than Kuzu's (6.39 s) despite sharing the codebase.
- **ArcadeDB OLAP vs OLTP:** the GAV makes Q1 to Q8 26-157x faster (Q5 11.39 -> 0.17 s, Q6 11.00 -> 0.07 s, Q8 6.91 -> 0.11 s) and, since [#9282](https://github.com/ArcadeData/arcadedb/issues/9282), Q9 too (0.87 -> 0.30 s; on 26.10.1 it was faster without the GAV, 0.90 s vs 1.78 s).
- **ArcadeDB Docker** is on par with embedded OLAP (within 2.2x on every query) and 9-770x faster than Neo4j on every query.
- **Neo4j** completes all queries but is 55-3900x slower than the fastest system, with Q9 at 254 s, close to the 5-minute limit.
- **PostgreSQL** is a solid middle ground: faster than Neo4j on 6 of 9 queries (Q2, Q3, Q5, Q6, Q8, Q9) and faster than Memgraph and FalkorDB on most.
- **FalkorDB** returns correct counts on all 9 queries but is 40-6900x slower than the fastest system and has the slowest load (659 s).
- **Memgraph** completes 6 of 9 queries; Q2, Q3 and Q9 time out.
- **LadybugDB vs Kuzu:** on the five queries both run, the fork is faster on Q1 (0.12 vs 4.61 s), Q2 (0.10 vs 0.15 s), Q6 (0.66 vs 1.38 s) and Q9 (0.07 vs 6.39 s), slower on Q3 (10.44 vs 2.30 s).
- **OrientDB and YouTrackDB** (rows marked ‡, measured with a **50-minute** limit per query instead of 5 minutes) answer 7 and 8 of the 9 queries and are slower than the other systems on almost every query they answer. With the usual 5-minute limit they answered 5 and 6 (OrientDB timed out on Q1, Q3, Q6, Q9; YouTrackDB on Q3, Q6, Q9). The exceptions: on Q2 both beat Memgraph (timeout) and YouTrackDB (26.9 s) also beats FalkorDB (53.8 s), and on Q7 YouTrackDB (38.3 s) beats FalkorDB (48.0 s). YouTrackDB is 2.8-4.5x faster than OrientDB (both on Temurin 21) on the seven queries both answer (Q1 4.5x, Q2 4.0x, Q4 3.4x, Q5 4.1x, Q6 3.4x, Q7 2.8x, Q8 3.8x) and loads 1.12x faster (606 s against 676 s). Q9 (1.6 billion matches) does not finish in 50 minutes on either engine. Every count they return equals the official one.
- **Memory:** DuckDB (0.9 GiB) and PostgreSQL (0.5 GiB) need the least; the JVM systems and Neo4j sit at the size of their fixed 12 GB heap (ArcadeDB's live heap is under 1.5 GiB).

## OrientDB and YouTrackDB (LSQB)

OrientDB 3.2.59 and YouTrackDB (JetBrains' fork of OrientDB, `0.5.0-beta-2026-12-05`) are measured with the **same Java runner** (`orient/OrientFamilyLsqb.java`) and the same SQL, in embedded mode inside each engine's own Docker image (`docker exec`): both on Temurin 21.0.13 (YouTrackDB's own JDK; OrientDB's official image ships Temurin 8, so that JDK is copied out of the YouTrackDB image once and mounted into OrientDB's container, `ORIENTDB_JVM=image` runs the image's Java 8 instead), both with `-Xms12g -Xmx12g`. An earlier OrientDB run on the image's Java 8 (2026-12-19) was 8-33% slower on the five queries it answers (load 765 s; Q2 138.2, Q4 84.9, Q5 113.8, Q7 134.9, Q8 151.2 s). Neither engine has Cypher, so every query is an SQL `MATCH`; YouTrackDB's server is a Gremlin Server without an SQL endpoint, hence the embedded runner. Both size their off-heap disk cache from the machine's RAM (17,703 MB here for both on Temurin 21, as the engines print it; OrientDB on Java 8 printed 18,215 MB), which is why the container footprint exceeds the 12 GB heap.

```bash
cd lsqb
python3 lsqb_benchmark.py orientdb youtrackdb --vendor-timeout 14400     # both are default vendors; the first run loads for ~10-13 minutes each
```

| | OrientDB 3.2.59 | YouTrackDB 0.5.0-beta |
|---|---:|---:|
| Load (17.9M edges, one `CREATE EDGE` per edge in batches of 2000) | 676.2 s | 606.4 s |
| Queries answered within 5 minutes | 5 of 9 | 6 of 9 |
| Queries answered within 50 minutes (experiment, 2026-12-21) | 7 of 9 (Q3, Q9 not) | 8 of 9 (Q9 not) |
| Disk cache (default) / peak container memory | 17,703 MB / 11.2 GiB (load), 9.6 GiB (queries) | 17,703 MB / 14.9 GiB (load), 9.5 GiB (queries) |

- **Formulation.** The nine queries bind their entities in `MATCH` and express every closure (a triangle, `KNOWS` between two bound people) and every anti-pattern (`NOT EXISTS`) as a predicate in an outer `SELECT count(*) FROM (MATCH ... RETURN ...) WHERE ...`. OrientDB 3.2.59 returns **wrong counts without an error** for the cycle form of `MATCH` and for `NOT {...}` (on a 20k-row subset: Q2 1 instead of 504, Q3 0 instead of 6198, Q8 822 instead of 40464, Q9 54 instead of 8483369), so these formulations were checked against counts computed independently from the CSVs (`scripts/lsqb_subset_reference.py`) on a 20k-row subset before any timing: all nine match on YouTrackDB and Q1-Q8 on OrientDB (its Q9 did not finish on the subset within 100 s and times out at SF1 as well). Every count they return at SF1 equals the official one.
- **Timeouts.** The engines' own `TIMEOUT` is not reliable: the default strategy (`RETURN`) hands back the rows found so far, a **partial count** (the first YouTrackDB run returned 196598 for Q3 (official 753570), 655161498 for Q6 (1668134320) and 20442952 for Q9 (1596153418) after 300 s; the validator flagged them invalid and that run was discarded and re-run with `TIMEOUT n EXCEPTION`), and YouTrackDB ignores it in some hash-join plans. A watchdog in the runner halts the JVM 15 s after the limit, and every query runs in its own JVM. The OrientDB timeouts in the table are such halts (at 300 s in the first run, at 3000 s plus 15 s in the 50-minute run: Q3 and Q9 both ended with the JVM halted at 3015 s); none of its answered queries returned a partial count (all five match the official counts), so its run was not repeated (it used the earlier revision of the runner, which differs only in what a query that reaches the limit reports).
- **Q9 on YouTrackDB is at the limit** (5-minute run; with the 50-minute limit it times out for good: the first call was stopped at 3000.1 s). In the second run the warm-up call finished within 5 minutes (the heartbeat shows it between 240 s and 300 s) and the timed run did not, so it is reported as `timeout` under the warm-up protocol. Q1 (265 s) and the others repeat within 6% between the two runs (Q1 264.65/265.35 s, Q2 25.99/27.22, Q4 20.74/20.31, Q5 22.82/22.45, Q7 41.11/38.98, Q8 32.25/32.77).
- **Why the timeouts.** Q1 (221.6M matches), Q6 (1.67 billion) and Q9 (1.60 billion) are enumerated match by match. With 50 minutes the speeds can be read off: Q1 runs at 0.80M matches/s on YouTrackDB (277 s) and 0.18M/s on OrientDB (1240 s), Q6 at 2.2M/s (751 s) and 0.65M/s (2555 s); Q9 stays below 0.53M matches/s on both (no answer in 3000 s). There is no count pushdown or factorised aggregation in either planner. Q3 (triangles in one country, 753,570 matches) takes YouTrackDB 1136 s and does not finish on OrientDB in 3000 s despite its small result; the likely reason (not profiled) is that the triangle closure is a predicate applied after every two-hop `KNOWS` path has been expanded.
- **The 50-minute rows are an experiment, not a 5-minute result** (2026-12-21, `ORIENT_LSQB_TIMEOUT=3000`, which raises the per-call limit and the watchdog of the orient-family runner; the results JSON is flagged `_extended_limit_s`). Same machine, same loaded data, same runner, same warm protocol: the warm-up call takes more than 30 s for every answered query on both engines, so each cell is one timed run after it. Both runs are valid: OrientDB 7 of 7 answered counts match the official ones, YouTrackDB 8 of 8, none invalid. Raw numbers, warm-up times and memory: [results-lsqb-orientdb-youtrackdb-50min-2026-12-21.md](../results-lsqb-orientdb-youtrackdb-50min-2026-12-21.md).
- **Not a fair load comparison with the other engines**: the load goes through SQL `CREATE VERTEX`/`CREATE EDGE` with an indexed lookup per endpoint (27K edges/s OrientDB on Temurin 21, 32K YouTrackDB), the way a user without a bulk importer would, and is a one-off number.
