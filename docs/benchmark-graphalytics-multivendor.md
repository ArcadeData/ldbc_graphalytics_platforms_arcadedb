# Mode 2: Native Multi-Vendor Comparison

Located in `ldbc-native/`. Loads the graph once and runs all algorithms sequentially on the same in-memory structure. This provides a fair apples-to-apples comparison since all systems use the same approach.

**Systems tested:** ArcadeDB, Kuzu, LadybugDB, DuckPGQ, Memgraph, Neo4j, ArangoDB, FalkorDB, HugeGraph

## ArcadeDB (Java)

```bash
# Compile (use the LDBC platform fat JAR for dependencies)
LDBC_JAR=target/graphalytics-platforms-arcadedb-0.1-SNAPSHOT-default.jar
cd ldbc-native
javac --add-modules jdk.incubator.vector -cp "../$LDBC_JAR" ArcadeDBEmbeddedBenchmark.java

# Run
java --add-modules jdk.incubator.vector -Xms8g -Xmx8g -cp ".:../$LDBC_JAR" ArcadeDBEmbeddedBenchmark
```

## Kuzu, DuckPGQ, Memgraph, Neo4j, ArangoDB (Python)

```bash
# Create virtual environment and install dependencies (from repo root)
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[neo4j,kuzu,duckdb,memgraph,arangodb,falkordb]"
# or: pip install -e ".[all]" for every vendor, including postgresql

# Run all available benchmarks
cd ldbc-native
python3 benchmark.py
```

For Memgraph, start Docker first:
```bash
docker run -d --name memgraph -p 7687:7687 memgraph/memgraph-mage
```

For Neo4j, start Docker with GDS plugin:
```bash
docker run -d --name neo4j -p 7474:7474 -p 7688:7687 \
  -e NEO4J_AUTH=neo4j/benchmark123 \
  -e NEO4J_PLUGINS='["graph-data-science"]' \
  neo4j:2026-community
```

For ArangoDB, start Docker (use 3.11 — Pregel was removed in 3.12):
```bash
docker run -d --name arangodb -p 8529:8529 -e ARANGO_ROOT_PASSWORD=benchmark arangodb:3.11
```

For HugeGraph (Vermeer OLAP engine):
```bash
docker network create hugegraph-net
docker run -d --name vermeer-master --network hugegraph-net \
  -p 6688:6688 -p 6689:6689 hugegraph/vermeer --env=master
docker run -d --name vermeer-worker --network hugegraph-net \
  -p 6788:6788 -p 6789:6789 \
  -v "$(pwd)/datasets":/data/graphs:ro \
  hugegraph/vermeer --env=worker --master_peer=vermeer-master:6689
# Assign worker to common pool:
WORKER=$(curl -s http://localhost:6688/api/v1/workers | python3 -c "import sys,json; print(json.load(sys.stdin)['workers'][0]['name'])")
curl -X POST "http://localhost:6688/api/v1/admin/workers/group/\$/${WORKER}"
```

## Benchmark Results

Dataset: **datagen-7_5-fb** (633,432 vertices, 34,185,747 edges, undirected, weighted)

*All benchmarks in this section were run on a MacBook Pro 16" (2026), Apple M5 Pro, 48GB RAM, 1TB SSD, macOS (ArcadeDB on Eclipse Temurin 25 with `-XX:+UseCompactObjectHeaders`, 12 GB heap for every JVM system, Docker Desktop with 32 GB). Measured 2026-10-03.*

### ArcadeDB across releases

The official-framework (Mode 1) numbers per ArcadeDB release, Mode 2 and LSQB (26.8.1 against 26.10.1), and the effect of later fixes such as the WCC union-find and the restored-view wait, are in [ArcadeDB-release-progress.md](../ArcadeDB-release-progress.md).

### Systems and versions (both suites)

| System | Version | Edition | License | Mode | Overhead | Used in |
|--------|---------|---------|---------|------|----------|---------|
| **ArcadeDB** (embedded) | 26.11.1-SNAPSHOT | Open Source | Apache 2.0 | Embedded (in-process, Temurin 25) | None | Graphalytics, LSQB |
| **ArcadeDB** (Docker) | 26.11.1-SNAPSHOT | Open Source | Apache 2.0 | Server (Docker, HTTP API) | Network + Docker | Graphalytics, LSQB |
| **Neo4j** | 2026.09.0 | Community | GPL 3.0 | Server (Docker, Bolt protocol, GDS) | Network + Docker | Graphalytics, LSQB |
| **Kuzu** | 0.11.3 (archived project) | Open Source | MIT | Embedded (in-process, C++ via Python) | None | Graphalytics, LSQB |
| **LadybugDB** (Kuzu fork) | 0.21.2 | Open Source | MIT | Embedded (in-process, C++ via Python) | None | Graphalytics, LSQB |
| **DuckPGQ** | DuckDB 1.5.0 | Open Source | MIT | Embedded (in-process, C++ via Python) | None | Graphalytics |
| **DuckDB** | 1.5.6 | Open Source | MIT | Embedded (in-process, C++ via Python) | None | LSQB |
| **PostgreSQL** | 18 | Open Source | PostgreSQL | Server (Docker) | Network + Docker | LSQB |
| **Memgraph** | 3.13.1 (MAGE) | Community | BSL 1.1 | Server (Docker, Bolt protocol) | Network + Docker | Graphalytics, LSQB |
| **ArangoDB** | 3.11.14 \* | Community | Apache 2.0 | Server (Docker, HTTP API) | Network + Docker | Graphalytics |
| **FalkorDB** | 6.0.1 (Redis 8.10.2) | Open Source | Source Available | Server (Docker, Redis protocol) | Network + Docker | Graphalytics, LSQB |
| **HugeGraph** | Vermeer latest | Open Source | Apache 2.0 | Server (Docker, HTTP API) | Network + Docker | Graphalytics |
| **OrientDB** | 3.2.59 (on Temurin 21) | Community | Apache 2.0 | Embedded runner in the engine's image (SQL `MATCH`, no Cypher) | None | LSQB (measured 2026-12-19, now on Temurin 21: 2026-12-20), Graphalytics BFS only (2026-12-20) |
| **YouTrackDB** | 0.5.0-beta-2026-12-05 (Temurin 21) | Open Source | Apache 2.0 | Embedded runner in the engine's image (SQL `MATCH`, no Cypher) | None | LSQB (measured 2026-12-19), Graphalytics BFS only (timeout at 5 minutes, 872 s in an experiment with a 15-minute limit, 2026-12-20) |

All systems are the newest available release as of 2026-10-03. Exceptions: DuckPGQ is pinned to DuckDB 1.5.0 because the `duckpgq` extension is not published for newer DuckDB releases; ArangoDB is pinned to 3.11.14 (see the \* note below); Kuzu 0.11.3 is the last release of an archived project and is kept for reference next to its active fork LadybugDB. ArcadeDB is tested **embedded** (in-process Java, zero overhead) and in **Docker** (queries over Bolt like Neo4j and Memgraph, the same network overhead as the other Docker systems; the numbers in the tables below were measured over the HTTP API, before the switch to Bolt, and are replaced when the benchmarks are re-run).

### How we measure

Every number below is a **warm** number, the way a production server runs. Each algorithm (or query) is executed once as a warm-up call that is
never reported (it pays JIT compilation, page-cache and first-touch costs), and the reported value is the **median of 3 timed runs** that follow it
(5 for the embedded ArcadeDB Graphalytics benchmark, which is itself run in 3 separate JVM launches; the median of those is shown). An operation
whose warm-up call takes longer than 60 s (30 s for LSQB) gets a single timed run instead, so it is still warm, just not repeated. Loads are one-off and not
warmed. One system at a time, 5-minute limit per operation, AC power only, 12 GB heap for every JVM system, every output validated.

**Memory** is sampled once per second while the timed operations run: the working set of the vendor's Docker containers (`docker stats`) or the
resident memory (RSS) of the vendor's process for embedded engines. Read it with care: JVM systems (ArcadeDB, Neo4j) run with a fixed 12 GB heap, so their
process or container size mostly shows that heap (the embedded ArcadeDB benchmark also prints its live heap after a full GC, 0.77 GiB for Graphalytics, 0.67 GiB for LSQB OLAP and 1.4 GiB for OLTP; this was not measured for Neo4j or the other systems, so it is not in the tables); Kuzu, LadybugDB and DuckDB
size their buffer pools from the machine's RAM. The only exception to the warm protocol is Mode 1 (the official LDBC framework), which runs each algorithm once after its own load.

### All Systems Comparison

Seconds (warm medians), `datagen-7_5-fb`, last column peak memory in GiB. ArcadeDB embedded and ArcadeDB Docker run on Temurin 25 with compact object headers.

**Every result is checked against the official LDBC reference outputs** (`scripts/validate_outputs.py`; BFS and CDLP exact, WCC same partition, PageRank/LCC/SSSP within 1e-4). A value marked **✗** failed that check: the system computed something other than the Graphalytics algorithm, so its time is shown for completeness but is **not comparable** and is not ranked. Bold marks the fastest *valid* result per column.

| System | Load | PageRank | WCC | BFS | LCC | SSSP | CDLP | Peak memory (GiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ArcadeDB embedded | 71.9 | **0.085** | **0.003** | 0.020 | **2.05** | **0.75** | **0.96** | 5.6 |
| ArcadeDB Docker | 43.9 | 0.119 | 0.004 | **0.008** | 2.41 | 1.19 | 1.38 | 12.7 |
| Neo4j | 657 | 6.84§ | 0.021 | 0.45ʷ‡ | 15.4 | N/A | N/A | 13.3 |
| Kuzu | 28.8 | 0.85 | 0.181 | 0.043 | N/A | N/A | N/A | 0.8 |
| LadybugDB | 5.16 | N/A | N/A | 7.45 | N/A | N/A | N/A | 0.9 |
| DuckPGQ | 0.85 | 1.61✗ | 2.14♦ | timeout¶ | 12.4 | N/A | N/A | 7.3 |
| Memgraph | 437 | 4.23 | 128 | 3.28 | N/A | 58.1 | timeout | 25.2 |
| ArangoDB \* | 726 | 70.3 | 23.9 | 35.6 | N/A | 142 | 211✗ | 21.1 |
| FalkorDB | 116 | 0.96✗ | 0.96 | 0.059 | N/A | N/A | 6.96✗ | 8.3 |
| HugeGraph | 34.7 | 2.45 | 0.306 | 0.201 | 115 | N/A | 22.3✗ | 4.0 |
| OrientDB 3.2.59 ‖ | 2049 | N/A | N/A | 253 | N/A | N/A | N/A | 13.8 |
| YouTrackDB 0.5.0-beta ‖ | 1560 | N/A | N/A | timeout | N/A | N/A | N/A | 16.0 |

- ‖ Embedded, SQL only, both on Temurin 21, measured 2026-12-20 (OrientDB 3.2.59, YouTrackDB 0.5.0-beta-2026-12-05). Neither engine has PageRank, WCC, CDLP, LCC or SSSP, so those are N/A and only **BFS** is run. BFS is written with `MATCH` only, the same statement on both engines: one `MATCH` per level expands the whole frontier (`id IN :frontier`, `.both('Connects')`, `DISTINCT`) and the runner keeps the visited set, because a single `MATCH ... while:` cannot do BFS on either engine. OrientDB: 253.4 s, one timed run after a 266.6 s warm-up (over the 60 s rule), the distance of all 633,432 vertices identical to the official output (its `TRAVERSE` BFS: 238.7 s, valid). YouTrackDB: no `TRAVERSE` statement, and its `MATCH` BFS does not finish within the 5-minute limit (**timeout**, so there is no output to validate and it is not ranked); run as an experiment with a 15-minute limit, its first call finished in 872 s (94% of it in one level, a frontier of 505,594 ids), the timed repeat (904.5 s) and the export (915 s) did not. Load through SQL `CREATE EDGE` (OrientDB 2049 s, YouTrackDB 1560 s); memory is the container peak (12 GB heap plus the default 17.7 GB disk cache; OrientDB `TRAVERSE` run 16.0). Details: [OrientDB and YouTrackDB (BFS only)](#orientdb-and-youtrackdb-bfs-only).
- **ArcadeDB** (embedded and Docker) is valid for all six algorithms. CDLP used to fail validation because the engine broke ties by dense node index instead of vertex id ([ArcadeData/arcadedb#9285](https://github.com/ArcadeData/arcadedb/issues/9285)); from 26.11.1-SNAPSHOT `algo.labelPropagation` takes a `tieBreakProperty` (the Docker driver passes `VID`) and the embedded kernel takes a tie-break rank, and the output matches the reference exactly. (The GraalVM native-image build of the server was compared with a same-commit JVM image on this dataset and on `graph500-22-w`: [benchmark-arcadedb-native-image.md](benchmark-arcadedb-native-image.md).) The embedded benchmark builds the vertex-id rank once, outside the timed call (like the node mapping); the Docker call computes it inside the timed procedure, and returns all rows to the client, which is part of why it is slower (2.17 s against 0.96 s).
- **What the tables show (changed 2026-10-07).** Like the official Graphalytics *processing time*, the headline number is the time the **engine itself reports for the algorithm**, without the client round trip, result serialisation or any summary aggregate: ArcadeDB `PROFILE` (the `CALL algo.…` step), Neo4j GDS `computeMillis`, Kuzu/LadybugDB/FalkorDB query execution time, DuckDB `EXPLAIN ANALYZE`, Memgraph `PROFILE` (procedure / expansion operator), ArangoDB Pregel `computation_time` (the supersteps, without the startup phase that loads the graph into Pregel) or AQL execution time, Vermeer task `update_time - start_time`. Warm median of 3 (first call is the warm-up). **ʷ** = the engine reports no time for that call (Neo4j GDS BFS `stream`), so the wall-clock time of the call is shown. The definitions differ per engine (embedded query engines report their whole query, Pregel and Vermeer report job phases), so small differences between systems are not meaningful; the **client view** table below lists the wall-clock time of the same calls for comparison. Every timed call runs the complete algorithm on the server and returns one summary row (row count plus an aggregate over every value), checked against the reference summary; the full per-vertex outputs are exported and validated in a separate untimed step, which decides the **✗** marks. Before 2026-10-07 the systems were timed inconsistently (full output, top-10, bare `count(*)`); all numbers here were re-measured on 2026-10-07 (AC power). ArcadeDB Docker is the median of three runs: on this dataset on `26.11.1-SNAPSHOT` image `00d42e12` (built 2026-10-07 23:08, after the weight-rule fix #9443; its summaries match the reference, the outputs were validated on the earlier post-fix image `753d7332`), on `graph500-22-w` on image `753d7332`. The tag `26.11.1-SNAPSHOT` moves, so the image id is part of the result; the runs before 17:00 used build `0136fed6`. Embedded ArcadeDB runs in process and is unchanged (its BFS includes materialising the result, which is why Docker's engine-side BFS is lower). Rule, alternatives and raw logs: [DECISIONS-2026-10-07.md](../DECISIONS-2026-10-07.md).
- ♦ DuckPGQ's WCC varies a lot between runs on this machine (1.8 s to 8.0 s across runs); ArangoDB and Memgraph timings also vary by 1.5x between runs (swap pressure on the Docker VM), read them as orders of magnitude.
- ♦ DuckPGQ's WCC time varies a lot between runs on this machine (1.8 s, 3.3 s and 8.0 s in three runs; the value shown is the median of the three); the other values repeat within about 20%.
- **Load** times are not like for like: ArcadeDB loads with its embedded Java loader (and, for Docker, serves over HTTP afterwards), the other server systems load through Python batches over the network. Systems whose algorithms follow the stored edge direction (Memgraph, FalkorDB, ArangoDB; HugeGraph for PageRank/BFS) load every edge in both directions, and that cost is part of their load time. FalkorDB loads with its bulk loader (`falkordb-bulk-insert`, 116 s for the 68.4M edge records; the per-query path took 53 minutes). The ArcadeDB Docker load is the time of its original load; later runs reuse the data.
- ‡ **Neo4j BFS** returns only the reached vertices (no distances), so it is checked as a reachable set, which matches the reference.
- § **Neo4j PageRank** is exact but needs two GDS runs: GDS starts every vertex at 1-d, does not normalise and counts the initialisation as the first iteration, so its scores differ from the Graphalytics reference by 0.85·A¹⁰·1. The update is linear, so the reference follows from the scores of two runs (10 and 11 iterations): rank = (20·S11 − 17·S10) / 3 / N (verified against a simulation to 3e-14, and the output validates at 100%). The timed value is those two compute-only GDS runs; the validated export streams both score sets and applies the formula.
- ¶ **DuckPGQ BFS** (undirected shortest paths from vertex 6) does not finish within the 5-minute limit: DuckDB does not honour the in-process interrupt while its shortest-path operator runs, so the run only ends after about 25 minutes.
- ✗ reasons: **PageRank** of DuckPGQ (`pagerank()` takes no iteration or damping parameter; its ranks sum to 0.90) and FalkorDB (`algo.pageRank` has no parameters; 14.9% of the vertices within 1e-4) cannot be made to run the 10-iteration Graphalytics PageRank. **CDLP**: ArangoDB's label propagation returns dense ids and does not match; FalkorDB and HugeGraph find the same communities as the reference but with other label values, which the exact-match rule rejects. Memgraph's `community_detection` exceeds the 5-minute limit.
- Direction handling (all drivers compute on the undirected graph, as the reference does): Kuzu and LadybugDB add a reversed edge table, Memgraph, FalkorDB and ArangoDB store both directions, HugeGraph runs PageRank and BFS on a second graph loaded from a both-direction copy of the edge file, DuckPGQ uses a symmetric edge table, Neo4j projects an undirected GDS graph. Every timed call is the exact call that is exported and validated (full per-vertex output, no `LIMIT`), except Neo4j PageRank (see §). PageRank settings that matter: Kuzu `maxIterations 11` and ArangoDB Pregel `maxGSS 11` (the initialisation counts as the first iteration), Memgraph 10 iterations, Vermeer `compute.max_step 10` with no convergence threshold.
- N/A means the engine has no implementation: LCC in Kuzu, LadybugDB, Memgraph (only a NetworkX procedure that is not installed in the MAGE image), FalkorDB and ArangoDB (the AQL query is rejected); SSSP and CDLP in most systems; HugeGraph/Vermeer SSSP is unweighted only (ArangoDB's weighted SSSP is an AQL weighted traversal, since Pregel's is unweighted). **LadybugDB**: only BFS runs, because the downloaded `algo` extension (0.21.0) for macOS arm64 fails to load (`Library not loaded: @rpath/libnetworkit.dylib`; upstream packaging bug).

Notes:
- **Docker memory:** Docker Desktop had 36 GB for every run on 2026-10-05 except HugeGraph (32 GB). Memgraph (25 GiB) and ArangoDB (23 GiB, SSSP and BFS) use the most memory. ArangoDB keeps the in-memory graph copy of every finished Pregel job until its time-to-live expires, so the driver deletes each job after it finishes; without that, repeated warm runs were killed by the out-of-memory killer at 34 GiB.
- **Memgraph** needs `vm.max_map_count` of at least 524288 in the Docker VM (Docker Desktop's default is 262144, which makes its jemalloc fail and the connection drop mid-query); the harness raises it before each start. WCC and SSSP exceed 60 s, so they are a single timed run after the warm-up call.
- **FalkorDB**: Redis's background snapshots (default save points) fork the 20+ GB process during a load, the fork fails and Redis then refuses every write; the driver turns them off and takes one synchronous `SAVE` after the load. The default `RESULTSET_SIZE` of 10000 rows silently truncates full per-vertex outputs and is lifted.
- \* **ArangoDB** is run on 3.11.14, not the latest release, because the driver runs PageRank, WCC, SSSP and CDLP through Pregel, which ArangoDB 3.12 and later no longer provide (only BFS works there). PageRank, SSSP and CDLP are a single timed run after the warm-up call (each warm-up exceeded 60 s); the run was done alone on a quiet machine on 2026-10-05.
- Neo4j and ArcadeDB use a 12 GB heap; Docker Desktop has 32 GB. ArcadeDB Docker loads through the embedded loader first, then serves queries over HTTP (see † for the first call after a restart).
- None of the competing systems have official LDBC Graphalytics platform drivers. Only ArcadeDB has an official LDBC Graphalytics platform implementation.
- Systems and versions are listed in the table above; the ArcadeDB rows were re-measured on 2026-10-06 on `26.11.1-SNAPSHOT` (ArcadeDB `main` @ `cbf701d66e`, which contains the Q9 fix [#9282](https://github.com/ArcadeData/arcadedb/issues/9282) and the CDLP tie-break [#9285](https://github.com/ArcadeData/arcadedb/issues/9285)); the other systems were measured on 2026-10-03 to 2026-10-05, and ArcadeDB 26.10.1 numbers are in `ArcadeDB-release-progress.md`. Raw logs, the harness fixes and the remaining history are in `results-multivendor-validated-2026-10-05.md` and `ArcadeDB-release-progress.md`.

### OrientDB and YouTrackDB (BFS only)

Measured on 2026-12-20, `datagen-7_5-fb`, same machine (AC power), one engine at a time, nothing else running, embedded runner inside each engine's own image (Temurin 21, `-Xms12g -Xmx12g`), SQL only. Run with `python3 benchmark.py orientdb youtrackdb --vendor-timeout 14400` (`ORIENT_BFS=match`, the default, or `traverse`); raw logs, not versioned: `weekly-results/20261220-orient-graphalytics/` (`TRAVERSE`) and `weekly-results/20261220-orient-match/` (`MATCH`); summary: [results-graphalytics-bfs-orientdb-youtrackdb-2026-12-20.md](../results-graphalytics-bfs-orientdb-youtrackdb-2026-12-20.md).

| System | Load (s) | BFS, engine / in-process compute (s) | BFS, client view (s) | Peak memory (GiB) | Output check |
|---|---:|---:|---:|---:|---|
| ArcadeDB embedded | 71.9 | 0.020 | n/a | 5.6 | valid |
| ArcadeDB Docker (image `00d42e12`, 2026-10-07) | 43.9 | **0.008** | 0.21 | 12.7 | valid |
| OrientDB 3.2.59, `MATCH` per level | 2049.1 | 253.44 (one timed run, warm-up 266.56) | in process | 13.8 | valid, 100% of 633,432 vertices |
| OrientDB 3.2.59, `TRAVERSE` | 2049.1 | 238.69 (one timed run, warm-up 201.54) | in process | 16.0 | valid, 100% of 633,432 vertices |
| YouTrackDB 0.5.0-beta, `MATCH` per level | 1559.9 | timeout (first call stopped at 301.7 s) | in process | 16.0 | no output (not validated) |
| YouTrackDB, `MATCH` per level, **experiment with a 900 s limit, not ranked** | (reused) | first call 872.4 s; timed run timeout at 904.5 s | in process | 15.3 | export timeout at 915 s: no per-vertex validation; per-level counts equal the official histogram |
| YouTrackDB 0.5.0-beta, `TRAVERSE` | not loaded | N/A (no such statement) | n/a | n/a | n/a |

- **ArcadeDB Docker is about 32,000 times faster than OrientDB's BFS on the engine time** (253.4 s against 0.008 s), about 1,200 times on its client view (0.21 s, HTTP round trip included), and loads 47 times (OrientDB, 2049 s) and 36 times (YouTrackDB, 1560 s) faster than the SQL loads (43.9 s). YouTrackDB's BFS takes more than 300 s, so more than 37,000 times ArcadeDB's engine time; how much more is not measured.
- **Same SQL on both engines.** Each BFS level is one statement, `SELECT nid FROM (MATCH {class: Node, as: f, where: (id IN :frontier)}.both('Connects'){as: n} RETURN DISTINCT n.id AS nid)`, with the frontier of the previous level as the parameter; the runner removes the vertices it has already seen, assigns the level as the distance and stops when a level adds nothing (on this graph 5 statements add vertices and a 6th finds none). It is **not a single server-side statement** like `TRAVERSE` or ArcadeDB's algorithm call: the visited set lives in the runner (in process, no network).
- **Why not one `MATCH ... while:`.** OrientDB 3.2.59 enumerates every path (no visited set): `while: ($depth < 70)` on a 3,000-vertex graph ran out of a 2 GB heap. YouTrackDB walks depth-first with a visited set: on the same graph it found 1,964 of 3,000 vertices with depths up to 70 where the real maximum is 64, and on a 20,561-vertex subset of this dataset (official: 1 vertex at distance 0, 17 at 1, 20,543 at 2) a depth limit of 2 gave 11 vertices at depth 1. Its depths are not BFS distances.
- **Checked on smaller graphs first** (both engines, exact output): a 3,041-vertex graph with depth 64 and 41 unreachable vertices against an independent Python BFS, and the 20,561-vertex subset against the official reference. On the subset OrientDB's `MATCH` BFS took 1.45 s and its `TRAVERSE` 1.22 s (one run each, same database).
- **The engines' own limit on `DISTINCT`.** Both refuse an in-heap `DISTINCT` of more than 500,000 entries in one query (OrientDB `query.maxHeapElementsAllowedPerOp`, YouTrackDB `youtrackdb.query.maxHeapElementsAllowedPerOp`); the first OrientDB try failed after 17 s on it. The runner raises it to 10,000,000 (one entry per vertex at most, 633,432 here); it does not change the result.
- **OrientDB** reached all 633,432 vertices with a maximum distance of 5 and the exported distance of every vertex is identical to the official output (`scripts/validate_outputs.py`, BFS exact). Warm-up calls of 266.6 s and 201.5 s are over the 60 s rule, so each value is a single timed run (5% below, and 18% above, its warm-up); `MATCH` per level and `TRAVERSE` are within 6% of each other, less than the spread between a warm-up and a timed run.
- **YouTrackDB's timeout, and what a 15-minute limit shows** (experiment of 2026-12-20, `ORIENT_BFS_TIMEOUT=900`, same loaded data, `weekly-results/20261220-ytdb-15min/`; not a result under the 5-minute rule, never ranked). The first call (the warm-up) **finished in 872.4 s**; the timed repeat did not (timeout at 904.5 s) and neither did the untimed export (915 s, JVM halted), so the per-vertex validation is not possible. Per level of the first call (frontier ids in, vertices new, time): 1 → 17 in 0.05 s; 17 → 20,543 in 0.8 s; 20,543 → 505,594 in 15.5 s (5.1 s in the second call); **505,594 → 107,245 in 820.5 s**; 107,245 → 32 in 35.3 s; 32 → 0 in 2 ms. One statement is 94% of the time. The counts of new vertices per level (17, 20,543, 505,594, 107,245, 32; 633,432 vertices with the source, maximum distance 5) are exactly the official distance histogram of the dataset, a check of the counts, not of every vertex. The time does not follow the number of edges walked but the square of the frontier: 3.2 ns × n² gives 820 s for 505,594 ids (fitted) and 37 s for 107,245 ids (measured 35.3 s), and on the 20K subset 1.28 s for 20,000 ids (measured 1.24 s); a linear cost per id would put level 4 at 2 to 3 minutes. That fits the one difference seen in the plans on the subset: both engines fetch the frontier through the `Node.id` index, but YouTrackDB's plan adds `FILTER ITEMS WHERE id IN [...]`, which looks like a scan of the whole list per fetched record. This is a fit and a plan reading, not a profile, and not proven: the scale test on the subset (frontier up to 20,000 ids) showed YouTrackDB's growth steepening (170, 399, 1,237 ms for 5,000, 10,000, 20,000 ids; OrientDB 359, 606, 1,334 ms) and was first read too generously as linear. OrientDB cannot have the same term: its whole BFS took 253 s, less than YouTrackDB's level 4 alone, but there are no per-level times for it. Cutting the frontier into slices of a few thousand ids (the same SQL on both engines) would test the explanation; it was not run. Peak memory 15.3 GiB.
- **Load.** 633,432 vertices (`CREATE VERTEX Node SET id = :id`) and 34,185,747 edges (`CREATE EDGE Connects FROM (SELECT FROM Node WHERE id = :a) TO (SELECT FROM Node WHERE id = :b)`, 2000 statements per transaction, a unique index on the id): OrientDB 2049 s (16.7K edges/s), YouTrackDB 1560 s (21.9K edges/s). Each undirected edge is stored once and traversed with `both()`; the weights are not loaded. The loaded databases (4.6 GB for OrientDB) stay under `~/.cache/ldbc-graph-bench/data/graphalytics-<vendor>-<image id>` and are reused.
- **Memory** is the peak working set of the container: 12 GB heap plus the engine's default off-heap disk cache of 17.7 GB, sized from the machine's RAM.
- **PageRank, WCC, LCC, SSSP and CDLP are N/A** for both engines: neither has such a procedure.
- **`TRAVERSE` on YouTrackDB.** Its parser rejects the statement (the driver probes for it, in `ORIENT_BFS=traverse` mode, in about 2 s before loading). A BFS written in Gremlin (YouTrackDB's native API) was not tried: the comparison uses SQL for both engines.
- **Other findings while writing the driver.** `Edge` is a reserved word in OrientDB's SQL grammar (`CREATE CLASS Edge` is a parse error), so the edge class is `Connects`; YouTrackDB's planner throws a `ClassCastException` (Long to Integer) for an integer literal compared with a `LONG` property in `MATCH` (`id = 6` fails, `id = 6L` works).
- **Reproduce in seconds before the 30-minute load:** `python3 scripts/graphalytics_mini_bfs.py --out <dir> --max-vertices 40000` builds a 20K-vertex subset with its official reference (distances preserved); the runner is `orient/OrientFamilyBfs.java` (`-Dphase=all|load|bfs|dump|probe|sql|scale`, `-Dbfs.mode=match|traverse`; it prints one `[level N]` line per BFS level, `scale` times one level against the size of its frontier).

## Larger dataset

The same suite on `graph500-22` (2.4M vertices, 64M edges, no SSSP): [benchmark-graphalytics-graph500-22.md](benchmark-graphalytics-graph500-22.md).

### Client view: wall-clock time of the same calls (seconds, `datagen-7_5-fb`)

The call includes the round trip and the cheap summary aggregate; for ArcadeDB Docker the median of three runs (image `00d42e12`).

| System (client view) | PageRank | WCC | BFS | LCC | SSSP | CDLP |
|---|---:|---:|---:|---:|---:|---:|
| ArcadeDB Docker | 0.32 | 0.18 | 0.21 | 2.59 | 1.62 | 1.55 |
| Neo4j | 7.14 | 0.060 | 0.45 | 15.4 | N/A | N/A |
| Kuzu | 0.85 | 0.18 | 0.040 | N/A | N/A | N/A |
| LadybugDB | N/A | N/A | 7.45 | N/A | N/A | N/A |
| DuckPGQ | 1.65 | 2.13 | timeout | 12.9 | N/A | N/A |
| Memgraph | 4.36 | 128 | 11.4 | N/A | 60.4 | timeout |
| ArangoDB | 83.6 | 37.6 | 35.8 | N/A | 142 | 227 |
| FalkorDB | 0.96 | 0.96 | 0.060 | N/A | N/A | 6.96 |
| HugeGraph | 2.46 | 0.31 | 0.21 | 115 | N/A | 22.4 |
