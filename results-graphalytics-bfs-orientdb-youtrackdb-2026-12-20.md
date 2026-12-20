# Graphalytics `datagen-7_5-fb`, BFS only: OrientDB 3.2.59 and YouTrackDB 0.5.0-beta, 2026-12-20

First measurement of the two engines in the Graphalytics suite (Mode 2). Same machine (MacBook Pro 16" 2026, Apple M5 Pro, 48 GB, AC power), same dataset (`datagen-7_5-fb`, 633,432 vertices, 34,185,747 edges, BFS from vertex 6), one engine at a time, nothing else running, SQL only, embedded runner in each engine's own image (`docker exec`), Temurin 21.0.13.1, `-Xms12g -Xmx12g`. Both engines have no PageRank, WCC, CDLP, LCC or SSSP: those five are N/A. The other vendors' rows in the README are not re-measured.

| | OrientDB 3.2.59 | YouTrackDB 0.5.0-beta-2026-12-05 |
|---|---|---|
| Image | `orientdb:3.2.59` (3fd37032...) | `youtrackdb/youtrackdb-server:0.5.0-beta-2026-12-05` (162c1b16...) |
| JVM | Temurin 21.0.13.1 (YouTrackDB's JDK, mounted into the container) | Temurin 21.0.13.1 (the image's) |
| BFS statement | `TRAVERSE both('Connects') FROM (SELECT FROM Node WHERE id = 6L) STRATEGY BREADTH_FIRST` | none: the SQL parser rejects `TRAVERSE` |

## Seconds

| Metric | ArcadeDB embedded (2026-10-06) | ArcadeDB Docker, GAV (image `00d42e12`, 2026-10-07) | OrientDB | YouTrackDB |
|---|---:|---:|---:|---:|
| Load | 71.9 | 43.9 | 2049.11 | N/A |
| BFS, engine / in-process compute | 0.020 | 0.008 | 238.69 (one timed run, warm-up 201.54) | N/A |
| BFS, client view (round trip included) | n/a | 0.21 | n/a (in process) | N/A |
| PageRank, WCC, LCC, SSSP, CDLP | valid | valid | N/A | N/A |
| Peak memory (GiB) | 5.6 | 12.7 | 16.0 (load 12.8, BFS 16.0) | n/a |

OrientDB's BFS reached 633,432 vertices (the source included) with a maximum distance of 5 (the reference summary), and the exported distance of all 633,432 vertices is identical to the official `datagen-7_5-fb-BFS` (`scripts/validate_outputs.py`: 100.00% match, 0 mismatches, 0 missing). ArcadeDB Docker is about 30,000 times faster on the engine time, about 1,100 times on the client view, and loads 47 times faster. The ArcadeDB numbers are the published ones (not re-run next to OrientDB); ArcadeDB's BFS runs on the Graph Analytical View (CSR), OrientDB's on the stored records.

## Notes

- **The YouTrackDB driver probes first.** `OrientFamilyBfs -Dphase=probe` runs `TRAVERSE both() FROM (SELECT FROM V LIMIT 1) STRATEGY BREADTH_FIRST`; YouTrackDB answers `CommandSQLParsingException: Error parsing query` and the whole run takes 1.9 s with no load. A later image that accepts the statement runs the BFS with no change.
- **MATCH is not a substitute.** `MATCH {class: Node, as: s, where: (id = 6L)}.both('Connects'){as: v, while: ($depth < n), depthAlias: dist}` on a 20,561-vertex subset (official distances: 1 at depth 0, 17 at 1, 20,543 at 2) reported, for n = 2: 1 / 11 / 11,973 vertices at depths 0 / 1 / 2, and for n = 3: 1 / 3 / 1,516 / 6,462 at depths 0 / 1 / 2 / 3. Its depths are not BFS distances. `id = 6` (integer literal against a `LONG` property) makes the planner throw a `ClassCastException`; `6L` works.
- **OrientDB SQL.** `Edge` is a reserved word (`CREATE CLASS Edge` is a parse error), the edge class is `Connects`. On the subset the BFS and its dump were identical to the reference before the real run.
- **Warm protocol.** The first BFS call (warm-up, 201.54 s) is over the 60 s limit, so there is a single timed run (238.69 s, 18% above the warm-up). It is not a median of three.
- **Load**: 633,432 `CREATE VERTEX` (3.2 s) and 34,185,747 `CREATE EDGE ... FROM (SELECT ... WHERE id = :a) TO (...)` in batches of 2000 (2046 s, 16.7K edges/s, rate rising from 13K to 16.5K/s over the load); the weights are not loaded. The 4.6 GB database stays under `~/.cache/ldbc-graph-bench/data/graphalytics-orientdb-3fd370323ee7` and is reused by later runs.
- **Memory**: peak container working set; the engine's default disk cache is 17,703 MB on top of the 12 GB heap. Swap was 6.9 GB at the start (stale pages, falling to 5.7 GB, free memory 76-86%) and the Mac was on AC power all the time.
- Raw logs and JSON (not versioned): `weekly-results/20261220-orient-graphalytics/graphalytics-orientdb.{log,json}`, `graphalytics-youtrackdb.{log,json}`.
- Method and findings: [docs/benchmark-graphalytics-multivendor.md](docs/benchmark-graphalytics-multivendor.md#orientdb-and-youtrackdb-bfs-only), [docs/vendor-notes.md](docs/vendor-notes.md#orientdb-and-youtrackdb).
