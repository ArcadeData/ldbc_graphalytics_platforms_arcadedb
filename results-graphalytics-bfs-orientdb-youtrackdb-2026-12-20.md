# Graphalytics `datagen-7_5-fb`, BFS only: OrientDB 3.2.59 and YouTrackDB 0.5.0-beta, 2026-12-20

First measurement of the two engines in the Graphalytics suite (Mode 2). Same machine (MacBook Pro 16" 2026, Apple M5 Pro, 48 GB, AC power), same dataset (`datagen-7_5-fb`, 633,432 vertices, 34,185,747 edges, BFS from vertex 6), one engine at a time, nothing else running, SQL only, embedded runner in each engine's own image (`docker exec`), Temurin 21.0.13.1, `-Xms12g -Xmx12g`. Neither engine has PageRank, WCC, CDLP, LCC or SSSP: those five are N/A. The other vendors' rows in the README are not re-measured.

| | OrientDB 3.2.59 | YouTrackDB 0.5.0-beta-2026-12-05 |
|---|---|---|
| Image | `orientdb:3.2.59` (3fd37032...) | `youtrackdb/youtrackdb-server:0.5.0-beta-2026-12-05` (162c1b16...) |
| JVM | Temurin 21.0.13.1 (YouTrackDB's JDK, mounted into the container) | Temurin 21.0.13.1 (the image's) |
| BFS, one `MATCH` per level (`ORIENT_BFS=match`, default) | one statement per level, the runner keeps the visited set | the same statement |
| BFS, `TRAVERSE both('Connects') ... STRATEGY BREADTH_FIRST` (`ORIENT_BFS=traverse`) | one statement | none: the SQL parser rejects `TRAVERSE` |

The level statement (the same text on both engines):

```
SELECT nid FROM (MATCH {class: Node, as: f, where: (id IN :frontier)}.both('Connects'){as: n} RETURN DISTINCT n.id AS nid) TIMEOUT <ms> EXCEPTION
```

## Seconds

| Metric | ArcadeDB embedded (2026-10-06) | ArcadeDB Docker, GAV (image `00d42e12`, 2026-10-07) | OrientDB, `MATCH` per level | OrientDB, `TRAVERSE` | YouTrackDB, `MATCH` per level | YouTrackDB, `TRAVERSE` |
|---|---:|---:|---:|---:|---:|---:|
| Load | 71.9 | 43.9 | 2049.11 (original load, reused) | 2049.11 | 1559.90 | not loaded |
| BFS, engine / in-process compute | 0.020 | 0.008 | 253.44 (one timed run, warm-up 266.56) | 238.69 (one timed run, warm-up 201.54) | timeout (first call stopped at 301.7 s; experiment with a 900 s limit: first call 872.4 s, timed run timeout at 904.5 s, not ranked) | N/A |
| BFS, client view (round trip included) | n/a | 0.21 | n/a (in process) | n/a (in process) | n/a | N/A |
| Output check | valid | valid | valid, 100.00% of 633,432 vertices | valid, 100.00% | none: the export hit the limit (also with 900 s); the per-level counts of the 872 s call equal the official histogram | N/A |
| PageRank, WCC, LCC, SSSP, CDLP | valid | valid | N/A | N/A | N/A | N/A |
| Peak memory (GiB) | 5.6 | 12.7 | 13.8 | 16.0 | 16.0 (load; BFS 15.8) | n/a |

OrientDB reached 633,432 vertices (the source included) with a maximum distance of 5 in both formulations (the reference summary), and the exported distance of every vertex is identical to the official `datagen-7_5-fb-BFS` (`scripts/validate_outputs.py`: 100.00% match, 0 mismatches, 0 missing). ArcadeDB Docker's engine time is about 32,000 times shorter than OrientDB's `MATCH` BFS (about 1,200 times shorter than its client view, 0.21 s), and ArcadeDB's load is 47 times (OrientDB) and 36 times (YouTrackDB) faster than the SQL loads. YouTrackDB's BFS takes more than 300 s (more than 37,000 times ArcadeDB's engine time), how much more is not measured. The ArcadeDB numbers are the published ones (not re-run next to these two); ArcadeDB's BFS runs on the Graph Analytical View (CSR), the two engines' on the stored records, and theirs is level-synchronous with the visited set in the runner, not one server-side statement.

## Notes

- **Why one `MATCH` per level.** A single `MATCH {...}.both('Connects'){while: ($depth < n), depthAlias: dist}` is not a BFS on either engine. OrientDB enumerates every path: on a generated 3,041-vertex graph (depth 64, 41 vertices unreachable from the source) with a depth limit of 70 it ran out of a 2 GB heap. YouTrackDB walks depth-first with a visited set: it found 1,964 of the 3,000 reachable vertices with depths up to 70, and on a 20,561-vertex subset of this dataset (official distances: 1 vertex at 0, 17 at 1, 20,543 at 2) a limit of 2 reported 1 / 11 / 11,973 vertices at depths 0 / 1 / 2. The per-level statement does not depend on either behaviour. On both small graphs the output of both engines is identical to the reference (the independent Python BFS and the official file).
- **`TRAVERSE` on YouTrackDB.** With `ORIENT_BFS=traverse` the driver probes the engine first (`OrientFamilyBfs -Dphase=probe`); YouTrackDB answers `CommandSQLParsingException: Error parsing query`, the run takes 1.9 s, nothing is loaded and every metric is N/A (first run 2026-12-20, `weekly-results/20261220-orient-graphalytics/`). A later image that accepts the statement runs the BFS with no change.
- **The `DISTINCT` limit.** Both engines refuse an in-heap `DISTINCT` of more than 500,000 entries in one query (OrientDB `query.maxHeapElementsAllowedPerOp`, YouTrackDB `youtrackdb.query.maxHeapElementsAllowedPerOp`). The first OrientDB `MATCH` run failed after 17 s on it (BFS and export both N/A, nothing measured); the runner now raises the limit to 10,000,000 (a level has at most 633,432 distinct vertices) and says so in the log. It changes no result.
- **YouTrackDB's timeout.** The first call of the BFS (the warm-up) stopped at the 5-minute limit, so the result is `timeout` under the protocol; the untimed export repeats the same BFS with the same limit and failed with `TimeoutException`, so there was nothing to validate.
- **YouTrackDB with a 15-minute limit (experiment, 2026-12-20, `weekly-results/20261220-ytdb-15min/`, `ORIENT_BFS_TIMEOUT=900`; flagged `_extended_limit_s` in the JSON, not a result under the 5-minute rule, never ranked).** Same loaded data, AC power, swap 5.0 GB. The first call finished in **872.4 s**; the timed repeat stopped at 904.5 s and the export at 915.0 s (JVM halted), so there is no per-vertex validation. Peak memory 15.3 GiB.

  | Level | Frontier (ids in) | New vertices | First call | Second call | Official distance count |
  |---:|---:|---:|---:|---:|---:|
  | 1 | 1 | 17 | 0.05 s | 0.00 s | 17 |
  | 2 | 17 | 20,543 | 0.79 s | 0.05 s | 20,543 |
  | 3 | 20,543 | 505,594 | 15.53 s | 5.06 s | 505,594 |
  | 4 | 505,594 | 107,245 | **820.48 s** | > 890 s (stopped at the limit) | 107,245 |
  | 5 | 107,245 | 32 | 35.34 s | n/a | 32 |
  | 6 | 32 | 0 | 0.002 s | n/a | n/a |

  The counts equal the official distance histogram (633,432 vertices with the source, maximum distance 5): a check of the counts, not of every vertex. Level 4 is 94% of the time. The time follows the square of the frontier, not the edges walked: 3.2 ns × n² fits level 4 (820 s, by construction), level 5 (37 s predicted, 35.3 s measured) and the 20K subset (1.28 s predicted for 20,000 ids, 1.24 s measured). On the subset both engines fetch the frontier through the `Node.id` index (`EXPLAIN`) and YouTrackDB's plan has one more step, `FILTER ITEMS WHERE id IN [...]`, which looks like a scan of the whole list for each fetched record. A fit and a plan reading, not a profile; the scale test on the subset (frontier up to 20,000 ids: YouTrackDB 170, 399, 1,237 ms for 5,000, 10,000, 20,000; OrientDB 359, 606, 1,334 ms) showed the steepening but I first read it as linear. OrientDB's whole BFS took 253 s, less than this one level, so it has no such term at this size; there are no per-level times for it. Slicing the frontier into a few thousand ids per statement would test the explanation (not run).
- **Warm protocol.** The first BFS calls (warm-ups of 266.56 s and 201.54 s) are over the 60 s limit, so each OrientDB value is a single timed run, not a median of three (5% below and 18% above the warm-up). The two formulations differ by 6%, inside that spread.
- **Load**: 633,432 `CREATE VERTEX` and 34,185,747 `CREATE EDGE ... FROM (SELECT ... WHERE id = :a) TO (...)` in batches of 2000 through SQL (OrientDB 2046 s for the edges, 16.7K edges/s; YouTrackDB 1560 s in total, 21.9K edges/s); the weights are not loaded. The 4.6 GB OrientDB database stays under `~/.cache/ldbc-graph-bench/data/graphalytics-orientdb-3fd370323ee7` and is reused by later runs.
- **Memory**: peak container working set; the engines' default disk cache is 17,703 MB on top of the 12 GB heap.
- **Power and swap.** AC power for all measured runs. Swap was 5.0-6.9 GB (stale pages, no growth, free memory 56-86%); a first MATCH attempt was started while the Mac was on battery and stopped while the harness was still waiting for AC, before anything ran.
- **Findings while writing the driver.** `Edge` is a reserved word in OrientDB's SQL grammar (`CREATE CLASS Edge` is a parse error), so the edge class is `Connects`; YouTrackDB's planner throws a `ClassCastException` (Long to Integer) for an integer literal against a `LONG` property in `MATCH` (`id = 6` fails, `id = 6L` works).
- Raw logs and JSON (not versioned): `weekly-results/20261220-orient-graphalytics/` (`TRAVERSE`: `graphalytics-orientdb.{log,json}`, `graphalytics-youtrackdb.{log,json}`) and `weekly-results/20261220-orient-match/` (`MATCH` per level, same names).
- Method and findings: [docs/benchmark-graphalytics-multivendor.md](docs/benchmark-graphalytics-multivendor.md#orientdb-and-youtrackdb-bfs-only), [docs/vendor-notes.md](docs/vendor-notes.md#orientdb-and-youtrackdb).
