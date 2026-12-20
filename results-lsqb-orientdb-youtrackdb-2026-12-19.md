# LSQB SF1: OrientDB 3.2.59 and YouTrackDB 0.5.0-beta, 2026-12-19 (OrientDB re-run on Temurin 21: 2026-12-20)

First measurement of the two engines. Same machine (MacBook Pro 16" 2026, Apple M5 Pro, 48 GB, AC power), same dataset (`social-network-sf1-merged-fk`, 3,947,829 vertices, 17,882,623 edges), same warm protocol (first call untimed, median of 3 timed runs, a single timed run when the warm-up takes longer than 30 s), 5-minute limit per query, one engine at a time, nothing else running. The other vendors' rows in the README were measured on 2026-10-05 and are not re-run. The two **ArcadeDB** columns are the published rows of 2026-10-06 (not re-measured today, see the notes below) so the two engines can be read next to them.

| | OrientDB 3.2.59 | YouTrackDB 0.5.0-beta-2026-12-05 |
|---|---|---|
| Image | `orientdb:3.2.59` (3fd37032...) | `youtrackdb/youtrackdb-server:0.5.0-beta-2026-12-05` (162c1b16...) |
| JVM | Temurin 21.0.13.1 (YouTrackDB's JDK, mounted into the container; the official image ships Temurin 1.8.0_514, see the Java 8 column below), `-Xms12g -Xmx12g` | Temurin 21.0.13 (the image's), `-Xms12g -Xmx12g` |
| Mode | embedded runner (`docker exec`), SQL `MATCH`, one JVM per query | the same |
| Disk cache (default) | 17,703 MB (Java 8: 18,215 MB) | 17,703 MB |

## Seconds

| Metric | ArcadeDB Docker, with GAV (2026-10-06) | ArcadeDB embedded, no GAV (OLTP, 2026-10-06) | OrientDB, Temurin 21 (2026-12-20) | OrientDB, Java 8 (image's, 2026-12-19) | YouTrackDB (run 2, reported) | YouTrackDB (run 1, discarded) |
|---|---:|---:|---:|---:|---:|---:|
| Load | 99.40 | 159.2 | 676.24 | 765.09 | 606.38 | 606.38 |
| Q1 | 0.17 | 2.45 | timeout | timeout | 265.35 | 264.65 |
| Q2 | 0.17 | 4.40 | 103.67 | 138.24 | 27.22 | 25.99 |
| Q3 | 0.06 | 3.17 | timeout | timeout | timeout | 300.01, count 196,598 (invalid) |
| Q4 | 0.05 | 1.06 | 78.86 | 84.88 | 20.31 | 20.74 |
| Q5 | 0.25 | 11.39 | 100.68 | 113.78 | 22.45 | 22.82 |
| Q6 | 0.13 | 11.00 | timeout | timeout | timeout | 300.01, count 655,161,498 (invalid) |
| Q7 | 0.06 | 1.07 | 114.02 | 134.89 | 38.98 | 41.11 |
| Q8 | 0.14 | 6.91 | 124.63 | 151.22 | 32.77 | 32.25 |
| Q9 | 0.33 | 0.87 | timeout | timeout | timeout (at the limit, see below) | 300.05, count 20,442,952 (invalid) |
| Queries answered within 5 minutes | 9 of 9 | 9 of 9 | 5 of 9 | 5 of 9 | 6 of 9 | |

Official counts: Q1 221,636,419, Q2 1,085,627, Q3 753,570, Q4 14,836,038, Q5 13,824,510, Q6 1,668,134,320, Q7 26,190,133, Q8 6,907,213, Q9 1,596,153,418.
Validation: ArcadeDB Docker and ArcadeDB embedded 9 of 9 counts match; OrientDB (both JVMs) 5 of 5 answered counts match; YouTrackDB run 2 6 of 6 match; run 1 6 of 9, the three partial counts were flagged invalid.

## Memory (container working set, peak per operation, GiB)

- ArcadeDB Docker: peak 12.9 (the fixed 12 GB heap plus the server). ArcadeDB embedded, no GAV: peak 12.0 (process RSS).
- OrientDB, Temurin 21: peak 11.2; load 11.2, q1 9.5, q2 9.5, q3 7.9, q4 9.6, q5 9.2, q6 7.9, q7 9.6, q8 9.6, q9 9.2.
- OrientDB, Java 8: peak 10.4; load 10.0, q1 10.4, q2 6.0, q3 4.4, q4 6.1, q5 6.1, q6 5.6, q7 6.2, q8 6.2, q9 5.8.
- YouTrackDB run 1: peak 14.9; load 14.9, q1 14.7, q2 9.1, q3 8.2, q4 9.3, q5 9.3, q6 9.4, q7 9.5, q8 9.5, q9 9.3. Run 2 (no load): peak 9.5.

## Notes

- **ArcadeDB Docker has the Graph Analytical View (GAV) enabled.** The LSQB Docker driver always runs `CREATE GRAPH ANALYTICAL VIEW` and `REBUILD GRAPH ANALYTICAL VIEW` after the load (the CSR is what makes Q1-Q9 take 0.05-0.33 s). There is no Docker LSQB mode without the GAV and no result for one, so none is shown. The **without-GAV** column is the **embedded** ArcadeDB (in process, Cypher, "OLTP" in the README): median of 3 JVM launches of the 2026-10-06 run, load time remembered from the original load, raw logs `weekly-results/20261006-26.11.1/lsqb/java-lsqb-oltp-{1,2,3}.log` (the driver prints "Skipping GAV (OLTP-only mode)"). It differs from the Docker column in two things at once (no GAV, and embedded instead of over HTTP), so it shows what the GAV is worth, not what a Docker server without it would do. The embedded run with the GAV (OLAP, Q1-Q9 0.04-0.30 s) is in the README table.

- **The ArcadeDB Docker column is older than the other two.** It is the row of the README and `ArcadeDB-release-progress.md`: image `arcadedata/arcadedb:26.11.1-SNAPSHOT` (id `b216d25c81e1`, ArcadeDB `main` @ `cbf701d66e`), HTTP API, measured on 2026-10-06 on AC power with the same warm protocol and the same dataset; raw log `weekly-results/20261006-26.11.1/step-docker-lsqb-2.log`. It was not re-run next to OrientDB and YouTrackDB, and ArcadeDB has had releases since (26.12.1 is the newest image here), so read the ratios as orders of magnitude: on the queries each engine answers, YouTrackDB is 90x (Q5) to 1,560x (Q1) slower than the ArcadeDB Docker row and OrientDB 455x (Q5) to 2,250x (Q7), far above build-to-build noise. A same-day run on a named image would replace the column.

- **Why a second YouTrackDB run.** `SELECT ... TIMEOUT 300000` defaults to the `RETURN` strategy and hands back the rows counted so far. Q3, Q6 and Q9 therefore "finished" at exactly 300 s with partial counts. The validator marked them invalid; the runner now asks for `TIMEOUT n EXCEPTION` and discards any answer that took the whole limit. Run 2 reused the loaded database (no reload) and is the one in the tables. OrientDB ran with the earlier revision: all five answered counts are exact and the four timeouts are watchdog halts at 315 s, so nothing in its run depended on the strategy.
- **YouTrackDB Q9 is at the limit.** In run 2 the heartbeat shows the warm-up call finishing between 240 and 300 s and the timed run reaching the limit, so under the warm protocol the result is `timeout` (the log line says "timeout after 600.0s", the two calls added; the runner now prints the call that hit the limit and the warm-up time).
- **Repeatability** of the answered queries between YouTrackDB runs 1 and 2: Q1 +0.3%, Q2 +4.7%, Q4 -2.1%, Q5 -1.6%, Q7 -5.2%, Q8 +1.6%.
- **OrientDB on Temurin 21** was run after the Java 8 run (`--reset`, so it reloaded: 676 s against 765 s) because the official image's Java 8 is not the JVM of the engine it is compared with; OrientDB 3.2.59 runs unchanged on Temurin 21 (no extra flags). Java 21 is 8-33% faster on the five answered queries (Q2 -25%, Q4 -7%, Q5 -12%, Q7 -15%, Q8 -18%) and does not change which queries time out. Swap was 7.1-7.6 GB (stale pages from earlier work, free memory 66-85%, AC power) during the run. The Java 8 column is kept for reference, it is not in the README table.
- **Load rates**: OrientDB 24.2K edges/s on Java 8 (27K on Temurin 21), YouTrackDB 32.1K edges/s through SQL `CREATE EDGE` in batches of 2000 (OrientDB vertices: 147K/s).
- Raw logs (not versioned): `weekly-results/20261219-orient/lsqb-orientdb.log`, `lsqb-youtrackdb.log`, `lsqb-youtrackdb-run1-partial-counts.log`, with the JSON reports next to them.
- Method, formulations and the OrientDB `MATCH` wrong-count findings: [docs/vendor-notes.md](docs/vendor-notes.md#orientdb-and-youtrackdb), results table: [docs/benchmark-lsqb.md](docs/benchmark-lsqb.md).
