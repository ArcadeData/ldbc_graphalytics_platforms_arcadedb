# LSQB SF1: OrientDB 3.2.59 and YouTrackDB 0.5.0-beta with a 50-minute limit per query, next to ArcadeDB, 2026-12-21

**An experiment, not a result under the 5-minute rule.** At the 5-minute limit OrientDB timed out on Q1, Q3, Q6 and Q9 and YouTrackDB on Q3, Q6 and Q9
([results-lsqb-orientdb-youtrackdb-2026-12-19.md](results-lsqb-orientdb-youtrackdb-2026-12-19.md)). This run asks what those queries do given 10x the time. Same machine
(MacBook Pro 16" 2026, Apple M5 Pro, 48 GB, AC power), same dataset (`social-network-sf1-merged-fk`, 3,947,829 vertices, 17,882,623 edges), same images
(`orientdb:3.2.59` 3fd37032..., `youtrackdb/youtrackdb-server:0.5.0-beta-2026-12-05` 162c1b16...), same embedded runner (`orient/OrientFamilyLsqb.java`, SQL `MATCH`, one JVM per query),
both on Temurin 21.0.13, `-Xms12g -Xmx12g`, the same default disk cache (17,703 MB), the same warm protocol (first call untimed; when it takes longer than 30 s there is a single timed run).
The databases loaded in the first runs were reused, so the load times are those of the original loads (OrientDB 2026-12-20, YouTrackDB 2026-12-19).

ArcadeDB is shown for comparison with the numbers of its own runs of 2026-10-05/06 (same machine, same dataset, same warm protocol; they were **not re-run** for this report, see the notes). ArcadeDB needs no longer limit: every query takes under 12 s.

What changed: `ORIENT_LSQB_TIMEOUT=3000` (seconds, at least 300), which sets the per-call limit and the runner's watchdog (it halts the JVM 15 s after the limit). The results JSON is flagged `_extended_limit_s: 3000`
and the log prints a NOTE; the numbers must not be ranked against the 5-minute tables. Run one engine at a time (`orientdb` finished 04:15, `youtrackdb` 06:24):

```bash
cd lsqb
ORIENT_LSQB_TIMEOUT=3000 python3 lsqb_benchmark.py orientdb --vendor-timeout 43200 --idle-timeout 900
ORIENT_LSQB_TIMEOUT=3000 python3 lsqb_benchmark.py youtrackdb --vendor-timeout 43200 --idle-timeout 900
```

## Seconds (timed run after the warm-up call; warm-up in brackets)

| Metric | ArcadeDB OLAP (embedded, GAV) | ArcadeDB OLTP (embedded, no GAV) | ArcadeDB Docker (GAV) | OrientDB 3.2.59, 50 min | OrientDB, 5 min (2026-12-20) | YouTrackDB, 50 min | YouTrackDB, 5 min (2026-12-19) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Load (reused) | 119.5 | 159.2 | 99.4 | 676.2 | 676.2 | 606.4 | 606.4 |
| Q1 | 0.08 | 2.45 | 0.17 | 1240.30 (1307.32) | timeout | 277.38 (289.79) | 265.35 |
| Q2 | 0.13 | 4.40 | 0.17 | 107.42 (113.76) | 103.67 | 26.86 (30.21) | 27.22 |
| Q3 | 0.05 | 3.17 | 0.06 | timeout (3015.0, JVM halted) | timeout | 1135.56 (1135.29) | timeout |
| Q4 | 0.04 | 1.06 | 0.05 | 67.94 (74.02) | 78.86 | 20.09 (31.05) | 20.31 |
| Q5 | 0.17 | 11.39 | 0.25 | 93.88 (97.34) | 100.68 | 22.68 (30.79) | 22.45 |
| Q6 | 0.07 | 11.00 | 0.13 | 2555.14 (2602.11) | timeout | 750.53 (766.58) | timeout |
| Q7 | 0.04 | 1.07 | 0.06 | 106.85 (112.99) | 114.02 | 38.33 (46.71) | 38.98 |
| Q8 | 0.11 | 6.91 | 0.14 | 122.71 (126.45) | 124.63 | 32.66 (40.08) | 32.77 |
| Q9 | 0.30 | 0.87 | 0.33 | timeout (3015.0, JVM halted) | timeout | timeout (3000.1, first call) | timeout |
| Queries answered | 9 of 9 | 9 of 9 | 9 of 9 | 7 of 9 | 5 of 9 | 8 of 9 | 6 of 9 |

Official counts: Q1 221,636,419, Q2 1,085,627, Q3 753,570, Q4 14,836,038, Q5 13,824,510, Q6 1,668,134,320, Q7 26,190,133, Q8 6,907,213, Q9 1,596,153,418.
Validation: ArcadeDB (all three) 9 of 9 counts match the official ones, OrientDB 7 of 7 answered counts, YouTrackDB 8 of 8; INVALID: none, no partial counts (the runner asks for `TIMEOUT n EXCEPTION`, and a call that reaches the limit is reported as a timeout).

## What the longer limit shows

- The 5-minute timeouts were slow queries, not wrong ones: Q1 and Q6 on OrientDB and Q3 and Q6 on YouTrackDB return the official count in 21 minutes and 43 minutes (OrientDB Q1, Q6), 19 minutes and 13 minutes (YouTrackDB Q3, Q6).
- YouTrackDB is 2.8-4.5x faster than OrientDB on the seven queries both answer: Q1 4.5x, Q2 4.0x, Q4 3.4x, Q5 4.1x, Q6 3.4x, Q7 2.8x, Q8 3.8x.
- Match rates: Q1 (221.6M matches) 0.80M/s on YouTrackDB and 0.18M/s on OrientDB; Q6 (1.67 billion) 2.2M/s and 0.65M/s. Q9 (1.60 billion) does not finish on either engine in 3000 s, which bounds it below 0.53M matches/s.
- Q3 (753,570 matches) takes YouTrackDB 1136 s and does not finish on OrientDB in 3000 s, in spite of its small result.
- The queries that fit in 5 minutes repeat within 14% of the first runs (largest change: OrientDB Q4, 78.86 to 67.94 s), so the earlier numbers stand.

## Against ArcadeDB (orders of magnitude, see the note on its numbers)

- **ArcadeDB answers all nine queries in 0.04-0.33 s with the Graph Analytical View** (embedded OLAP and Docker) **and in 0.87-11.39 s without it** (embedded OLTP). The 50-minute limit changes nothing for it, and it is the only one of the three that answers Q9 (OLTP 0.87 s, OLAP 0.30 s, Docker 0.33 s; the two other engines have no answer after 3000 s, so at least 3,400x to 10,000x slower).
- **YouTrackDB** is 91x (Q5) to 18,900x (Q3) slower than the ArcadeDB Docker row, and 2.0x (Q5) to 358x (Q3) slower than the embedded OLTP run, the closest architecture (in process, no GAV; Q5 2.0x, Q2 6.1x, Q8 4.7x, Q4 19x, Q7 36x, Q6 68x, Q1 113x, Q3 358x).
- **OrientDB** is 376x (Q5) to 19,700x (Q6) slower than the ArcadeDB Docker row, and 8.2x (Q5) to 506x (Q1) slower than the embedded OLTP run (Q5 8.2x, Q8 18x, Q2 24x, Q4 64x, Q7 100x, Q6 232x, Q1 506x).
- The queries that timed out at 5 minutes now have numbers, and they are the largest gaps (OrientDB Q6 19,700x, YouTrackDB Q3 18,900x against the Docker row): the 5-minute timeouts hid the biggest differences, they did not create them.

## Memory (container working set, peak per operation, GiB; the load was not repeated)

- OrientDB: peak 9.6; q1 9.5, q2 9.5, q3 8.9, q4 9.6, q5 9.2, q6 9.2, q7 9.6, q8 9.6, q9 9.1. The README keeps the peak of the original load (11.2).
- YouTrackDB: peak 9.5 (0.9 resident before the first operation); q1 9.1, q2 8.9, q3 8.2, q4 9.3, q5 9.3, q6 9.3, q7 9.5, q8 9.3, q9 9.3. The README keeps the peak of the original load (14.9).

- ArcadeDB (2026-10-05/06, peak per run as in the README): OLAP 4.3 (process RSS, embedded, Temurin 25), OLTP 12.0 (process RSS), Docker 12.9 (container working set; the fixed 12 GB heap plus the server).

## The ArcadeDB columns are older than the other two

They are the rows of the README table: embedded on Temurin 25 with compact object headers (OLAP with the Graph Analytical View, OLTP without it; median of 3 JVM launches, Cypher in process) and the ArcadeDB Docker server over HTTP (image `arcadedata/arcadedb:26.11.1-SNAPSHOT`, id `b216d25c81e1`, `main` @ `cbf701d66e`),
measured on 2026-10-05/06 on AC power with the same warm protocol and the same dataset. Their load times are remembered from the original load of each database. They were not re-run next to OrientDB and YouTrackDB, and ArcadeDB has had releases since,
so read the ratios as orders of magnitude (they are far above build-to-build noise); a same-day run on a named image would replace the columns. Method and the GAV note: [results-lsqb-orientdb-youtrackdb-2026-12-19.md](results-lsqb-orientdb-youtrackdb-2026-12-19.md).

Raw JSON and logs: `weekly-results/20261221-lsqb-orient-50min/` (`lsqb-orientdb.json`, `lsqb-youtrackdb.json` and the logs; the directory is not under version control).
