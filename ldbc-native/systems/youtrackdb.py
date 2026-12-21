"""YouTrackDB Graphalytics module: every metric N/A, embedded runner in the engine's image (see shared/orient_family.py).

YouTrackDB (JetBrains' fork of OrientDB) on its own Temurin 21. Neither engine has PageRank, WCC, CDLP, LCC or SSSP procedures, so those five metrics are N/A. Its SQL
(0.5.0-beta-2026-12-05) has no TRAVERSE statement, so BFS is one SQL `MATCH` per level (ORIENT_BFS=match, the default, the same statement as on OrientDB), validated against
the official reference output when it finishes; on datagen-7_5-fb it does not finish within the 5-minute limit (timeout). ORIENT_BFS=traverse probes for TRAVERSE and reports N/A
for all six algorithms without loading the graph. Excluded from the default vendors (name it explicitly).
"""

from ._common import DATASET, SOURCE_VERTEX
import orient_family


def run_benchmark():
    return orient_family.run_graphalytics("youtrackdb", DATASET, SOURCE_VERTEX)
