"""YouTrackDB Graphalytics module: every metric N/A, embedded runner in the engine's image (see shared/orient_family.py).

YouTrackDB (JetBrains' fork of OrientDB) on its own Temurin 21. Its SQL (0.5.0-beta-2026-12-05) has no TRAVERSE statement, so the BFS written for OrientDB
(`TRAVERSE both('Connects') FROM <source> STRATEGY BREADTH_FIRST`) cannot run, and neither engine has PageRank, WCC, CDLP, LCC or SSSP procedures. The driver probes the
engine first and reports N/A for all six algorithms without loading the graph; a later image that accepts TRAVERSE runs the BFS and validates it against the official
reference output with no change. Excluded from the default vendors (name it explicitly).
"""

from ._common import DATASET, SOURCE_VERTEX
import orient_family


def run_benchmark():
    return orient_family.run_graphalytics("youtrackdb", DATASET, SOURCE_VERTEX)
