"""OrientDB Graphalytics module: BFS only, embedded runner in the engine's image, SQL TRAVERSE (see shared/orient_family.py).

OrientDB 3.2.59 on the Temurin 21 of the YouTrackDB image. Neither engine has PageRank, WCC, CDLP, LCC or SSSP procedures, so those five metrics are N/A; BFS is
`TRAVERSE both('Connects') FROM <source> STRATEGY BREADTH_FIRST`, validated against the official BFS reference output.
Excluded from the default vendors (name it explicitly).
"""

from ._common import DATASET, SOURCE_VERTEX
import orient_family


def run_benchmark():
    return orient_family.run_graphalytics("orientdb", DATASET, SOURCE_VERTEX)
