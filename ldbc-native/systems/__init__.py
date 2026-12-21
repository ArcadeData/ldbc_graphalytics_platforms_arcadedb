"""LDBC Graphalytics benchmark system modules.

Each sub-module exposes a run_benchmark() function for its respective DBMS.
"""

from .kuzu import run_benchmark as _kuzu
from .ladybug import run_benchmark as _ladybug
from .duckpgq import run_benchmark as _duckpgq
from .memgraph import run_benchmark as _memgraph
from .neo4j import run_benchmark as _neo4j
from .arangodb import run_benchmark as _arangodb
from .falkordb import run_benchmark as _falkordb
from .hugegraph import run_benchmark as _hugegraph
from .arcadedb import run_benchmark as _arcadedb, run_benchmark_native as _arcadedb_native
from .surrealdb import run_benchmark as _surrealdb
from .dgraph import run_benchmark as _dgraph
from .orientdb import run_benchmark as _orientdb
from .youtrackdb import run_benchmark as _youtrackdb

AVAILABLE_SYSTEMS = {
    "arcadedb": ("ArcadeDB-Docker", _arcadedb),
    "arcadedb-native": ("ArcadeDB-Native", _arcadedb_native),  # GraalVM native-image build of the same server, no JVM
    "kuzu": ("Kuzu", _kuzu),
    "ladybug": ("LadybugDB", _ladybug),
    "duckpgq": ("DuckPGQ", _duckpgq),
    "memgraph": ("Memgraph", _memgraph),
    "neo4j": ("Neo4j", _neo4j),
    "arangodb": ("ArangoDB", _arangodb),  # pinned to 3.11.14: the Pregel-based algorithms need it (3.12+ has no Pregel)
    "falkordb": ("FalkorDB", _falkordb),
    "hugegraph": ("HugeGraph", _hugegraph),
    "surrealdb": ("SurrealDB", _surrealdb),
    "dgraph": ("Dgraph", _dgraph),
    "orientdb": ("OrientDB", _orientdb),          # BFS only (SQL MATCH per level or TRAVERSE), embedded runner; same code as youtrackdb
    "youtrackdb": ("YouTrackDB", _youtrackdb),    # JetBrains' fork of OrientDB; BFS only, MATCH per level (no TRAVERSE in 0.5.0-beta)
}

GRAPHALYTICS_METRICS = ["load", "pagerank", "wcc", "lcc", "bfs", "sssp", "cdlp"]

# Systems excluded from default runs (must be explicitly named to run).
# SurrealDB and Dgraph lack built-in graph algorithms — most metrics
# return N/A. Still available via: python3 benchmark.py surrealdb dgraph
DEFAULT_EXCLUDE = {"surrealdb", "dgraph"}
# arcadedb-native is a variant of ArcadeDB, not another vendor: name it explicitly (next to arcadedb) to compare the two builds.
DEFAULT_EXCLUDE.add("arcadedb-native")
# OrientDB and YouTrackDB are default vendors (they are in the weekly report): BFS only, five of six metrics are N/A (no such procedures).
# The first run loads the 34M edges through SQL (about 30 minutes each); with the data loaded they add about 25 minutes to a run.
# Not on graph500-22 (64M edges): decision 2026-12-20, both are too slow there to give an interesting result; name them to run them anyway.
import os as _os
if _os.environ.get("GRAPHALYTICS_DATASET", "").startswith("graph500-22"):
    DEFAULT_EXCLUDE |= {"orientdb", "youtrackdb"}
