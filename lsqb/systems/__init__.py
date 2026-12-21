"""
LSQB benchmark system modules.

Each module exports a run_benchmark() function that runs the LSQB benchmark
for that specific DBMS.
"""

from . import kuzu
from . import ladybug
from . import duckdb
from . import neo4j
from . import arcadedb
from . import memgraph
from . import postgresql
from . import surrealdb
from . import dgraph
from . import falkordb
from . import orientdb
from . import youtrackdb
from . import _common

AVAILABLE_SYSTEMS = {
    "kuzu": ("Kuzu", kuzu.run_benchmark),
    "ladybug": ("LadybugDB", ladybug.run_benchmark),
    "duckdb": ("DuckDB", duckdb.run_benchmark),
    "neo4j": ("Neo4j", neo4j.run_benchmark),
    "memgraph": ("Memgraph", memgraph.run_benchmark),
    "postgresql": ("PostgreSQL", postgresql.run_benchmark),
    "arcadedb": ("ArcadeDB-Server", arcadedb.run_benchmark),
    "surrealdb": ("SurrealDB", surrealdb.run_benchmark),
    "dgraph": ("Dgraph", dgraph.run_benchmark),
    "falkordb": ("FalkorDB", falkordb.run_benchmark),
    "orientdb": ("OrientDB", orientdb.run_benchmark),            # embedded, SQL; same runner as youtrackdb
    "youtrackdb": ("YouTrackDB", youtrackdb.run_benchmark),      # JetBrains' fork of OrientDB
}

# Systems excluded from default runs (must be explicitly named to run).
# SurrealDB and Dgraph lack pattern matching / join semantics — all queries
# return N/A. Still available via: python3 lsqb_benchmark.py surrealdb dgraph
DEFAULT_EXCLUDE = {"surrealdb", "dgraph"}
# OrientDB and YouTrackDB are default vendors (they are in the weekly report): SQL MATCH only, no count optimisation, so Q1, Q6 and Q9
# (221M to 1.7G matches) are expected to hit the 5 minute limit; the first run loads for 10-13 minutes (the weekly run uses
# --vendor-timeout 14400 for the first load) and with the data loaded each adds 30-40 minutes to a run.
