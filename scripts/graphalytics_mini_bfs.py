#!/usr/bin/env python3
"""A small Graphalytics dataset with an OFFICIAL BFS reference, for trying a BFS implementation in a minute instead of after a 20 minute load.

    python3 scripts/graphalytics_mini_bfs.py --out /tmp/mini --max-vertices 40000
    # -> /tmp/mini/mini.v, mini.e, mini-BFS  (same file formats as datasets/<graph>/<graph>.{v,e} and <graph>-BFS)

How: take the vertices whose official BFS distance from the source is at most k (the largest k that keeps at most --max-vertices), and
the edges of the graph with both ends among them. A shortest path to a vertex at distance d only passes through vertices at distances
below d, so every one of them is in the set and the induced subgraph has the SAME distances as the full graph: the reference output of
the mini dataset is the official reference restricted to the chosen vertices, nothing is recomputed. The graph is connected (every vertex
is reached from the source) and has several levels, unlike the first N rows of the files (whose edges mostly leave the prefix).

Use it with a runner that takes a dataset directory (orient/OrientFamilyBfs.java: -Ddata.dir=<out> -Ddataset=mini -Dsource=6), then
compare its dump with the reference through scripts/validate_outputs.py (see docs/vendor-notes.md).
"""

import argparse
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DATASETS = os.path.join(HERE, "..", "datasets")
UNREACHABLE = 9223372036854775807


def build(graph_dir, graph, out_dir, max_vertices, name="mini"):
    dist = {}
    with open(os.path.join(graph_dir, f"{graph}-BFS")) as f:
        for line in f:
            v, d = line.split()
            if int(d) != UNREACHABLE:
                dist[int(v)] = int(d)
    if not dist:
        raise SystemExit("the reference BFS output has no reached vertex")
    levels = {}
    for d in dist.values():
        levels[d] = levels.get(d, 0) + 1
    k, total = 0, 0
    for d in sorted(levels):
        if total + levels[d] > max_vertices:
            break
        total += levels[d]
        k = d
    keep = {v for v, d in dist.items() if d <= k}
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(graph_dir, f"{graph}.v")) as fin, open(os.path.join(out_dir, f"{name}.v"), "w") as fout:
        for line in fin:
            if line.strip() and int(line) in keep:
                fout.write(line)
    edges = 0
    with open(os.path.join(graph_dir, f"{graph}.e")) as fin, open(os.path.join(out_dir, f"{name}.e"), "w") as fout:
        for line in fin:
            a, b = line.split(" ", 2)[:2]
            if int(a) in keep and int(b) in keep:
                fout.write(line)
                edges += 1
    with open(os.path.join(graph_dir, f"{graph}-BFS")) as fin, open(os.path.join(out_dir, f"{name}-BFS"), "w") as fout:
        for line in fin:
            if int(line.split()[0]) in keep:
                fout.write(line)
    return {"vertices": len(keep), "edges": edges, "max_distance": k}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--graph", default="datagen-7_5-fb")
    ap.add_argument("--datasets", default=DEFAULT_DATASETS)
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-vertices", type=int, default=40000)
    args = ap.parse_args()
    r = build(os.path.join(args.datasets, args.graph), args.graph, args.out, args.max_vertices)
    print(f"{args.out}: {r['vertices']} vertices, {r['edges']} edges, BFS depth {r['max_distance']}")


if __name__ == "__main__":
    sys.exit(main())
