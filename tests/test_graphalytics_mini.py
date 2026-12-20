"""Unit tests for scripts/graphalytics_mini_bfs.py on a made-up graph (no datasets needed)."""

import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import graphalytics_mini_bfs as mini  # noqa: E402

U = mini.UNREACHABLE


def write(path, lines):
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")


class MiniBfsTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.out = tempfile.mkdtemp()
        # 6 - 1 - 2 - 3 - 4 (a path), 6 - 5, 5 - 2 (shortcut: 2 is at distance 2), 9 isolated, 7 - 8 a separate component
        write(os.path.join(self.d, "g.v"), ["6", "1", "2", "3", "4", "5", "9", "7", "8"])
        write(os.path.join(self.d, "g.e"), ["6 1 0.5", "1 2 0.5", "2 3 0.5", "3 4 0.5", "6 5 0.5", "5 2 0.5", "7 8 0.5"])
        write(os.path.join(self.d, "g-BFS"), ["6 0", "1 1", "2 2", "3 3", "4 4", "5 1", "9 " + str(U), "7 " + str(U), "8 " + str(U)])

    def read(self, name):
        with open(os.path.join(self.out, name)) as f:
            return f.read().split("\n")[:-1]

    def test_keeps_the_levels_that_fit_and_the_induced_edges(self):
        r = mini.build(self.d, "g", self.out, max_vertices=5)       # levels: 1 + 2 + 1 = 4 vertices up to distance 2; distance 3 would make 5... then 4 makes 6
        self.assertEqual(r["max_distance"], 3)
        self.assertEqual(r["vertices"], 5)
        self.assertEqual(self.read("mini.v"), ["6", "1", "2", "3", "5"])
        self.assertEqual(self.read("mini.e"), ["6 1 0.5", "1 2 0.5", "2 3 0.5", "6 5 0.5", "5 2 0.5"])

    def test_reference_is_the_official_one_restricted(self):
        mini.build(self.d, "g", self.out, max_vertices=5)
        self.assertEqual(self.read("mini-BFS"), ["6 0", "1 1", "2 2", "3 3", "5 1"])

    def test_distances_are_unchanged_in_the_induced_subgraph(self):
        mini.build(self.d, "g", self.out, max_vertices=4)           # up to distance 2
        edges = [tuple(map(int, l.split()[:2])) for l in self.read("mini.e")]
        adj = {}
        for a, b in edges:
            adj.setdefault(a, []).append(b)
            adj.setdefault(b, []).append(a)
        dist, frontier = {6: 0}, [6]
        while frontier:
            nxt = []
            for v in frontier:
                for w in adj.get(v, []):
                    if w not in dist:
                        dist[w] = dist[v] + 1
                        nxt.append(w)
            frontier = nxt
        ref = {int(l.split()[0]): int(l.split()[1]) for l in self.read("mini-BFS")}
        self.assertEqual(dist, ref)


if __name__ == "__main__":
    unittest.main()
