"""Unit tests for the OrientDB / YouTrackDB driver glue (shared/orient_family.py): no Docker and no database needed."""

import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "shared"))

import bench_common  # noqa: E402
import bench_containers  # noqa: E402
import orient_family as of  # noqa: E402


class RunnerOutputTests(unittest.TestCase):
    def test_time_line_is_parsed(self):
        m = of.TIME_RE.match("  Q4 time: 0.58s  (count=94748)")
        self.assertEqual((m.group(1), m.group(2), m.group(3)), ("4", "0.58", "94748"))

    def test_timeout_and_failure_lines(self):
        self.assertTrue(of.TIMEOUT_RE.match("  Q9 timeout after 315.0s (limit 300s, engine did not stop: JVM halted)"))
        self.assertTrue(of.TIMEOUT_RE.match("  Q1 timeout after 301.2s (limit 300s)"))
        self.assertTrue(of.FAILED_RE.match("  Q3 failed (0.41s): Error parsing query"))
        self.assertIsNone(of.TIME_RE.match("  Q3 failed (0.41s): Error parsing query"))

    def test_load_line(self):
        self.assertEqual(of.LOAD_RE.match("  Load time: 812.37s").group(1), "812.37")

    def test_log_format_feeds_the_official_count_check(self):
        """The orchestrator validates from the log text, so the runner's lines must match validate_lsqb_counts."""
        log = "\n".join([
            "  Q1 time: 120.00s  (count=221636419)",      # official SF1 count: valid
            "  Q2 time: 3.00s  (count=1)",                # wrong count: invalid
            "  Q6 timeout after 315.0s (limit 300s, engine did not stop: JVM halted)",
        ])
        v = bench_common.validate_lsqb_counts(log, "1")
        self.assertEqual(v["q1"]["verdict"], "valid")
        self.assertEqual(v["q2"]["verdict"], "invalid")
        self.assertNotIn("q6", v)            # no count, nothing to validate (reported as timeout)

    def test_engine_log_noise_is_filtered_but_results_are_not(self):
        self.assertTrue(of._NOISE.match("INFO: WAL maximum segment size is set to 6,144 MB"))
        self.assertTrue(of._NOISE.match("Dec 19, 2026 8:19:36 PM com.jetbrains.youtrackdb.internal.common.log.SLF4JLogManager log"))
        self.assertTrue(of._NOISE.match("WARNING: Long-running transaction detected in storage 'lsqb': thread='main'"))
        self.assertTrue(of._NOISE.match("WARNING: Error detecting block size ignoring"))
        self.assertFalse(of._NOISE.match("  Q4 time: 0.58s  (count=94748)"))
        self.assertFalse(of._NOISE.match("  Load time: 812.37s"))


class CommandTests(unittest.TestCase):
    def test_runner_command_uses_the_common_heap_and_the_engine_classpath(self):
        cfg = of.ENGINES["orientdb"]
        cmd = of._java(cfg, "social-network-sf1-merged-fk", phase="query", only_queries=3, query_timeout_ms=300000)
        self.assertIn(f"-Xmx{bench_containers.HEAP}", cmd)
        self.assertIn(f"-Xms{bench_containers.HEAP}", cmd)
        self.assertIn("-Donly.queries=3", cmd)
        self.assertIn("-Dquery.timeout.ms=300000", cmd)
        self.assertIn("-Dphase=query", cmd)
        self.assertIn("-Dengine.class=OrientDbEngine", cmd)
        self.assertIn("/orientdb/lib/*", cmd[cmd.index("-cp") + 1])
        self.assertEqual(cmd[-1], "OrientFamilyLsqb")

    def test_orientdb_runs_on_the_temurin_21_of_the_youtrackdb_image_by_default(self):
        os.environ.pop("ORIENTDB_JVM", None)
        self.assertEqual(of._java(of.ENGINES["orientdb"], "d")[0], "/jdk21/bin/java")
        self.assertEqual(of._tool(of.ENGINES["orientdb"], "javac"), "/jdk21/bin/javac")
        run_args = bench_containers.spec_for("lsqb", "orientdb").run_args
        self.assertIn(f"{bench_containers.temurin21_dir()}:/jdk21:ro", run_args)
        self.assertIsNotNone(bench_containers.spec_for("lsqb", "orientdb").prepare)
        # YouTrackDB uses its own image's java, nothing mounted
        self.assertEqual(of._java(of.ENGINES["youtrackdb"], "d")[0], "java")
        self.assertFalse([a for a in bench_containers.spec_for("lsqb", "youtrackdb").run_args if a.endswith(":/jdk21:ro")])

    def test_orientdb_jvm_image_keeps_the_images_java_8(self):
        os.environ["ORIENTDB_JVM"] = "image"
        try:
            self.assertEqual(of._java(of.ENGINES["orientdb"], "d")[0], "java")
            self.assertEqual(of._tool(of.ENGINES["orientdb"], "javac"), "javac")
            spec = bench_containers.spec_for("lsqb", "orientdb")
            self.assertIsNone(spec.prepare)
            self.assertFalse([a for a in spec.run_args if a.endswith(":/jdk21:ro")])
        finally:
            del os.environ["ORIENTDB_JVM"]

    def test_unset_properties_are_left_out(self):
        cmd = of._java(of.ENGINES["orientdb"], "d", phase="load", reset=None)
        self.assertFalse([a for a in cmd if a.startswith("-Dreset")])

    def test_youtrackdb_gets_the_module_options_of_its_start_script(self):
        cmd = of._java(of.ENGINES["youtrackdb"], "d", phase="load")
        self.assertIn("jdk.unsupported/sun.misc=ALL-UNNAMED", cmd)
        self.assertIn("-Dengine.class=YouTrackDbEngine", cmd)
        self.assertIn("/opt/ytdb-server/lib/*", cmd[cmd.index("-cp") + 1])

    def test_container_specs_are_idle_containers_with_data_datasets_and_runner_mounted(self):
        for key, name in (("orientdb", "orientdb-lsqb"), ("youtrackdb", "youtrackdb-lsqb")):
            spec = bench_containers.spec_for("lsqb", key)
            self.assertEqual(spec.name, name)
            self.assertEqual(spec.args, ["infinity"])
            self.assertEqual(spec.run_args[:2], ["--entrypoint", "sleep"])
            self.assertEqual(spec.ports, [])
            self.assertIn(("data", "/data"), spec.volumes)
            self.assertTrue(any(a.endswith("/datasets:/datasets:ro") for a in spec.run_args))
            self.assertTrue(any(a.endswith("/orient:/orient:ro") for a in spec.run_args))

    def test_images_are_pinned_and_overridable(self):
        self.assertNotIn(":latest", bench_containers.orientdb_image())
        self.assertNotIn(":latest", bench_containers.youtrackdb_image())
        os.environ["ORIENTDB_IMAGE"] = "orientdb:3.2.58"
        try:
            self.assertEqual(bench_containers.orientdb_image(), "orientdb:3.2.58")
        finally:
            del os.environ["ORIENTDB_IMAGE"]


def read(path):
    with open(path) as f:
        return f.read()


class RunnerSourcesTests(unittest.TestCase):
    """The Java sources are what the containers compile: keep the contract between them visible to the unit tests."""

    def test_every_engine_has_an_adapter_source_that_implements_the_interface(self):
        for cfg in of.ENGINES.values():
            path = os.path.join(of.ORIENT_DIR, cfg["adapter"] + ".java")
            self.assertTrue(os.path.exists(path), path)
            self.assertIn("implements SqlEngine", read(path))

    def test_runner_prints_the_lines_the_driver_parses(self):
        src = read(os.path.join(of.ORIENT_DIR, "OrientFamilyLsqb.java"))
        for fragment in ('"  Q%d time: %.2fs  (count=%s)"', '"  Q%d timeout after', '"  Q%d failed', '"  Load time: %.2fs"'):
            self.assertIn(fragment, src)


DATASETS = os.path.join(HERE, "..", "datasets", "datagen-7_5-fb")


@unittest.skipUnless(os.path.exists(os.path.join(DATASETS, "datagen-7_5-fb-BFS")), "needs datasets/datagen-7_5-fb (reference BFS output)")
class GraphalyticsBfsTests(unittest.TestCase):
    """The Graphalytics (BFS only) driver against a fake runner: no Docker, no database. The reference summary is the official one."""

    def setUp(self):
        import tempfile
        bench_common.SUMMARY_CHECKS.clear()
        bench_common.SERVER_TIMES.clear()
        self.dump_dir = tempfile.mkdtemp()
        self.saved = {k: os.environ.get(k) for k in ("GRAPHALYTICS_DUMP_DIR", "GRAPHALYTICS_DUMP_ONLY", "ORIENT_BFS", "ORIENT_BFS_TIMEOUT")}
        os.environ["GRAPHALYTICS_DUMP_DIR"] = self.dump_dir
        os.environ.pop("GRAPHALYTICS_DUMP_ONLY", None)
        os.environ.pop("ORIENT_BFS", None)
        os.environ.pop("ORIENT_BFS_TIMEOUT", None)
        self.calls, self.copies, self.props = [], [], []
        self.patches = [(of, "_exec", of._exec), (of, "_compile", of._compile), (of, "_image_info", of._image_info),
                        (of.subprocess, "run", of.subprocess.run)]
        of._compile = lambda container, cfg: None
        of._image_info = lambda cfg, results: None

        class Done:
            returncode, stderr = 0, ""

        def fake_run(cmd, *a, **k):
            self.copies.append(cmd)
            return Done()
        of.subprocess.run = fake_run

    def tearDown(self):
        for mod, name, orig in self.patches:
            setattr(mod, name, orig)
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def fake_runner(self, bfs_line, probe_line="  TRAVERSE: supported"):
        def fake_exec(container, args, env=None, on_line=None):
            phase = next(a for a in args if a.startswith("-Dphase=")).split("=")[1]
            self.calls.append(phase)
            self.props.append(dict(a[2:].split("=", 1) for a in args if a.startswith("-D") and "=" in a))
            lines = {"probe": [probe_line], "load": ["  Load time: 12.50s"], "bfs": [bfs_line] if bfs_line else [],
                     "dump": ["  [dump] BFS -> x"]}[phase]
            for line in lines:
                if on_line:
                    on_line(line)
            return 0, lines
        of._exec = fake_exec

    def run_driver(self):
        spec = bench_containers.spec_for("graphalytics", "orientdb")
        return of._run_graphalytics("orientdb", of.ENGINES["orientdb"], spec, "datagen-7_5-fb", 6)

    def test_valid_bfs_is_reported_checked_and_dumped(self):
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 0.2500s  (n={n}, agg={int(agg)})")
        r = self.run_driver()
        self.assertEqual(self.calls, ["load", "bfs", "dump"])      # MATCH mode (default): no TRAVERSE probe
        self.assertEqual(r["_bfs_mode"], "match")
        self.assertTrue(all(p["bfs.mode"] == "match" for p in self.props))
        self.assertEqual(r["load"], 12.5)
        self.assertEqual(r["bfs"], 0.25)
        for metric in ("pagerank", "wcc", "lcc", "sssp", "cdlp"):
            self.assertEqual(r[metric], "N/A", metric)
        self.assertEqual(r["_summary"]["BFS"], "ok")
        self.assertEqual(r["_server_time"]["BFS"], 0.25)
        self.assertEqual(self.copies[-1], ["docker", "cp", f"orientdb-graphalytics:{of.DUMP_FILE}", os.path.join(self.dump_dir, "orientdb-BFS.out")])

    def test_wrong_summary_is_flagged_not_ranked_silently(self):
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 0.2500s  (n={n - 1}, agg={int(agg)})")
        r = self.run_driver()
        self.assertTrue(r["_summary"]["BFS"].startswith("MISMATCH"))

    def test_timeout_is_a_timeout_and_has_no_summary(self):
        self.fake_runner("  BFS timeout after 315.0s (limit 300s, engine did not stop: JVM halted)")
        r = self.run_driver()
        self.assertEqual(r["bfs"], "timeout")
        self.assertNotIn("BFS", r["_summary"])

    def test_no_result_line_is_na(self):
        self.fake_runner("")
        self.assertEqual(self.run_driver()["bfs"], "N/A")

    def test_dump_only_skips_the_timed_run(self):
        os.environ["GRAPHALYTICS_DUMP_ONLY"] = "1"
        self.fake_runner("")
        r = self.run_driver()
        self.assertEqual(self.calls, ["load", "dump"])
        self.assertNotIn("bfs", r)

    def test_traverse_mode_probes_first_and_passes_the_mode(self):
        os.environ["ORIENT_BFS"] = "traverse"
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 0.2500s  (n={n}, agg={int(agg)})")
        r = self.run_driver()
        self.assertEqual(self.calls, ["probe", "load", "bfs", "dump"])
        self.assertEqual(r["_bfs_mode"], "traverse")
        self.assertTrue(all(p["bfs.mode"] == "traverse" for p in self.props))

    def test_default_limit_is_the_five_minute_rule(self):
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 0.2500s  (n={n}, agg={int(agg)})")
        r = self.run_driver()
        self.assertEqual(of.bfs_timeout_s(), bench_common.QUERY_TIMEOUT)
        self.assertNotIn("_extended_limit_s", r)
        self.assertEqual({p["query.timeout.ms"] for p in self.props if "query.timeout.ms" in p}, {"300000"})

    def test_extended_limit_reaches_the_bfs_and_the_export_and_is_flagged(self):
        os.environ["ORIENT_BFS_TIMEOUT"] = "900"
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 420.0000s  (n={n}, agg={int(agg)})")
        r = self.run_driver()
        self.assertEqual(r["_extended_limit_s"], 900)
        limits = {phase: p.get("query.timeout.ms") for phase, p in zip(self.calls, self.props)}
        self.assertEqual((limits["bfs"], limits["dump"]), ("900000", "900000"))

    def test_limits_below_the_rule_or_garbage_are_refused(self):
        for bad in ("60", "abc", "299"):
            os.environ["ORIENT_BFS_TIMEOUT"] = bad
            with self.assertRaises(ValueError, msg=bad):
                of.bfs_timeout_s()

    def test_unknown_bfs_mode_is_refused(self):
        os.environ["ORIENT_BFS"] = "dijkstra"
        with self.assertRaises(ValueError):
            of.bfs_mode()

    def test_match_mode_runs_on_youtrackdb_too(self):
        n, agg = bench_common.reference_summary("BFS")
        self.fake_runner(f"  BFS time: 0.2500s  (n={n}, agg={int(agg)})")
        spec = bench_containers.spec_for("graphalytics", "youtrackdb")
        r = of._run_graphalytics("youtrackdb", of.ENGINES["youtrackdb"], spec, "datagen-7_5-fb", 6)
        self.assertEqual(self.calls, ["load", "bfs", "dump"])
        self.assertEqual(r["bfs"], 0.25)

    def test_engine_without_traverse_is_na_everywhere_and_loads_nothing_in_traverse_mode(self):
        os.environ["ORIENT_BFS"] = "traverse"
        self.fake_runner("", probe_line="  TRAVERSE: not supported (CommandSQLParsingException: Error parsing query:)")
        spec = bench_containers.spec_for("graphalytics", "youtrackdb")
        r = of._run_graphalytics("youtrackdb", of.ENGINES["youtrackdb"], spec, "datagen-7_5-fb", 6)
        self.assertEqual(self.calls, ["probe"])
        for metric in ("bfs", "pagerank", "wcc", "lcc", "sssp", "cdlp"):
            self.assertEqual(r[metric], "N/A", metric)
        self.assertNotIn("load", r)
        self.assertIn("no TRAVERSE", r["_na_reason"])


class LsqbLimitTests(unittest.TestCase):
    """The LSQB driver against a fake runner (no Docker, no database): the per-query limit and its experiment override."""

    def setUp(self):
        self.saved = os.environ.pop("ORIENT_LSQB_TIMEOUT", None)
        self.calls = []
        self.patches = [(of, "_exec", of._exec), (of, "_compile", of._compile), (of, "_image_info", of._image_info),
                        (of.os.path, "isdir", of.os.path.isdir)]
        of._compile = lambda container, cfg: None
        of._image_info = lambda cfg, results: None
        of.os.path.isdir = lambda path: True

        def fake_exec(container, args, env=None, on_line=None):
            props = dict(a[2:].split("=", 1) for a in args if a.startswith("-D") and "=" in a)
            self.calls.append(props)
            if props["phase"] == "load":
                lines = ["  Load time: 12.50s"]
            else:
                q = int(props["only.queries"])
                lines = [f"  Q{q} timeout after 3015.0s (limit 3000s, engine did not stop: JVM halted)"] if q == 3 \
                    else [f"  Q{q} time: 1.50s  (count=7)"]
            for line in lines:
                if on_line:
                    on_line(line)
            return 0, lines
        of._exec = fake_exec

    def tearDown(self):
        for mod, name, orig in self.patches:
            setattr(mod, name, orig)
        if self.saved is not None:
            os.environ["ORIENT_LSQB_TIMEOUT"] = self.saved

    def run_driver(self):
        spec = bench_containers.spec_for("lsqb", "orientdb")
        return of._run_lsqb("orientdb", of.ENGINES["orientdb"], spec, "social-network-sf1-merged-fk")

    def limits(self):
        return {p["query.timeout.ms"] for p in self.calls if p["phase"] == "query"}

    def test_default_limit_is_the_five_minute_rule(self):
        r = self.run_driver()
        self.assertEqual(of.lsqb_timeout_s(), bench_common.QUERY_TIMEOUT)
        self.assertEqual(self.limits(), {"300000"})
        self.assertNotIn("_extended_limit_s", r)

    def test_extended_limit_reaches_every_query_and_is_flagged(self):
        os.environ["ORIENT_LSQB_TIMEOUT"] = "3000"
        r = self.run_driver()
        self.assertEqual(self.limits(), {"3000000"})
        self.assertEqual(r["_extended_limit_s"], 3000)
        self.assertEqual(r["load"], 12.5)
        self.assertEqual(r["q3"], "timeout")
        self.assertEqual(r["q1"], 1.5)

    def test_limits_below_the_rule_or_garbage_are_refused(self):
        for bad in ("60", "abc", "299", "3.5"):
            os.environ["ORIENT_LSQB_TIMEOUT"] = bad
            with self.assertRaises(ValueError, msg=bad):
                of.lsqb_timeout_s()


class DefaultVendorTests(unittest.TestCase):
    """OrientDB and YouTrackDB are in the weekly report: default vendors of both suites, a longer total limit for their long first run."""

    def test_both_suites_run_them_by_default(self):
        root = os.path.dirname(of.ORIENT_DIR)
        for rel in (("ldbc-native", "systems", "__init__.py"), ("lsqb", "systems", "__init__.py")):
            src = read(os.path.join(root, *rel))
            self.assertIn('"orientdb":', src)
            self.assertIn('"youtrackdb":', src)
        src = read(os.path.join(root, "weekend.py"))
        self.assertIn('"orientdb", "youtrackdb"', src)       # the explicit Graphalytics vendor list of the weekly run
        for name in ("orientdb-graphalytics", "youtrackdb-graphalytics", "orientdb-lsqb", "youtrackdb-lsqb"):
            self.assertIn(f'"{name}"', src)                  # stray-container check of the preflight

    def test_graph500_22_leaves_them_out_of_the_defaults(self):
        import subprocess
        code = "import sys; sys.path.insert(0, 'ldbc-native'); import systems; print(sorted(systems.DEFAULT_EXCLUDE & {'orientdb', 'youtrackdb'}))"
        root = os.path.dirname(of.ORIENT_DIR)
        for dataset, expected in (("datagen-7_5-fb", "[]"), ("graph500-22-w", "['orientdb', 'youtrackdb']")):
            env = dict(os.environ, GRAPHALYTICS_DATASET=dataset)
            r = subprocess.run([sys.executable, "-c", code], cwd=root, env=env, capture_output=True, text=True)
            if r.returncode != 0:
                self.skipTest(r.stderr.strip()[-200:])           # a vendor client library missing in this environment
            self.assertEqual(r.stdout.strip(), expected, dataset)

    def test_total_limit_has_a_floor_for_the_two_engines_only(self):
        self.assertEqual(bench_common.vendor_total_timeout("orientdb", 3600), 7200)
        self.assertEqual(bench_common.vendor_total_timeout("youtrackdb", 3600), 7200)
        self.assertEqual(bench_common.vendor_total_timeout("youtrackdb", 14400), 14400)    # a longer request is kept
        self.assertEqual(bench_common.vendor_total_timeout("kuzu", 3600), 3600)


class GraphalyticsRegistrationTests(unittest.TestCase):
    def test_specs_for_both_suites_and_datasets(self):
        for suite in ("graphalytics", "graphalytics-graph500-22-w"):
            self.assertEqual(bench_containers.spec_for(suite, "orientdb").name, "orientdb-graphalytics")
            self.assertEqual(bench_containers.spec_for(suite, "youtrackdb").name, "youtrackdb-graphalytics")

    def test_bfs_output_lines(self):
        m = of.BFS_RE.match("  BFS time: 0.1234s  (n=633432, agg=7)")
        self.assertEqual((m.group(1), m.group(2), m.group(3)), ("0.1234", "633432", "7"))
        self.assertTrue(of.BFS_TIMEOUT_RE.match("  BFS timeout after 300.1s (limit 300s; the warm-up call finished in 120.0s, the timed run did not)"))
        self.assertTrue(of.BFS_FAILED_RE.match("  BFS failed (0.50s): syntax error"))
        self.assertEqual(of.TRAVERSE_RE.match("  TRAVERSE: supported").group(1), "supported")
        m = of.TRAVERSE_RE.match("  TRAVERSE: not supported (CommandSQLParsingException: Error parsing query:)")
        self.assertEqual((m.group(1), m.group(2)), ("not supported", "CommandSQLParsingException: Error parsing query:"))

    def test_java_sources_print_what_the_driver_parses(self):
        src = read(os.path.join(of.ORIENT_DIR, "OrientFamilyBfs.java"))
        for fragment in ('"  BFS time: %.4fs  (n=%d, agg=%d)"', '"  BFS timeout after', '"  BFS failed', '"  Load time: %.2fs"',
                         "TRAVERSE both('Connects')", "STRATEGY BREADTH_FIRST"):
            self.assertIn(fragment, src)

    def test_runner_command_uses_the_bfs_main_class(self):
        cmd = of._java(of.ENGINES["youtrackdb"], "datagen-7_5-fb", runner="OrientFamilyBfs", phase="bfs", dataset="datagen-7_5-fb", source=6)
        self.assertEqual(cmd[-1], "OrientFamilyBfs")
        self.assertIn("-Ddataset=datagen-7_5-fb", cmd)
        self.assertIn("-Dsource=6", cmd)

    def test_registered_and_in_the_default_vendors(self):
        sys.path.insert(0, os.path.join(HERE, "..", "ldbc-native"))
        try:
            import systems
        except ImportError as e:      # a vendor client library missing in this environment
            self.skipTest(str(e))
        self.assertIn("orientdb", systems.AVAILABLE_SYSTEMS)
        self.assertIn("youtrackdb", systems.AVAILABLE_SYSTEMS)
        self.assertFalse({"orientdb", "youtrackdb"} & systems.DEFAULT_EXCLUDE)     # in the weekly report


if __name__ == "__main__":
    unittest.main()
