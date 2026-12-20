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


if __name__ == "__main__":
    unittest.main()
