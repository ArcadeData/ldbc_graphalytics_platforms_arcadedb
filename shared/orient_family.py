"""OrientDB and YouTrackDB (JetBrains' fork of OrientDB) in the multi-vendor suites.

Both engines run the SAME Java code, orient/OrientFamilyLsqb.java, against a thin per-engine adapter (SqlEngine). Everything
the benchmark does (schema, load statements, the nine queries, warm-up, median, time limit) is plain SQL and shared, so a
difference between the two is a difference of the engines. The runner is started with `docker exec` in the engine's own image
(same jars as that image's server), with the persistent data directory, the datasets and the runner sources mounted
(bench_containers._orient_run_args). Both run on the same JVM, the Temurin 21 of the YouTrackDB image: OrientDB's image ships
Java 8, so its container gets that JDK mounted (bench_containers.ensure_temurin21); ORIENTDB_JVM=image uses Java 8 instead.

Why embedded and not through the servers: YouTrackDB's server is a Gremlin Server (WebSocket, Java driver, no HTTP SQL endpoint,
no release jars on Maven Central), so there is no common wire protocol with OrientDB's HTTP API. Embedded is the one mode both
offer, and it is how Kuzu, DuckDB and LadybugDB are measured too. The LSQB queries return a single row, so the transport
would not matter anyway.

Limits (CLAUDE.md): every query call has 5 minutes (ORIENT_LSQB_TIMEOUT / ORIENT_BFS_TIMEOUT lengthen it for a flagged experiment,
never for a result). The runner enforces it itself (SELECT ... TIMEOUT, plus a watchdog that
halts the JVM, because YouTrackDB's hash-join MATCH plans ignore TIMEOUT), and every query runs in its own JVM so a halted one
cannot disturb the next. The orchestrator's per-vendor limits (total, idle) still apply on top.
"""

import os
import re
import subprocess
import sys
import time

import bench_common
import bench_containers

ORIENT_DIR = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "orient"))
CLASSES = "/tmp/orient-classes"        # inside the (ephemeral) container

# the options of the image's own start script (server/bin/ytdb.sh) that the engine needs on a modern JVM
YTDB_JVM = ["--add-opens", "jdk.unsupported/sun.misc=ALL-UNNAMED",
            "--add-opens", "java.base/sun.security.x509=ALL-UNNAMED",
            "--add-opens", "java.base/java.util.concurrent.atomic=ALL-UNNAMED",
            "--enable-native-access=ALL-UNNAMED"]

ENGINES = {
    # "jdk": directory of the JDK inside the container, None = the image's own `java` and `javac`
    "orientdb": {"label": "OrientDB", "adapter": "OrientDbEngine", "lib": "/orientdb/lib", "jvm": [],
                 "image": bench_containers.orientdb_image,
                 "jdk": lambda: bench_containers.TEMURIN21_MOUNT if bench_containers.orientdb_on_temurin21() else None},
    "youtrackdb": {"label": "YouTrackDB", "adapter": "YouTrackDbEngine", "lib": "/opt/ytdb-server/lib", "jvm": YTDB_JVM,
                   "image": bench_containers.youtrackdb_image, "jdk": lambda: None},
}


def _tool(cfg, name):
    jdk = cfg["jdk"]()
    return f"{jdk}/bin/{name}" if jdk else name

# engine logging that carries no information for the benchmark log (two lines per record, repeated while a query runs)
_NOISE = re.compile(r"^(\w{3} \d{1,2}, \d{4} .*(LogManager|log)$|INFO: .*|"
                    r"WARNING: You are running under the \"root\".*|WARNING: IMPORTANT! Using default password.*|"
                    r"WARNING: Error detecting block size ignoring|"
                    r".*Long-running transaction detected.*|SEVERE: CRITICAL: Transaction in storage.*)$")

LOAD_RE = re.compile(r"^\s*Load time: ([\d.]+)s")
TIME_RE = re.compile(r"^\s*Q(\d) time: ([\d.]+)s\s+\(count=(\d+)\)")
TIMEOUT_RE = re.compile(r"^\s*Q(\d) timeout after")
FAILED_RE = re.compile(r"^\s*Q(\d) failed")
# Graphalytics BFS (orient/OrientFamilyBfs.java): "  BFS time: 0.1234s  (n=633432, agg=7)" = reached vertices incl. the source, max distance
BFS_RE = re.compile(r"^\s*BFS time: ([\d.]+)s\s+\(n=(\d+), agg=(\d+)\)")
BFS_TIMEOUT_RE = re.compile(r"^\s*BFS timeout after")
BFS_FAILED_RE = re.compile(r"^\s*BFS failed")
TRAVERSE_RE = re.compile(r"^\s*TRAVERSE: (supported|not supported)(?: \((.*)\))?")
DUMP_FILE = "/data/dump/BFS.out"       # inside the container (the persistent /data mount)


def _exec(container, args, env=None, on_line=None):
    """`docker exec` that streams the output line by line (so the orchestrator's idle watchdog sees it). Returns (rc, lines)."""
    cmd = ["docker", "exec"]
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [container, *args]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1, errors="replace")
    lines = []
    for line in proc.stdout:
        line = line.rstrip("\n")
        lines.append(line)
        if _NOISE.match(line):
            continue
        print(line, flush=True)
        if on_line:
            on_line(line)
    return proc.wait(), lines


def _compile(container, cfg):
    sh = (f"rm -rf {CLASSES} && mkdir -p {CLASSES} && {_tool(cfg, 'javac')} -nowarn -cp '{cfg['lib']}/*' -d {CLASSES} "
          f"/orient/SqlEngine.java /orient/{cfg['adapter']}.java /orient/OrientFamilyLsqb.java /orient/OrientFamilyBfs.java")
    rc, lines = _exec(container, ["sh", "-c", sh])
    if rc != 0:
        raise RuntimeError(f"javac failed in {container}: {' '.join(lines)[:300]}")


def _java(cfg, dataset_dir, runner="OrientFamilyLsqb", **props):
    args = [_tool(cfg, "java"), f"-Xms{bench_containers.HEAP}", f"-Xmx{bench_containers.HEAP}", *cfg["jvm"],
            "-cp", f"{CLASSES}:{cfg['lib']}/*",
            f"-Dengine.class={cfg['adapter']}", "-Ddb.path=/data/db", f"-Ddata.dir=/datasets/{dataset_dir}"]
    args += [f"-D{k.replace('_', '.')}={v}" for k, v in props.items() if v is not None]
    return args + [runner]


def _lsqb_env():
    return {k: os.environ[k] for k in ("LSQB_WARMUP", "LSQB_REPS") if os.environ.get(k)}


def _partial_start(key):
    bench_common._PARTIAL["inflight"] = key
    bench_common._flush_partial(bench_common._PARTIAL)


def _partial_done(key, value, t0, t1):
    bench_common._PARTIAL["done"][key] = value
    bench_common._PARTIAL["inflight"] = None
    bench_common._note_op(key, t0, t1)
    bench_common._flush_partial(bench_common._PARTIAL)


def _in_container(suite, key, fn):
    """Run fn(cfg, spec) with the engine's idle container up. Under the orchestrator it already is; with --no-isolate this starts
    it and stops it afterwards."""
    cfg = ENGINES[key]
    spec = bench_containers.spec_for(suite, key)
    started_here = False
    if not bench_containers.container_running(spec.name):
        bench_containers.ensure_running(suite, key, spec)
        started_here = True
    try:
        return fn(cfg, spec)
    finally:
        if started_here:
            bench_containers.stop(spec)


def _image_info(cfg, results):
    image = cfg["image"]()
    out = subprocess.run(["docker", "image", "inspect", image, "--format", "{{.Id}} {{.Created}}"], capture_output=True, text=True)
    info = out.stdout.strip().replace("sha256:", "")[:90] if out.returncode == 0 else "unknown"
    print(f"  [image] {image} -> {info}", flush=True)
    results["_image"] = {"name": image, "id_created": info, "jvm": cfg["jdk"]() or "the image's own java"}


def run_lsqb(key, dataset_dir):
    """Load (once, the data persists) and run the nine LSQB queries of one engine. Returns the result dict of a driver."""
    return _in_container("lsqb", key, lambda cfg, spec: _run_lsqb(key, cfg, spec, dataset_dir))


def _run_lsqb(key, cfg, spec, dataset_dir):
    container = spec.name
    results = {}
    _image_info(cfg, results)
    if not os.path.isdir(os.path.join(os.path.dirname(ORIENT_DIR), "datasets", dataset_dir)):
        return {"error": f"Dataset not found: datasets/{dataset_dir}"}

    limit_s = lsqb_timeout_s()
    if limit_s != bench_common.QUERY_TIMEOUT:
        results["_extended_limit_s"] = limit_s
        print(f"  NOTE: the query limit is {limit_s} s instead of {bench_common.QUERY_TIMEOUT} s (ORIENT_LSQB_TIMEOUT): an experiment, "
              f"the times of this run are not results under the 5-minute rule and must not be ranked", flush=True)

    _compile(container, cfg)

    # ---- load (only when the data is not there yet: the runner decides from its load marker)
    state = {"load": None}

    def on_load(line):
        m = LOAD_RE.match(line)
        if m:
            state["load"] = float(m.group(1))

    t0 = time.time()
    _partial_start("load")
    rc, lines = _exec(container, _java(cfg, dataset_dir, phase="load", reset="true" if bench_common.RESET else None),
                      on_line=on_load)
    if rc != 0:
        return {"error": f"load failed (exit code {rc}): {' | '.join(lines[-3:])[:300]}"}
    if state["load"] is not None:
        results["load"] = state["load"]
        _partial_done("load", state["load"], t0, time.time())
    else:
        bench_common._PARTIAL["inflight"] = None

    # ---- the nine queries, one JVM each
    for q in range(1, 10):
        qid = f"q{q}"
        found = {}

        def on_query(line, q=q, found=found):
            m = TIME_RE.match(line)
            if m and int(m.group(1)) == q:
                found["time"] = float(m.group(2))
            elif TIMEOUT_RE.match(line):
                found["timeout"] = True
            elif FAILED_RE.match(line):
                found["failed"] = True

        t0 = time.time()
        _partial_start(qid)
        rc, lines = _exec(container, _java(cfg, dataset_dir, phase="query", only_queries=q,
                                           query_timeout_ms=limit_s * 1000),
                          env=_lsqb_env(), on_line=on_query)
        if "time" in found:
            value = found["time"]
        elif found.get("timeout"):
            value = "timeout"
        else:
            value = "N/A"
            print(f"  Q{q}: no result (exit code {rc})", flush=True)
        results[qid] = value
        _partial_done(qid, value, t0, time.time())
    return results


# ------------------------------------------------------------------ Graphalytics (BFS only)

NOT_IMPLEMENTED = {      # algorithm -> the metric name of the suite; neither engine has these procedures
    "PageRank": "no built-in PageRank (neither OrientDB nor YouTrackDB has graph algorithms; SQL has only TRAVERSE)",
    "WCC": "no built-in connected components",
    "LCC": "no built-in local clustering coefficient",
    "SSSP": "no built-in weighted shortest path (SQL shortestPath is hop count only)",
    "CDLP": "no built-in label propagation",
}


def run_graphalytics(key, dataset, source=6):
    """Load the Graphalytics graph (once, the data persists) and run BFS, the only algorithm either engine can express (SQL
    TRAVERSE); the other five are N/A. The timed call is compute only (reached vertices, max distance, compared with the
    reference output by bench_common.check_summary); the full output is exported untimed for scripts/validate_outputs.py."""
    return _in_container(bench_common.graphalytics_suite(), key,
                         lambda cfg, spec: _run_graphalytics(key, cfg, spec, dataset, source))


def _run_graphalytics(key, cfg, spec, dataset, source):
    container = spec.name
    results = {}
    _image_info(cfg, results)
    if not os.path.isdir(os.path.join(os.path.dirname(ORIENT_DIR), "datasets", dataset)):
        return {"error": f"Dataset not found: datasets/{dataset}"}
    vendor_label = cfg["label"]
    output = "count" if bench_common.compute_only() else "full"
    mode = bfs_mode()
    common = {"dataset": dataset, "source": source, "bfs_mode": mode}
    results["_bfs_mode"] = mode
    limit_s = bfs_timeout_s()
    if limit_s != bench_common.QUERY_TIMEOUT:
        results["_extended_limit_s"] = limit_s
        print(f"  NOTE: the BFS limit is {limit_s} s instead of {bench_common.QUERY_TIMEOUT} s (ORIENT_BFS_TIMEOUT): an experiment, "
              f"the BFS time of this run is not a result under the 5-minute rule and must not be ranked", flush=True)

    _compile(container, cfg)

    # ---- TRAVERSE mode only: does the engine's SQL have the statement at all? (YouTrackDB 0.5.0-beta does not: nothing to load or time then)
    if mode == "traverse":
        probe = {}

        def on_probe(line):
            m = TRAVERSE_RE.match(line)
            if m:
                probe["supported"], probe["why"] = m.group(1) == "supported", m.group(2)

        _exec(container, _java(cfg, dataset, runner="OrientFamilyBfs", phase="probe", **common), on_line=on_probe)
        if not probe.get("supported"):
            why = probe.get("why") or "the probe gave no answer"
            print(f"  {vendor_label}: no TRAVERSE statement in its SQL ({why}); with ORIENT_BFS=traverse every algorithm is N/A and nothing is loaded "
                  f"(the default ORIENT_BFS=match runs the BFS with one MATCH per level on both engines)", flush=True)
            for name in ("BFS", *NOT_IMPLEMENTED):
                results[bench_common._metric_key(name)] = "N/A"
            results["_na_reason"] = f"no TRAVERSE statement in the SQL ({why})"
            return results

    # ---- load (the runner decides from its load marker; the Python side only records the time of a load that happened)
    state = {"load": None}

    def on_load(line):
        m = LOAD_RE.match(line)
        if m:
            state["load"] = float(m.group(1))

    t0 = time.time()
    _partial_start("load")
    rc, lines = _exec(container, _java(cfg, dataset, runner="OrientFamilyBfs", phase="load",
                                       reset="true" if bench_common.RESET else None, **common), on_line=on_load)
    if rc != 0:
        return {"error": f"load failed (exit code {rc}): {' | '.join(lines[-3:])[:300]}"}
    if state["load"] is not None:
        results["load"] = state["load"]
        _partial_done("load", state["load"], t0, time.time())
    else:
        bench_common._PARTIAL["inflight"] = None

    # ---- the five algorithms neither engine has
    for name, why in NOT_IMPLEMENTED.items():
        def _na(why=why):
            raise NotImplementedError(why)
        elapsed, _ = bench_common.run_timed(name, _na)
        results[bench_common._metric_key(name)] = elapsed

    # ---- BFS: warm-up + median in one JVM (the warm-up is the first call of that JVM), skipped for a validation-only run
    if not bench_common.dump_only():
        found = {}

        def on_bfs(line):
            m = BFS_RE.match(line)
            if m:
                found["time"], found["n"], found["agg"] = float(m.group(1)), int(m.group(2)), int(m.group(3))
            elif BFS_TIMEOUT_RE.match(line):
                found["timeout"] = True

        t0 = time.time()
        _partial_start("bfs")
        rc, lines = _exec(container, _java(cfg, dataset, runner="OrientFamilyBfs", phase="bfs", output=output,
                                           query_timeout_ms=limit_s * 1000, **common),
                          env=_graphalytics_env(), on_line=on_bfs)
        if "time" in found:
            value = found["time"]
        elif found.get("timeout"):
            value = "timeout"
        else:
            value = "N/A"
            print(f"  BFS: no result (exit code {rc})", flush=True)
        results["bfs"] = value
        _partial_done("bfs", value, t0, time.time())
        if isinstance(value, float):
            # embedded engine: the timed call is the engine's own time, there is no client round trip to subtract
            bench_common.report_server_time(key, "BFS", value)
            bench_common.check_summary(key, "BFS", found["n"], found["agg"])   # n counts the source (distance 0), like the reference

    # ---- untimed export of the full output of the same traversal, for the official validation
    if bench_common.dump_enabled():
        rc, lines = _exec(container, _java(cfg, dataset, runner="OrientFamilyBfs", phase="dump", dump_file=DUMP_FILE,
                                           query_timeout_ms=limit_s * 1000, **common))
        target = os.path.join(bench_common.dump_dir(), f"{key}-BFS.out")
        if rc == 0:
            os.makedirs(bench_common.dump_dir(), exist_ok=True)
            cp = subprocess.run(["docker", "cp", f"{container}:{DUMP_FILE}", target], capture_output=True, text=True)
            print(f"  [dump] BFS -> {target}" if cp.returncode == 0 else f"  [dump] BFS copy failed: {cp.stderr.strip()[:200]}", flush=True)
        else:
            print(f"  [dump] BFS export failed (exit code {rc}): {' | '.join(lines[-2:])[:200]}", flush=True)

    results["_summary"] = dict(bench_common.SUMMARY_CHECKS)
    results["_server_time"] = dict(bench_common.SERVER_TIMES)
    results["_output"] = bench_common.OUTPUT_MODE
    return results


def bfs_mode():
    """ORIENT_BFS=match (default): one SQL MATCH per BFS level, the same statement on OrientDB and YouTrackDB; traverse: TRAVERSE ... STRATEGY BREADTH_FIRST."""
    mode = os.environ.get("ORIENT_BFS", "match").strip().lower()
    if mode not in ("match", "traverse"):
        raise ValueError(f"ORIENT_BFS must be 'match' or 'traverse', not {mode!r}")
    return mode


def _extended_limit_s(var):
    """Limit of one call in seconds: the 5-minute rule (`bench_common.QUERY_TIMEOUT`) unless the environment variable `var` asks for a
    longer one. A longer limit is an experiment ("does it finish at all?"): the result is flagged and never ranked against the
    5-minute tables."""
    raw = os.environ.get(var, "").strip()
    if not raw:
        return bench_common.QUERY_TIMEOUT
    try:
        seconds = int(raw)
    except ValueError:
        seconds = 0
    if seconds < bench_common.QUERY_TIMEOUT:
        raise ValueError(f"{var} must be a whole number of seconds of at least {bench_common.QUERY_TIMEOUT}, not {raw!r}")
    return seconds


def bfs_timeout_s():
    """Limit of one Graphalytics BFS call in seconds (ORIENT_BFS_TIMEOUT, see _extended_limit_s)."""
    return _extended_limit_s("ORIENT_BFS_TIMEOUT")


def lsqb_timeout_s():
    """Limit of one LSQB query call (warm-up or timed run) in seconds (ORIENT_LSQB_TIMEOUT, see _extended_limit_s)."""
    return _extended_limit_s("ORIENT_LSQB_TIMEOUT")


def _graphalytics_env():
    return {k: os.environ[k] for k in ("GRAPHALYTICS_WARMUP", "GRAPHALYTICS_REPS") if os.environ.get(k)}
