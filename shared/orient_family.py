"""OrientDB and YouTrackDB (JetBrains' fork of OrientDB) in the multi-vendor suites.

Both engines run the SAME Java code, orient/OrientFamilyLsqb.java, against a thin per-engine adapter (SqlEngine). Everything
the benchmark does (schema, load statements, the nine queries, warm-up, median, time limit) is plain SQL and shared, so a
difference between the two is a difference of the engines. The runner is started with `docker exec` in the engine's own image
(same JVM and jars as that image's server: OrientDB 3.2 on Java 8, YouTrackDB on Temurin 21), with the persistent data
directory, the datasets and the runner sources mounted (bench_containers._orient_run_args).

Why embedded and not through the servers: YouTrackDB's server is a Gremlin Server (WebSocket, Java driver, no HTTP SQL endpoint,
no release jars on Maven Central), so there is no common wire protocol with OrientDB's HTTP API. Embedded is the one mode both
offer, and it is how Kuzu, DuckDB and LadybugDB are measured too. The LSQB queries return a single row, so the transport
would not matter anyway.

Limits (CLAUDE.md): every query call has 5 minutes. The runner enforces it itself (SELECT ... TIMEOUT, plus a watchdog that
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
    "orientdb": {"label": "OrientDB", "adapter": "OrientDbEngine", "lib": "/orientdb/lib", "jvm": [],
                 "image": bench_containers.orientdb_image},
    "youtrackdb": {"label": "YouTrackDB", "adapter": "YouTrackDbEngine", "lib": "/opt/ytdb-server/lib", "jvm": YTDB_JVM,
                   "image": bench_containers.youtrackdb_image},
}

# engine logging that carries no information for the benchmark log (two lines per record, repeated while a query runs)
_NOISE = re.compile(r"^(\w{3} \d{1,2}, \d{4} .*(LogManager|log)$|INFO: .*|"
                    r"WARNING: You are running under the \"root\".*|WARNING: IMPORTANT! Using default password.*|"
                    r".*Long-running transaction detected.*|SEVERE: CRITICAL: Transaction in storage.*)$")

LOAD_RE = re.compile(r"^\s*Load time: ([\d.]+)s")
TIME_RE = re.compile(r"^\s*Q(\d) time: ([\d.]+)s\s+\(count=(\d+)\)")
TIMEOUT_RE = re.compile(r"^\s*Q(\d) timeout after")
FAILED_RE = re.compile(r"^\s*Q(\d) failed")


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
    sh = (f"rm -rf {CLASSES} && mkdir -p {CLASSES} && javac -nowarn -cp '{cfg['lib']}/*' -d {CLASSES} "
          f"/orient/SqlEngine.java /orient/{cfg['adapter']}.java /orient/OrientFamilyLsqb.java")
    rc, lines = _exec(container, ["sh", "-c", sh])
    if rc != 0:
        raise RuntimeError(f"javac failed in {container}: {' '.join(lines)[:300]}")


def _java(cfg, dataset_dir, **props):
    args = ["java", f"-Xms{bench_containers.HEAP}", f"-Xmx{bench_containers.HEAP}", *cfg["jvm"],
            "-cp", f"{CLASSES}:{cfg['lib']}/*",
            f"-Dengine.class={cfg['adapter']}", "-Ddb.path=/data/db", f"-Ddata.dir=/datasets/{dataset_dir}"]
    args += [f"-D{k.replace('_', '.')}={v}" for k, v in props.items() if v is not None]
    return args + ["OrientFamilyLsqb"]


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


def run_lsqb(key, dataset_dir):
    """Load (once, the data persists) and run the nine LSQB queries of one engine. Returns the result dict of a driver."""
    cfg = ENGINES[key]
    spec = bench_containers.spec_for("lsqb", key)
    started_here = False
    if not bench_containers.container_running(spec.name):     # --no-isolate: the orchestrator did not start it
        bench_containers.ensure_running("lsqb", key, spec)
        started_here = True
    try:
        return _run_lsqb(key, cfg, spec, dataset_dir)
    finally:
        if started_here:
            bench_containers.stop(spec)


def _run_lsqb(key, cfg, spec, dataset_dir):
    container = spec.name
    results = {}
    image = cfg["image"]()
    out = subprocess.run(["docker", "image", "inspect", image, "--format", "{{.Id}} {{.Created}}"], capture_output=True, text=True)
    info = out.stdout.strip().replace("sha256:", "")[:90] if out.returncode == 0 else "unknown"
    print(f"  [image] {image} -> {info}", flush=True)
    results["_image"] = {"name": image, "id_created": info}
    if not os.path.isdir(os.path.join(os.path.dirname(ORIENT_DIR), "datasets", dataset_dir)):
        return {"error": f"Dataset not found: datasets/{dataset_dir}"}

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
                                           query_timeout_ms=bench_common.QUERY_TIMEOUT * 1000),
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
