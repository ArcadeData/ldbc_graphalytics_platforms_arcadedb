import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * LDBC Graphalytics BFS on OrientDB or its fork YouTrackDB, embedded, SQL only (TRAVERSE).
 *
 * The only Graphalytics algorithm either engine can express: neither has PageRank, WCC, CDLP, LCC or SSSP procedures, and
 * writing them as SQL (iterating UPDATEs until a fixed point) would measure the harness, not the engine. BFS is a
 * built-in: TRAVERSE both('Connects') FROM <source> STRATEGY BREADTH_FIRST visits every vertex once and reports its hop
 * distance in $depth.
 *
 * The same source runs both engines through SqlEngine (OrientDbEngine / YouTrackDbEngine) and shares the helpers of
 * OrientFamilyLsqb (watchdog, output, argument handling).
 *
 * The Graphalytics datasets store every undirected edge ONCE ("src dst weight" per line), so the graph is loaded once
 * (no reversed copy) and traversed with both(), which computes on the undirected graph. The weight is not loaded: BFS
 * does not use it.
 *
 * Protocol (CLAUDE.md): the timed call is COMPUTE ONLY: the traversal runs to completion inside the engine and one row
 * (reached vertices, maximum distance) comes back, which the Python driver compares with the official reference output
 * (bench_common.check_summary). The first call is the warm-up and is not reported; the reported value is the median
 * of GRAPHALYTICS_REPS (default 3) timed runs, a single run when the warm-up took more than 60 s. The call has a hard
 * limit (query.timeout.ms, default 5 minutes): the engine is given the limit and a watchdog halts the JVM shortly
 * after it. phase=dump then writes the FULL per-vertex output of the same traversal (distance, or 9223372036854775807
 * for an unreachable vertex) for scripts/validate_outputs.py.
 *
 * YouTrackDB 0.5.0-beta has NO TRAVERSE statement (its parser rejects it) and its MATCH ... while: / depthAlias reports depths
 * that differ from the BFS distances (checked on a 20,561-vertex subset), so phase=probe asks the engine whether TRAVERSE parses before anything
 * is loaded; the Python driver reports BFS as N/A for an engine that says no.
 *
 * System properties: engine.class, db.path, data.dir (directory with &lt;dataset&gt;.v and .e), dataset, source (default 6),
 * phase (all | load | bfs | dump | probe | sql), reset, max.rows (smoke test: first N vertices and first N edges between them),
 * output (count = compute only, default | full = the timed call returns every row), query.timeout.ms, dump.file
 * (default /data/dump/BFS.out), sql (phase=sql: statements separated by ";;").
 */
public final class OrientFamilyBfs {
    private static final String DB = "graphalytics";
    // the edge class is not called Edge: EDGE is a keyword of the SQL grammar and CREATE CLASS Edge is a parse error in OrientDB
    private static final int BATCH = 2000;
    private static final long UNREACHABLE = 9223372036854775807L;
    private static final double WARM_SLOW = 60.0;

    private static long lastProgress;
    private static boolean matchMode;

    /** The traversal every statement below wraps: all vertices reachable from the source, each once, with its hop distance. */
    static String traverse(long source) {
        // "6L": YouTrackDB's planner throws a ClassCastException (Long to Integer) for an Integer literal against a LONG property
        return "TRAVERSE both('Connects') FROM (SELECT FROM Node WHERE id = " + source + "L) STRATEGY BREADTH_FIRST";
    }

    /** Compute only: (reached vertices including the source, maximum distance). */
    static String summarySql(long source, long timeoutMs) {
        return "SELECT count(*) AS n, max(d) AS agg FROM (SELECT $depth AS d FROM (" + traverse(source) + ")) TIMEOUT " + timeoutMs + " EXCEPTION";
    }

    /** The full output: one row (vertex id, distance) per reached vertex. */
    static String exportSql(long source, long timeoutMs) {
        return "SELECT id, $depth AS d FROM (" + traverse(source) + ") TIMEOUT " + timeoutMs + " EXCEPTION";
    }

    /**
     * One BFS level written with MATCH only: every neighbour (both directions) of the vertices in :frontier, each once.
     * A single MATCH with while: / depthAlias cannot do the whole BFS: OrientDB 3.2.59 enumerates every path (no visited set,
     * 3,000 vertices and depth 70 ran out of a 2 GB heap) and YouTrackDB walks depth-first with a visited set (1,964 of 3,000
     * vertices found, depths up to 70 where the real maximum is 64), so the depths are not distances. One MATCH per level
     * does not depend on that: the runner keeps the visited set, the engine does the expansion.
     */
    static String levelSql(long timeoutMs) {
        return "SELECT nid FROM (MATCH {class: Node, as: f, where: (id IN :frontier)}.both('Connects'){as: n} RETURN DISTINCT n.id AS nid) TIMEOUT "
                + timeoutMs + " EXCEPTION";
    }

    /** Level-synchronous BFS over {@link #levelSql}. Fills dist (vertex id to distance); returns {reached incl. the source, maximum distance}. */
    static long[] matchBfs(final SqlEngine e, final long source, final long timeoutMs, final Map<Long, Integer> dist) throws Exception {
        final long begin = System.nanoTime();
        return OrientFamilyLsqb.watched("BFS", timeoutMs, new java.util.concurrent.Callable<long[]>() {
            public long[] call() throws Exception {
                dist.clear();
                dist.put(source, 0);
                List<Long> frontier = new ArrayList<Long>();
                frontier.add(source);
                int depth = 0;
                while (!frontier.isEmpty()) {
                    long left = timeoutMs - (System.nanoTime() - begin) / 1_000_000L;
                    if (left <= 0) throw new IllegalStateException("timeout: the BFS used its " + timeoutMs / 1000 + " s before level " + (depth + 1));
                    long levelStart = System.nanoTime();
                    List<Map<String, Object>> rows = e.query(levelSql(left), "frontier", frontier);
                    long levelMs = (System.nanoTime() - levelStart) / 1_000_000L;
                    List<Long> next = new ArrayList<Long>();
                    for (Map<String, Object> r : rows) {
                        Long id = ((Number) r.get("nid")).longValue();
                        if (!dist.containsKey(id)) {
                            dist.put(id, depth + 1);
                            next.add(id);
                        }
                    }
                    // one line per level: where the time goes (frontier size against statement time)
                    OrientFamilyLsqb.out(String.format(Locale.ROOT, "  [level %d] frontier %d ids -> %d rows, %d new, %d ms",
                            depth + 1, frontier.size(), rows.size(), next.size(), levelMs));
                    if (!next.isEmpty()) depth++;
                    frontier = next;
                }
                return new long[]{dist.size(), depth};
            }
        });
    }

    public static void main(String[] args) {
        int rc = 0;
        try {
            run();
        } catch (Throwable t) {
            rc = 1;
            OrientFamilyLsqb.out("  FAILED: " + t);
            t.printStackTrace(System.out);
        }
        System.out.flush();
        System.exit(rc);       // both engines leave non-daemon threads behind
    }

    private static void run() throws Exception {
        String engineClass = OrientFamilyLsqb.require("engine.class");
        String root = OrientFamilyLsqb.require("db.path");
        String dataset = OrientFamilyLsqb.require("dataset");
        String dataDir = System.getProperty("data.dir", "");
        long source = Long.getLong("source", 6L);
        String phase = System.getProperty("phase", "all");            // all | load | bfs | dump | sql
        boolean reset = Boolean.getBoolean("reset");
        long maxRows = Long.getLong("max.rows", 0L);
        long timeoutMs = Long.getLong("query.timeout.ms", 300000L);
        boolean full = System.getProperty("output", "count").equals("full");
        String dumpFile = System.getProperty("dump.file", "/data/dump/BFS.out");
        matchMode = System.getProperty("bfs.mode", "traverse").equals("match");     // traverse | match
        if (matchMode) raiseDistinctLimit();

        SqlEngine engine = (SqlEngine) Class.forName(engineClass).getDeclaredConstructor().newInstance();
        File rootDir = new File(root);
        File dbDir = new File(rootDir, DB);
        File marker = new File(rootDir, DB + ".loaded");
        boolean mayLoad = phase.equals("all") || phase.equals("load");
        if (mayLoad && (reset || (dbDir.exists() && !marker.exists()))) {
            if (dbDir.exists()) OrientFamilyLsqb.out("  Removing the existing database (" + (reset ? "--reset" : "no load marker: unfinished load") + ")");
            OrientFamilyLsqb.deleteRecursively(dbDir);
            marker.delete();
        }
        rootDir.mkdirs();

        OrientFamilyLsqb.out("======================================================================");
        OrientFamilyLsqb.out(engine.name().toUpperCase(Locale.ROOT) + " GRAPHALYTICS BFS (embedded, SQL "
                + (matchMode ? "MATCH, one level per statement" : "TRAVERSE") + "), dataset " + dataset);
        OrientFamilyLsqb.out("======================================================================");
        OrientFamilyLsqb.out("  JVM: " + System.getProperty("java.vm.name") + " " + System.getProperty("java.version")
                + ", max heap " + Runtime.getRuntime().maxMemory() / (1024 * 1024) + " MB");

        if (phase.equals("probe")) {
            engine.open(root, DB);
            probe(engine);
            engine.close();
            return;
        }
        boolean loaded = marker.exists();
        if (!mayLoad && !loaded) throw new IllegalStateException("database not loaded (no " + marker + "): run phase=load first");
        engine.open(root, DB);
        OrientFamilyLsqb.out("  Engine: " + engine.describe());
        if (phase.equals("sql")) {
            runSql(engine, System.getProperty("sql"), timeoutMs);
            engine.close();
            return;
        }
        File vertexFile = new File(dataDir, dataset + ".v");
        File edgeFile = new File(dataDir, dataset + ".e");
        if (phase.equals("scale")) {
            scale(engine, vertexFile, timeoutMs);
            engine.close();
            return;
        }
        if (mayLoad) {
            if (!loaded) {
                long t0 = System.nanoTime();
                createSchema(engine);
                load(engine, vertexFile, edgeFile, maxRows);
                double seconds = (System.nanoTime() - t0) / 1e9;
                OrientFamilyLsqb.out(String.format(Locale.ROOT, "  Load time: %.2fs", seconds));
                engine.close();      // reopen: the first call then runs on the same footing as a later run on the persisted data
                Files.write(marker.toPath(), String.format(Locale.ROOT, "load_seconds=%.2f%n", seconds).getBytes(StandardCharsets.UTF_8));
                engine.open(root, DB);
            } else {
                OrientFamilyLsqb.out("\n[" + engine.name() + "] Data already loaded, skipping import");
            }
            printCounts(engine);
        }
        if (phase.equals("all") || phase.equals("bfs")) runBfs(engine, source, timeoutMs, full);
        if (phase.equals("all") || phase.equals("dump")) dump(engine, vertexFile, source, timeoutMs, dumpFile);
        engine.close();
        OrientFamilyLsqb.out("\nDone.");
    }

    /**
     * Both engines refuse an in-heap DISTINCT with more than 500,000 entries in one query (a safety limit, not a result): the larger
     * BFS levels of datagen-7_5-fb (633,432 vertices) pass it. The DISTINCT of one level holds at most one entry per vertex, so the
     * limit is raised to 10,000,000. The two engines name the setting differently; it is read from a system property before the engine starts.
     */
    private static void raiseDistinctLimit() {
        String limit = System.getProperty("distinct.limit", "10000000");
        if (System.getProperty("query.maxHeapElementsAllowedPerOp") == null) System.setProperty("query.maxHeapElementsAllowedPerOp", limit);
        if (System.getProperty("youtrackdb.query.maxHeapElementsAllowedPerOp") == null) System.setProperty("youtrackdb.query.maxHeapElementsAllowedPerOp", limit);
        OrientFamilyLsqb.out("  In-heap DISTINCT limit set to " + limit + " entries per query (the engines' default is 500,000)");
    }

    /** Does the engine's SQL have the TRAVERSE statement? Prints one line the Python driver parses. */
    private static void probe(SqlEngine e) {
        try {
            e.query("TRAVERSE both() FROM (SELECT FROM V LIMIT 1) STRATEGY BREADTH_FIRST");
            OrientFamilyLsqb.out("  TRAVERSE: supported");
        } catch (Throwable t) {
            String msg = String.valueOf(t.getMessage());
            int nl = msg.indexOf('\n');
            OrientFamilyLsqb.out("  TRAVERSE: not supported (" + t.getClass().getSimpleName() + ": " + (nl > 0 ? msg.substring(0, nl) : msg) + ")");
        }
    }

    // ------------------------------------------------------------------ schema and load

    private static void createSchema(SqlEngine e) throws Exception {
        OrientFamilyLsqb.out("\n[" + e.name() + "] Loading Graphalytics data...");
        OrientFamilyLsqb.out("  Creating schema...");
        e.command("CREATE CLASS Node EXTENDS V");
        e.command("CREATE PROPERTY Node.id LONG");
        e.command("CREATE INDEX Node.id ON Node (id) UNIQUE");
        e.command("CREATE CLASS Connects EXTENDS E");
    }

    private static void load(SqlEngine e, File vertexFile, File edgeFile, long maxRows) throws Exception {
        long t0 = System.nanoTime();
        long vertices = 0;
        Set<Long> loadedIds = maxRows > 0 ? new HashSet<Long>() : null;     // smoke test only
        final String vsql = "CREATE VERTEX Node SET id = :id";
        BufferedReader vr = reader(vertexFile);
        List<Long> vbatch = new ArrayList<Long>(BATCH);
        String line;
        while ((maxRows == 0 || vertices + vbatch.size() < maxRows) && (line = vr.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) continue;
            vbatch.add(Long.parseLong(line));
            if (vbatch.size() == BATCH) {
                vertices += insertVertices(e, vsql, vbatch, loadedIds);
                progress("vertices", vertices, t0);
            }
        }
        vertices += insertVertices(e, vsql, vbatch, loadedIds);
        vr.close();
        OrientFamilyLsqb.out(String.format(Locale.ROOT, "  Vertices done: %d in %.1fs", vertices, (System.nanoTime() - t0) / 1e9));

        long t1 = System.nanoTime();
        long edges = 0;
        final String esql = "CREATE EDGE Connects FROM (SELECT FROM Node WHERE id = :a) TO (SELECT FROM Node WHERE id = :b)";
        BufferedReader er = reader(edgeFile);
        List<long[]> ebatch = new ArrayList<long[]>(BATCH);
        long seen = 0;
        while ((line = er.readLine()) != null) {
            if (line.isEmpty()) continue;
            int s1 = line.indexOf(' ');
            int s2 = line.indexOf(' ', s1 + 1);
            long a = Long.parseLong(line.substring(0, s1));
            long b = Long.parseLong(s2 < 0 ? line.substring(s1 + 1) : line.substring(s1 + 1, s2));
            if (loadedIds != null) {
                if (!loadedIds.contains(a) || !loadedIds.contains(b)) continue;
                if (seen++ >= maxRows) break;
            }
            ebatch.add(new long[]{a, b});
            if (ebatch.size() == BATCH) {
                edges += insertEdges(e, esql, ebatch);
                progress("edges", edges, t1);
            }
        }
        edges += insertEdges(e, esql, ebatch);
        er.close();
        OrientFamilyLsqb.out(String.format(Locale.ROOT, "  Edges done: %d in %.1fs", edges, (System.nanoTime() - t1) / 1e9));
    }

    private static int insertVertices(SqlEngine e, final String sql, final List<Long> ids, Set<Long> remember) throws Exception {
        final List<Long> copy = new ArrayList<Long>(ids);
        if (copy.isEmpty()) return 0;
        e.inTx(new SqlEngine.TxBody() {
            public void run(SqlEngine.Tx tx) throws Exception {
                for (Long id : copy) tx.command(sql, "id", id);
            }
        });
        if (remember != null) remember.addAll(copy);
        ids.clear();
        return copy.size();
    }

    private static int insertEdges(SqlEngine e, final String sql, final List<long[]> pairs) throws Exception {
        final List<long[]> copy = new ArrayList<long[]>(pairs);
        if (copy.isEmpty()) return 0;
        e.inTx(new SqlEngine.TxBody() {
            public void run(SqlEngine.Tx tx) throws Exception {
                for (long[] ab : copy) tx.command(sql, "a", ab[0], "b", ab[1]);
            }
        });
        pairs.clear();
        return copy.size();
    }

    private static void progress(String what, long n, long startNanos) {
        long now = System.nanoTime();
        if (now - lastProgress > 20_000_000_000L) {      // one line per 20 s keeps the orchestrator's idle watchdog quiet
            lastProgress = now;
            double s = (now - startNanos) / 1e9;
            OrientFamilyLsqb.out(String.format(Locale.ROOT, "    ... %d %s (%.0f/s)", n, what, n / Math.max(s, 0.001)));
        }
    }

    private static void printCounts(SqlEngine e) throws Exception {
        long v = ((Number) e.query("SELECT count(*) AS count FROM Node").get(0).get("count")).longValue();
        long ed = ((Number) e.query("SELECT count(*) AS count FROM Connects").get(0).get("count")).longValue();
        OrientFamilyLsqb.out("  Vertices: " + v);
        OrientFamilyLsqb.out("  Edges: " + ed);
    }

    // ------------------------------------------------------------------ BFS

    private static void runBfs(SqlEngine e, long source, long timeoutMs, boolean full) {
        String sql = matchMode ? null : (full ? exportSql(source, timeoutMs) : summarySql(source, timeoutMs));
        OrientFamilyLsqb.out("\n[" + e.name() + "] Running BFS from vertex " + source + " (" + (full ? "full output" : "compute only") + (matchMode ? ", MATCH per level" : "") + ")...");
        double warmup = -1;
        try {
            int warmupExtra = Integer.parseInt(OrientFamilyLsqb.env("GRAPHALYTICS_WARMUP", "0"));
            int reps = Math.max(1, Integer.parseInt(OrientFamilyLsqb.env("GRAPHALYTICS_REPS", "3")));
            long[] result = new long[2];
            double first = timedCall(e, timeoutMs, sql, full, result);
            warmup = first;
            for (int i = 0; i < warmupExtra; i++) timedCall(e, timeoutMs, sql, full, result);
            int n = first > WARM_SLOW ? 1 : reps;
            double[] times = new double[n];
            for (int i = 0; i < n; i++) times[i] = timedCall(e, timeoutMs, sql, full, result);
            Arrays.sort(times);
            double median = n % 2 == 1 ? times[n / 2] : (times[n / 2 - 1] + times[n / 2]) / 2;
            OrientFamilyLsqb.out(String.format(Locale.ROOT, "  BFS time: %.4fs  (n=%d, agg=%d)", median, result[0], result[1]));
            OrientFamilyLsqb.out(String.format(Locale.ROOT, "  BFS: median of %d timed run(s) after the warm-up call (warm-up %.2fs)", n, first));
        } catch (Throwable t) {
            double secs = lastCallSeconds();
            String msg = String.valueOf(t.getMessage());
            if (OrientFamilyLsqb.isTimeout(t)) {
                OrientFamilyLsqb.out(String.format(Locale.ROOT, "  BFS timeout after %.1fs (limit %ds%s)", secs, timeoutMs / 1000,
                        warmup >= 0 ? String.format(Locale.ROOT, "; the warm-up call finished in %.1fs, the timed run did not", warmup) : ""));
            } else {
                OrientFamilyLsqb.out(String.format(Locale.ROOT, "  BFS failed (%.2fs): %s", secs, msg.length() > 400 ? msg.substring(0, 400) : msg));
            }
        }
    }

    private static volatile long lastCallStart = System.nanoTime();

    private static double lastCallSeconds() {
        return (System.nanoTime() - lastCallStart) / 1e9;
    }

    /** One call; result[0] = reached vertices (including the source), result[1] = maximum distance. Returns the seconds. */
    private static double timedCall(SqlEngine e, long timeoutMs, String sql, boolean full, long[] result) throws Exception {
        long t0 = System.nanoTime();
        lastCallStart = t0;
        if (matchMode) {
            long[] r = matchBfs(e, Long.getLong("source", 6L), timeoutMs, new HashMap<Long, Integer>());
            double sec = (System.nanoTime() - t0) / 1e9;
            result[0] = r[0];
            result[1] = r[1];
            return sec;
        }
        List<Map<String, Object>> rows = OrientFamilyLsqb.guarded("BFS", timeoutMs, e, sql);
        double s = (System.nanoTime() - t0) / 1e9;
        // the default TIMEOUT strategy (RETURN) hands back what was found so far: never report that as a result
        if (s * 1000.0 >= timeoutMs)
            throw new IllegalStateException("timeout: the engine returned at its limit (" + s + "s), the partial result is discarded");
        if (full) {
            long max = 0;
            for (Map<String, Object> r : rows) max = Math.max(max, ((Number) r.get("d")).longValue());
            result[0] = rows.size();
            result[1] = max;
        } else {
            Map<String, Object> r = rows.get(0);
            result[0] = ((Number) r.get("n")).longValue();
            result[1] = r.get("agg") == null ? 0 : ((Number) r.get("agg")).longValue();
        }
        return s;
    }

    // ------------------------------------------------------------------ export for the official validation

    private static void dump(SqlEngine e, File vertexFile, long source, long timeoutMs, String dumpFile) throws Exception {
        OrientFamilyLsqb.out("\n[" + e.name() + "] Exporting the BFS output of vertex " + source + "...");
        lastCallStart = System.nanoTime();
        Map<Long, Long> dist;
        if (matchMode) {
            Map<Long, Integer> levels = new HashMap<Long, Integer>();
            matchBfs(e, source, timeoutMs, levels);
            dist = new HashMap<Long, Long>(levels.size() * 2);
            for (Map.Entry<Long, Integer> en : levels.entrySet()) dist.put(en.getKey(), en.getValue().longValue());
        } else {
            List<Map<String, Object>> rows = OrientFamilyLsqb.guarded("BFS export", timeoutMs, e, exportSql(source, timeoutMs));
            dist = new HashMap<Long, Long>(rows.size() * 2);
            for (Map<String, Object> r : rows) dist.put(((Number) r.get("id")).longValue(), ((Number) r.get("d")).longValue());
        }
        File out = new File(dumpFile);
        out.getParentFile().mkdirs();
        long written = 0, reached = 0;
        BufferedReader vr = reader(vertexFile);
        BufferedWriter w = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(out), StandardCharsets.UTF_8), 1 << 20);
        String line;
        while ((line = vr.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) continue;
            long id = Long.parseLong(line);
            Long d = dist.get(id);
            if (d != null) reached++;
            w.write(id + " " + (d == null ? UNREACHABLE : d) + "\n");
            written++;
        }
        w.close();
        vr.close();
        OrientFamilyLsqb.out("  [dump] BFS -> " + dumpFile + " (" + written + " vertices, " + reached + " reached)");
    }

    // ------------------------------------------------------------------ helpers

    /**
     * Debug helper (-Dphase=scale -Dscale.sizes=100,1000,...): the time of one level statement against the size of its frontier (the
     * first N vertex ids of the file), twice per size, to see how a plan scales with the frontier. Not a benchmark.
     */
    private static void scale(final SqlEngine e, File vertexFile, final long timeoutMs) throws Exception {
        raiseDistinctLimit();
        String[] sizes = System.getProperty("scale.sizes", "100,1000,5000,10000,20000").split(",");
        int max = 0;
        for (String s : sizes) max = Math.max(max, Integer.parseInt(s.trim()));
        List<Long> ids = new ArrayList<Long>();
        BufferedReader vr = reader(vertexFile);
        String line;
        while (ids.size() < max && (line = vr.readLine()) != null) {
            line = line.trim();
            if (!line.isEmpty()) ids.add(Long.parseLong(line));
        }
        vr.close();
        for (String s : sizes) {
            final List<Long> frontier = new ArrayList<Long>(ids.subList(0, Math.min(Integer.parseInt(s.trim()), ids.size())));
            for (int rep = 1; rep <= 2; rep++) {
                long t0 = System.nanoTime();
                int rows = OrientFamilyLsqb.watched("scale", timeoutMs, new java.util.concurrent.Callable<Integer>() {
                    public Integer call() throws Exception {
                        return e.query(levelSql(timeoutMs), "frontier", frontier).size();
                    }
                });
                OrientFamilyLsqb.out(String.format(Locale.ROOT, "  [scale] frontier %d ids -> %d rows, run %d: %d ms",
                        frontier.size(), rows, rep, (System.nanoTime() - t0) / 1_000_000L));
            }
        }
    }

    /** Debug helper: statements separated by ";;", each with its time and the first rows. */
    private static void runSql(SqlEngine e, String sql, long timeoutMs) throws Exception {
        if (sql == null) throw new IllegalArgumentException("missing -Dsql");
        for (String stmt : sql.split(";;")) {
            if (stmt.trim().isEmpty()) continue;
            OrientFamilyLsqb.out("  > " + (stmt.length() > 200 ? stmt.substring(0, 200) + "..." : stmt.trim()));
            long t0 = System.nanoTime();
            List<Map<String, Object>> rows = OrientFamilyLsqb.guarded("sql", timeoutMs, e, stmt.trim());
            OrientFamilyLsqb.out(String.format(Locale.ROOT, "    %d row(s) in %.3fs", rows.size(), (System.nanoTime() - t0) / 1e9));
            for (int r = 0; r < Math.min(5, rows.size()); r++) OrientFamilyLsqb.out("      " + rows.get(r));
        }
    }

    private static BufferedReader reader(File f) throws java.io.IOException {
        return new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8), 1 << 20);
    }
}
