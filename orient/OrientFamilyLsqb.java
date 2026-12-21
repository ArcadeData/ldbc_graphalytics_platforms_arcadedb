import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * LSQB (9 subgraph pattern queries, SNB SF1) on OrientDB or its fork YouTrackDB, embedded, SQL only.
 *
 * The same source runs both engines: SqlEngine is the only thing that differs (OrientDbEngine / YouTrackDbEngine).
 * Schema, load statements and the nine MATCH queries are plain SQL shared by both, so a number difference is a
 * difference of the engines, not of the benchmark code.
 *
 * Protocol (same as the other LSQB drivers): the first call of a query is the warm-up and is not reported; the
 * reported value is the median of LSQB_REPS (default 3) timed runs, a single run when the warm-up took more than
 * 30 s. Every query has a hard time limit (query.timeout.ms, default 5 minutes) enforced by the engine
 * (SELECT ... TIMEOUT n EXCEPTION). The log lines ("Q1 time: 1.23s  (count=N)") are parsed by the Python orchestrator, which
 * checks the counts against the official expected counts.
 *
 * System properties: engine.class, db.path (directory holding the database), data.dir (LSQB merged-fk CSVs),
 * reset (true = drop and reload), max.rows (smoke test: rows per CSV, 0 = all), query.timeout.ms, only.queries
 * (comma separated, e.g. 2,3).
 */
public final class OrientFamilyLsqb {
    private static final String DB = "lsqb";
    private static final int BATCH = 2000;

    private static final String[] VERTEX_TYPES = {"Country", "City", "TagClass", "Tag", "Person", "Forum", "Post", "Comment"};
    // Message is the common super class of Post and Comment (queries on :Message match both)
    private static final String[] EDGE_TYPES = {"IS_PART_OF", "IS_LOCATED_IN", "HAS_MEMBER", "CONTAINER_OF", "REPLY_OF",
            "HAS_TAG", "HAS_TYPE", "HAS_CREATOR", "KNOWS", "LIKES", "HAS_INTEREST"};

    /** type, csv, from type, from column, to type, to column (same mapping as the ArcadeDB and Neo4j drivers). */
    private static final String[][] EDGES = {
            {"IS_PART_OF", "City.csv", "City", "id", "Country", "ispartof_country"},
            {"IS_LOCATED_IN", "Person.csv", "Person", "id", "City", "islocatedin_city"},
            {"HAS_TYPE", "Tag.csv", "Tag", "id", "TagClass", "hastype_tagclass"},
            {"HAS_CREATOR", "Post.csv", "Post", "id", "Person", "hascreator_person"},
            {"CONTAINER_OF", "Post.csv", "Forum", "forum_containerof", "Post", "id"},
            {"HAS_CREATOR", "Comment.csv", "Comment", "id", "Person", "hascreator_person"},
            {"REPLY_OF", "Comment.csv", "Comment", "id", "Post", "replyof_post"},
            {"REPLY_OF", "Comment.csv", "Comment", "id", "Comment", "replyof_comment"},
            {"HAS_MEMBER", "Forum_hasMember_Person.csv", "Forum", "id", "Person", "hasmember_person"},
            {"HAS_TAG", "Comment_hasTag_Tag.csv", "Comment", "id", "Tag", "hastag_tag"},
            {"HAS_TAG", "Post_hasTag_Tag.csv", "Post", "id", "Tag", "hastag_tag"},
            {"KNOWS", "Person_knows_Person.csv", "Person", "person1id", "Person", "person2id"},
            {"LIKES", "Person_likes_Comment.csv", "Person", "id", "Comment", "likes_comment"},
            {"LIKES", "Person_likes_Post.csv", "Person", "id", "Post", "likes_post"},
            {"HAS_INTEREST", "Person_hasInterest_Tag.csv", "Person", "id", "Tag", "hasinterest_tag"},
    };

    /**
     * The nine LSQB queries: {MATCH pattern, RETURN aliases, outer WHERE}. The count is taken by an outer
     * SELECT count(*) over the MATCH, which is what lets the engine enforce TIMEOUT.
     *
     * What the formulations avoid, and why (found by checking every query against counts computed independently
     * from the CSV files, then against the official SF1 counts):
     *  - a repeated alias closing a comma-separated MATCH segment (the "cycle" form) and NOT {...} patterns: OrientDB
     *    3.2.59 returns WRONG counts for them (Q2 gave 1 instead of 504, Q3 0 instead of 6198, Q8 822 instead of
     *    40464, Q9 54 instead of 8483369 on a 20k-row subset), and YouTrackDB's hash-join plan for the same cycle form
     *    does not finish in minutes on the same tiny data;
     *  - filters between two aliases inside MATCH (where: ($matched.a <> ...)): ignored on the last step in OrientDB.
     * So the pattern binds the entities and every closure or anti-pattern is a predicate of the outer WHERE
     * (x IN y.both('KNOWS'), x NOT IN y.out('HAS_TAG'), a <> b), which both engines evaluate correctly.
     */
    private static final String[][] QUERIES = {
            // Q1: country <- city <- person <- forum -> post <- comment -> tag -> tagclass (homomorphic chain)
            {"{class: TagClass, as: tc}.in('HAS_TYPE'){as: t}.in('HAS_TAG'){class: Comment, as: cm}"
                    + ".out('REPLY_OF'){class: Post, as: po}.in('CONTAINER_OF'){as: f}.out('HAS_MEMBER'){as: p}"
                    + ".out('IS_LOCATED_IN'){as: ci}.out('IS_PART_OF'){as: co}", "1 AS x", ""},
            // Q2: friends where one commented on a post of the other
            {"{class: Comment, as: c}.out('HAS_CREATOR'){as: p1}, "
                    + "{as: c}.out('REPLY_OF'){class: Post, as: po}.out('HAS_CREATOR'){as: p2}",
                    "p1, p2", "p2 IN p1.both('KNOWS')"},
            // Q3: triangles of friends living in the same country
            {"{class: Person, as: p1}.both('KNOWS'){as: p2}.both('KNOWS'){as: p3}", "p1, p2, p3",
                    "p1 IN p3.both('KNOWS') "
                            + "AND p1.out('IS_LOCATED_IN').out('IS_PART_OF')[0] = p2.out('IS_LOCATED_IN').out('IS_PART_OF')[0] "
                            + "AND p2.out('IS_LOCATED_IN').out('IS_PART_OF')[0] = p3.out('IS_LOCATED_IN').out('IS_PART_OF')[0]"},
            // Q4: tagged messages with creator, a liker and a reply
            {"{class: Tag, as: tg}.in('HAS_TAG'){class: Message, as: m}.out('HAS_CREATOR'){as: cr}, "
                    + "{as: m}.in('LIKES'){as: lk}, {as: m}.in('REPLY_OF'){class: Comment, as: rp}", "1 AS x", ""},
            // Q5: tag of a message differs from a tag of one of its replies
            {"{class: Tag, as: t1}.in('HAS_TAG'){class: Message, as: m}.in('REPLY_OF'){class: Comment, as: c}"
                    + ".out('HAS_TAG'){as: t2}", "t1, t2", "t1 <> t2"},
            // Q6: friends of friends (not the same person) and an interest of the second one
            {"{class: Person, as: p1}.both('KNOWS'){as: p2}.both('KNOWS'){as: p3}.out('HAS_INTEREST'){as: t}",
                    "p1, p3", "p1 <> p3"},
            // Q7: like Q4 with optional likers and replies
            {"{class: Tag, as: tg}.in('HAS_TAG'){class: Message, as: m}.out('HAS_CREATOR'){as: cr}, "
                    + "{as: m}.in('LIKES'){as: lk, optional: true}, "
                    + "{as: m}.in('REPLY_OF'){class: Comment, as: rp, optional: true}", "1 AS x", ""},
            // Q8: reply carries a tag the message does not have (the reply does not have t1, which implies t1 <> t2)
            {"{class: Tag, as: t1}.in('HAS_TAG'){class: Message, as: m}.in('REPLY_OF'){class: Comment, as: c}"
                    + ".out('HAS_TAG'){as: t2}", "t1, t2, c", "t1 NOT IN c.out('HAS_TAG')"},
            // Q9: like Q6, p1 and p3 not friends
            {"{class: Person, as: p1}.both('KNOWS'){as: p2}.both('KNOWS'){as: p3}.out('HAS_INTEREST'){as: t}",
                    "p1, p3", "p1 <> p3 AND p1 NOT IN p3.both('KNOWS')"},
    };

    private static long lastProgress;

    static void out(String s) {
        System.out.println(s);
        System.out.flush();
    }

    public static void main(String[] args) {
        int rc = 0;
        try {
            run();
        } catch (Throwable t) {
            rc = 1;
            out("  FAILED: " + t);
            t.printStackTrace(System.out);
        }
        System.out.flush();
        // both engines leave non-daemon threads behind: exit explicitly or the JVM (and the orchestrator) waits forever
        System.exit(rc);
    }

    private static void run() throws Exception {
        String engineClass = require("engine.class");
        String root = require("db.path");
        final String dataDir = System.getProperty("data.dir", "");
        String phase = System.getProperty("phase", "all");          // all | load | query | sql
        boolean reset = Boolean.getBoolean("reset");
        long maxRows = Long.getLong("max.rows", 0L);
        long timeoutMs = Long.getLong("query.timeout.ms", 300000L);
        Set<Integer> only = new HashSet<Integer>();
        for (String s : System.getProperty("only.queries", "").split(",")) {
            if (!s.trim().isEmpty()) only.add(Integer.parseInt(s.trim()));
        }

        SqlEngine engine = (SqlEngine) Class.forName(engineClass).getDeclaredConstructor().newInstance();
        File rootDir = new File(root);
        File dbDir = new File(rootDir, DB);
        File marker = new File(rootDir, DB + ".loaded");
        boolean mayLoad = phase.equals("all") || phase.equals("load");
        if (mayLoad && (reset || (dbDir.exists() && !marker.exists()))) {
            if (dbDir.exists()) out("  Removing the existing database (" + (reset ? "--reset" : "no load marker: unfinished load") + ")");
            deleteRecursively(dbDir);
            marker.delete();
        }
        rootDir.mkdirs();

        out("======================================================================");
        out(engine.name().toUpperCase(Locale.ROOT) + " LSQB BENCHMARK (embedded, SQL)");
        out("======================================================================");
        out("  JVM: " + System.getProperty("java.vm.name") + " " + System.getProperty("java.version")
                + ", max heap " + Runtime.getRuntime().maxMemory() / (1024 * 1024) + " MB");

        boolean loaded = marker.exists();
        if (!mayLoad && !loaded) throw new IllegalStateException("database not loaded (no " + marker + "): run phase=load first");
        engine.open(root, DB);
        out("  Engine: " + engine.describe());
        if (phase.equals("sql")) {
            runSql(engine, System.getProperty("sql"), timeoutMs);
            engine.close();
            return;
        }
        if (mayLoad) {
            if (!loaded) {
                long t0 = System.nanoTime();
                createSchema(engine);
                load(engine, dataDir, maxRows);
                double seconds = (System.nanoTime() - t0) / 1e9;
                out(String.format(Locale.ROOT, "  Load time: %.2fs", seconds));
                engine.close();      // reopen: the first query then runs on the same footing as a later run on the persisted data
                Files.write(marker.toPath(), String.format(Locale.ROOT, "load_seconds=%.2f%n", seconds).getBytes(StandardCharsets.UTF_8));
                engine.open(root, DB);
            } else {
                out("\n[" + engine.name() + "] Data already loaded, skipping import");
            }
            printCounts(engine);
        }
        if (phase.equals("load")) {
            engine.close();
            return;
        }
        for (int q = 1; q <= QUERIES.length; q++) {
            if (!only.isEmpty() && !only.contains(q)) continue;
            runQuery(engine, q, timeoutMs);
        }
        engine.close();
        out("\nDone.");
    }

    /** Debug helper: statements separated by ";;", each with its time and the first rows. */
    private static void runSql(SqlEngine e, String sql, long timeoutMs) throws Exception {
        if (sql == null) throw new IllegalArgumentException("missing -Dsql");
        for (String stmt : sql.split(";;")) {
            if (stmt.trim().isEmpty()) continue;
            out("  > " + (stmt.length() > 200 ? stmt.substring(0, 200) + "..." : stmt.trim()));
            long t0 = System.nanoTime();
            List<Map<String, Object>> rows = guarded("sql", timeoutMs, e, stmt.trim());
            out(String.format(Locale.ROOT, "    %d row(s) in %.3fs", rows.size(), (System.nanoTime() - t0) / 1e9));
            for (int r = 0; r < Math.min(5, rows.size()); r++) out("      " + rows.get(r));
        }
    }

    // ------------------------------------------------------------------ schema and load

    private static void createSchema(SqlEngine e) throws Exception {
        out("\n[" + e.name() + "] Loading LSQB data...");
        out("  Creating schema...");
        for (String t : VERTEX_TYPES) {
            if (t.equals("Post") || t.equals("Comment")) continue;
            e.command("CREATE CLASS " + t + " EXTENDS V");
        }
        e.command("CREATE CLASS Message EXTENDS V");
        e.command("CREATE CLASS Post EXTENDS Message");
        e.command("CREATE CLASS Comment EXTENDS Message");
        for (String t : VERTEX_TYPES) {
            e.command("CREATE PROPERTY " + t + ".cid LONG");
            e.command("CREATE INDEX " + t + ".cid ON " + t + " (cid) UNIQUE");
        }
        for (String t : EDGE_TYPES) e.command("CREATE CLASS " + t + " EXTENDS E");
    }

    private static void load(SqlEngine e, String dataDir, long maxRows) throws Exception {
        Map<String, Set<Long>> loadedIds = new java.util.HashMap<String, Set<Long>>();
        long t0 = System.nanoTime();
        long vertices = 0;
        for (String type : VERTEX_TYPES) {
            String sql = "CREATE VERTEX " + type + " SET cid = :cid";
            Set<Long> ids = maxRows > 0 ? new HashSet<Long>() : null;   // smoke test only: remember which ids exist
            if (ids != null) loadedIds.put(type, ids);
            Csv csv = new Csv(new File(dataDir, type + ".csv"));
            int idCol = csv.col("id");
            long n = 0;
            List<Long> batch = new ArrayList<Long>(BATCH);
            String[] row;
            while ((maxRows == 0 || n < maxRows) && (row = csv.next()) != null) {
                batch.add(Long.parseLong(row[idCol]));
                n++;
                if (batch.size() == BATCH) {
                    insertVertices(e, sql, batch, ids);
                    vertices += batch.size();
                    batch.clear();
                    progress("vertices", vertices, t0);
                }
            }
            if (!batch.isEmpty()) {
                insertVertices(e, sql, batch, ids);
                vertices += batch.size();
            }
            csv.close();
            out("  " + type + ": " + n + " vertices");
        }
        out(String.format(Locale.ROOT, "  Vertices done: %d in %.1fs", vertices, (System.nanoTime() - t0) / 1e9));

        long t1 = System.nanoTime();
        long edges = 0;
        for (String[] def : EDGES) {
            String etype = def[0], file = def[1], fromType = def[2], fromCol = def[3], toType = def[4], toCol = def[5];
            String sql = "CREATE EDGE " + etype + " FROM (SELECT FROM " + fromType + " WHERE cid = :a) TO (SELECT FROM "
                    + toType + " WHERE cid = :b)";
            Csv csv = new Csv(new File(dataDir, file));
            int fc = csv.col(fromCol), tc = csv.col(toCol);
            Set<Long> fromIds = loadedIds.get(fromType), toIds = loadedIds.get(toType);
            long n = 0;
            List<long[]> batch = new ArrayList<long[]>(BATCH);
            String[] row;
            while ((maxRows == 0 || n < maxRows) && (row = csv.next()) != null) {
                if (row[fc].isEmpty() || row[tc].isEmpty()) continue;
                long a = Long.parseLong(row[fc]), b = Long.parseLong(row[tc]);
                if (fromIds != null && (!fromIds.contains(a) || !toIds.contains(b))) continue;
                batch.add(new long[]{a, b});
                n++;
                if (batch.size() == BATCH) {
                    insertEdges(e, sql, batch);
                    edges += batch.size();
                    batch.clear();
                    progress("edges", edges, t1);
                }
            }
            if (!batch.isEmpty()) {
                insertEdges(e, sql, batch);
                edges += batch.size();
            }
            csv.close();
            out("  " + etype + " from " + file + " (" + fromType + "->" + toType + "): " + n + " edges");
        }
        out(String.format(Locale.ROOT, "  Edges done: %d in %.1fs", edges, (System.nanoTime() - t1) / 1e9));
    }

    private static void insertVertices(SqlEngine e, final String sql, final List<Long> ids, final Set<Long> remember) throws Exception {
        e.inTx(new SqlEngine.TxBody() {
            public void run(SqlEngine.Tx tx) throws Exception {
                for (Long id : ids) tx.command(sql, "cid", id);
            }
        });
        if (remember != null) remember.addAll(ids);
    }

    private static void insertEdges(SqlEngine e, final String sql, final List<long[]> pairs) throws Exception {
        e.inTx(new SqlEngine.TxBody() {
            public void run(SqlEngine.Tx tx) throws Exception {
                for (long[] ab : pairs) tx.command(sql, "a", ab[0], "b", ab[1]);
            }
        });
    }

    private static void progress(String what, long n, long startNanos) {
        long now = System.nanoTime();
        if (now - lastProgress > 20_000_000_000L) {    // one line per 20 s keeps the orchestrator's idle watchdog quiet
            lastProgress = now;
            double s = (now - startNanos) / 1e9;
            out(String.format(Locale.ROOT, "    ... %d %s (%.0f/s)", n, what, n / Math.max(s, 0.001)));
        }
    }

    private static void printCounts(SqlEngine e) throws Exception {
        StringBuilder sb = new StringBuilder("  Records:");
        for (String t : new String[]{"Person", "Post", "Comment", "KNOWS"}) {
            List<Map<String, Object>> r = e.query("SELECT count(*) AS count FROM " + t);
            sb.append(' ').append(t).append('=').append(r.get(0).get("count"));
        }
        out(sb.toString());
    }

    // ------------------------------------------------------------------ queries

    private static void runQuery(SqlEngine e, int q, long timeoutMs) {
        String[] def = QUERIES[q - 1];
        String sql = "SELECT count(*) AS count FROM (MATCH " + def[0] + " RETURN " + def[1] + ")"
                + (def[2].isEmpty() ? "" : " WHERE " + def[2]) + " TIMEOUT " + timeoutMs + " EXCEPTION";
        out("\n[" + e.name() + "] Running Q" + q + "...");
        double warmup = -1;
        try {
            int warmupExtra = Integer.parseInt(env("LSQB_WARMUP", "0"));
            int reps = Math.max(1, Integer.parseInt(env("LSQB_REPS", "3")));
            Object[] result = new Object[1];
            double first = timedCount(e, "Q" + q, timeoutMs, sql, result);
            warmup = first;
            for (int i = 0; i < warmupExtra; i++) timedCount(e, "Q" + q, timeoutMs, sql, result);
            int n = first > 30.0 ? 1 : reps;
            double[] times = new double[n];
            for (int i = 0; i < n; i++) times[i] = timedCount(e, "Q" + q, timeoutMs, sql, result);
            Arrays.sort(times);
            double median = n % 2 == 1 ? times[n / 2] : (times[n / 2 - 1] + times[n / 2]) / 2;
            out(String.format(Locale.ROOT, "  Q%d time: %.2fs  (count=%s)", q, median, result[0]));
            out(String.format(Locale.ROOT, "  Q%d: median of %d timed run(s) after the warm-up call (warm-up %.2fs)", q, n, first));
        } catch (Throwable t) {
            double secs = lastCallSeconds();
            String msg = String.valueOf(t.getMessage());
            if (isTimeout(t)) {
                // secs is the call that hit the limit; when the warm-up call had finished within the limit, say so (a query at the edge)
                out(String.format(Locale.ROOT, "  Q%d timeout after %.1fs (limit %ds%s)", q, secs, timeoutMs / 1000,
                        warmup >= 0 ? String.format(Locale.ROOT, "; the warm-up call finished in %.1fs, the timed run did not", warmup) : ""));
            } else {
                out(String.format(Locale.ROOT, "  Q%d failed (%.2fs): %s", q, secs, msg.length() > 400 ? msg.substring(0, 400) : msg));
            }
        }
    }

    private static volatile long lastCallStart = System.nanoTime();

    private static double lastCallSeconds() {
        return (System.nanoTime() - lastCallStart) / 1e9;
    }

    private static double timedCount(SqlEngine e, String label, long timeoutMs, String sql, Object[] result) throws Exception {
        long t0 = System.nanoTime();
        lastCallStart = t0;
        List<Map<String, Object>> rows = guarded(label, timeoutMs, e, sql);
        double s = (System.nanoTime() - t0) / 1e9;
        // The default TIMEOUT strategy (RETURN) hands back the rows found so far: a partial count that is neither a time nor a
        // result (YouTrackDB Q3 returned 196598 instead of 753570 after exactly 300.01 s). EXCEPTION is asked for above; this
        // check is the second line, for an engine that still returns at its limit.
        if (s * 1000.0 >= timeoutMs)
            throw new IllegalStateException("timeout: the engine returned at its limit (" + s + "s), the partial count is discarded");
        result[0] = ((Number) rows.get(0).get("count")).longValue();
        return s;
    }

    /**
     * Runs a query under a watchdog. The engine is also given the limit (SELECT ... TIMEOUT), but YouTrackDB's hash-join
     * MATCH plans do not check it (a 60 s limit let a query run for 6 minutes), and a client blocked inside an engine
     * cannot be interrupted. So when the call is still running a few seconds after the limit, the watchdog reports the
     * timeout and halts the JVM; the orchestrator runs every query in its own JVM, so nothing else is lost.
     */
    static List<Map<String, Object>> guarded(final String label, final long timeoutMs, final SqlEngine e, final String sql) throws Exception {
        return watched(label, timeoutMs, new java.util.concurrent.Callable<List<Map<String, Object>>>() {
            public List<Map<String, Object>> call() throws Exception {
                return e.query(sql);
            }
        });
    }

    /** Runs {@code body} under the watchdog described above (heartbeat every 60 s, JVM halted at limit + 15 s). */
    static <T> T watched(final String label, final long timeoutMs, java.util.concurrent.Callable<T> body) throws Exception {
        final long begin = System.nanoTime();
        final java.util.concurrent.atomic.AtomicBoolean finished = new java.util.concurrent.atomic.AtomicBoolean(false);
        Thread watchdog = new Thread(new Runnable() {
            public void run() {
                long deadline = begin + (timeoutMs + 15000L) * 1_000_000L;
                try {
                    while (true) {
                        long left = (deadline - System.nanoTime()) / 1_000_000L;
                        if (left <= 0) break;
                        Thread.sleep(Math.min(60000L, left));
                        if (finished.get()) return;
                        // heartbeat: the orchestrator kills a vendor that prints nothing for 10 minutes
                        if (deadline - System.nanoTime() > 0) {
                            out(String.format(Locale.ROOT, "    ... %s still running (%.0fs)", label, (System.nanoTime() - begin) / 1e9));
                        }
                    }
                } catch (InterruptedException ie) {
                    return;
                }
                if (!finished.get()) {
                    out(String.format(Locale.ROOT, "  %s timeout after %.1fs (limit %ds, engine did not stop: JVM halted)", label,
                            (System.nanoTime() - begin) / 1e9, timeoutMs / 1000));
                    Runtime.getRuntime().halt(3);
                }
            }
        }, "query-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
        try {
            return body.call();
        } finally {
            finished.set(true);
            watchdog.interrupt();
        }
    }

    // ------------------------------------------------------------------ helpers (package visible: OrientFamilyBfs shares them)

    /** A timeout is reported by the engine or by this runner, never inferred from the SQL text an error message quotes. */
    static boolean isTimeout(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            String msg = String.valueOf(c.getMessage());
            int nl = msg.indexOf('\n');
            String first = (nl > 0 ? msg.substring(0, nl) : msg).toLowerCase(Locale.ROOT);
            if (first.contains("timeout") || first.contains("timed out") || c.getClass().getSimpleName().toLowerCase(Locale.ROOT).contains("timeout")) return true;
            if (c.getCause() == c) break;
        }
        return false;
    }

    static String require(String key) {
        String v = System.getProperty(key);
        if (v == null || v.isEmpty()) throw new IllegalArgumentException("missing -D" + key);
        return v;
    }

    static String env(String key, String dflt) {
        String v = System.getenv(key);
        return v == null || v.isEmpty() ? dflt : v;
    }

    static void deleteRecursively(File f) throws IOException {
        if (!f.exists()) return;
        File[] children = f.listFiles();
        if (children != null) for (File c : children) deleteRecursively(c);
        f.delete();
    }

    /** Minimal reader of the '|' separated LSQB CSV files (header row, no quoting). */
    private static final class Csv {
        private final BufferedReader reader;
        private final String[] header;

        Csv(File file) throws IOException {
            reader = new BufferedReader(new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8), 1 << 20);
            header = split(reader.readLine());
        }

        int col(String name) {
            for (int i = 0; i < header.length; i++) if (header[i].equals(name)) return i;
            throw new IllegalArgumentException("column " + name + " not in " + Arrays.toString(header));
        }

        String[] next() throws IOException {
            String line = reader.readLine();
            return line == null ? null : split(line);
        }

        void close() throws IOException {
            reader.close();
        }

        private static String[] split(String line) {
            List<String> parts = new ArrayList<String>(8);
            int start = 0;
            for (int i = 0; i <= line.length(); i++) {
                if (i == line.length() || line.charAt(i) == '|') {
                    parts.add(line.substring(start, i));
                    start = i + 1;
                }
            }
            return parts.toArray(new String[0]);
        }
    }
}
