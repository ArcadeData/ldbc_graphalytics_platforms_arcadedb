import com.jetbrains.youtrackdb.api.DatabaseType;
import com.jetbrains.youtrackdb.api.YouTrackDB;
import com.jetbrains.youtrackdb.api.YourTracks;
import com.jetbrains.youtrackdb.api.config.GlobalConfiguration;
import com.jetbrains.youtrackdb.api.gremlin.YTDBGraphTraversalSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** YouTrackDB embedded (disk storage), the same engine the youtrackdb-server Docker image serves. SQL is called YQL there. */
public class YouTrackDbEngine implements SqlEngine {
    private YouTrackDB ytdb;
    private YTDBGraphTraversalSource g;

    public String name() { return "YouTrackDB"; }

    public boolean open(String root, String name) {
        ytdb = YourTracks.instance(root);
        boolean existed = ytdb.exists(name);
        if (!existed) ytdb.create(name, DatabaseType.DISK, "admin", "admin", "admin");
        g = ytdb.openTraversal(name, "admin", "admin");
        return existed;
    }

    public void command(String sql, Object... p) throws Exception {
        g.executeInTx(tx -> tx.command(sql, p));
    }

    public void inTx(TxBody body) throws Exception {
        g.executeInTx(tx -> body.run(new Tx() {
            public void command(String sql, Object... p) {
                tx.command(sql, p);
            }
        }));
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> query(String sql, Object... p) throws Exception {
        List<Object> raw = g.computeInTx(tx -> tx.yql(sql, p).toList());
        List<Map<String, Object>> rows = new ArrayList<>(raw.size());
        for (Object o : raw) {
            if (o instanceof Map) {
                rows.add(new LinkedHashMap<>((Map<String, Object>) o));
            } else {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("value", o);
                rows.add(m);
            }
        }
        return rows;
    }

    public String describe() {
        return "YouTrackDB embedded, disk cache " + GlobalConfiguration.DISK_CACHE_SIZE.getValue() + " MB"
                + ", java " + System.getProperty("java.version");
    }

    public void close() throws Exception {
        if (g != null) { g.close(); g = null; }
        if (ytdb != null) { ytdb.close(); ytdb = null; }
    }
}
