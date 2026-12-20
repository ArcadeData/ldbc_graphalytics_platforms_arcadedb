import com.orientechnologies.common.log.OLogManager;
import com.orientechnologies.orient.core.config.OGlobalConfiguration;
import com.orientechnologies.orient.core.db.ODatabaseSession;
import com.orientechnologies.orient.core.db.ODatabaseType;
import com.orientechnologies.orient.core.db.OrientDB;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.sql.executor.OResult;
import com.orientechnologies.orient.core.sql.executor.OResultSet;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** OrientDB 3.2 embedded (plocal storage), the same engine the orientdb Docker image serves. */
public class OrientDbEngine implements SqlEngine {
    private OrientDB orient;
    private ODatabaseSession db;

    public String name() { return "OrientDB"; }

    public boolean open(String root, String name) {
        OLogManager.instance().setConsoleLevel("WARNING");
        // 3.2 creates no default users unless asked: without this the database cannot be opened as admin/admin
        orient = new OrientDB("embedded:" + root,
                OrientDBConfig.builder().addConfig(OGlobalConfiguration.CREATE_DEFAULT_USERS, true).build());
        boolean existed = orient.exists(name);
        if (!existed) orient.create(name, ODatabaseType.PLOCAL);
        db = orient.open(name, "admin", "admin");
        return existed;
    }

    private static Map<String, Object> params(Object[] kv) {
        Map<String, Object> m = new HashMap<String, Object>();
        for (int i = 0; i + 1 < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    public void command(String sql, Object... p) {
        db.command(sql, params(p)).close();
    }

    public void inTx(final TxBody body) throws Exception {
        db.begin();
        try {
            body.run(new Tx() {
                public void command(String sql, Object... p) {
                    db.command(sql, params(p)).close();
                }
            });
            db.commit();
        } catch (Throwable t) {
            try { db.rollback(); } catch (Throwable ignored) { }
            if (t instanceof Exception) throw (Exception) t;
            throw new RuntimeException(t);
        }
    }

    public List<Map<String, Object>> query(String sql, Object... p) {
        List<Map<String, Object>> rows = new ArrayList<Map<String, Object>>();
        OResultSet rs = db.query(sql, params(p));
        try {
            while (rs.hasNext()) {
                OResult r = rs.next();
                Map<String, Object> m = new LinkedHashMap<String, Object>();
                for (String n : r.getPropertyNames()) m.put(n, r.getProperty(n));
                rows.add(m);
            }
        } finally {
            rs.close();
        }
        return rows;
    }

    public String describe() {
        return "OrientDB " + com.orientechnologies.orient.core.OConstants.getVersion()
                + ", disk cache " + OGlobalConfiguration.DISK_CACHE_SIZE.getValueAsLong() + " MB"
                + ", java " + System.getProperty("java.version");
    }

    public void close() {
        if (db != null) { db.close(); db = null; }
        if (orient != null) { orient.close(); orient = null; }
    }
}
