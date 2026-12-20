import java.util.List;
import java.util.Map;

/**
 * The few operations the OrientDB-family runners need. OrientDB and its fork YouTrackDB speak the same SQL
 * (MATCH, CREATE VERTEX / CREATE EDGE, SELECT ... TIMEOUT), only the Java API around it differs, so everything
 * a benchmark does is written once against this interface (plain Java 8) and each engine supplies a small adapter.
 * Statement parameters are name/value pairs: command(sql, "id", 7L) binds :id.
 */
public interface SqlEngine {
    String name();

    /** Opens the database called {@code name} under the directory {@code root}, creating it when absent. Returns true when it existed. */
    boolean open(String root, String name) throws Exception;

    /** One statement outside a transaction (schema changes and other small statements). */
    void command(String sql, Object... params) throws Exception;

    /** Runs the statements of {@code body} in one transaction. */
    void inTx(TxBody body) throws Exception;

    /** Runs a read query in its own transaction and returns all rows. */
    List<Map<String, Object>> query(String sql, Object... params) throws Exception;

    /** Engine facts for the log (version, JVM, disk cache). */
    String describe();

    void close() throws Exception;

    interface Tx {
        void command(String sql, Object... params) throws Exception;
    }

    interface TxBody {
        void run(Tx tx) throws Exception;
    }
}
