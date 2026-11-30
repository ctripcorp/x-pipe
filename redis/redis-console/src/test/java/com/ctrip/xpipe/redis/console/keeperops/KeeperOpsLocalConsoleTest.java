package com.ctrip.xpipe.redis.console.keeperops;

import com.ctrip.xpipe.api.config.ConfigProvider;
import com.ctrip.xpipe.redis.console.AppTest;
import com.ctrip.xpipe.utils.FileUtils;
import org.codehaus.plexus.component.repository.exception.ComponentLookupException;
import org.h2.tools.Server;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.TimeoutException;

/**
 * Local console (H2 in memory, port 8080) for manually testing logical BU keeper-ops.
 * Not part of AllTests; run explicitly:
 * <pre>
 * mvn -o test -pl redis/redis-console -Dtest=KeeperOpsLocalConsoleTest#startConsole8080 -DfailIfNoTests=false -Djacoco.skip=true
 * </pre>
 * Stop: create the file {@code ${java.io.tmpdir}/keeper-ops-console.stop}.
 *
 * <p>Test data (on top of apptest.sql), all in dc {@code jq}, cluster {@code cluster1}:
 * <ul>
 *     <li>BU 42: shard1 → TFS KC 106 (127.0.0.1:6000) + BM KC 100 (6001), BM KC 101 (6002)</li>
 *     <li>BU 43: shard2 → TFS KC 120 (7000) + BM KC 102 (7001)</li>
 * Both are in IDC jq, so one switchBM for [42, 43] calls {@code /api/dcmeta/reload} on jq once.
 * </ul>
 * MetaServer of {@code jq} is http://127.0.0.1:9747, see {@link KeeperOpsFakeMetaServer}.
 *
 * <p>Network-fault runs (see {@link NetChaosProxy}): {@code -Dkeeperops.metaservers=<json>} routes console to
 * MetaServer through the proxy; {@code -Dkeeperops.db=mysql} (real MySQL, driver read timeout) or
 * {@code -Dkeeperops.db.proxy.port} (in-memory H2 over TCP) routes console to DB through it.
 */
public class KeeperOpsLocalConsoleTest extends AppTest {

    public static final File STOP_FILE = new File(System.getProperty("java.io.tmpdir"), "keeper-ops-console.stop");

    static final String META_SERVERS = "{ \"jq\" : \"http://127.0.0.1:9747\", \"oy\" : \"http://127.0.0.1:9748\" }";

    /** Override for {@link #META_SERVERS}, e.g. to route console -> MetaServer through {@link NetChaosProxy}. */
    static final String KEY_META_SERVERS = "keeperops.metaservers";

    /**
     * Route console -> DB through {@link NetChaosProxy}: set to the proxy's listen port (e.g. 19123).
     * The DB stays the in-memory H2 of this JVM, but is served by an H2 TCP server and the DAL connects to it
     * over TCP via the proxy, so the link can be cut. Unset: plain in-memory access, as before.
     */
    static final String KEY_DB_PROXY_PORT = "keeperops.db.proxy.port";
    /** Port of the H2 TCP server the proxy forwards to (default 9123). */
    static final String KEY_H2_TCP_PORT = "keeperops.h2.tcp.port";
    /** unidal DAL loads {@code datasources.xml} from this directory (env or system property) before the classpath. */
    static final String KEY_DAL_HOME = "FXXPIPE_HOME";

    private static Server h2TcpServer;

    /**
     * {@code -Dkeeperops.db=mysql}: use a real MySQL (e.g. {@code docker run mysql:8.0}) instead of in-memory H2,
     * by default through {@link NetChaosProxy} on 19306, with the driver's own read timeout ({@code socketTimeout}).
     * That is how production fails when the DB link is cut, which H2 cannot reproduce (no client read timeout).
     * Tables and data are rebuilt on every start ({@code reset.mysql=true}).
     */
    static final String KEY_DB = "keeperops.db";
    static final String KEY_DB_HOST = "keeperops.db.host";
    static final String KEY_DB_PORT = "keeperops.db.port";
    static final String KEY_DB_USER = "keeperops.db.user";
    static final String KEY_DB_PASSWORD = "keeperops.db.password";
    static final String KEY_DB_NAME = "keeperops.db.name";
    static final String KEY_DB_SOCKET_TIMEOUT = "keeperops.db.socket.timeout.milli";

    /** Runs before the DB setup of the base class (its @Before), which is the first DAL access. */
    @BeforeClass
    public static void routeDbThroughProxy() throws Exception {
        String proxyPort = System.getProperty(KEY_DB_PROXY_PORT);
        boolean mysql = "mysql".equalsIgnoreCase(System.getProperty(KEY_DB, "").trim());
        if (mysql && proxyPort != null && !proxyPort.trim().isEmpty()) {
            throw new IllegalArgumentException("-D" + KEY_DB + "=mysql and -D" + KEY_DB_PROXY_PORT
                    + " are exclusive; for MySQL through the proxy use -D" + KEY_DB_PORT + "=<proxy port>");
        }
        if (mysql) {
            useMysql();
            return;
        }
        if (proxyPort == null || proxyPort.trim().isEmpty()) {
            return;
        }
        String h2Port = System.getProperty(KEY_H2_TCP_PORT, "9123");
        h2TcpServer = Server.createTcpServer("-tcpPort", h2Port).start();

        String url = "jdbc:h2:tcp://127.0.0.1:" + proxyPort.trim() + "/mem:fxxpipe;DB_CLOSE_DELAY=-1;MV_STORE=FALSE";
        writeDataSources("org.h2.Driver", url, "sa", "");
        System.out.println("[KeeperOpsLocalConsole] DB via proxy: " + url + " -> H2 tcp " + h2Port);
    }

    private static void useMysql() throws IOException {
        String host = System.getProperty(KEY_DB_HOST, "127.0.0.1");
        String port = System.getProperty(KEY_DB_PORT, "19306");
        String name = System.getProperty(KEY_DB_NAME, "fxxpipedb");
        String socketTimeout = System.getProperty(KEY_DB_SOCKET_TIMEOUT, "10000");
        // timeouts go in the URL: Connector/J always reads them there, whatever the pool does with connectionProperties
        String url = "jdbc:mysql://" + host + ":" + port + "/" + name
                + "?useSSL=false&allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=UTF-8"
                + "&connectTimeout=3000&socketTimeout=" + socketTimeout;
        writeDataSources("com.mysql.cj.jdbc.Driver", url,
                System.getProperty(KEY_DB_USER, "root"), System.getProperty(KEY_DB_PASSWORD, "root"));
        // MyBatis uses Spring's own datasource (application.properties: in-memory H2); point it at the same MySQL,
        // otherwise half of the queries (e.g. AZ_GROUP_CLUSTER_TBL in getDcMeta) hit an empty H2
        System.setProperty("spring.datasource.driver-class-name", "com.mysql.cj.jdbc.Driver");
        System.setProperty("spring.datasource.url", url);
        System.setProperty("spring.datasource.username", System.getProperty(KEY_DB_USER, "root"));
        System.setProperty("spring.datasource.password", System.getProperty(KEY_DB_PASSWORD, "root"));
        // AbstractConsoleDbTest rebuilds schema + base data on a non-H2 driver only with this flag
        System.setProperty("reset.mysql", "true");
        System.out.println("[KeeperOpsLocalConsole] DB MySQL: " + url);
    }

    /** Write a {@code datasources.xml} for data source {@code fxxpipe} and point the DAL at it. */
    private static void writeDataSources(String driver, String url, String user, String password) throws IOException {
        File home = new File(System.getProperty("java.io.tmpdir"), "keeperops-db-proxy");
        if (!home.isDirectory() && !home.mkdirs()) {
            throw new IOException("cannot create " + home);
        }
        String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
                + "<data-sources>\n"
                + "   <data-source id=\"fxxpipe\" type=\"xpipe\">\n"
                + "      <maximum-pool-size>100</maximum-pool-size>\n"
                + "      <connection-timeout>1s</connection-timeout>\n"
                + "      <idle-timeout>1m</idle-timeout>\n"
                + "      <statement-cache-size>1000</statement-cache-size>\n"
                + "      <properties>\n"
                + "         <driver>" + driver + "</driver>\n"
                + "         <url><![CDATA[" + url + "]]></url>\n"
                + "         <user>" + user + "</user>\n"
                + "         <password><![CDATA[" + password + "]]></password>\n"
                + "         <connectionProperties></connectionProperties>\n"
                + "      </properties>\n"
                + "   </data-source>\n"
                + "</data-sources>\n";
        Files.write(new File(home, "datasources.xml").toPath(), xml.getBytes(StandardCharsets.UTF_8));
        System.setProperty(KEY_DAL_HOME, home.getAbsolutePath());
        System.out.println("[KeeperOpsLocalConsole] datasources " + new File(home, "datasources.xml").getAbsolutePath());
    }

    /**
     * MySQL mode: MySQL schema, but the H2 base data. {@code sql/mysql/xpipedemodbinitdata.sql} lacks the AZ group and
     * sentinel rows the H2 data has (getDcMeta then fails on a null AZ group); the H2 inserts are plain SQL.
     */
    @Override
    protected void setUpTestDataSource() throws ComponentLookupException, SQLException, IOException, TimeoutException {
        if (!"mysql".equalsIgnoreCase(System.getProperty(KEY_DB, "").trim())) {
            super.setUpTestDataSource();
            return;
        }
        logger.info("[KeeperOpsLocalConsole] MySQL schema + H2 base data");
        executeSqlScript(FileUtils.readFileAsString(MYSQL_TABLE_STRUCTURE));
        executeSqlScript(FileUtils.readFileAsString(TABLE_DATA));
        executeSqlScript(prepareDatas());
    }

    /**
     * AppTest sets the "metaservers" system property, but dc.properties (DataCenterConfigBean) wins over it,
     * so the fake MetaServer address has to be written into that config directly.
     */
    @Before
    public void injectLocalMetaServers() throws Exception {
        Object config = ConfigProvider.DEFAULT.getOrCreateConfig(ConfigProvider.DATA_CENTER_CONFIG_NAME);
        Field field = config.getClass().getDeclaredField("properties");
        field.setAccessible(true);
        String metaServers = System.getProperty(KEY_META_SERVERS, META_SERVERS);
        ((Properties) field.get(config)).setProperty("metaservers", metaServers);
        logger.info("[KeeperOpsLocalConsole] metaservers={}", metaServers);
    }

    /** Surefire closes stdin, so AppTest's "press any key" returns at once; block until the stop file exists. */
    @Override
    @After
    public void afterAppTest() throws IOException {
        STOP_FILE.delete();
        logger.info("[KeeperOpsLocalConsole] running, create {} to stop", STOP_FILE.getAbsolutePath());
        while (!STOP_FILE.exists()) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        STOP_FILE.delete();
    }

    @Override
    protected String prepareDatas() throws IOException {
        return super.prepareDatas() + "\n"
                // BU 42 / jq/cluster1/shard1: 1 TFS + 2 BM
                + "update REDIS_TBL set keepercontainer_id=106 where id=1;\n"
                + "update REDIS_TBL set keepercontainer_id=100 where id=2;\n"
                + "insert into REDIS_TBL (id,run_id,dc_cluster_shard_id,redis_ip,redis_port,redis_role,master,redis_master,keepercontainer_id) "
                + "values (9001,'ffffffffffffffffffffffffffffffffffffffff',1,'127.0.0.1',6002,'keeper',0,0,101);\n"
                // BU 43 / jq/cluster1/shard2: 1 TFS + 1 BM
                + "insert into LOGICAL_BU_TBL (id, name, tfs_fs_id, active, description) values (43,'test-bu-43','tfs-fs-43',1,'keeper-ops local: blocked');\n"
                + "insert into KEEPERCONTAINER_TBL(keepercontainer_id,keepercontainer_dc,keepercontainer_ip,keepercontainer_port,keepercontainer_active,keepercontainer_org_id,keepercontainer_disk_type,logical_bu_id) "
                + "values (120,1,'127.0.10.20',8080,1,1,'TFS_1',43);\n"
                + "update REDIS_TBL set keepercontainer_id=120 where id=10;\n"
                + "update REDIS_TBL set keepercontainer_id=102 where id=11;\n";
    }
}
