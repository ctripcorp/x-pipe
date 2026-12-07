package com.ctrip.xpipe.cluster;

import com.ctrip.xpipe.AbstractTest;
import com.ctrip.xpipe.zk.ZkTestServer;
import com.ctrip.xpipe.zk.impl.DefaultZkConfig;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.test.KillSession;
import org.apache.curator.test.TestingServer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class MutableLeaderLatchTest extends AbstractTest {

    private ZkTestServer zkTestServer;
    private final List<CuratorFramework> clients = new ArrayList<>();
    private final List<MutableLeaderLatch> latches = new ArrayList<>();
    private String path;

    @Before
    public void beforeMutableLeaderLatchTest() throws Exception {
        zkTestServer = startRandomZk();
        path = "/" + getTestName();
    }

    @After
    public void afterMutableLeaderLatchTest() {
        latches.forEach(MutableLeaderLatch::close);
        clients.forEach(CuratorFramework::close);
    }

    @Test
    public void testNodeLayoutCompatibleWithLeaderLatch() throws Exception {
        CuratorFramework client = newClient();
        MutableLeaderLatch latch = start(client, new AtomicReference<>("a"));
        waitConditionUntilTimeOut(latch::hasLeadership);
        String child = latch.getOurPath().substring(path.length() + 1);
        Assert.assertTrue(child, child.startsWith("_c_") && child.contains("-latch-"));
        Assert.assertEquals("a", read(client, latch.getOurPath()));
    }

    /** One write per changed value, none when unchanged; same node. */
    @Test
    public void testRefreshInPlaceWritesOnce() throws Exception {
        CuratorFramework client = newClient();
        AtomicReference<String> data = new AtomicReference<>("a");
        MutableLeaderLatch latch = start(client, data);
        waitConditionUntilTimeOut(latch::hasLeadership);
        String before = latch.getOurPath();
        int version = client.checkExists().forPath(before).getVersion();

        data.set("b");
        Assert.assertTrue(latch.refreshData(3000));
        Assert.assertEquals(before, latch.getOurPath());
        Assert.assertEquals("b", read(client, before));
        Assert.assertEquals(version + 1, client.checkExists().forPath(before).getVersion());

        Assert.assertTrue(latch.refreshData(3000));
        sleep(200);
        Assert.assertEquals(version + 1, client.checkExists().forPath(before).getVersion());
    }

    /** Writes are serialized: the last value wins whatever the completion order. */
    @Test
    public void testManyRefreshesEndWithLast() throws Exception {
        CuratorFramework client = newClient();
        AtomicReference<String> data = new AtomicReference<>("v0");
        MutableLeaderLatch latch = start(client, data);
        waitConditionUntilTimeOut(latch::hasLeadership);
        for (int i = 1; i <= 50; i++) {
            data.set("v" + i);
            latch.refreshData(0);
        }
        Assert.assertTrue(latch.refreshData(3000));
        Assert.assertEquals("v50", read(client, latch.getOurPath()));
    }

    /** Session loss: re-created behind the others, from the supplier's current value. */
    @Test
    public void testSessionLossRequeuesWithCurrentData() throws Exception {
        MutableLeaderLatch other = start(newClient(), new AtomicReference<>("other"));
        waitConditionUntilTimeOut(other::hasLeadership);
        CuratorFramework client = newClient();
        AtomicReference<String> data = new AtomicReference<>("a");
        MutableLeaderLatch latch = start(client, data);
        waitConditionUntilTimeOut(() -> latch.getOurPath() != null);
        other.close();
        waitConditionUntilTimeOut(latch::hasLeadership);
        MutableLeaderLatch third = start(newClient(), new AtomicReference<>("third"));
        waitConditionUntilTimeOut(() -> third.getOurPath() != null);
        String oldPath = latch.getOurPath();

        data.set("b");   // not refreshed: the re-create reads it
        KillSession.kill(client.getZookeeperClient().getZooKeeper(), "localhost:" + zkTestServer.getZkPort());

        waitConditionUntilTimeOut(() -> {
            String now = latch.getOurPath();
            return now != null && !now.equals(oldPath) && "b".equals(read(client, now));
        });
        waitConditionUntilTimeOut(third::hasLeadership);
        Assert.assertFalse(latch.hasLeadership());
        Assert.assertEquals(2, client.getChildren().forPath(path).size());
    }

    /** A non-leader whose node is deleted re-creates it (behind the others) instead of staying without one. */
    @Test
    public void testNonLeaderNodeDeletedIsRecreated() throws Exception {
        MutableLeaderLatch first = start(newClient(), new AtomicReference<>("a"));
        waitConditionUntilTimeOut(first::hasLeadership);
        CuratorFramework client = newClient();
        MutableLeaderLatch second = start(client, new AtomicReference<>("b"));
        waitConditionUntilTimeOut(() -> second.getOurPath() != null);
        String oldPath = second.getOurPath();

        newClient().delete().forPath(oldPath);

        waitConditionUntilTimeOut(() -> {
            String now = second.getOurPath();
            return now != null && !now.equals(oldPath) && "b".equals(read(client, now));
        });
        Assert.assertEquals(2, client.getChildren().forPath(path).size());
        Assert.assertTrue(first.hasLeadership());
    }

    /** A leader whose node is deleted does not keep claiming leadership: it re-creates and leads again. */
    @Test
    public void testLeaderNodeDeletedIsRecreated() throws Exception {
        CuratorFramework client = newClient();
        MutableLeaderLatch latch = start(client, new AtomicReference<>("a"));
        waitConditionUntilTimeOut(latch::hasLeadership);
        String oldPath = latch.getOurPath();

        newClient().delete().forPath(oldPath);

        waitConditionUntilTimeOut(() -> {
            String now = latch.getOurPath();
            return now != null && !now.equals(oldPath) && latch.hasLeadership() && latch.checkLeadership();
        });
    }

    /** Short disconnect, same session (server restarted within the session timeout): no write, data kept. */
    @Test
    public void testSameSessionReconnectWritesNothing() throws Exception {
        try (TestingServer server = new TestingServer(true)) {
            CuratorFramework client = new DefaultZkConfig(server.getConnectString()).create();
            clients.add(client);
            AtomicReference<String> data = new AtomicReference<>("v1");
            MutableLeaderLatch latch = start(client, data);
            waitConditionUntilTimeOut(latch::hasLeadership);
            data.set("v2");
            Assert.assertTrue(latch.refreshData(3000));
            String ourPath = latch.getOurPath();
            int version = client.checkExists().forPath(ourPath).getVersion();
            long session = client.getZookeeperClient().getZooKeeper().getSessionId();

            CountDownLatch reconnected = new CountDownLatch(1);
            client.getConnectionStateListenable().addListener((c, s) -> {
                if (s == ConnectionState.RECONNECTED) {
                    reconnected.countDown();
                }
            });
            server.restart();
            Assert.assertTrue(reconnected.await(20, TimeUnit.SECONDS));
            Assert.assertEquals(session, client.getZookeeperClient().getZooKeeper().getSessionId());

            waitConditionUntilTimeOut(latch::hasLeadership);
            sleep(1000);
            Assert.assertEquals(ourPath, latch.getOurPath());
            Assert.assertEquals("v2", read(client, ourPath));
            Assert.assertEquals(version, client.checkExists().forPath(ourPath).getVersion());
            latch.close();
        }
    }

    @Test
    public void testCheckLeadershipOnlyFirst() throws Exception {
        MutableLeaderLatch first = start(newClient(), new AtomicReference<>("a"));
        waitConditionUntilTimeOut(first::hasLeadership);
        MutableLeaderLatch second = start(newClient(), new AtomicReference<>("b"));
        waitConditionUntilTimeOut(() -> second.getOurPath() != null);

        Assert.assertTrue(first.checkLeadership());
        Assert.assertFalse(second.checkLeadership());
        Assert.assertFalse(second.hasLeadership());

        first.close();
        waitConditionUntilTimeOut(() -> second.hasLeadership() && second.checkLeadership());
        Assert.assertFalse(first.hasLeadership());
        Assert.assertFalse(first.checkLeadership());
    }

    @Test
    public void testClosedLatchRejectsRefresh() throws Exception {
        AtomicReference<String> data = new AtomicReference<>("a");
        MutableLeaderLatch latch = start(newClient(), data);
        waitConditionUntilTimeOut(latch::hasLeadership);
        latch.close();
        data.set("b");
        Assert.assertFalse(latch.refreshData(1000));
        Assert.assertNull(latch.getOurPath());
    }

    private MutableLeaderLatch start(CuratorFramework client, AtomicReference<String> data) {
        MutableLeaderLatch latch = new MutableLeaderLatch(client, path, () -> bytes(data.get()));
        latches.add(latch);
        latch.start();
        return latch;
    }

    private CuratorFramework newClient() throws Exception {
        CuratorFramework client = new DefaultZkConfig("localhost:" + zkTestServer.getZkPort()).create();
        clients.add(client);
        return client;
    }

    private static String read(CuratorFramework client, String nodePath) {
        try {
            return new String(client.getData().forPath(nodePath), StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
