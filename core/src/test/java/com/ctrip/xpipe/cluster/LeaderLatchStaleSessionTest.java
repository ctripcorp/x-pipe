package com.ctrip.xpipe.cluster;

import com.ctrip.xpipe.AbstractTest;
import com.ctrip.xpipe.zk.ZkTestServer;
import com.ctrip.xpipe.zk.impl.DefaultZkConfig;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.leader.LeaderLatch;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Curator 5.9 LeaderLatch when the client switches to a new session while the server still keeps the old one
 * (client-side expiration): the old node is still listed when the latch re-checks after RECONNECTED.
 */
public class LeaderLatchStaleSessionTest extends AbstractTest {

    private ZkTestServer zkTestServer;
    private String connect;
    private final List<CuratorFramework> clients = new ArrayList<>();
    private final List<LeaderLatch> latches = new ArrayList<>();
    private ZooKeeper oldSessionKeeper;

    @Before
    public void before() {
        zkTestServer = startRandomZk();
        connect = "localhost:" + zkTestServer.getZkPort();
    }

    @After
    public void after() throws Exception {
        for (LeaderLatch latch : latches) {
            if (latch.getState() == LeaderLatch.State.STARTED) {
                latch.close();
            }
        }
        clients.forEach(CuratorFramework::close);
        if (oldSessionKeeper != null) {
            oldSessionKeeper.close();
        }
    }

    /** Not first: the stale node is taken as ours, no reset; once the old session ends the latch has no node. */
    @Test
    public void testNonLeaderLosesNodeForGood() throws Exception {
        String path = "/" + getTestName();
        LeaderLatch first = start(newClient(), path, "first");
        waitConditionUntilTimeOut(first::hasLeadership);

        CuratorFramework client = newClient();
        LeaderLatch second = start(client, path, "second");
        waitConditionUntilTimeOut(() -> second.getOurPath() != null);
        String oldPath = second.getOurPath();

        switchToNewSessionKeepingOld(client);

        // re-checked in the new session: old node still listed, not first -> no reset, still points to it
        sleep(1000);
        Assert.assertEquals(oldPath, second.getOurPath());
        Assert.assertNotNull(client.checkExists().forPath(oldPath));

        // the old session ends on the server: its node is gone
        oldSessionKeeper.close();
        oldSessionKeeper = null;
        waitConditionUntilTimeOut(() -> exists(client, oldPath) == null);

        // nobody notices: no node of "second" any more, the latch still points to the deleted path
        sleep(5000);
        Assert.assertEquals(LeaderLatch.State.STARTED, second.getState());
        Assert.assertEquals(oldPath, second.getOurPath());
        Assert.assertEquals(1, client.getChildren().forPath(path).size());
        logger.info("[testNonLeaderLosesNodeForGood] children={}", client.getChildren().forPath(path));
    }

    /**
     * DefaultLeaderElector in the same situation, once it published data: the lost session is followed by a
     * re-elect, so the participant gets a node of the new session, behind the others, with the latest data.
     */
    @Test
    public void testElectorReElectsAfterStaleSession() throws Exception {
        String path = "/" + getTestName();
        LeaderLatch first = start(newClient(), path, "first");
        waitConditionUntilTimeOut(first::hasLeadership);

        CuratorFramework client = newClient();
        java.util.concurrent.atomic.AtomicReference<String> id = new java.util.concurrent.atomic.AtomicReference<>("v1");
        DefaultLeaderElector elector = new DefaultLeaderElector(() -> new ElectContext(path, id.get()), client);
        elector.initialize();
        elector.start();
        try {
            waitConditionUntilTimeOut(() -> childCount(client, path) == 2);
            id.set("v2");
            Assert.assertTrue(elector.publishElectionData());
            String oldPath = secondChild(client, path);

            // not published: the re-registration reads the current context
            id.set("v3");
            switchToNewSessionKeepingOld(client);

            // re-elected under the new session, old session still alive: its node was removed by the close
            waitConditionUntilTimeOut(() -> {
                try {
                    String now = secondChild(client, path);
                    Stat stat = exists(client, now);
                    return !now.equals(oldPath) && stat != null && ownedByCurrentSession(client, stat)
                            && "v3".equals(read(client, now)) && childCount(client, path) == 2;
                } catch (Exception e) {
                    return false;
                }
            });

            oldSessionKeeper.close();
            oldSessionKeeper = null;
            sleep(2000);
            Assert.assertEquals(2, childCount(client, path));
            Assert.assertEquals("v3", read(client, secondChild(client, path)));
        } finally {
            elector.stop();
            elector.dispose();
        }
    }

    /** Applier-like (never publishes), same situation: still re-registered under the new session, behind the others. */
    @Test
    public void testElectorWithoutPublishKeepsNode() throws Exception {
        String path = "/" + getTestName();
        LeaderLatch first = start(newClient(), path, "first");
        waitConditionUntilTimeOut(first::hasLeadership);

        CuratorFramework client = newClient();
        DefaultLeaderElector elector = new DefaultLeaderElector(new ElectContext(path, "applier"), client);
        elector.initialize();
        elector.start();
        try {
            waitConditionUntilTimeOut(() -> childCount(client, path) == 2);
            String oldPath = secondChild(client, path);

            switchToNewSessionKeepingOld(client);
            oldSessionKeeper.close();
            oldSessionKeeper = null;

            waitConditionUntilTimeOut(() -> {
                try {
                    String now = secondChild(client, path);
                    Stat stat = exists(client, now);
                    return !now.equals(oldPath) && stat != null && ownedByCurrentSession(client, stat)
                            && "applier".equals(read(client, now));
                } catch (Exception e) {
                    return false;
                }
            });
            sleep(2000);
            Assert.assertEquals(2, childCount(client, path));
        } finally {
            elector.stop();
            elector.dispose();
        }
    }

    /** Node removed by hand: noticed through the watch on our own node, re-created behind the others. */
    @Test
    public void testElectorNodeDeletedIsRecreated() throws Exception {
        String path = "/" + getTestName();
        LeaderLatch first = start(newClient(), path, "first");
        waitConditionUntilTimeOut(first::hasLeadership);

        CuratorFramework client = newClient();
        DefaultLeaderElector elector = new DefaultLeaderElector(new ElectContext(path, "second"), client);
        elector.initialize();
        elector.start();
        try {
            waitConditionUntilTimeOut(() -> childCount(client, path) == 2);
            String oldPath = secondChild(client, path);

            newClient().delete().forPath(oldPath);

            waitConditionUntilTimeOut(() -> {
                try {
                    String now = secondChild(client, path);
                    Stat stat = exists(client, now);
                    return !now.equals(oldPath) && stat != null && ownedByCurrentSession(client, stat)
                            && "second".equals(read(client, now));
                } catch (Exception e) {
                    return false;
                }
            });
            Assert.assertEquals(2, childCount(client, path));
        } finally {
            elector.stop();
            elector.dispose();
        }
    }

    private static int childCount(CuratorFramework client, String path) {
        try {
            return client.getChildren().forPath(path).size();
        } catch (Exception e) {
            return -1;
        }
    }

    private static String secondChild(CuratorFramework client, String path) throws Exception {
        List<String> sorted = org.apache.curator.framework.recipes.locks.LockInternals.getSortedChildren("latch-",
                org.apache.curator.framework.recipes.locks.StandardLockInternalsDriver::standardFixForSorting,
                client.getChildren().forPath(path));
        return path + "/" + sorted.get(1);
    }

    private static String read(CuratorFramework client, String path) {
        try {
            return new String(client.getData().forPath(path), java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }

    /** Control: as first, the owner check finds the node is not of this session and resets. */
    @Test
    public void testLeaderResets() throws Exception {
        String path = "/" + getTestName();
        CuratorFramework client = newClient();
        LeaderLatch only = start(client, path, "only");
        waitConditionUntilTimeOut(only::hasLeadership);
        String oldPath = only.getOurPath();

        switchToNewSessionKeepingOld(client);

        waitConditionUntilTimeOut(() -> {
            String now = only.getOurPath();
            Stat stat = now == null ? null : exists(client, now);
            return stat != null && !now.equals(oldPath) && ownedByCurrentSession(client, stat);
        });
    }

    /**
     * Keep the client's current session alive from a second handle, then make the client expire it locally:
     * Curator opens a new session and posts RECONNECTED, while the server still has the old one.
     */
    private void switchToNewSessionKeepingOld(CuratorFramework client) throws Exception {
        ZooKeeper zk = client.getZookeeperClient().getZooKeeper();
        long oldSession = zk.getSessionId();
        CountDownLatch attached = new CountDownLatch(1);
        oldSessionKeeper = new ZooKeeper(connect, 5000, event -> {
            if (event.getState() == org.apache.zookeeper.Watcher.Event.KeeperState.SyncConnected) {
                attached.countDown();
            }
        }, oldSession, zk.getSessionPasswd());
        Assert.assertTrue(attached.await(10, TimeUnit.SECONDS));

        CountDownLatch reconnected = new CountDownLatch(1);
        client.getConnectionStateListenable().addListener((c, state) -> {
            if (state == ConnectionState.RECONNECTED) {
                reconnected.countDown();
            }
        });
        zk.getTestable().injectSessionExpiration();
        Assert.assertTrue(reconnected.await(20, TimeUnit.SECONDS));
        long newSession = client.getZookeeperClient().getZooKeeper().getSessionId();
        Assert.assertNotEquals(oldSession, newSession);
        logger.info("[switchToNewSessionKeepingOld] old={}, new={}", Long.toHexString(oldSession), Long.toHexString(newSession));
    }

    private LeaderLatch start(CuratorFramework client, String path, String id) throws Exception {
        LeaderLatch latch = new LeaderLatch(client, path, id);
        latches.add(latch);
        latch.start();
        return latch;
    }

    private CuratorFramework newClient() throws Exception {
        CuratorFramework client = new DefaultZkConfig(connect).create();
        clients.add(client);
        return client;
    }

    private static Stat exists(CuratorFramework client, String path) {
        try {
            return client.checkExists().forPath(path);
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean ownedByCurrentSession(CuratorFramework client, Stat stat) {
        try {
            return stat.getEphemeralOwner() == client.getZookeeperClient().getZooKeeper().getSessionId();
        } catch (Exception e) {
            return false;
        }
    }
}
