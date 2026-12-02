package com.ctrip.xpipe.redis.keeper.container;

import com.ctrip.xpipe.AbstractTest;
import com.ctrip.xpipe.api.cluster.LeaderElectorManager;
import com.ctrip.xpipe.api.lifecycle.ComponentRegistry;
import com.ctrip.xpipe.api.lifecycle.LifecycleState;
import com.ctrip.xpipe.redis.core.entity.KeeperMeta;
import com.ctrip.xpipe.redis.core.entity.KeeperTransMeta;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import com.ctrip.xpipe.redis.core.meta.HealthState;
import com.ctrip.xpipe.redis.core.meta.KeeperState;
import com.ctrip.xpipe.redis.core.store.ClusterId;
import com.ctrip.xpipe.redis.core.store.ReplId;
import com.ctrip.xpipe.redis.core.store.ShardId;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServerState;
import com.ctrip.xpipe.redis.keeper.config.DefaultKeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.KeeperContainerConfig;
import com.ctrip.xpipe.redis.keeper.exception.RedisKeeperRuntimeException;
import com.ctrip.xpipe.redis.keeper.health.TfsHealthChecker;
import com.ctrip.xpipe.redis.keeper.storage.AsyncFileSystem;
import com.ctrip.xpipe.redis.keeper.monitor.KeepersMonitorManager;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.*;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class KeeperContainerServiceTest extends AbstractTest {

    private KeeperConfig keeperConfig = new DefaultKeeperConfig();

	@Mock
    private LeaderElectorManager leaderElectorManager;
    @Mock
    private KeeperContainerConfig keeperContainerConfig;
    @Mock
    private ComponentRegistry componentRegistry;
    @Mock
    private KeepersMonitorManager keepersMonitorManager;
    @Mock
    private ContainerResourceManager containerResourceManager;
    @Mock
    private RedisKeeperServer redisKeeperServer;
    
    private KeeperContainerService keeperContainerService;
    private ClusterId someClusterId;
    private ShardId someShardId;
    private ReplId someReplId;
    private int somePort;
    private KeeperTransMeta someKeeperTransMeta;
    private KeeperMeta someKeeperMeta;

    @Before
    public void setUp() throws Exception {
        keeperContainerService = new KeeperContainerService();

        ReflectionTestUtils.setField(keeperContainerService, "leaderElectorManager", leaderElectorManager);
        ReflectionTestUtils.setField(keeperContainerService, "leaderElectorManager", leaderElectorManager);
        ReflectionTestUtils.setField(keeperContainerService, "keeperContainerConfig", keeperContainerConfig);
        ReflectionTestUtils.setField(keeperContainerService, "keeperConfig", keeperConfig);
        ReflectionTestUtils.setField(keeperContainerService, "keepersMonitorManager", keepersMonitorManager);
        ReflectionTestUtils.setField(keeperContainerService, "containerResourceManager", containerResourceManager);

        someClusterId = ClusterId.from(randomLong());
        someShardId = ShardId.from(randomLong());
        someReplId = ReplId.from(randomLong());
        somePort = 6789;

        someKeeperMeta = new KeeperMeta();
        someKeeperMeta.setPort(somePort);
        someKeeperTransMeta = new KeeperTransMeta();
        someKeeperTransMeta.setReplId(someReplId.id());
        someKeeperTransMeta.setKeeperMeta(someKeeperMeta);

        when(keeperContainerConfig.getReplicationStoreDir()).thenReturn(System.getProperty("user.dir"));
        when(keeperContainerConfig.isTfsMode()).thenReturn(false);
        when(keeperContainerConfig.keeperLeaderResetMinInterval()).thenReturn(10);
        when(containerResourceManager.isPortFree(anyInt())).thenReturn(true);
        when(containerResourceManager.applyPort(anyInt())).thenReturn(true);
        when(containerResourceManager.getAsyncFileSystem()).thenReturn(mock(AsyncFileSystem.class));

        ReflectionTestUtils.setField(ComponentRegistryHolder.class, "componentRegistry", componentRegistry);
    }

    @Test
    public void testAddKeeper() throws Exception {
        RedisKeeperServer redisKeeperServer = keeperContainerService.add(someKeeperTransMeta);

        verify(componentRegistry, times(1)).add(redisKeeperServer);
        assertEquals(someReplId, redisKeeperServer.getReplId());
        assertEquals(somePort, redisKeeperServer.getListeningPort());
    }

    @Test(expected = RedisKeeperRuntimeException.class)
    public void testAddKeeperWithSameClusterAndShardMultipleTimes() throws Exception {
        keeperContainerService.add(someKeeperTransMeta);
        keeperContainerService.add(someKeeperTransMeta);
    }

    @Test(expected = RedisKeeperRuntimeException.class)
    public void testAddKeeperWithSamePortMultipleTimes() throws Exception {
        KeeperMeta anotherKeeperMeta = new KeeperMeta();
        anotherKeeperMeta.setPort(somePort);
        KeeperTransMeta anotherKeeperTransMeta = new KeeperTransMeta();
        anotherKeeperTransMeta.setKeeperMeta(anotherKeeperMeta);
        anotherKeeperTransMeta.setClusterDbId(someClusterId.id());

        keeperContainerService.add(someKeeperTransMeta);
        when(containerResourceManager.applyPort(somePort)).thenReturn(false);
        keeperContainerService.add(anotherKeeperTransMeta);
    }

    @Test
    public void testAddKeeperWithError() throws Exception {
        Exception someException = new Exception("some error happened");
        when(componentRegistry.add(any(RedisKeeperServer.class))).thenThrow(someException);

        Exception cause = null;
        try {
            keeperContainerService.add(someKeeperTransMeta);
        } catch (RedisKeeperRuntimeException ex) {
            cause = (Exception) ex.getCause();
        }

        assertEquals(someException, cause);
    }

    @Test
    public void testReplicationStoreDirNormalModeContainsPortLayer() {
        when(keeperContainerConfig.isTfsMode()).thenReturn(false);
        String storeDir = System.getProperty("user.dir") + "/rsd/";
        when(keeperContainerConfig.getReplicationStoreDir()).thenReturn(storeDir);

        File baseDir = ReflectionTestUtils.invokeMethod(keeperContainerService, "getReplicationStoreDir", someKeeperMeta);
        String fullStorePath = new File(baseDir, someReplId.toString()).getPath();

        assertTrue(fullStorePath.contains("replication_store_" + somePort + File.separator + "repl_"));
        assertTrue(fullStorePath.endsWith(someReplId.toString()));
    }

    @Test
    public void testReplicationStoreDirTfsModeDropsPortLayer() {
        when(keeperContainerConfig.isTfsMode()).thenReturn(true);
        String storeDir = System.getProperty("user.dir") + "/rsd/";
        when(keeperContainerConfig.getReplicationStoreDir()).thenReturn(storeDir);

        File baseDir = ReflectionTestUtils.invokeMethod(keeperContainerService, "getReplicationStoreDir", someKeeperMeta);
        String fullStorePath = new File(baseDir, someReplId.toString()).getPath();

        assertFalse(fullStorePath.contains("replication_store_"));
        assertEquals(new File(storeDir.trim().replaceAll("/+$", ""), someReplId.toString()).getPath(), fullStorePath);
    }

    @Test
    public void testRemoveKeeperDestroys() throws Exception {
        keeperContainerService.setRedisKeeperServers(new HashMap<>(Collections.singletonMap(someReplId.toString(), redisKeeperServer)));

        keeperContainerService.remove(someReplId);

        verify(componentRegistry, times(1)).remove(redisKeeperServer);
        verify(redisKeeperServer, times(1)).destroy();
        verify(redisKeeperServer, times(1)).release(); // finally always hands the store back; idempotent after destroy
    }

    @Test
    public void testRemoveKeeperNotFoundIsNoop() throws Exception {
        keeperContainerService.remove(someReplId);

        verifyNoInteractions(redisKeeperServer);
    }

    @Test
    public void testReleaseKeeperDoesNotDestroy() throws Exception {
        keeperContainerService.setRedisKeeperServers(new HashMap<>(Collections.singletonMap(someReplId.toString(), redisKeeperServer)));

        keeperContainerService.release(someReplId);

        verify(componentRegistry, times(1)).remove(redisKeeperServer);
        verify(redisKeeperServer, times(1)).release();
        verify(redisKeeperServer, never()).destroy();
    }

    /** stop/dispose failed: the store / lease is still handed back, the keeper stays cached for a retry. */
    @Test
    public void testReleaseKeeperStopFailsStillReleasesAndKeepsCache() throws Exception {
        keeperContainerService.setRedisKeeperServers(new HashMap<>(Collections.singletonMap(someReplId.toString(), redisKeeperServer)));
        when(componentRegistry.remove(redisKeeperServer)).thenThrow(new IllegalStateException("stop failed"));

        try {
            keeperContainerService.release(someReplId);
            org.junit.Assert.fail("release failure must reach metaserver");
        } catch (RedisKeeperRuntimeException expected) {
            // ignore
        }
        verify(redisKeeperServer, times(1)).release();
        assertTrue(keeperContainerService.list().contains(redisKeeperServer));
    }

    /** remove whose stop/dispose failed never deletes the store, only hands it back; keeper stays cached. */
    @Test
    public void testRemoveKeeperStopFailsReleasesWithoutDestroy() throws Exception {
        keeperContainerService.setRedisKeeperServers(new HashMap<>(Collections.singletonMap(someReplId.toString(), redisKeeperServer)));
        when(componentRegistry.remove(redisKeeperServer)).thenThrow(new IllegalStateException("stop failed"));

        try {
            keeperContainerService.remove(someReplId);
            org.junit.Assert.fail("remove failure must reach metaserver");
        } catch (RedisKeeperRuntimeException expected) {
            // ignore
        }
        verify(redisKeeperServer, never()).destroy();
        verify(redisKeeperServer, times(1)).release();
        assertTrue(keeperContainerService.list().contains(redisKeeperServer));
    }

    @Test
    public void testReleaseKeeperNotFoundIsNoop() throws Exception {
        keeperContainerService.release(someReplId);

        verifyNoInteractions(redisKeeperServer);
    }

    /** The destroy-vs-release decision lives in RedisKeeperServer.destroy (see DefaultRedisKeeperServerDestroyTest). */
    @Test
    public void testRemoveTfsDelegatesToDestroy() throws Exception {
        keeperContainerService.setRedisKeeperServers(new HashMap<>(Collections.singletonMap(someReplId.toString(), redisKeeperServer)));
        when(redisKeeperServer.isTfsMode()).thenReturn(true);

        keeperContainerService.remove(someReplId);

        verify(componentRegistry, times(1)).remove(redisKeeperServer);
        verify(redisKeeperServer, times(1)).destroy();
        verify(redisKeeperServer, times(1)).release(); // finally always hands the store back; idempotent after destroy
    }

    @Test
    public void testContainerUnhealthy_ResetActiveKeeper() {
        keeperContainerService.setRedisKeeperServers(Collections.singletonMap("test", redisKeeperServer));
        RedisKeeperServerState state = mock(RedisKeeperServerState.class);
        when(redisKeeperServer.getRedisKeeperServerState()).thenReturn(state);

        // latch leader but BACKUP: MetaServer did not make it active, nothing to step down
        lenient().when(redisKeeperServer.isLeader()).thenReturn(true);
        when(state.keeperState()).thenReturn(KeeperState.BACKUP);
        when(redisKeeperServer.getLastElectionResetTime()).thenReturn(0L);
        keeperContainerService.update(HealthState.DOWN, null);
        verify(redisKeeperServer, never()).resetElection();

        // ACTIVE but not the first latch node (elected by priority/health): must step down
        lenient().when(redisKeeperServer.isLeader()).thenReturn(false);
        when(state.keeperState()).thenReturn(KeeperState.ACTIVE);
        when(redisKeeperServer.getLastElectionResetTime()).thenReturn(System.currentTimeMillis()/1000);
        keeperContainerService.update(HealthState.DOWN, null);
        verify(redisKeeperServer, never()).resetElection();

        when(redisKeeperServer.getLastElectionResetTime()).thenReturn(0L);
        keeperContainerService.update(HealthState.HEALTHY, null);
        verify(redisKeeperServer, never()).resetElection();

        keeperContainerService.update(HealthState.DOWN, null);
        verify(redisKeeperServer, times(1)).resetElection();
    }

    @Test
    public void testRecoverAllHealthStateReportsEachKeeper() {
        TfsHealthChecker checker = mock(TfsHealthChecker.class);
        ReflectionTestUtils.setField(keeperContainerService, "tfsHealthChecker", checker);
        LifecycleState started = mock(LifecycleState.class);
        when(started.isStarted()).thenReturn(true);
        RedisKeeperServer ok = mock(RedisKeeperServer.class);
        RedisKeeperServer rejected = mock(RedisKeeperServer.class);
        Map<String, RedisKeeperServer> servers = new LinkedHashMap<>();
        servers.put("repl_1", ok);
        servers.put("repl_2", rejected);
        for (RedisKeeperServer s : servers.values()) {
            when(s.getLifecycleState()).thenReturn(started);
            when(s.isTfsMode()).thenReturn(true);
        }
        when(ok.getReplId()).thenReturn(ReplId.from(1L));
        when(rejected.getReplId()).thenReturn(ReplId.from(2L));
        when(rejected.getCurrentKeeperMeta()).thenReturn(new KeeperMeta().setHealthState(HealthState.DOWN.name()));
        keeperContainerService.setRedisKeeperServers(servers);
        when(checker.recoverToHealthy(ok)).thenReturn(true);
        when(checker.recoverToHealthy(rejected)).thenReturn(false);
        when(checker.publishUnlimited()).thenReturn(false);

        Map<Long, String> results = keeperContainerService.recoverAllHealthState();

        assertEquals("OK", results.get(1L));
        assertTrue(results.get(2L), results.get(2L).contains("rejected in state DOWN"));
        verify(ok, never()).publishElectionData();
    }

    @Test
    public void testHealthSummaryCountsPublishedHealth() {
        Map<String, RedisKeeperServer> servers = new LinkedHashMap<>();
        String[] states = {null, "HEALTHY", "SICK", "RECOVERED_PENDING", "RECOVERED_PENDING", "legacy"};
        for (int i = 0; i < states.length; i++) {
            RedisKeeperServer s = mock(RedisKeeperServer.class);
            when(s.getCurrentKeeperMeta()).thenReturn(new KeeperMeta().setHealthState(states[i]));
            servers.put("repl_" + i, s);
        }
        servers.put("repl_no_meta", mock(RedisKeeperServer.class));
        keeperContainerService.setRedisKeeperServers(servers);

        KeeperContainerHealthSummary summary = keeperContainerService.healthSummary();

        assertEquals(7, summary.getKeeperCount());
        // null, HEALTHY, unknown value and missing meta count as healthy, like election
        assertEquals(4, summary.getHealthyKeeperCount());
        assertEquals(1, summary.getSickKeeperCount());
        assertEquals(2, summary.getPendingKeeperCount());
        assertEquals(0, summary.getDownKeeperCount());
        assertEquals(KeeperContainerHealthSummary.STATE_PENDING, summary.getState());

        RedisKeeperServer down = mock(RedisKeeperServer.class);
        when(down.getCurrentKeeperMeta()).thenReturn(new KeeperMeta().setHealthState(HealthState.DOWN.name()));
        servers.put("repl_down", down);
        assertEquals(KeeperContainerHealthSummary.STATE_DOWN, keeperContainerService.healthSummary().getState());

        keeperContainerService.setRedisKeeperServers(new LinkedHashMap<>());
        KeeperContainerHealthSummary empty = keeperContainerService.healthSummary();
        assertEquals(0, empty.getKeeperCount());
        assertEquals(KeeperContainerHealthSummary.STATE_HEALTHY, empty.getState());
    }
    @Test
    public void testRecoverTfsHealthPublishesHealthyStateImmediately() {
        ReplId replId = ReplId.from(1L);
        TfsHealthChecker checker = mock(TfsHealthChecker.class);
        LifecycleState lifecycleState = mock(LifecycleState.class);
        keeperContainerService.setRedisKeeperServers(Collections.singletonMap(replId.toString(), redisKeeperServer));
        ReflectionTestUtils.setField(keeperContainerService, "tfsHealthChecker", checker);
        when(redisKeeperServer.getLifecycleState()).thenReturn(lifecycleState);
        when(lifecycleState.isStarted()).thenReturn(true);
        when(redisKeeperServer.isTfsMode()).thenReturn(true);
        when(checker.recoverToHealthy(redisKeeperServer)).thenReturn(true);
        when(checker.publishUnlimited()).thenReturn(true);
        when(redisKeeperServer.publishElectionData()).thenReturn(true);

        keeperContainerService.recoverHealthState(replId);

        verify(checker).recoverToHealthy(redisKeeperServer);
        verify(checker).markPublishing(redisKeeperServer);
        verify(redisKeeperServer).publishElectionData();
        verify(checker).onElectionReset(replId.toString(), HealthState.HEALTHY);
        verify(redisKeeperServer, never()).resetElection();
    }

    /** With a publish budget the recovery is only accepted; the health checker publishes it in batches. */
    @Test
    public void testRecoverTfsHealthIsDeferredToCheckerWhenRateLimited() {
        ReplId replId = ReplId.from(1L);
        TfsHealthChecker checker = mock(TfsHealthChecker.class);
        LifecycleState lifecycleState = mock(LifecycleState.class);
        keeperContainerService.setRedisKeeperServers(Collections.singletonMap(replId.toString(), redisKeeperServer));
        ReflectionTestUtils.setField(keeperContainerService, "tfsHealthChecker", checker);
        when(redisKeeperServer.getLifecycleState()).thenReturn(lifecycleState);
        when(lifecycleState.isStarted()).thenReturn(true);
        when(redisKeeperServer.isTfsMode()).thenReturn(true);
        when(checker.recoverToHealthy(redisKeeperServer)).thenReturn(true);
        when(checker.publishUnlimited()).thenReturn(false);

        keeperContainerService.recoverHealthState(replId);

        verify(checker).recoverToHealthy(redisKeeperServer);
        verify(checker, never()).markPublishing(redisKeeperServer);
        verify(redisKeeperServer, never()).publishElectionData();
        verify(checker, never()).onElectionReset(anyString(), any());
    }

    /** A backup keeper must publish its own health state too, or the metaserver could promote it. */
    @Test
    public void testTfsHealthPublishesNonLeaderKeeperData() {
        keeperContainerService.setRedisKeeperServers(Collections.singletonMap("repl_1", redisKeeperServer));
        when(redisKeeperServer.isLeader()).thenReturn(false);
        when(redisKeeperServer.getLastElectionResetTime()).thenReturn(0L);
        when(redisKeeperServer.publishElectionData()).thenReturn(true);
        TfsHealthChecker checker = mock(TfsHealthChecker.class);
        ReflectionTestUtils.setField(keeperContainerService, "tfsHealthChecker", checker);

        keeperContainerService.update("repl_1", checker);

        verify(redisKeeperServer, times(1)).publishElectionData();
        verify(redisKeeperServer, never()).resetElection();
        verify(checker).onElectionReset("repl_1", HealthState.HEALTHY);
    }

    @Test
    public void testTfsHealthSkipsUnknownKeeperButIgnoresResetInterval() {
        keeperContainerService.setRedisKeeperServers(Collections.singletonMap("repl_1", redisKeeperServer));
        keeperContainerService.update("repl_2", mock(TfsHealthChecker.class));
        verify(redisKeeperServer, never()).publishElectionData();

        // published a moment ago: the reset interval must not hold back a health publication
        // (it used to delay an active keeper's DOWN by up to ten minutes)
        when(redisKeeperServer.isLeader()).thenReturn(false);
        when(redisKeeperServer.getLastElectionResetTime()).thenReturn(System.currentTimeMillis() / 1000);
        when(redisKeeperServer.publishElectionData()).thenReturn(true);
        TfsHealthChecker checker = mock(TfsHealthChecker.class);
        ReflectionTestUtils.setField(keeperContainerService, "tfsHealthChecker", checker);
        keeperContainerService.update("repl_1", checker);
        verify(redisKeeperServer, times(1)).publishElectionData();
        verify(redisKeeperServer, never()).resetElection();
        verify(checker).onElectionReset("repl_1", HealthState.HEALTHY);
    }

}