package com.ctrip.xpipe.redis.console.service.logicalbu;

import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import com.ctrip.xpipe.redis.console.exception.ServerException;
import com.ctrip.xpipe.redis.console.model.DcTbl;
import com.ctrip.xpipe.redis.console.model.KeepercontainerTbl;
import com.ctrip.xpipe.redis.console.model.LogicalBuModel;
import com.ctrip.xpipe.redis.console.service.DcService;
import com.ctrip.xpipe.redis.console.service.KeeperContainerCheckerService;
import com.ctrip.xpipe.redis.console.service.LogicalBuService;
import com.ctrip.xpipe.redis.console.util.MetaServerConsoleServiceManagerWrapper;
import com.ctrip.xpipe.redis.core.entity.KeeperInstanceMeta;
import com.ctrip.xpipe.redis.core.entity.KeeperMeta;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import com.ctrip.xpipe.redis.core.metaserver.DcMetaReloadResult;
import com.ctrip.xpipe.redis.core.metaserver.MetaServerConsoleService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.Silent.class)
public class LogicalBuKeeperOpsServiceTest {

    private static final long BU = 101L;
    private static final long BU2 = 102L;
    private static final long BU_BM_ONLY = 103L;
    private static final String DC = "SHAJQ";
    private static final String DC2 = "SHARB";

    @InjectMocks
    private LogicalBuKeeperOpsService service;

    @Mock
    private LogicalBuService logicalBuService;
    @Mock
    private DcService dcService;
    @Mock
    private MetaServerConsoleServiceManagerWrapper metaServerWrapper;
    @Mock
    private MetaServerConsoleService metaServer;
    @Mock
    private MetaServerConsoleService metaServer2;
    @Mock
    private KeeperContainerCheckerService keeperContainerChecker;
    @Mock
    private ConsoleConfig consoleConfig;

    @Before
    public void setUp() {
        service.init();
        Map<String, String> metaservers = new HashMap<>();
        metaservers.put(DC, "http://10.1.1.1:8080/");
        when(consoleConfig.getMetaservers()).thenReturn(metaservers);

        // BU 101: TFS KC 1, 2 in SHAJQ; BU 102: TFS KC 5 in SHAJQ, KC 6 in SHARB; BU 103: only BM
        when(logicalBuService.findKeeperContainers(BU)).thenReturn(Arrays.asList(
                kc(1, 1, "TFS_1", BU), kc(2, 1, "TFS_1", BU), kc(3, 1, "DEFAULT", BU)));
        when(logicalBuService.findKeeperContainers(BU2)).thenReturn(Arrays.asList(
                kc(5, 1, "TFS_1", BU2), kc(6, 2, "TFS_1", BU2)));
        when(logicalBuService.findKeeperContainers(BU_BM_ONLY)).thenReturn(Collections.singletonList(
                kc(7, 1, "DEFAULT", BU_BM_ONLY)));
        when(dcService.findAllDcs()).thenReturn(Arrays.asList(
                new DcTbl().setId(1L).setDcName(DC), new DcTbl().setId(2L).setDcName(DC2)));
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 2));
        when(logicalBuService.findById(BU2)).thenReturn(bu(BU2, 2));
        when(logicalBuService.findById(BU_BM_ONLY)).thenReturn(bu(BU_BM_ONLY, null));
        when(logicalBuService.casPriority(anyLong(), any(), any())).thenReturn(true);
        when(metaServerWrapper.get(DC)).thenReturn(metaServer);
        when(metaServerWrapper.get(DC2)).thenReturn(metaServer2);
        when(metaServer.reloadDcMeta()).thenReturn(reload(DcMetaReloadResult.Status.APPLIED));
        when(metaServer2.reloadDcMeta()).thenReturn(reload(DcMetaReloadResult.Status.APPLIED));
        // KC 1 hosts replId 11, 12; KC 2 hosts replId 21
        when(keeperContainerChecker.getHealthSummary(DC, "10.0.0.1", null, 8080)).thenReturn(summary(null, null));
        when(keeperContainerChecker.getHealthSummary(DC, "10.0.0.2", null, 8080)).thenReturn(summary((String) null));
    }


    @After
    public void tearDown() {
        service.destroy();
    }

    @Test
    public void testSuccess() {
        LogicalBuOpResult r = run(BU);

        Assert.assertEquals(r.getFailures().toString(), LogicalBuOpResult.State.SUCCESS, r.getState());
        Assert.assertEquals(Integer.valueOf(2), r.getPriorityBefore());
        Assert.assertEquals(Integer.valueOf(0), r.getPriorityAfter());
        Assert.assertEquals(new TreeSet<>(Collections.singleton(DC)), r.getIdcs());
        verify(logicalBuService).casPriority(BU, 2, 0);
        verify(metaServer).reloadDcMeta();
        verify(metaServer2, never()).reloadDcMeta();
    }

    @Test
    public void testIdcsComeFromTfsContainers() {
        LogicalBuOpResult r = run(BU2);

        Assert.assertEquals(new TreeSet<>(Arrays.asList(DC, DC2)), r.getIdcs());
        verify(metaServer).reloadDcMeta();
        verify(metaServer2).reloadDcMeta();
    }

    @Test
    public void testBuWithoutTfsUpdatesDbButSkipsReload() {
        LogicalBuOpResult r = run(BU_BM_ONLY);

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, r.getState());
        Assert.assertTrue(r.getIdcs().isEmpty());
        verify(logicalBuService).casPriority(BU_BM_ONLY, null, 0);
        verify(metaServer, never()).reloadDcMeta();
    }

    @Test
    public void testBuNotFound() {
        when(logicalBuService.findById(BU)).thenReturn(null);

        LogicalBuOpResult r = run(BU);

        assertOnlyFailure(r, OpLayer.CONSOLE, OpStage.LOAD, OpErrorCode.LOGICAL_BU_NOT_FOUND);
        Assert.assertEquals(LogicalBuOpResult.State.BLOCKED, r.getState());
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
        verify(metaServer, never()).reloadDcMeta();
    }

    @Test
    public void testDbDownAtLoad() {
        when(logicalBuService.findKeeperContainers(anyLong())).thenThrow(new ServerException("Load data failed.",
                new SQLNonTransientConnectionException("Communications link failure")));

        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        for (LogicalBuOpResult r : result.getResults()) {
            assertOnlyFailure(r, OpLayer.CONSOLE_DB, OpStage.LOAD, OpErrorCode.DB_UNAVAILABLE);
            Assert.assertEquals(LogicalBuOpResult.State.BLOCKED, r.getState());
        }
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
    }

    @Test
    public void testPriorityStale() {
        when(logicalBuService.casPriority(BU, 2, 0)).thenReturn(false);
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 2), bu(BU, 1));

        LogicalBuOpResult r = run(BU);

        assertOnlyFailure(r, OpLayer.CONSOLE, OpStage.UPDATE_DB, OpErrorCode.PRIORITY_STALE);
        verify(metaServer, never()).reloadDcMeta();
    }

    @Test
    public void testDbTimeoutOnUpdateButCommitted() {
        when(logicalBuService.casPriority(BU, 2, 0)).thenThrow(new ServerException("x", new SQLTimeoutException("timeout")));
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 2), bu(BU, 0));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, run(BU).getState());
    }

    @Test
    public void testDbTimeoutOnUpdateAndRereadFails() {
        ServerException timeout = new ServerException("x", new SQLTimeoutException("timeout"));
        when(logicalBuService.casPriority(BU, 2, 0)).thenThrow(timeout);
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 2)).thenThrow(timeout);

        assertOnlyFailure(run(BU), OpLayer.CONSOLE_DB, OpStage.UPDATE_DB, OpErrorCode.DB_WRITE_UNKNOWN);
    }

    @Test
    public void testAlreadyZeroSkipsDbButStillReloads() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 0));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, run(BU).getState());
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
        verify(metaServer).reloadDcMeta();
    }

    @Test
    public void testNullPriorityCasFromNull() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, null));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, run(BU).getState());
        verify(logicalBuService).casPriority(BU, null, 0);
    }

    @Test
    public void testMetaServerUnreachable() {
        when(metaServer.reloadDcMeta()).thenThrow(new ResourceAccessException("I/O error", new ConnectException("Connection refused")));

        LogicalBuOpResult r = run(BU);

        assertOnlyFailure(r, OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_UNREACHABLE);
        // the configured address console called, not just the dc name
        Assert.assertEquals("10.1.1.1:8080", r.getFailures().get(0).getTarget());
        Assert.assertEquals(DC, r.getFailures().get(0).getScope());
        Assert.assertEquals("DB is updated anyway", Integer.valueOf(0), r.getPriorityAfter());
    }

    @Test
    public void testMetaServerReadTimeout() {
        when(metaServer.reloadDcMeta()).thenThrow(new ResourceAccessException("I/O error", new SocketTimeoutException("Read timed out")));

        assertOnlyFailure(run(BU), OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_TIMEOUT);
    }

    @Test
    public void testReloadUnsupportedByOldMetaServer() {
        when(metaServer.reloadDcMeta()).thenThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND));

        assertOnlyFailure(run(BU), OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_RELOAD_UNSUPPORTED);
    }

    @Test
    public void testReloadPeerFailed() {
        when(metaServer.reloadDcMeta()).thenReturn(Arrays.asList(
                new DcMetaReloadResult(1, "10.0.0.1:8080", DcMetaReloadResult.Status.APPLIED, null),
                new DcMetaReloadResult(2, "10.0.0.2:8080", DcMetaReloadResult.Status.FAILED, "getDcMeta Overflow")));

        LogicalBuOpResult r = run(BU);

        assertOnlyFailure(r, OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_ERROR);
        Assert.assertTrue(r.getFailures().get(0).getDetail(), r.getFailures().get(0).getDetail().contains("server_2"));
        // only the instance that failed, by its own address
        Assert.assertEquals("10.0.0.2:8080", r.getFailures().get(0).getTarget());
    }

    @Test
    public void testReloadNotApplied() {
        when(metaServer.reloadDcMeta()).thenReturn(reload(DcMetaReloadResult.Status.SKIPPED_RECENT_MODIFY));

        assertOnlyFailure(run(BU), OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_RELOAD_NOT_APPLIED);
    }

    @Test
    public void testReloadNoChangeIsSuccess() {
        when(metaServer.reloadDcMeta()).thenReturn(reload(DcMetaReloadResult.Status.NO_CHANGE));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, run(BU).getState());
    }

    @Test
    public void testOneIdcFailureOnlyAffectsBusInThatIdc() {
        when(metaServer2.reloadDcMeta()).thenThrow(new ResourceAccessException("I/O error", new ConnectException("refused")));

        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, result.getResults().get(0).getState());
        LogicalBuOpResult bu2 = result.getResults().get(1);
        assertOnlyFailure(bu2, OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_UNREACHABLE);
        Assert.assertEquals(DC2, bu2.getFailures().get(0).getScope());
        Assert.assertEquals(1, result.getSuccessCount());
        Assert.assertEquals(1, result.getFailedCount());
    }

    @Test
    public void testOneReloadPerIdcForAllBus() {
        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        Assert.assertEquals(2, result.getSuccessCount());
        // both BUs are in SHAJQ: a single reload covers them
        verify(metaServer, times(1)).reloadDcMeta();
        verify(metaServer2, times(1)).reloadDcMeta();
        // one keepercontainer query per BU per request
        verify(logicalBuService, times(1)).findKeeperContainers(BU);
        verify(logicalBuService, times(1)).findKeeperContainers(BU2);
    }

    @Test
    public void testBusUpdateInParallel() {
        CountDownLatch bothInUpdate = new CountDownLatch(2);
        doAnswer(inv -> {
            bothInUpdate.countDown();
            // only true if the other BU is updating at the same time
            return bothInUpdate.await(5, TimeUnit.SECONDS);
        }).when(logicalBuService).casPriority(anyLong(), any(), any());

        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        Assert.assertEquals(result.getResults().toString(), 2, result.getSuccessCount());
    }

    @Test
    public void testFailedBuDoesNotBlockReloadForOthers() {
        when(logicalBuService.casPriority(BU2, 2, 0)).thenReturn(false);
        when(logicalBuService.findById(BU2)).thenReturn(bu(BU2, 2), bu(BU2, 1));

        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, result.getResults().get(0).getState());
        Assert.assertEquals(LogicalBuOpResult.State.FAILED, result.getResults().get(1).getState());
        verify(metaServer, times(1)).reloadDcMeta();
        // SHARB is only touched by the failed BU
        verify(metaServer2, never()).reloadDcMeta();
    }

    @Test
    public void testSummaryGroupsByLayerAndCode() {
        when(metaServer.reloadDcMeta()).thenThrow(new ResourceAccessException("I/O error", new ConnectException("refused")));

        KeeperOpResult result = service.switchBM(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU)));

        Assert.assertEquals(1, result.getLogicalBuCount());
        Assert.assertEquals(1, result.getSummary().size());
        Assert.assertEquals(OpLayer.META_SERVER, result.getSummary().get(0).getLayer());
        Assert.assertEquals(OpErrorCode.META_UNREACHABLE, result.getSummary().get(0).getCode());
        Assert.assertEquals(1, result.getFailedCount());
    }

    @Test
    public void testRestoreClearsPriorityAndReloads() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 0));

        LogicalBuOpResult r = restore(BU);

        Assert.assertEquals(r.getFailures().toString(), LogicalBuOpResult.State.SUCCESS, r.getState());
        Assert.assertEquals(Integer.valueOf(0), r.getPriorityBefore());
        Assert.assertNull(r.getPriorityAfter());
        verify(logicalBuService).casPriority(BU, 0, null);
        verify(metaServer).reloadDcMeta();
    }

    @Test
    public void testRestoreAlreadyNullSkipsDbButStillReloads() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, null));

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, restore(BU).getState());
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
        verify(metaServer).reloadDcMeta();
    }

    @Test
    public void testRestoreStale() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 0), bu(BU, 3));
        when(logicalBuService.casPriority(BU, 0, null)).thenReturn(false);

        LogicalBuOpResult r = restore(BU);

        assertOnlyFailure(r, OpLayer.CONSOLE, OpStage.UPDATE_DB, OpErrorCode.PRIORITY_STALE);
        verify(metaServer, never()).reloadDcMeta();
    }

    @Test
    public void testRestoreMetaServerFailureReported() {
        when(logicalBuService.findById(BU)).thenReturn(bu(BU, 0));
        when(metaServer.reloadDcMeta()).thenThrow(new ResourceAccessException("I/O error", new ConnectException("refused")));

        LogicalBuOpResult r = restore(BU);

        assertOnlyFailure(r, OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_UNREACHABLE);
        Assert.assertNull("DB is restored anyway", r.getPriorityAfter());
    }

    @Test
    public void testResetHealthCallsRecoverAllOncePerTfsContainer() {
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.1", null, 8080)).thenReturn(answers(11L, "OK", 12L, "OK"));
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.2", null, 8080)).thenReturn(answers(21L, "OK"));

        LogicalBuOpResult r = reset(BU);

        Assert.assertEquals(r.getFailures().toString(), LogicalBuOpResult.State.SUCCESS, r.getState());
        Assert.assertEquals(Integer.valueOf(3), r.getKeeperCount());
        Assert.assertEquals(Integer.valueOf(2), r.getContainerCount());
        Assert.assertEquals(Integer.valueOf(2), r.getSuccessContainerCount());
        verify(keeperContainerChecker, times(1)).recoverAllHealthState(DC, "10.0.0.1", null, 8080);
        verify(keeperContainerChecker, times(1)).recoverAllHealthState(DC, "10.0.0.2", null, 8080);
        // no per-keeper calls, no listing; BM container KC 3 is never touched, priority and MetaServer untouched
        verify(keeperContainerChecker, never()).recoverHealthState(any(), any(), any(), anyInt(), any());
        verify(keeperContainerChecker, never()).getAllKeepers(any(), any(), any(), anyInt());
        verify(keeperContainerChecker, never()).recoverAllHealthState(any(), eq("10.0.0.3"), any(), anyInt());
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
        verify(metaServer, never()).reloadDcMeta();
        // BU lock released when the call returns
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, reset(BU).getState());
    }

    /** Thousands of rejected keepers on one container stay one failure line per reason, with a few sample replIds. */
    @Test
    public void testResetHealthGroupsRejectedKeepersPerContainerAndReason() {
        Map<Long, String> kc1 = new java.util.TreeMap<>();
        for (long id = 1; id <= 1000; id++) {
            kc1.put(id, "Recover health for repl_" + id + " rejected in state DOWN");
        }
        kc1.put(2000L, "Recover health for repl_2000 rejected in state SICK");
        kc1.put(3000L, "OK");
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.1", null, 8080)).thenReturn(kc1);
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.2", null, 8080)).thenReturn(answers(21L, "OK"));

        LogicalBuOpResult r = reset(BU);

        Assert.assertEquals(LogicalBuOpResult.State.FAILED, r.getState());
        Assert.assertEquals(r.getFailures().toString(), 2, r.getFailures().size());
        OpFailure down = r.getFailures().get(0);
        Assert.assertEquals(OpErrorCode.RECOVERY_REJECTED, down.getCode());
        Assert.assertEquals("keepercontainer@10.0.0.1:8080", down.getTarget());
        Assert.assertTrue(down.getDetail(), down.getDetail().startsWith(
                "1000 keeper(s): Recover health for <keeper> rejected in state DOWN, e.g. replId_1,replId_2"));
        Assert.assertTrue(r.getFailures().get(1).getDetail(), r.getFailures().get(1).getDetail().startsWith("1 keeper(s):"));
        Assert.assertEquals(Integer.valueOf(1003), r.getKeeperCount());
        Assert.assertEquals(Integer.valueOf(2), r.getSuccessKeeperCount());
        Assert.assertEquals(Integer.valueOf(1), r.getSuccessContainerCount());
    }

    @Test
    public void testResetHealthContainerUnreachable() {
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.1", null, 8080)).thenReturn(answers(11L, "OK"));
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.2", null, 8080))
                .thenThrow(new ResourceAccessException("I/O error", new ConnectException("Connection refused")));

        LogicalBuOpResult r = reset(BU);

        assertOnlyFailure(r, OpLayer.KEEPER, OpStage.RECOVER_HEALTH, OpErrorCode.KEEPER_UNREACHABLE);
        Assert.assertEquals("keepercontainer@10.0.0.2:8080", r.getFailures().get(0).getTarget());
        Assert.assertEquals(Integer.valueOf(1), r.getSuccessContainerCount());
    }

    @Test
    public void testResetHealthBuWithoutTfsIsNoop() {
        LogicalBuOpResult r = reset(BU_BM_ONLY);

        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, r.getState());
        Assert.assertEquals(Integer.valueOf(0), r.getKeeperCount());
        verify(keeperContainerChecker, never()).recoverAllHealthState(any(), any(), any(), anyInt());
    }

    /** BUs of one request run in order: BU 101 has finished every container before BU 102 starts. */
    @Test
    public void testResetHealthRunsBusOneAfterAnother() {
        List<String> order = java.util.Collections.synchronizedList(new ArrayList<>());
        when(keeperContainerChecker.recoverAllHealthState(any(), any(), any(), anyInt())).thenAnswer(inv -> {
            order.add(inv.getArgument(1));
            return answers(1L, "OK");
        });

        List<LogicalBuOpResult> results = service.resetHealth(new KeeperOpRequest()
                .setLogicalBuIds(Arrays.asList(BU2, BU))).getResults();

        Assert.assertEquals(BU2, results.get(0).getLogicalBuId());
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, results.get(0).getState());
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, results.get(1).getState());
        // BU2's containers (10.0.0.5 / .6) all come before BU's (10.0.0.1 / .2)
        Assert.assertEquals(new TreeSet<>(Arrays.asList("10.0.0.5", "10.0.0.6")), new TreeSet<>(order.subList(0, 2)));
        Assert.assertEquals(new TreeSet<>(Arrays.asList("10.0.0.1", "10.0.0.2")), new TreeSet<>(order.subList(2, 4)));
    }

    /** A call failure stops the request: later BUs are not run and say why. */
    @Test
    public void testResetHealthStopsAfterCallFailure() {
        when(keeperContainerChecker.recoverAllHealthState(any(), any(), any(), anyInt())).thenReturn(answers(1L, "OK"));
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.2", null, 8080))
                .thenThrow(new ResourceAccessException("I/O error", new ConnectException("Connection refused")));
        when(logicalBuService.findAll()).thenReturn(Arrays.asList(bu(BU, 2), bu(BU2, 2), bu(BU_BM_ONLY, null)));

        List<LogicalBuOpResult> results = service.resetHealth(new KeeperOpRequest()
                .setLogicalBuIds(Arrays.asList(BU, BU2, BU_BM_ONLY))).getResults();

        Assert.assertEquals(LogicalBuOpResult.State.FAILED, results.get(0).getState());
        for (LogicalBuOpResult r : results.subList(1, 3)) {
            assertOnlyFailure(r, OpLayer.CONSOLE, OpStage.LOAD, OpErrorCode.NOT_EXECUTED);
            Assert.assertEquals(LogicalBuOpResult.State.BLOCKED, r.getState());
            Assert.assertEquals("logical BU " + BU + " failed", r.getFailures().get(0).getDetail());
            // names of BUs that never ran are looked up once, for the page
            Assert.assertEquals("bu-" + r.getLogicalBuId(), r.getLogicalBuName());
        }
        verify(logicalBuService, times(1)).findAll();
        verify(keeperContainerChecker, never()).recoverAllHealthState(any(), eq("10.0.0.5"), any(), anyInt());
        // locks released: BU2 runs on the next request
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, reset(BU2).getState());
    }

    /** Keepers rejected for their state (DOWN / SICK) are reported but the next BU still runs. */
    @Test
    public void testResetHealthContinuesAfterRejectedKeepers() {
        when(keeperContainerChecker.recoverAllHealthState(any(), any(), any(), anyInt())).thenReturn(answers(1L, "OK"));
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.1", null, 8080))
                .thenReturn(answers(11L, "Recover health for repl_11 rejected in state DOWN"));

        List<LogicalBuOpResult> results = service.resetHealth(new KeeperOpRequest()
                .setLogicalBuIds(Arrays.asList(BU, BU2))).getResults();

        assertOnlyFailure(results.get(0), OpLayer.KEEPER, OpStage.RECOVER_HEALTH, OpErrorCode.RECOVERY_REJECTED);
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, results.get(1).getState());
    }

    /** A BU blocked by the DB gets no name lookup: it would only add one more DB timeout to the answer. */
    @Test
    public void testResetHealthDbDownSkipsNameLookup() {
        when(logicalBuService.findKeeperContainers(BU)).thenThrow(new ServerException("x",
                new SQLNonTransientConnectionException("Communications link failure")));

        List<LogicalBuOpResult> results = service.resetHealth(new KeeperOpRequest()
                .setLogicalBuIds(Arrays.asList(BU, BU2))).getResults();

        assertOnlyFailure(results.get(0), OpLayer.CONSOLE_DB, OpStage.LOAD, OpErrorCode.DB_UNAVAILABLE);
        assertOnlyFailure(results.get(1), OpLayer.CONSOLE, OpStage.LOAD, OpErrorCode.NOT_EXECUTED);
        verify(logicalBuService, never()).findAll();
    }

    /** If any BU of the request is busy, none runs. */
    @Test
    public void testResetHealthBusyBuBlocksTheWholeRequest() throws Exception {
        CountDownLatch inCall = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(keeperContainerChecker.recoverAllHealthState(any(), any(), any(), anyInt())).thenAnswer(inv -> {
            inCall.countDown();
            release.await(5, TimeUnit.SECONDS);
            return answers(1L, "OK");
        });
        java.util.concurrent.ExecutorService other = java.util.concurrent.Executors.newSingleThreadExecutor();
        java.util.concurrent.Future<LogicalBuOpResult> running = other.submit(() -> reset(BU2));
        Assert.assertTrue(inCall.await(5, TimeUnit.SECONDS));

        List<LogicalBuOpResult> results = service.resetHealth(new KeeperOpRequest()
                .setLogicalBuIds(Arrays.asList(BU, BU2))).getResults();
        release.countDown();

        assertOnlyFailure(results.get(0), OpLayer.CONSOLE, OpStage.LOAD, OpErrorCode.NOT_EXECUTED);
        assertOnlyFailure(results.get(1), OpLayer.CONSOLE, OpStage.LOAD, OpErrorCode.OPERATION_CONFLICT);
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, running.get(5, TimeUnit.SECONDS).getState());
        other.shutdown();
        verify(keeperContainerChecker, never()).recoverAllHealthState(any(), eq("10.0.0.1"), any(), anyInt());
        // BU was released at once: it runs now
        Assert.assertEquals(LogicalBuOpResult.State.SUCCESS, reset(BU).getState());
    }

    private static Map<Long, String> answers(Object... pairs) {
        Map<Long, String> m = new java.util.TreeMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            m.put((Long) pairs[i], (String) pairs[i + 1]);
        }
        return m;
    }

    @Test
    public void testKeeperStateCountsContainersPerIdc() {
        // BU2: KC 5 in SHAJQ (one keeper DOWN) and KC 6 in SHARB (one RECOVERED_PENDING)
        when(keeperContainerChecker.getHealthSummary(DC, "10.0.0.5", null, 8080))
                .thenReturn(summary("HEALTHY", "DOWN", "RECOVERED_PENDING"));
        when(keeperContainerChecker.getHealthSummary(DC2, "10.0.0.6", null, 8080))
                .thenReturn(summary(null, "RECOVERED_PENDING"));
        when(logicalBuService.findAll()).thenReturn(Arrays.asList(bu(BU, 2), bu(BU2, 2)));

        KeeperStateResult result = service.keeperState(new KeeperOpRequest().setLogicalBuIds(Arrays.asList(BU, BU2)));

        KeeperStateResult.BuState bu1 = result.getResults().get(0);
        Assert.assertEquals("bu-" + BU, bu1.getLogicalBuName());
        Assert.assertEquals(1, bu1.getIdcs().size());
        KeeperStateResult.IdcState jq = bu1.getIdcs().get(0);
        Assert.assertEquals(DC, jq.getIdc());
        // KC 1, 2 of BU 101: keepers without health state count as HEALTHY
        Assert.assertEquals(2, jq.getHealthy());

        KeeperStateResult.BuState bu2 = result.getResults().get(1);
        KeeperStateResult.IdcState bu2Jq = bu2.idc(DC);
        Assert.assertEquals(1, bu2Jq.getDown());
        Assert.assertEquals(0, bu2Jq.getPending());
        KeeperStateResult.ContainerInfo kc5 = bu2Jq.getContainers().get(0);
        Assert.assertEquals(3, kc5.getKeeperCount());
        Assert.assertEquals(1, kc5.getDownKeeperCount());
        Assert.assertEquals(1, kc5.getPendingKeeperCount());
        Assert.assertEquals(1, bu2.idc(DC2).getPending());
        verify(logicalBuService, never()).casPriority(anyLong(), any(), any());
        // one aggregated call per container, never the full keeper list
        verify(keeperContainerChecker, never()).getAllKeepers(any(), any(), any(), anyInt());
    }

    @Test
    public void testApplyUsesKeepercontainerAggregation() {
        KeeperStateResult.ContainerInfo sickOnly = new KeeperStateResult.ContainerInfo();
        LogicalBuKeeperOpsService.apply(sickOnly, summary("SICK", "HEALTHY"));
        Assert.assertEquals(KeeperStateResult.ContainerState.HEALTHY, sickOnly.getState());
        Assert.assertEquals(2, sickOnly.getKeeperCount());
        Assert.assertEquals(0, sickOnly.getPendingKeeperCount());

        KeeperStateResult.ContainerInfo sickAndPending = new KeeperStateResult.ContainerInfo();
        LogicalBuKeeperOpsService.apply(sickAndPending, summary("SICK", "RECOVERED_PENDING"));
        Assert.assertEquals(KeeperStateResult.ContainerState.PENDING, sickAndPending.getState());
        Assert.assertEquals(1, sickAndPending.getPendingKeeperCount());

        KeeperStateResult.ContainerInfo odd = new KeeperStateResult.ContainerInfo();
        KeeperContainerHealthSummary weird = summary("HEALTHY");
        weird.setState("SOMETHING_NEW");
        LogicalBuKeeperOpsService.apply(odd, weird);
        Assert.assertEquals(KeeperStateResult.ContainerState.UNKNOWN, odd.getState());

        KeeperStateResult.ContainerInfo empty = new KeeperStateResult.ContainerInfo();
        LogicalBuKeeperOpsService.apply(empty, null);
        Assert.assertEquals(KeeperStateResult.ContainerState.UNKNOWN, empty.getState());
    }

    private static KeeperContainerHealthSummary summary(String... healthStates) {
        KeeperContainerHealthSummary s = new KeeperContainerHealthSummary();
        for (String h : healthStates) {
            s.add(h);
        }
        return s;
    }

    @Test
    public void testKeeperStateUnreachableContainerIsUnknownWithReason() {
        when(keeperContainerChecker.getHealthSummary(DC, "10.0.0.2", null, 8080))
                .thenThrow(new ResourceAccessException("I/O error", new ConnectException("Connection refused")));

        KeeperStateResult.IdcState jq = service.keeperState(new KeeperOpRequest()
                .setLogicalBuIds(Collections.singletonList(BU))).getResults().get(0).getIdcs().get(0);

        Assert.assertEquals(1, jq.getHealthy());
        Assert.assertEquals(1, jq.getUnknown());
        KeeperStateResult.ContainerInfo unknown = jq.getContainers().stream()
                .filter(c -> c.getState() == KeeperStateResult.ContainerState.UNKNOWN).findFirst().get();
        Assert.assertEquals("10.0.0.2:8080", unknown.getAddress());
        Assert.assertTrue(unknown.getReason(), unknown.getReason().startsWith("KEEPER_UNREACHABLE"));
    }

    @Test
    public void testKeeperStateDbDown() {
        when(logicalBuService.findKeeperContainers(BU)).thenThrow(new ServerException("x",
                new SQLNonTransientConnectionException("Communications link failure")));

        KeeperStateResult.BuState bu = service.keeperState(new KeeperOpRequest()
                .setLogicalBuIds(Collections.singletonList(BU))).getResults().get(0);

        Assert.assertEquals(OpErrorCode.DB_UNAVAILABLE, bu.getFailure().getCode());
        Assert.assertTrue(bu.getIdcs().isEmpty());
    }

    private static KeeperInstanceMeta inst(Long replId, String health) {
        KeeperInstanceMeta meta = inst(replId);
        meta.setKeeperMeta(new KeeperMeta().setHealthState(health));
        return meta;
    }

    @Test
    public void testMetaServerTargetFallsBackToDcName() {
        Assert.assertEquals("10.1.1.1:8080", service.metaServerTarget(DC));
        // SHARB has no configured address
        Assert.assertEquals("metaserver@" + DC2, service.metaServerTarget(DC2));
    }

    @Test
    public void testDuplicateAndDeletedContainersAreIgnored() {
        // defensive: the per-BU query joins org / dc tables; dedupe by id and drop deleted ones anyway
        when(logicalBuService.findKeeperContainers(BU)).thenReturn(Arrays.asList(
                kc(1, 1, "TFS_1", BU), kc(1, 1, "TFS_1", BU), kc(2, 1, "TFS_1", BU), kc(2, 1, "TFS_1", BU),
                kc(9, 1, "TFS_1", BU).setDeleted(true)));

        KeeperStateResult.IdcState jq = service.keeperState(new KeeperOpRequest()
                .setLogicalBuIds(Collections.singletonList(BU))).getResults().get(0).getIdcs().get(0);
        Assert.assertEquals(2, jq.getContainers().size());

        org.mockito.Mockito.clearInvocations(keeperContainerChecker);
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.1", null, 8080)).thenReturn(answers(11L, "OK", 12L, "OK"));
        when(keeperContainerChecker.recoverAllHealthState(DC, "10.0.0.2", null, 8080)).thenReturn(answers(21L, "OK"));
        LogicalBuOpResult r = reset(BU);
        Assert.assertEquals(Integer.valueOf(3), r.getKeeperCount());
        Assert.assertEquals(Integer.valueOf(2), r.getContainerCount());
        verify(keeperContainerChecker, times(1)).recoverAllHealthState(DC, "10.0.0.1", null, 8080);
        verify(keeperContainerChecker, never()).recoverAllHealthState(any(), eq("10.0.0.9"), any(), anyInt());
    }

    /** Calls run KEEPER_CONCURRENCY at a time: the wait grows per round, not per container. */
    @Test
    public void testKeeperWaitGrowsPerRound() {
        long one = LogicalBuKeeperOpsService.keeperWaitMilli(1);
        Assert.assertEquals(one, LogicalBuKeeperOpsService.keeperWaitMilli(LogicalBuKeeperOpsService.KEEPER_CONCURRENCY));
        Assert.assertEquals(one + LogicalBuKeeperOpsService.KEEPER_CALL_WORST_MILLI,
                LogicalBuKeeperOpsService.keeperWaitMilli(LogicalBuKeeperOpsService.KEEPER_CONCURRENCY + 1));
        // 300 unreachable containers, 32 at a time: 10 rounds of the worst call
        Assert.assertEquals(10 * LogicalBuKeeperOpsService.KEEPER_CALL_WORST_MILLI + LogicalBuKeeperOpsService.KEEPER_WAIT_MARGIN_MILLI,
                LogicalBuKeeperOpsService.keeperWaitMilli(300));
    }

    private LogicalBuOpResult reset(long logicalBuId) {
        return service.resetHealth(new KeeperOpRequest().setLogicalBuIds(Collections.singletonList(logicalBuId)))
                .getResults().get(0);
    }

    private static KeeperInstanceMeta inst(Long replId) {
        KeeperInstanceMeta meta = new KeeperInstanceMeta();
        meta.setReplId(replId);
        return meta;
    }

    private LogicalBuOpResult restore(long logicalBuId) {
        return service.switchRestore(new KeeperOpRequest().setLogicalBuIds(Collections.singletonList(logicalBuId)))
                .getResults().get(0);
    }

    private LogicalBuOpResult run(long logicalBuId) {
        return service.switchBM(new KeeperOpRequest().setLogicalBuIds(Collections.singletonList(logicalBuId)))
                .getResults().get(0);
    }

    private void assertOnlyFailure(LogicalBuOpResult r, OpLayer layer, OpStage stage, OpErrorCode code) {
        Assert.assertEquals(r.getFailures().toString(), 1, r.getFailures().size());
        OpFailure f = r.getFailures().get(0);
        Assert.assertEquals(f.toString(), layer, f.getLayer());
        Assert.assertEquals(f.toString(), stage, f.getStage());
        Assert.assertEquals(f.toString(), code, f.getCode());
        Assert.assertEquals(stage, r.getFailedStage());
    }

    private static List<DcMetaReloadResult> reload(DcMetaReloadResult.Status status) {
        return Collections.singletonList(new DcMetaReloadResult(1, "10.0.0.1:8080", status, null));
    }

    private static LogicalBuModel bu(long id, Integer priority) {
        return new LogicalBuModel().setId(id).setName("bu-" + id).setPriority(priority);
    }

    private static KeepercontainerTbl kc(long id, long dcId, String diskType, long buId) {
        return new KeepercontainerTbl().setKeepercontainerId(id).setKeepercontainerDc(dcId)
                .setKeepercontainerIp("10.0.0." + id).setKeepercontainerPort(8080)
                .setKeepercontainerDiskType(diskType).setLogicalBuId(buId);
    }
}
