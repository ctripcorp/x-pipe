package com.ctrip.xpipe.redis.meta.server.rest.impl;

import com.ctrip.xpipe.codec.JsonCodec;
import com.ctrip.xpipe.redis.core.entity.ClusterMeta;
import com.ctrip.xpipe.redis.core.entity.DcMeta;
import com.ctrip.xpipe.redis.core.metaserver.DcMetaReloadResult;
import com.ctrip.xpipe.redis.meta.server.cluster.ClusterServerInfo;
import com.ctrip.xpipe.redis.meta.server.cluster.ClusterServers;
import com.ctrip.xpipe.redis.meta.server.cluster.CurrentClusterServer;
import com.ctrip.xpipe.redis.meta.server.meta.DcMetaReloader;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.Silent.class)
public class DcMetaReloadControllerTest {

    @InjectMocks
    private DcMetaReloadController controller;

    @Mock
    private DcMetaReloader dcMetaReloader;

    @Mock
    private ClusterServers clusterServers;

    @Mock
    private CurrentClusterServer currentClusterServer;

    private final Map<Integer, ClusterServerInfo> servers = new HashMap<>();

    private HttpServer peer;

    private long loadTime;

    @Before
    public void setUp() throws Exception {
        when(currentClusterServer.getServerId()).thenReturn(1);
        when(currentClusterServer.getClusterInfo()).thenReturn(new ClusterServerInfo("127.0.0.1", 9747));
        servers.put(1, new ClusterServerInfo("127.0.0.1", 9747));
        when(clusterServers.allClusterServerInfos()).thenReturn(servers);
        loadTime = System.currentTimeMillis() - 500;
        when(dcMetaReloader.pull()).thenReturn(new DcMetaReloader.Pulled(dcMeta(), loadTime));
    }

    @After
    public void tearDown() {
        controller.destroy();
        if (peer != null) {
            peer.stop(0);
        }
    }

    @Test
    public void testSingleInstancePullsOnceAndApplies() throws Exception {
        List<DcMetaReloadResult> results = controller.reload();

        Assert.assertEquals(1, results.size());
        Assert.assertTrue(results.get(0).isSuccess());
        verify(dcMetaReloader, times(1)).pull();
        verify(dcMetaReloader).apply(any(), eq(loadTime));
    }

    /** One console pull per dc; the peer gets the encoded DcMeta and the pull's age, not the sender's clock. */
    @Test
    public void testPeerGetsSameDcMetaAndAge() throws Exception {
        AtomicReference<String> body = new AtomicReference<>();
        AtomicReference<String> query = new AtomicReference<>();
        startPeer(body, query, "{\"serverId\":0,\"success\":true}");

        List<DcMetaReloadResult> results = controller.reload();

        Assert.assertEquals(results.toString(), 2, results.size());
        Assert.assertTrue(results.get(1).isSuccess());
        Assert.assertEquals(2, results.get(1).getServerId());
        verify(dcMetaReloader, times(1)).pull();
        Assert.assertTrue(query.get(), query.get().startsWith("ageMilli="));
        long age = Long.parseLong(query.get().substring("ageMilli=".length()));
        Assert.assertTrue("age " + age, age >= 500 && age < 30_000);
        DcMeta forwarded = JsonCodec.INSTANCE.decode(body.get(), DcMeta.class);
        Assert.assertNotNull(forwarded.findCluster("cluster1"));
    }

    @Test
    public void testPeerFailurePassedThrough() throws Exception {
        startPeer(new AtomicReference<>(), new AtomicReference<>(), "{\"success\":false,\"message\":\"skipped: cluster modified\"}");

        DcMetaReloadResult peerResult = controller.reload().get(1);

        Assert.assertFalse(peerResult.isSuccess());
        Assert.assertEquals("skipped: cluster modified", peerResult.getMessage());
    }

    @Test
    public void testUnreachablePeerReportedFailed() throws Exception {
        // nothing listens on port 1: connection refused
        servers.put(2, new ClusterServerInfo("127.0.0.1", 1));

        List<DcMetaReloadResult> results = controller.reload();

        Assert.assertTrue(results.get(0).isSuccess());
        DcMetaReloadResult peerResult = results.get(1);
        Assert.assertEquals(2, peerResult.getServerId());
        Assert.assertEquals("127.0.0.1:1", peerResult.getAddress());
        Assert.assertFalse(peerResult.isSuccess());
    }

    /** No retry: the periodic refresh pulls again anyway. Every instance is reported failed. */
    @Test
    public void testPullFailedReportsEveryInstance() throws Exception {
        when(dcMetaReloader.pull()).thenThrow(new IllegalStateException("getDcMeta Overflow"));
        servers.put(2, new ClusterServerInfo("127.0.0.2", 8080));

        List<DcMetaReloadResult> results = controller.reload();

        Assert.assertEquals(2, results.size());
        for (DcMetaReloadResult result : results) {
            Assert.assertFalse(result.isSuccess());
            Assert.assertTrue(result.getMessage(), result.getMessage().contains("Overflow"));
        }
        verify(dcMetaReloader, times(1)).pull();
        verify(dcMetaReloader, never()).apply(any(), anyLong());
    }

    @Test
    public void testLocalNotAppliedCarriesReason() throws Exception {
        when(dcMetaReloader.apply(any(), anyLong())).thenReturn("rejected: 120 changes exceed 100");

        DcMetaReloadResult result = controller.reload().get(0);

        Assert.assertFalse(result.isSuccess());
        Assert.assertEquals("rejected: 120 changes exceed 100", result.getMessage());
    }

    /** An apply that throws is reported for that instance; the peers' results are still returned. */
    @Test
    public void testLocalApplyExceptionReportedWithPeers() throws Exception {
        startPeer(new AtomicReference<>(), new AtomicReference<>(), "{\"serverId\":0,\"success\":true}");
        doThrow(new IllegalArgumentException("bad meta")).when(dcMetaReloader).apply(any(), anyLong());

        List<DcMetaReloadResult> results = controller.reload();

        Assert.assertEquals(results.toString(), 2, results.size());
        Assert.assertFalse(results.get(0).isSuccess());
        Assert.assertTrue(results.get(0).getMessage(), results.get(0).getMessage().contains("bad meta"));
        Assert.assertTrue(results.get(1).isSuccess());
    }

    /** The peer turns the age into a load time on its own clock. */
    @Test
    public void testApplyEndpointUsesLocalClock() throws Exception {
        ArgumentCaptor<DcMeta> meta = ArgumentCaptor.forClass(DcMeta.class);
        ArgumentCaptor<Long> applied = ArgumentCaptor.forClass(Long.class);

        long before = System.currentTimeMillis();
        DcMetaReloadResult result = controller.apply(2000, JsonCodec.INSTANCE.encode(dcMeta()));
        long after = System.currentTimeMillis();

        Assert.assertTrue(result.isSuccess());
        verify(dcMetaReloader).apply(meta.capture(), applied.capture());
        Assert.assertNotNull(meta.getValue().findCluster("cluster1"));
        Assert.assertTrue(applied.getValue() >= before - 2000 && applied.getValue() <= after - 2000);
        verify(dcMetaReloader, never()).pull();
    }

    @Test
    public void testApplyEndpointBadBody() throws Exception {
        DcMetaReloadResult result = controller.apply(0, "not json");

        Assert.assertFalse(result.isSuccess());
        verify(dcMetaReloader, never()).apply(any(), anyLong());
    }

    private void startPeer(AtomicReference<String> body, AtomicReference<String> query, String response) throws Exception {
        peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        peer.createContext(DcMetaReloadController.PATH_APPLY, ex -> {
            query.set(ex.getRequestURI().getRawQuery());
            body.set(readAll(ex.getRequestBody()));
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        });
        peer.start();
        servers.put(2, new ClusterServerInfo("127.0.0.1", peer.getAddress().getPort()));
    }

    private static String readAll(InputStream in) throws java.io.IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) > 0) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static DcMeta dcMeta() {
        DcMeta dcMeta = new DcMeta("jq");
        dcMeta.addCluster(new ClusterMeta("cluster1").setDbId(1L));
        return dcMeta;
    }
}
