package com.ctrip.xpipe.redis.meta.server.rest.impl;

import com.ctrip.xpipe.codec.JsonCodec;
import com.ctrip.xpipe.redis.core.entity.DcMeta;
import com.ctrip.xpipe.redis.core.metaserver.DcMetaReloadResult;
import com.ctrip.xpipe.redis.meta.server.cluster.ClusterServerInfo;
import com.ctrip.xpipe.redis.meta.server.cluster.ClusterServers;
import com.ctrip.xpipe.redis.meta.server.cluster.CurrentClusterServer;
import com.ctrip.xpipe.redis.meta.server.meta.DcMetaReloader;
import com.ctrip.xpipe.spring.RestTemplateFactory;
import com.ctrip.xpipe.utils.VisibleForTesting;
import com.ctrip.xpipe.utils.XpipeThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestOperations;

import javax.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Make every MetaServer of this dc apply fresh DcMeta now, with ONE console getDcMeta per dc:
 *
 * <ol>
 *     <li>{@code POST /api/dcmeta/reload} (called by console): this instance pulls DcMeta from console once,
 *     encodes it, then applies it locally and POSTs the same JSON to every peer in parallel.</li>
 *     <li>{@code POST /api/dcmeta/apply?ageMilli=} (peer to peer): apply the given DcMeta, no console call.
 *     {@code ageMilli} is how long ago the pull started, measured on the sender's clock; the peer turns it into a
 *     load time on its OWN clock, so clock skew between instances never decides which DcMeta is newer.</li>
 * </ol>
 * Both apply through {@link DcMetaReloader#apply}, the same compare/apply path as the periodic refresh, so
 * META_MODIFY_PROTECT_COUNT, the meta.sync.delay window and the rate-limited priority re-election all behave the same.
 * The response has one {@link DcMetaReloadResult} (success, or failed with the reason) per instance; it returns once
 * meta is live, not once keepers switched. A failed pull is not retried: the periodic refresh pulls again anyway.
 */
@RestController
public class DcMetaReloadController {

    private static final Logger logger = LoggerFactory.getLogger(DcMetaReloadController.class);

    public static final String PATH_APPLY = "/api/dcmeta/apply";

    static final int PEER_SO_TIMEOUT_MILLI = 30_000;

    @Autowired
    private DcMetaReloader dcMetaReloader;

    @Autowired
    private ClusterServers<?> clusterServers;

    @Autowired
    private CurrentClusterServer currentClusterServer;

    private final ExecutorService peerExecutor = Executors.newFixedThreadPool(8, XpipeThreadFactory.create("DcMetaReloadPeer"));

    private volatile RestOperations peerRestTemplate;

    @PreDestroy
    public void destroy() {
        peerExecutor.shutdownNow();
    }

    @RequestMapping(path = DcMetaReloadResult.PATH_RELOAD, method = RequestMethod.POST, produces = MediaType.APPLICATION_JSON_UTF8_VALUE)
    public List<DcMetaReloadResult> reload() {
        int currentId = currentClusterServer.getServerId();
        String currentAddress = address(currentClusterServer.getClusterInfo());
        Map<Integer, ClusterServerInfo> peers = new LinkedHashMap<>(clusterServers.allClusterServerInfos());
        peers.remove(currentId);

        DcMetaReloader.Pulled pulled;
        String json;
        try {
            pulled = dcMetaReloader.pull();
            // encode before applying: once applied the DcMeta is live and may be mutated by clusterModified
            json = JsonCodec.INSTANCE.encode(pulled.getDcMeta());
        } catch (Exception e) {
            // without DcMeta nobody can apply; report every instance so console sees the whole dc failed
            String message = "pull from console failed: " + rootMessage(e);
            List<DcMetaReloadResult> results = new ArrayList<>();
            results.add(failed(currentId, currentAddress, message));
            for (Map.Entry<Integer, ClusterServerInfo> peer : peers.entrySet()) {
                results.add(failed(peer.getKey(), address(peer.getValue()), message));
            }
            logger.warn("[reload]{}", results);
            return results;
        }

        Map<Integer, Future<DcMetaReloadResult>> futures = new LinkedHashMap<>();
        for (Map.Entry<Integer, ClusterServerInfo> peer : peers.entrySet()) {
            int serverId = peer.getKey();
            String address = address(peer.getValue());
            futures.put(serverId, peerExecutor.submit(() -> applyOnPeer(serverId, address, json, pulled.getLoadTime())));
        }

        List<DcMetaReloadResult> results = new ArrayList<>();
        results.add(applyLocal(currentId, currentAddress, pulled.getDcMeta(), pulled.getLoadTime()));
        for (Map.Entry<Integer, Future<DcMetaReloadResult>> entry : futures.entrySet()) {
            String address = address(peers.get(entry.getKey()));
            try {
                results.add(entry.getValue().get(PEER_SO_TIMEOUT_MILLI + 5000L, TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                entry.getValue().cancel(true);
                results.add(failed(entry.getKey(), address, "timeout"));
            } catch (ExecutionException e) {
                results.add(failed(entry.getKey(), address, rootMessage(e.getCause())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                results.add(failed(entry.getKey(), address, "interrupted"));
            }
        }
        logger.info("[reload]{}", results);
        return results;
    }

    /** Peer side: apply the DcMeta pulled {@code ageMilli} ago by the instance console called. */
    @RequestMapping(path = PATH_APPLY, method = RequestMethod.POST,
            consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_UTF8_VALUE)
    public DcMetaReloadResult apply(@RequestParam("ageMilli") long ageMilli, @RequestBody String dcMetaJson) {
        // load time on this instance's clock; only network latency is added, covered by meta.sync.delay
        long loadTime = System.currentTimeMillis() - Math.max(0, ageMilli);
        int serverId = currentClusterServer.getServerId();
        String address = address(currentClusterServer.getClusterInfo());
        DcMeta dcMeta;
        try {
            dcMeta = JsonCodec.INSTANCE.decode(dcMetaJson, DcMeta.class);
        } catch (Exception e) {
            return DcMetaReloadResult.failed(serverId, address, "decode DcMeta failed: " + rootMessage(e));
        }
        return applyLocal(serverId, address, dcMeta, loadTime);
    }

    @VisibleForTesting
    DcMetaReloadResult applyLocal(int serverId, String address, DcMeta dcMeta, long loadTime) {
        try {
            String notApplied = dcMetaReloader.apply(dcMeta, loadTime);
            if (notApplied != null) {
                logger.warn("[applyLocal] not applied: {}", notApplied);
                return DcMetaReloadResult.failed(serverId, address, notApplied);
            }
            return DcMetaReloadResult.success(serverId, address);
        } catch (Exception e) {
            // e.g. a DcMeta that cannot be built: report this instance, keep the peers' results
            logger.warn("[applyLocal] fail: {}", rootMessage(e));
            return DcMetaReloadResult.failed(serverId, address, rootMessage(e));
        }
    }

    /** {@code loadTime} is on this instance's clock; the peer only gets the age, measured right before sending. */
    private DcMetaReloadResult applyOnPeer(int serverId, String address, String json, long loadTime) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        long ageMilli = System.currentTimeMillis() - loadTime;
        DcMetaReloadResult result = peerRestTemplate().postForObject(
                "http://" + address + PATH_APPLY + "?ageMilli=" + ageMilli,
                new HttpEntity<>(json, headers), DcMetaReloadResult.class);
        if (result == null) {
            return DcMetaReloadResult.failed(serverId, address, "empty response");
        }
        return result.setServerId(serverId).setAddress(address);
    }

    private RestOperations peerRestTemplate() {
        if (peerRestTemplate == null) {
            synchronized (this) {
                if (peerRestTemplate == null) {
                    peerRestTemplate = RestTemplateFactory.createCommonsHttpRestTemplateWithRetry(0, 10, 1200, PEER_SO_TIMEOUT_MILLI);
                }
            }
        }
        return peerRestTemplate;
    }

    private static DcMetaReloadResult failed(int serverId, String address, String message) {
        return DcMetaReloadResult.failed(serverId, address, message);
    }

    private static String address(ClusterServerInfo info) {
        return info == null ? null : info.getIp() + ":" + info.getPort();
    }

    private static String rootMessage(Throwable th) {
        if (th == null) {
            return null;
        }
        if (th instanceof IllegalStateException && th.getMessage() != null) {
            // e.g. pull failures: already readable
            return th.getMessage();
        }
        Throwable root = th;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + (root.getMessage() == null ? "" : ": " + root.getMessage());
    }
}
