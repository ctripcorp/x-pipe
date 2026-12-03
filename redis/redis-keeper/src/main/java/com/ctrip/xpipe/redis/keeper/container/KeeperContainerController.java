package com.ctrip.xpipe.redis.keeper.container;

import com.ctrip.xpipe.api.command.CommandFuture;
import com.ctrip.xpipe.redis.core.entity.GcOrphanStoreResult;
import com.ctrip.xpipe.redis.core.entity.KeeperDiskInfo;
import com.ctrip.xpipe.redis.core.entity.KeeperInstanceMeta;
import com.ctrip.xpipe.redis.core.entity.KeeperTransMeta;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import com.ctrip.xpipe.redis.core.store.ReplId;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.exception.RedisKeeperRuntimeException;
import com.ctrip.xpipe.redis.keeper.container.resp.RestResp;
import com.ctrip.xpipe.redis.keeper.container.resp.UnclosedHandlesResp;
import com.ctrip.xpipe.redis.keeper.ratelimit.CompositeLeakyBucket;
import com.ctrip.xpipe.redis.keeper.ratelimit.SyncRateManager;
import com.ctrip.xpipe.redis.keeper.store.searcher.CmdKeyItem;
import com.ctrip.xpipe.spring.AbstractController;
import com.ctrip.xpipe.utils.StringUtil;
import com.google.common.base.Function;
import com.google.common.collect.FluentIterable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
@RestController
@RequestMapping("/keepers")
public class KeeperContainerController extends AbstractController {
    @Autowired
    private KeeperContainerService keeperContainerService;

    @Autowired
    private CompositeLeakyBucket leakyBucket;

    @Autowired
    private SyncRateManager syncRateManager;

    @Autowired
    private ContainerResourceManager containerResourceManager;

    @PostMapping("/limit/totalIO")
    public boolean setTotalIOLimit(@RequestParam int limit) {
        this.syncRateManager.setTotalIOLimit(Math.max(0, limit));
        return true;
    }

    @GetMapping("/limit/totalIO")
    public int getTotalIOLimit() {
        return syncRateManager.getTotalIOLimit();
    }

    @DeleteMapping("/rdb/release")
    public boolean releaseRdb(@RequestBody KeeperTransMeta keeperTransMeta) throws IOException {
        logger.info("[releaseRdb]{}", keeperTransMeta);
        keeperContainerService.releaseRdb(ReplId.from(keeperTransMeta.getReplId()));
        return true;
    }

    @RequestMapping(method = RequestMethod.POST)
    public void add(@RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[add]{}", keeperTransMeta);
        keeperContainerService.add(keeperTransMeta);
    }

    @RequestMapping(value = "/clusters/" + CLUSTER_NAME_PATH_VARIABLE + "/shards/" + SHARD_NAME_PATH_VARIABLE, method = RequestMethod.POST)
    public void addOrStart(@RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[addOrStart]{}", keeperTransMeta);
        keeperContainerService.addOrStart(keeperTransMeta);
    }

    @RequestMapping(method = RequestMethod.GET)
    public List<KeeperInstanceMeta> list() {
        logger.info("[list]");
        List<KeeperInstanceMeta> keepers = FluentIterable.from(keeperContainerService.list()).transform(
                new Function<RedisKeeperServer, KeeperInstanceMeta>() {
                    @Override
                    public KeeperInstanceMeta apply(RedisKeeperServer server) {
                        return server.getKeeperInstanceMeta();
                    }
                }).toList();
        return keepers;
    }

    @RequestMapping(value = "/size", method = RequestMethod.GET)
    public Integer listSize() {
        List<KeeperInstanceMeta> keepers = list();
        return keepers.size();
    }

    @GetMapping(value = "/port/{port}")
    public KeeperInstanceMeta infoPort(@PathVariable int port) {
        logger.info("[infoPort] {}", port);
        Optional<RedisKeeperServer> optional = keeperContainerService.list().stream()
                .filter(redisKeeperServer -> redisKeeperServer.getListeningPort() == port)
                .findFirst();

        if (optional.isPresent()) {
            return optional.get().getKeeperInstanceMeta();
        } else {
            return new KeeperInstanceMeta();
        }
    }

    @GetMapping(value = "/disk")
    public KeeperDiskInfo infoDisk() {
        return keeperContainerService.infoDisk();
    }

    /** Health of all keepers of this container, aggregated here: a few counters, not one entry per keeper. */
    @GetMapping(value = "/health/summary")
    public KeeperContainerHealthSummary healthSummary() {
        KeeperContainerHealthSummary summary = keeperContainerService.healthSummary();
        logger.debug("[healthSummary]{}", summary);
        return summary;
    }

    /** keeper-tfs-m6 §8: handles whose close failed and are retried in the background. */
    @GetMapping(value = "/unclosed-handles")
    public UnclosedHandlesResp unclosedHandles() {
        logger.info("[unclosedHandles]");
        return UnclosedHandlesResp.from(containerResourceManager.getDeferredHandleCloser(), System.currentTimeMillis());
    }

    @PostMapping("/health/recover")
    public String recoverHealthState(@RequestBody KeeperTransMeta keeperTransMeta) {
        if (keeperTransMeta == null || keeperTransMeta.getReplId() == null) {
            return "replId is required";
        }
        logger.info("[recoverHealthState]{}", keeperTransMeta);
        try {
            keeperContainerService.recoverHealthState(ReplId.from(keeperTransMeta.getReplId()));
            return "OK";
        } catch (RedisKeeperRuntimeException e) {
            String reason = e.getErrorMessage() == null
                    ? e.getMessage() : e.getErrorMessage().getErrorMessage();
            logger.warn("[recoverHealthState][fail]{}", keeperTransMeta, e);
            return StringUtil.isEmpty(reason) ? e.getClass().getSimpleName() : reason;
        } catch (Exception e) {
            String reason = e.getMessage();
            logger.warn("[recoverHealthState][fail]{}", keeperTransMeta, e);
            return StringUtil.isEmpty(reason) ? e.getClass().getSimpleName() : reason;
        }
    }

    /**
     * Recover every keeper of this container (RECOVERED_PENDING → HEALTHY; HEALTHY is a no-op, other states are
     * rejected per keeper).
     * @return replId → "OK" or the reason that keeper was not recovered
     */
    @PostMapping("/health/recover/all")
    public Map<Long, String> recoverAllHealthState() {
        logger.info("[recoverAllHealthState]");
        return keeperContainerService.recoverAllHealthState();
    }

    @PostMapping("/election/reset" )
    public boolean resetElection(@RequestBody KeeperTransMeta keeperTransMeta) {
        logger.info("[resetElection]{}", keeperTransMeta);
        keeperContainerService.resetElection(ReplId.from(keeperTransMeta.getReplId()));
        return true;
    }

    @RequestMapping(value = "/clusters/" + CLUSTER_NAME_PATH_VARIABLE + "/shards/" + SHARD_NAME_PATH_VARIABLE, method = RequestMethod.DELETE)
    public void remove(@PathVariable String clusterName, @PathVariable String shardName, @RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[remove]{},{},{}", clusterName, shardName, keeperTransMeta);
        keeperContainerService.remove(ReplId.from(keeperTransMeta.getReplId()));
    }

    @RequestMapping(value = "/clusters/" + CLUSTER_NAME_PATH_VARIABLE + "/shards/" + SHARD_NAME_PATH_VARIABLE + "/release", method = RequestMethod.PUT)
    public void release(@PathVariable String clusterName, @PathVariable String shardName, @RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[release]{},{},{}", clusterName, shardName, keeperTransMeta);
        keeperContainerService.release(ReplId.from(keeperTransMeta.getReplId()));
    }

    /** keeper-tfs-m7: raw TFS store-root directory listing for the metaserver's orphan GC round. */
    @GetMapping(value = "/gc/dirs")
    public List<String> listGcDirs() {
        logger.info("[listGcDirs]");
        return keeperContainerService.listStoreDirNames();
    }

    /** keeper-tfs-m7: fallback delete of a TFS store this container has no live keeper for. */
    @RequestMapping(value = "/gc/{repl_id}", method = RequestMethod.PUT)
    public GcOrphanStoreResult gc(@PathVariable("repl_id") long replId) {
        logger.info("[gc]{}", replId);
        return keeperContainerService.gcOrphanStore(replId);
    }

    /** keeper-tfs-m7: batch form of {@link #gc} — one request for a GC-round candidate chunk. */
    @RequestMapping(value = "/gc", method = RequestMethod.PUT)
    public List<GcOrphanStoreResult> gcBatch(@RequestBody List<Long> replIds) {
        logger.info("[gcBatch]{}", replIds);
        return keeperContainerService.gcOrphanStores(replIds);
    }

    @RequestMapping(value = "/clusters/" + CLUSTER_NAME_PATH_VARIABLE + "/shards/" + SHARD_NAME_PATH_VARIABLE + "/start", method = RequestMethod.PUT)
    public void start(@PathVariable String clusterName, @PathVariable String shardName, @RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[start]{},{},{}", clusterName, shardName, keeperTransMeta);
        keeperContainerService.start(ReplId.from(keeperTransMeta.getReplId()));
    }

    @RequestMapping(value = "/clusters/" + CLUSTER_NAME_PATH_VARIABLE + "/shards/" + SHARD_NAME_PATH_VARIABLE + "/stop", method = RequestMethod.PUT)
    public void stop(@PathVariable String clusterName, @PathVariable String shardName, @RequestBody KeeperTransMeta keeperTransMeta) {

        logger.info("[stop]{},{},{}", clusterName, shardName, keeperTransMeta);
        keeperContainerService.stop(ReplId.from(keeperTransMeta.getReplId()));
    }

    @RequestMapping(value = "/leakybucket", method = RequestMethod.GET)
    public LeakyBucketInfo getLeakyBucketInfo() {
        return new LeakyBucketInfo(!leakyBucket.isClosed(), leakyBucket.getTotalSize(), leakyBucket.references());
    }

    @GetMapping(value = "/repl/{repl_id}/command/keys")
    public DeferredResult<RestResp<List<CmdKeyItem>>> searchCmdKeys(@PathVariable String repl_id, @RequestParam String uuid,
                                                                    @RequestParam long begGno, @RequestParam long endGno) throws Exception {
        DeferredResult<RestResp<List<CmdKeyItem>>> response = new DeferredResult<>(600 * 1000L);
        if (null == repl_id || StringUtil.isEmpty(uuid) || begGno <= 0 || endGno <= 0 || begGno > endGno) {
            response.setResult(RestResp.fail(400, "Invalidate params"));
        } else {
            try {
                ReplId replId = new ReplId(Long.parseLong(repl_id));
                CommandFuture<List<CmdKeyItem>> future = keeperContainerService.searchKeeperCmdKeys(replId, uuid, begGno, endGno);
                future.addListener(commandFuture -> {
                    if (commandFuture.isSuccess()) {
                        response.setResult(RestResp.success(commandFuture.get()));
                    } else {
                        response.setResult(RestResp.fail(500, commandFuture.cause().getMessage()));
                    }
                });
            } catch (Exception e) {
                response.setResult(RestResp.fail(500, e.getMessage()));
            }
        }

        return response;
    }

    private class LeakyBucketInfo {
        private boolean open;
        private int size;
        private int availablePermits;

        public LeakyBucketInfo(boolean open, int size, int availablePermits) {
            this.open = open;
            this.size = size;
            this.availablePermits = availablePermits;
        }

        public boolean isOpen() {
            return open;
        }

        public int getSize() {
            return size;
        }

        public int getAvailablePermits() {
            return availablePermits;
        }
    }

}
