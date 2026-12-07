package com.ctrip.xpipe.redis.keeper.container;


import com.ctrip.xpipe.api.cluster.LeaderElectorManager;
import com.ctrip.xpipe.api.command.CommandFuture;
import com.ctrip.xpipe.api.foundation.FoundationService;
import com.ctrip.xpipe.api.lifecycle.TopElement;
import com.ctrip.xpipe.api.observer.Observable;
import com.ctrip.xpipe.api.observer.Observer;
import com.ctrip.xpipe.exception.ErrorMessage;
import com.ctrip.xpipe.lifecycle.AbstractLifecycle;
import com.ctrip.xpipe.lifecycle.LifecycleHelper;
import com.ctrip.xpipe.redis.core.entity.*;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerErrorCode;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import com.ctrip.xpipe.redis.core.meta.HealthState;
import com.ctrip.xpipe.redis.core.meta.KeeperState;
import com.ctrip.xpipe.redis.core.redis.operation.parser.GeneralRedisOpParser;
import com.ctrip.xpipe.redis.core.store.ReplId;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServerState;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.KeeperContainerConfig;
import com.ctrip.xpipe.redis.keeper.config.KeeperResourceManager;
import com.ctrip.xpipe.redis.keeper.config.ReplDelayConfigCache;
import com.ctrip.xpipe.redis.keeper.exception.RedisKeeperRuntimeException;
import com.ctrip.xpipe.redis.keeper.health.DiskHealthChecker;
import com.ctrip.xpipe.redis.keeper.health.TfsHealthChecker;
import com.ctrip.xpipe.redis.keeper.impl.DefaultRedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.monitor.KeepersMonitorManager;
import com.ctrip.xpipe.redis.keeper.ratelimit.SyncRateManager;
import com.ctrip.xpipe.redis.keeper.storage.AsyncFileSystem;
import com.ctrip.xpipe.redis.keeper.storage.AsyncFileSystemHelper;
import com.ctrip.xpipe.redis.keeper.storage.TailCacheFileSystem;
import com.ctrip.xpipe.redis.keeper.store.TfsStoreDeleter;
import com.ctrip.xpipe.redis.keeper.store.searcher.CmdKeyItem;
import com.ctrip.xpipe.redis.keeper.store.searcher.GtidCommandSearcher;
import com.ctrip.xpipe.utils.VisibleForTesting;
import com.ctrip.xpipe.utils.XpipeThreadFactory;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * @author Jason Song(song_s@ctrip.com)
 */
@Service
public class KeeperContainerService extends AbstractLifecycle implements TopElement, Observer {
	
	@Autowired
	KeeperConfig keeperConfig;
    @Autowired
    private LeaderElectorManager leaderElectorManager;
    @Autowired
    private KeeperContainerConfig keeperContainerConfig;
    @Autowired
    private KeepersMonitorManager keepersMonitorManager;
    @Autowired
    private KeeperResourceManager resourceManager;
    @Autowired
    private ContainerResourceManager containerResourceManager;
    @Autowired
    private GeneralRedisOpParser redisOpParser;
    @Autowired
    private DiskHealthChecker diskHealthChecker;
    @Autowired
    private TfsHealthChecker tfsHealthChecker;
    @Autowired
    private SyncRateManager syncRateManager;
    @Autowired
    private ReplDelayConfigCache replDelayConfigCache;

    private Map<String, RedisKeeperServer> redisKeeperServers = Maps.newConcurrentMap();

    private ExecutorService searcherExecutor;

    private ExecutorService gcExecutor;
    private volatile TailCacheMemoryMetricReporter tailCacheMemoryMetricReporter;

    private Logger logger = LoggerFactory.getLogger(KeeperContainerService.class);

    @Override
    protected void doInitialize() throws Exception {
        this.diskHealthChecker.addObserver(this);
        this.tfsHealthChecker.bindKeepers(this::list);
        this.tfsHealthChecker.addObserver(this);
        this.searcherExecutor = new ThreadPoolExecutor(1, 5, 1L, TimeUnit.MINUTES,
                new ArrayBlockingQueue<>(128), XpipeThreadFactory.create("keeper-searcher"));
        int gcParallelism = Math.max(1, keeperConfig.getOrphanStoreGcParallelism());
        this.gcExecutor = Executors.newFixedThreadPool(gcParallelism, XpipeThreadFactory.create("keeper-orphan-gc"));
    }

    @Override
    protected void doStart() throws Exception {
        super.doStart();
        TailCacheMemoryMetricReporter reporter = new TailCacheMemoryMetricReporter(
                () -> containerResourceManager.getExistingTailCacheFileSystem().map(TailCacheFileSystem::getMemoryStats));
        reporter.start();
        this.tailCacheMemoryMetricReporter = reporter;
    }

    @Override
    protected void doStop() throws Exception {
        stopTailCacheMemoryMetricReporter();
        super.doStop();
    }

    private void stopTailCacheMemoryMetricReporter() {
        TailCacheMemoryMetricReporter reporter = tailCacheMemoryMetricReporter;
        if (reporter != null) {
            reporter.stop();
            tailCacheMemoryMetricReporter = null;
        }
    }

    @Override
    protected void doDispose() throws Exception {
        // process exit: registry has stopped every keeper, nothing writes; free stores before the FS goes down
        for (RedisKeeperServer keeperServer : redisKeeperServers.values()) {
            try {
                keeperServer.release();
            } catch (Throwable th) {
                logger.warn("[doDispose][release]{}", keeperServer, th);
            }
        }
        this.searcherExecutor.shutdown();
        this.gcExecutor.shutdown();
        stopTailCacheMemoryMetricReporter();
        containerResourceManager.shutdownAsyncFileSystem();
    }

    @Override
    public void update(Object args, Observable source) {
        if (source instanceof TfsHealthChecker) {
            // payload is the replId; every keeper publishes its own latch node, not just the leader.
            // No resetThrottled here: publishing is a plain setData, paced by the checker's own budget, and the
            // state machine already damps flapping (DOWN parks in RECOVERED_PENDING, SICK is never published).
            // The 600s reset interval used to delay even an active keeper's DOWN by up to ten minutes.
            RedisKeeperServer keeper = redisKeeperServers.get((String) args);
            if (keeper == null) {
                return;
            }
            logger.info("[tfs_health][{}] publish election data, healthState={}",
                    args, keeper.getCurrentKeeperMeta() == null
                            ? null : keeper.getCurrentKeeperMeta().getHealthState());
            // success tells the checker the state reached zk; a throttled/failed round is retried next tick
            publishHealth(keeper, (String) args);
        } else if (args instanceof HealthState && !((HealthState) args).isUp()) {
            // container-wide fault: the keepers MetaServer made active have to step down. Not latch leadership:
            // with health/priority-aware election the first latch node is not necessarily the active keeper.
            for (RedisKeeperServer keeper : redisKeeperServers.values()) {
                if (!isActiveKeeper(keeper) || resetThrottled(keeper)) {
                    continue;
                }
                logger.info("[container_unhealthy][{}] reset active keeper", keeper.getReplId());
                keeper.resetElection();
            }
        }
    }

    /** Role assigned by MetaServer (ACTIVE / BACKUP ...), the one that actually serves. */
    static boolean isActiveKeeper(RedisKeeperServer keeper) {
        try {
            RedisKeeperServerState state = keeper.getRedisKeeperServerState();
            KeeperState keeperState = state == null ? null : state.keeperState();
            return keeperState != null && keeperState.isActive();
        } catch (Throwable th) {
            return false;
        }
    }

    /**
     * Publish election data and acknowledge the health state that was on the meta when publishing. If the meta
     * changed meanwhile the published bytes may be either value, so nothing is acknowledged and the checker
     * retries on its next check.
     */
    private boolean publishHealth(RedisKeeperServer keeper, String tenant) {
        HealthState before = healthOnMeta(keeper);
        if (!keeper.publishElectionData()) {
            return false;
        }
        if (before == healthOnMeta(keeper)) {
            tfsHealthChecker.onElectionReset(tenant, before);
        }
        return true;
    }

    private static HealthState healthOnMeta(RedisKeeperServer keeper) {
        KeeperMeta meta = keeper.getCurrentKeeperMeta();
        return HealthState.parse(meta == null ? null : meta.getHealthState());
    }

    private boolean resetThrottled(RedisKeeperServer keeper) {
        long currentTime = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
        long lastResetTime = keeper.getLastElectionResetTime();
        if (lastResetTime <= currentTime
                && currentTime - lastResetTime < keeperContainerConfig.keeperLeaderResetMinInterval()) {
            logger.debug("[health][{}] last reset at: {}, skip", keeper.getReplId(), lastResetTime);
            return true;
        }
        return false;
    }

    public RedisKeeperServer add(KeeperTransMeta keeperTransMeta) {
        KeeperMeta keeperMeta = keeperTransMeta.getKeeperMeta();
        fillContainerKeeperIp(keeperMeta);
        enrichKeeperMetaFromKeeperTransMeta(keeperMeta, keeperTransMeta);

        String keeperServerKey = assembleKeeperServerKey(keeperTransMeta);
        if (!redisKeeperServers.containsKey(keeperServerKey)) {
            synchronized (this) {
                if (!redisKeeperServers.containsKey(keeperServerKey)) {
                    if (!containerResourceManager.applyPort(keeperMeta.getPort())) {
                        throw new RedisKeeperRuntimeException(
                                new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_ALREADY_EXIST,
                                        String.format("Add keeper for cluster %d shard %d failed since port %d is already used",
                                                keeperTransMeta.getClusterDbId(), keeperTransMeta.getShardDbId(), keeperMeta.getPort())),
                                null);
                    }

                    File baseDir = getReplicationStoreDir(keeperMeta);
                    DefaultRedisKeeperServer redisKeeperServer = new DefaultRedisKeeperServer(keeperTransMeta.getReplId(), keeperMeta,
                            keeperConfig, baseDir, leaderElectorManager, keepersMonitorManager, resourceManager, syncRateManager,
                            redisOpParser, containerResourceManager.getAsyncFileSystem(), replDelayConfigCache,
                            keeperContainerConfig.isTfsMode());

                    try {
                        register(redisKeeperServer);
                        redisKeeperServers.put(keeperServerKey, redisKeeperServer);
                        return redisKeeperServer;
                    } catch (Throwable regTh) {
                        logger.info("[add] register fail", regTh);
                        try {
                            deRegister(redisKeeperServer);
                        } catch (Throwable deregTh) {
                            logger.info("[add][rollback] deregister fail", deregTh);
                        }
                        if (!redisKeeperServer.getLifecycleState().isDisposed()) {
                            try {
                                LifecycleHelper.stopIfPossible(redisKeeperServer);
                                LifecycleHelper.disposeIfPossible(redisKeeperServer);
                            } catch (Throwable th) {
                                logger.info("[add][rollback] dispose fail", th);
                            }
                        }
                        // stop/dispose no longer free the store
                        releaseQuietly(redisKeeperServer);
                        if (!redisKeeperServers.containsKey(keeperServerKey)) {
                            containerResourceManager.releasePort(keeperMeta.getPort());
                        }

                        throw new RedisKeeperRuntimeException(
                                new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                                        String.format("Add keeper for cluster %d shard %d failed",
                                                keeperTransMeta.getClusterDbId(), keeperTransMeta.getShardDbId())), regTh);
                    }
                }
            }
        }

        throw new RedisKeeperRuntimeException(
                new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_ALREADY_EXIST,
                        String.format("Keeper already exists for cluster %d shard %d",
                                keeperTransMeta.getClusterDbId(), keeperTransMeta.getShardDbId())), null);
    }

    public CommandFuture<List<CmdKeyItem>> searchKeeperCmdKeys(ReplId replId, String uuid, long begGno, long endGno) {
        RedisKeeperServer redisKeeperServer = redisKeeperServers.get(replId.toString());
        if (null == redisKeeperServer) {
            throw new RedisKeeperRuntimeException("unfound keeper " + replId);
        } else if (!redisKeeperServer.getLifecycleState().isStarted()) {
            throw new RedisKeeperRuntimeException("keeper state " + redisKeeperServer.getLifecycleState().getPhaseName());
        }

        GtidCommandSearcher searcher = redisKeeperServer.createCmdKeySearcher(uuid, begGno, endGno);
        return searcher.execute(searcherExecutor);
    }

    public RedisKeeperServer addOrStart(KeeperTransMeta keeperTransMeta) {
        String keeperServerKey = assembleKeeperServerKey(keeperTransMeta);
        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);
        if (keeperServer == null) {
            return add(keeperTransMeta);
        }

        start(ReplId.from(keeperTransMeta.getReplId()));

        return keeperServer;
    }

    public List<RedisKeeperServer> list() {
        return Lists.newArrayList(redisKeeperServers.values());
    }

    /**
     * Published health of every keeper of this container, counted here so a caller gets a few counters instead of
     * one entry per keeper. Same source as {@code GET /keepers}: the keeper's current meta.
     */
    public KeeperContainerHealthSummary healthSummary() {
        KeeperContainerHealthSummary summary = new KeeperContainerHealthSummary();
        for (RedisKeeperServer keeper : redisKeeperServers.values()) {
            KeeperMeta meta = keeper.getCurrentKeeperMeta();
            summary.add(meta == null ? null : meta.getHealthState());
        }
        return summary;
    }

    public KeeperDiskInfo infoDisk() {
        return diskHealthChecker.getResult();
    }

    public void recoverHealthState(ReplId replId) {
        String keeperServerKey = replId.toString();
        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_EXIST,
                            String.format("Recover health for %s failed since keeper doesn't exist", replId)), null);
        }
        if (!keeperServer.getLifecycleState().isStarted()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_STARTED,
                            String.format("Keeper for %s has not started", replId)), null);
        }
        if (!keeperServer.isTfsMode()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Recover health for %s failed since keeper is not in TFS mode", replId)), null);
        }
        if (!tfsHealthChecker.recoverToHealthy(keeperServer)) {
            String state = keeperServer.getCurrentKeeperMeta() == null
                    ? null : keeperServer.getCurrentKeeperMeta().getHealthState();
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Recover health for %s rejected in state %s", replId, state)), null);
        }
        if (!tfsHealthChecker.publishUnlimited()) {
            // Accepted: the health checker publishes HEALTHY in batches within the container's publish budget,
            // so a bulk recovery does not re-elect thousands of shards at once.
            logger.info("[recoverHealthState][{}] accepted, published by the health checker in batches", replId);
            return;
        }
        // Unlimited: publish right away. A failed publication remains pending in the checker.
        tfsHealthChecker.markPublishing(keeperServer);
        if (!publishHealth(keeperServer, keeperServerKey)) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Recover health for %s failed to publish election data", replId)), null);
        }
    }

    /**
     * Container-level recovery: {@link #recoverHealthState} for every keeper of this container, one HTTP call
     * instead of one per keeper. Each keeper succeeds or fails on its own.
     *
     * @return replId → "OK", or the reason that keeper was not recovered
     */
    public Map<Long, String> recoverAllHealthState() {
        Map<Long, String> results = new TreeMap<>();
        for (RedisKeeperServer keeper : new ArrayList<>(redisKeeperServers.values())) {
            Long replId = keeper.getReplId() == null ? null : keeper.getReplId().id();
            if (replId == null) {
                continue;
            }
            try {
                recoverHealthState(keeper.getReplId());
                results.put(replId, RECOVER_OK);
            } catch (RedisKeeperRuntimeException e) {
                String reason = e.getErrorMessage() == null ? e.getMessage() : e.getErrorMessage().getErrorMessage();
                results.put(replId, reason == null ? e.getClass().getSimpleName() : reason);
            } catch (Throwable th) {
                results.put(replId, th.getMessage() == null ? th.getClass().getSimpleName() : th.getMessage());
            }
        }
        logger.info("[recoverAllHealthState]{}", results);
        return results;
    }

    public static final String RECOVER_OK = "OK";

    public void resetElection(ReplId replId) {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_EXIST,
                            String.format("Reset election for %s failed since keeper doesn't exist", replId)), null);
        }

        if (!keeperServer.getLifecycleState().isStarted()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_STARTED,
                            String.format("Keeper for %s has not started", replId)), null);
        }

        keeperServer.resetElection();
    }

    public void releaseRdb(ReplId replId) throws IOException {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_EXIST,
                            String.format("Release rdb for %s failed since keeper doesn't exist", replId)), null);
        }

        if (!keeperServer.getLifecycleState().isStarted()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_STARTED,
                            String.format("Keeper for %s has not started", replId)), null);
        }

        keeperServer.releaseRdb();
    }

    public void start(ReplId replId) {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_EXIST,
                            String.format("Start keeper for %s failed since keeper doesn't exist", replId)), null);
        }

        if (keeperServer.getLifecycleState().isStarted()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_ALREADY_STARTED,
                            String.format("Keeper for %s already started", replId)), null);
        }

        try {
            keeperServer.start();
        } catch (Throwable ex) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Start keeper failed for %s", replId)), ex);
        }
    }

    public void stop(ReplId replId) {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_NOT_EXIST,
                            String.format("Stop keeper for %s failed since keeper doesn't exist", replId)), null);
        }

        if (keeperServer.getLifecycleState().isStopped()) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.KEEPER_ALREADY_STOPPED,
                            String.format("Keeper for %s already stopped", replId)), null);
        }

        try {
            keeperServer.stop();
            // stop no longer frees the store: hand the TFS lease back; /start reopens lazily
            keeperServer.release();
        } catch (Throwable ex) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Stop keeper failed for %s", replId)), ex);
        }
    }

    public void remove(ReplId replId) {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            return;
        }

        try {
            // 1. stop and dispose keeper server
            deRegister(keeperServer);

            // 2. remove keeper
            removeKeeperCache(keeperServerKey);

            // 3. clean external resources, such as replication stores; emits its own KeeperDestroy event
            keeperServer.destroy();

        } catch (Throwable ex) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Remove keeper failed for %s", replId)), ex);
        } finally {
            releaseQuietly(keeperServer);
        }
    }

    /**
     * Stop the manager (its gc may still run after a failed server stop) and free the store; never throws.
     */
    private void releaseQuietly(RedisKeeperServer keeperServer) {
        try {
            keeperServer.release();
        } catch (Throwable th) {
            logger.error("[releaseQuietly]{}", keeperServer, th);
        }
    }


    /**
     * Like {@link #remove(ReplId)}, but never deletes the replication store — for a shared TFS store
     * that must outlive this keeper instance (e.g. migration, non-holder keepers).
     */
    public void release(ReplId replId) {
        String keeperServerKey = replId.toString();

        RedisKeeperServer keeperServer = redisKeeperServers.get(keeperServerKey);

        if (keeperServer == null) {
            return;
        }

        try {
            // 1. stop and dispose keeper server
            deRegister(keeperServer);

            // 2. remove keeper
            removeKeeperCache(keeperServerKey);
        } catch (Throwable ex) {
            throw new RedisKeeperRuntimeException(
                    new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                            String.format("Release keeper failed for %s", replId)), ex);
        } finally {
            // 3. close external resources without deleting them, even if stop/dispose failed
            releaseQuietly(keeperServer);
        }
    }

    /**
     * Entry names under the TFS store root; the caller keeps only {@code repl_<id>}. Throws when the
     * root can't be listed (or this container isn't TFS), so the caller retries another container
     * instead of reading it as an empty mount.
     */
    public List<String> listStoreDirNames() {
        if (!keeperContainerConfig.isTfsMode()) {
            throw new RedisKeeperRuntimeException(new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                    "not tfs mode, no shared store root"), null);
        }
        String root = StringUtils.trimTrailingCharacter(keeperContainerConfig.getReplicationStoreDir(), '/');
        AsyncFileSystem fs = containerResourceManager.getAsyncFileSystem();
        try {
            List<String> names = AsyncFileSystemHelper.awaitList(() -> fs.list(root), "gc list store root " + root);
            return names == null ? Collections.emptyList() : names;
        } catch (IOException e) {
            throw new RedisKeeperRuntimeException(new ErrorMessage<>(KeeperContainerErrorCode.INTERNAL_EXCEPTION,
                    "list store root failed: " + root), e);
        }
    }

    /**
     * Fallback GC for a TFS store with no live keeper on this container; the delete itself is the same
     * {@link TfsStoreDeleter} destroy uses, with the orphan idle threshold.
     */
    public GcOrphanStoreResult gcOrphanStore(Long replId) {
        if (!keeperContainerConfig.isTfsMode()) {
            return GcOrphanStoreResult.skip(replId, "not tfs mode");
        }
        if (redisKeeperServers.containsKey(ReplId.from(replId).toString())) {
            return GcOrphanStoreResult.skip(replId, "live keeper on this container");
        }
        File baseDir = new File(
                StringUtils.trimTrailingCharacter(keeperContainerConfig.getReplicationStoreDir(), '/'),
                ReplId.from(replId).toString());
        GcOrphanStoreResult result = new TfsStoreDeleter(containerResourceManager.getAsyncFileSystem(),
                keeperConfig.getOrphanStoreMinIdleMilliToGc()).delete(baseDir, ReplId.from(replId));
        logger.info("[gcOrphanStore]{}", result);
        return result;
    }

    /**
     * Batches {@link #gcOrphanStore(Long)} over the transport <b>and</b> runs each replId's
     * safety-check-then-delete concurrently on {@link #gcExecutor} — one request/response for a batch
     * that can have dozens to low hundreds of candidates, with their IO waits overlapping instead of
     * serialized. Every replId's checks and file ops are independent of every other's (different
     * directories, different meta files), so running them concurrently changes nothing about what gets
     * deleted — only how long the whole batch takes wall-clock. {@code gcExecutor} is a small, fixed
     * pool (see {@code keeperConfig.getOrphanStoreGcParallelism}): this is a background task that must
     * never meaningfully compete with normal replication traffic for TFS IOPS, so concurrency here is
     * capped on purpose rather than fanned out to match the batch size.
     * <p>
     * Results line up with {@code replIds} by index, not completion order, so callers never have to
     * care that this ran concurrently.
     */
    public List<GcOrphanStoreResult> gcOrphanStores(List<Long> replIds) {
        List<Future<GcOrphanStoreResult>> futures = new ArrayList<>(replIds.size());
        for (Long replId : replIds) {
            futures.add(gcExecutor.submit(() -> gcOrphanStore(replId)));
        }

        List<GcOrphanStoreResult> results = new ArrayList<>(replIds.size());
        for (int i = 0; i < futures.size(); i++) {
            Long replId = replIds.get(i);
            try {
                results.add(futures.get(i).get());
            } catch (Throwable th) {
                // gcOrphanStore itself never throws; this is only reachable via executor-level failure
                // (rejection, interruption) — never silently drop a candidate from the result list.
                logger.error("[gcOrphanStores][{}] gc task failed", replId, th);
                results.add(GcOrphanStoreResult.fail(replId, th.getMessage()));
            }
        }
        return results;
    }

    private void removeKeeperCache(String keeperServerKey) {
        RedisKeeperServer redisKeeperServer = redisKeeperServers.remove(keeperServerKey);
        if (redisKeeperServer != null) {
            containerResourceManager.releasePort(redisKeeperServer.getListeningPort());
        }
    }

    private void fillContainerKeeperIp(KeeperMeta keeperMeta) {
        if (!StringUtils.hasText(keeperMeta.getHostname())) {
            return;
        }

        String localIp = getLocalIp();
        if (!StringUtils.hasText(localIp) || "0.0.0.0".equals(localIp)) {
            throw new RedisKeeperRuntimeException("invalid local ip for container keeper: " + localIp
                    + ", hostname: " + keeperMeta.getHostname());
        }
        keeperMeta.setIp(localIp);
    }

    @VisibleForTesting
    protected String getLocalIp() {
        return FoundationService.DEFAULT.getLocalIp();
    }

    private RedisKeeperServer doAdd(KeeperTransMeta keeperTransMeta, KeeperMeta keeperMeta) throws Exception {

        File baseDir = getReplicationStoreDir(keeperMeta);
        return createRedisKeeperServer(keeperTransMeta.getReplId(), keeperMeta, baseDir);
    }

    private void enrichKeeperMetaFromKeeperTransMeta(KeeperMeta keeperMeta, KeeperTransMeta keeperTransMeta) {
        ClusterMeta clusterMeta = new ClusterMeta().setDbId(keeperTransMeta.getClusterDbId());
        ShardMeta shardMeta = new ShardMeta().setDbId(keeperTransMeta.getShardDbId());
        shardMeta.setParent(clusterMeta);
        keeperMeta.setParent(shardMeta);
    }

    private RedisKeeperServer createRedisKeeperServer(Long replId, KeeperMeta keeper,
                                                      File baseDir) throws Exception {

        DefaultRedisKeeperServer redisKeeperServer = new DefaultRedisKeeperServer(replId, keeper, keeperConfig,
                baseDir, leaderElectorManager, keepersMonitorManager, resourceManager, syncRateManager,
                redisOpParser, containerResourceManager.getAsyncFileSystem(), replDelayConfigCache,
                keeperContainerConfig.isTfsMode());

        register(redisKeeperServer);
        return redisKeeperServer;
    }

    private void register(RedisKeeperServer redisKeeperServer) throws Exception {
        ComponentRegistryHolder.getComponentRegistry().add(redisKeeperServer);
    }

    private void deRegister(RedisKeeperServer redisKeeperServer) throws Exception {
        ComponentRegistryHolder.getComponentRegistry().remove(redisKeeperServer);
    }

    private File getReplicationStoreDir(KeeperMeta keeperMeta) {
        String baseDir = keeperContainerConfig.getReplicationStoreDir();
        baseDir = StringUtils.trimTrailingCharacter(baseDir, '/');
        if (keeperContainerConfig.isTfsMode()) {
            return new File(baseDir);
        }
        return new File(String.format("%s/replication_store_%s", baseDir, keeperMeta.getPort()));
    }

    private String assembleKeeperServerKey(KeeperTransMeta keeperTransMeta) {
        return ReplId.from(keeperTransMeta.getReplId()).toString();
    }

    @VisibleForTesting
    protected void setRedisKeeperServers(Map<String, RedisKeeperServer> servers) {
        this.redisKeeperServers = servers;
    }

}
