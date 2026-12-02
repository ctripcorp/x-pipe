package com.ctrip.xpipe.redis.console.service.logicalbu;

import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import com.ctrip.xpipe.redis.console.exception.BadRequestException;
import com.ctrip.xpipe.redis.console.model.DcTbl;
import com.ctrip.xpipe.redis.console.model.KeepercontainerTbl;
import com.ctrip.xpipe.redis.console.model.LogicalBuModel;
import com.ctrip.xpipe.redis.console.service.DcService;
import com.ctrip.xpipe.redis.console.service.KeeperContainerCheckerService;
import com.ctrip.xpipe.redis.console.service.LogicalBuService;
import com.ctrip.xpipe.redis.console.util.MetaServerConsoleServiceManagerWrapper;
import com.ctrip.xpipe.redis.core.keeper.KeeperDiskTypeUtils;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import com.ctrip.xpipe.redis.core.metaserver.DcMetaReloadResult;
import com.ctrip.xpipe.utils.VisibleForTesting;
import com.ctrip.xpipe.utils.XpipeThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpStatusCodeException;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Logical-BU level keeper medium switching, executed synchronously. No precheck: the election algorithm on
 * MetaServer is the safety net (priority 0 keepers are not electable, unhealthy TFS keepers are filtered out).
 * <ul>
 *     <li>{@link #switchBM}: LOGICAL_BU_TBL.priority → 0, TFS keepers of the BU stop being electable.</li>
 *     <li>{@link #switchRestore}: LOGICAL_BU_TBL.priority → NULL, TFS keepers go back to their own
 *     REDIS_TBL.keeper_priority, i.e. the state before switchBM.</li>
 *     <li>{@link #resetHealth}: every keeper on the BU's TFS keepercontainers: RECOVERED_PENDING → HEALTHY through the
 *     keepercontainer; priority untouched. Keepers publish the new state to ZK themselves.</li>
 * </ul>
 *
 * <ol>
 *     <li>LOAD: dc names once per request; the TFS keepercontainers of each BU by one indexed query on
 *     KEEPERCONTAINER_TBL.logical_bu_id. The IDCs of a BU are the IDCs of its TFS keepercontainers.</li>
 *     <li>UPDATE_DB (per BU, BUs in parallel): CAS LOGICAL_BU_TBL.priority to the target (skipped when already there).</li>
 *     <li>NOTIFY_META (once per IDC, after all BUs updated): {@code POST /api/dcmeta/reload} so every MetaServer of
 *     the IDC pulls DcMeta now through its periodic-refresh path. MetaServer re-elects priority-changed shards through
 *     its rate limiter ({@code keeper.priority.reelect.rate.per.second}).</li>
 * </ol>
 * Every external call goes through {@link LayeredCaller}, so failures carry layer / stage / target.
 */
@Service
public class LogicalBuKeeperOpsService {

    private static final Logger logger = LoggerFactory.getLogger(LogicalBuKeeperOpsService.class);

    static final Integer TFS_PRIORITY_MIGRATED_TO_BM = 0;
    /** NULL: no override, TFS keepers use REDIS_TBL.keeper_priority again */
    static final Integer TFS_PRIORITY_RESTORED = null;
    static final int BU_CONCURRENCY = 4;
    /** MetaServer side: jitter + getDcMeta + retry + peer fan-out; client read timeout is 60s. */
    static final long RELOAD_WAIT_MILLI = 90_000;
    /**
     * keepercontainer HTTP calls (state listing, recover/all) run on this many threads, shared by all requests.
     * One call per container, so a few dozen threads cover a large BU even when some containers are slow.
     */
    static final int KEEPER_CONCURRENCY = Integer.getInteger("logicalbu.ops.keeper.concurrency", 32);
    /** One keepercontainer call at worst: connect 1.2s + read 6s, retried once (AbstractService defaults). */
    static final long KEEPER_CALL_WORST_MILLI = 15_000;
    static final long KEEPER_WAIT_MARGIN_MILLI = 15_000;
    static final String RECOVER_OK = "OK";

    @Autowired
    private LogicalBuService logicalBuService;

    @Autowired
    private DcService dcService;

    @Autowired
    private MetaServerConsoleServiceManagerWrapper metaServerConsoleServiceManagerWrapper;

    @Autowired
    private KeeperContainerCheckerService keeperContainerCheckerService;

    @Autowired
    private ConsoleConfig consoleConfig;

    private final Set<Long> runningLogicalBus = ConcurrentHashMap.newKeySet();

    /** Per-BU DB updates and per-IDC reloads; the two phases never wait on tasks of their own phase. */
    private ExecutorService executor;

    /** keepercontainer HTTP calls (list + recover/all), shared by all BUs of all requests */
    private ExecutorService keeperExecutor;

    @PostConstruct
    public void init() {
        executor = Executors.newFixedThreadPool(BU_CONCURRENCY, XpipeThreadFactory.create("LogicalBuKeeperOps"));
        keeperExecutor = Executors.newFixedThreadPool(KEEPER_CONCURRENCY, XpipeThreadFactory.create("LogicalBuKeeperOps-keeper"));
    }

    /**
     * One keepercontainer HTTP call on {@link #keeperExecutor}. The pool size bounds the calls in flight; ZK writes
     * are not paced here: keepers publish health within their own per-container budget.
     */
    private <T> Future<T> submitKeeperCall(OpStage stage, KeepercontainerTbl container, String dc,
                                           java.util.function.Supplier<T> call) {
        return keeperExecutor.submit(() -> LayeredCaller.keeper(stage, containerTarget(container), dc, call));
    }

    /**
     * Waiting for {@code calls} keepercontainer calls: they run {@link #KEEPER_CONCURRENCY} at a time, each at most
     * {@link #KEEPER_CALL_WORST_MILLI}, plus a margin for calls of other requests queued in front.
     */
    @VisibleForTesting
    static long keeperWaitMilli(int calls) {
        long rounds = (calls + KEEPER_CONCURRENCY - 1) / KEEPER_CONCURRENCY;
        return rounds * KEEPER_CALL_WORST_MILLI + KEEPER_WAIT_MARGIN_MILLI;
    }

    private static long keeperDeadline(int calls) {
        return System.currentTimeMillis() + keeperWaitMilli(calls);
    }
    @PreDestroy
    public void destroy() {
        if (executor != null) {
            executor.shutdownNow();
        }
        if (keeperExecutor != null) {
            keeperExecutor.shutdownNow();
        }
    }

    /** Synchronous switch to BM. Each logical BU succeeds or fails on its own. */
    public KeeperOpResult switchBM(KeeperOpRequest request) {
        return switchPriority(request, TFS_PRIORITY_MIGRATED_TO_BM, "switchBM");
    }

    /** Synchronous restore: undo switchBM, TFS keepers use their own keeper_priority again. */
    public KeeperOpResult switchRestore(KeeperOpRequest request) {
        return switchPriority(request, TFS_PRIORITY_RESTORED, "switchRestore");
    }

    /**
     * Reset TFS keeper health of the BUs: one {@code POST /keepers/health/recover/all} per TFS keepercontainer of the
     * BU, containers in parallel (RECOVERED_PENDING → HEALTHY; HEALTHY is a no-op; DOWN / SICK are rejected).
     * The keepercontainer accepts and publishes HEALTHY in batches within its own publish budget, so a container with
     * thousands of keepers is one short call and does not re-elect them all at once.
     * LOGICAL_BU_TBL.priority is not touched, so with priority 0 the recovered TFS keepers stay backup.
     *
     * <p>The BUs of one request run one after another, in request order; a BU is done when every container answered
     * (accepted, not yet published). A call failure (container unreachable / timeout, DB error, internal error) stops
     * the request: the remaining BUs are not run ({@link OpErrorCode#NOT_EXECUTED}). Keepers rejected for their state
     * (DOWN / SICK) are reported but do not stop it. All BUs of the request are locked up front: if any is busy,
     * none runs.
     */
    public KeeperOpResult resetHealth(KeeperOpRequest request) {
        validate(request);
        List<Long> ids = new ArrayList<>(new LinkedHashSet<>(request.getLogicalBuIds()));

        List<Long> busy = new ArrayList<>();
        List<Long> locked = new ArrayList<>();
        for (Long id : ids) {
            (runningLogicalBus.add(id) ? locked : busy).add(id);
        }
        try {
            List<LogicalBuOpResult> results = new ArrayList<>();
            if (!busy.isEmpty()) {
                for (Long id : ids) {
                    results.add(busy.contains(id)
                            ? blocked(id, OpErrorCode.OPERATION_CONFLICT, null)
                            : blocked(id, OpErrorCode.NOT_EXECUTED, "busy logical BU " + busy));
                }
                fillMissingNames(results);
                return KeeperOpResult.of(results);
            }

            SharedContext ctx = loadShared();
            Long stoppedAt = null;
            for (Long id : ids) {
                if (stoppedAt != null) {
                    results.add(blocked(id, OpErrorCode.NOT_EXECUTED, "logical BU " + stoppedAt + " failed"));
                    continue;
                }
                LogicalBuOpResult result = resetHealthOne(id, ctx);
                results.add(result);
                if (stopsBatch(result)) {
                    stoppedAt = id;
                }
            }
            fillMissingNames(results);
            return KeeperOpResult.of(results);
        } finally {
            runningLogicalBus.removeAll(locked);
        }
    }

    /** Anything but "some keepers were rejected for their state" stops the rest of the request. */
    private static boolean stopsBatch(LogicalBuOpResult result) {
        if (result.getState() == LogicalBuOpResult.State.SUCCESS) {
            return false;
        }
        for (OpFailure failure : result.getFailures()) {
            if (failure.getCode() != OpErrorCode.RECOVERY_REJECTED) {
                return true;
            }
        }
        return result.getFailures().isEmpty();
    }

    private static LogicalBuOpResult blocked(long logicalBuId, OpErrorCode code, String detail) {
        LogicalBuOpResult result = new LogicalBuOpResult(logicalBuId);
        result.addFailure(OpFailure.console(OpStage.LOAD, code, null, detail));
        result.finish(LogicalBuOpResult.State.BLOCKED);
        return result;
    }

    /**
     * BUs that never ran (busy / not executed / DB down at load) have no name yet: one name lookup for them so the
     * page shows names, not ids. Nothing is queried when every BU already has its name.
     */
    private void fillMissingNames(List<LogicalBuOpResult> results) {
        Set<Long> missing = new HashSet<>();
        for (LogicalBuOpResult r : results) {
            for (OpFailure failure : r.getFailures()) {
                if (failure.getLayer() == OpLayer.CONSOLE_DB) {
                    // DB is failing: another query would only add one more timeout to the answer
                    return;
                }
            }
            if (r.getLogicalBuName() == null) {
                missing.add(r.getLogicalBuId());
            }
        }
        if (missing.isEmpty()) {
            return;
        }
        Map<Long, String> names = loadBuNames(missing);
        for (LogicalBuOpResult r : results) {
            if (r.getLogicalBuName() == null) {
                r.setLogicalBuName(names.get(r.getLogicalBuId()));
            }
        }
    }

    /** One BU; the caller holds the BU lock. */
    private LogicalBuOpResult resetHealthOne(long logicalBuId, SharedContext ctx) {
        LogicalBuOpResult result = new LogicalBuOpResult(logicalBuId);
        try {
            if (ctx.loadFailure != null) {
                result.addFailure(ctx.loadFailure);
                result.finish(LogicalBuOpResult.State.BLOCKED);
                return result;
            }
            LogicalBuModel logicalBu = loadLogicalBu(logicalBuId, result);
            if (logicalBu == null) {
                result.finish(LogicalBuOpResult.State.BLOCKED);
                return result;
            }
            result.setLogicalBuName(logicalBu.getName());
            result.setPriorityBefore(logicalBu.getPriority());
            result.setPriorityAfter(logicalBu.getPriority());

            List<KeepercontainerTbl> containers;
            try {
                containers = tfsContainersOf(logicalBuId, ctx);
            } catch (KeeperOpException e) {
                result.addFailure(e.getFailure());
                result.finish(LogicalBuOpResult.State.BLOCKED);
                return result;
            }
            for (KeepercontainerTbl container : containers) {
                String dc = ctx.dcNames.get(container.getKeepercontainerDc());
                if (dc != null) {
                    result.getIdcs().add(dc);
                }
            }
            recoverContainers(containers, ctx, result);
            result.finish(result.hasFailures() ? LogicalBuOpResult.State.FAILED : LogicalBuOpResult.State.SUCCESS);
            return result;
        } catch (Throwable th) {
            logger.error("[resetHealth][{}] unexpected failure", logicalBuId, th);
            result.addFailure(OpFailure.console(OpStage.RECOVER_HEALTH, OpErrorCode.INTERNAL_ERROR, null, LayeredCaller.rootMessage(th)));
            result.finish(LogicalBuOpResult.State.FAILED);
            return result;
        } finally {
            logger.info("[resetHealth][{}] state={}, keepers={}, failures={}", logicalBuId, result.getState(),
                    result.getKeeperCount(), result.getFailures());
        }
    }

    /**
     * One recover/all per TFS container, in parallel. Keepers that were not recovered (DOWN / SICK / not started ...)
     * are grouped per container and reason, so a container with thousands of keepers stays a few lines.
     */
    private void recoverContainers(List<KeepercontainerTbl> containers, SharedContext ctx,
                                   LogicalBuOpResult result) throws InterruptedException {
        Map<KeepercontainerTbl, Future<Map<Long, String>>> calls = new LinkedHashMap<>();
        for (KeepercontainerTbl container : containers) {
            String dc = ctx.dcNames.get(container.getKeepercontainerDc());
            calls.put(container, submitKeeperCall(OpStage.RECOVER_HEALTH,
                    container, dc, () -> keeperContainerCheckerService.recoverAllHealthState(dc,
                            container.getKeepercontainerIp(), container.getKeepercontainerHostName(),
                            container.getKeepercontainerPort())));
        }

        result.setContainerCount(containers.size());
        long deadline = keeperDeadline(containers.size());
        int keepers = 0;
        int accepted = 0;
        int okContainers = 0;
        for (Map.Entry<KeepercontainerTbl, Future<Map<Long, String>>> entry : calls.entrySet()) {
            KeepercontainerTbl container = entry.getKey();
            String dc = ctx.dcNames.get(container.getKeepercontainerDc());
            String target = containerTarget(container);
            Map<Long, String> answers;
            try {
                answers = entry.getValue().get(Math.max(1, deadline - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                entry.getValue().cancel(true);
                result.addFailure(new OpFailure(OpLayer.KEEPER, OpStage.RECOVER_HEALTH, OpErrorCode.KEEPER_TIMEOUT,
                        target, dc, "recover/all timeout"));
                continue;
            } catch (ExecutionException e) {
                result.addFailure(toKeeperFailure(e.getCause(), target, dc));
                continue;
            }
            Map<String, List<Long>> rejected = new TreeMap<>();
            for (Map.Entry<Long, String> answer : answers == null ? Collections.<Long, String>emptyMap().entrySet() : answers.entrySet()) {
                keepers++;
                String reason = answer.getValue() == null ? "no reason" : answer.getValue().trim();
                if (RECOVER_OK.equals(reason)) {
                    accepted++;
                    continue;
                }
                // reasons name the keeper (repl_<id>): strip it so equal reasons group together
                rejected.computeIfAbsent(reason.replace("repl_" + answer.getKey(), "<keeper>"), r -> new ArrayList<>())
                        .add(answer.getKey());
            }
            for (Map.Entry<String, List<Long>> group : rejected.entrySet()) {
                result.addFailure(new OpFailure(OpLayer.KEEPER, OpStage.RECOVER_HEALTH, OpErrorCode.RECOVERY_REJECTED,
                        target, dc, describe(group.getKey(), group.getValue())));
            }
            if (rejected.isEmpty()) {
                okContainers++;
            }
        }
        result.setKeeperCount(keepers);
        // "OK" = accepted; the keepercontainer publishes HEALTHY in batches afterwards
        result.setSuccessKeeperCount(accepted);
        result.setSuccessContainerCount(okContainers);
    }

    static final int SAMPLE_REPL_IDS = 10;

    private static String describe(String reason, List<Long> replIds) {
        StringBuilder sb = new StringBuilder().append(replIds.size()).append(" keeper(s): ").append(reason)
                .append(", e.g. ");
        for (int i = 0; i < Math.min(SAMPLE_REPL_IDS, replIds.size()); i++) {
            sb.append(i == 0 ? "" : ",").append("replId_").append(replIds.get(i));
        }
        return sb.toString();
    }

    private OpFailure toKeeperFailure(Throwable cause, String target, String scope) {
        if (cause instanceof KeeperOpException) {
            return ((KeeperOpException) cause).getFailure();
        }
        return LayeredCaller.classifyKeeper(OpStage.RECOVER_HEALTH, target, scope, cause);
    }

    private static String containerTarget(KeepercontainerTbl container) {
        String host = container.getKeepercontainerHostName() == null || container.getKeepercontainerHostName().isEmpty()
                ? container.getKeepercontainerIp() : container.getKeepercontainerHostName();
        return "keepercontainer@" + host + ":" + container.getKeepercontainerPort();
    }

    /**
     * TFS keepercontainers of the BU: one indexed query per BU ({@link LogicalBuService#findKeeperContainers},
     * active and not deleted), loaded once per request. Throws {@link KeeperOpException} when the DB fails.
     */
    private List<KeepercontainerTbl> tfsContainersOf(long logicalBuId, SharedContext ctx) {
        List<KeepercontainerTbl> cached = ctx.containersByBu.get(logicalBuId);
        if (cached != null) {
            return cached;
        }
        Map<Long, KeepercontainerTbl> unique = new LinkedHashMap<>();
        List<KeepercontainerTbl> loaded = LayeredCaller.db(OpStage.LOAD, null,
                () -> logicalBuService.findKeeperContainers(logicalBuId));
        if (loaded != null) {
            for (KeepercontainerTbl container : loaded) {
                if (!container.isDeleted() && KeeperDiskTypeUtils.isTfs(container.getKeepercontainerDiskType())) {
                    unique.putIfAbsent(container.getKeepercontainerId(), container);
                }
            }
        }
        List<KeepercontainerTbl> result = new ArrayList<>(unique.values());
        ctx.containersByBu.put(logicalBuId, result);
        return result;
    }

    /**
     * Read-only: for each BU, ask every TFS keepercontainer for its aggregated keeper health
     * ({@code GET /keepers/health/summary}, a few counters per container). UNKNOWN when it cannot be asked or does
     * not support the summary yet. One HTTP call per container, no DB query per keeper. No BU lock: it can run next
     * to a switch.
     */
    public KeeperStateResult keeperState(KeeperOpRequest request) {
        validate(request);
        SharedContext ctx = loadShared();
        KeeperStateResult response = new KeeperStateResult();

        Map<KeepercontainerTbl, Future<KeeperContainerHealthSummary>> summaries = new LinkedHashMap<>();
        Map<Long, KeeperStateResult.BuState> byBu = new LinkedHashMap<>();
        Map<KeepercontainerTbl, KeeperStateResult.BuState> containerBu = new HashMap<>();
        for (Long id : new LinkedHashSet<>(request.getLogicalBuIds())) {
            KeeperStateResult.BuState bu = new KeeperStateResult.BuState(id);
            byBu.put(id, bu);
            response.getResults().add(bu);
            if (ctx.loadFailure != null) {
                bu.setFailure(ctx.loadFailure);
                continue;
            }
            List<KeepercontainerTbl> containers;
            try {
                containers = tfsContainersOf(id, ctx);
            } catch (KeeperOpException e) {
                bu.setFailure(e.getFailure());
                continue;
            }
            for (KeepercontainerTbl container : containers) {
                String dc = ctx.dcNames.get(container.getKeepercontainerDc());
                containerBu.put(container, bu);
                summaries.put(container, submitKeeperCall(OpStage.LOAD,
                        container, dc, () -> keeperContainerCheckerService.getHealthSummary(dc,
                                container.getKeepercontainerIp(), container.getKeepercontainerHostName(),
                                container.getKeepercontainerPort())));
            }
        }
        if (ctx.loadFailure == null) {
            Map<Long, String> names = loadBuNames(byBu.keySet());
            for (KeeperStateResult.BuState bu : byBu.values()) {
                bu.setLogicalBuName(names.get(bu.getLogicalBuId()));
            }
        }

        long deadline = keeperDeadline(summaries.size());
        for (Map.Entry<KeepercontainerTbl, Future<KeeperContainerHealthSummary>> entry : summaries.entrySet()) {
            KeepercontainerTbl container = entry.getKey();
            String dc = ctx.dcNames.get(container.getKeepercontainerDc());
            KeeperStateResult.ContainerInfo info = containerInfo(container);
            try {
                apply(info, entry.getValue().get(Math.max(1, deadline - System.currentTimeMillis()), TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                entry.getValue().cancel(true);
                unknown(info, OpErrorCode.KEEPER_TIMEOUT.name() + " health summary timeout");
            } catch (ExecutionException e) {
                OpFailure failure = toKeeperFailure(e.getCause(), containerTarget(container), dc);
                unknown(info, failure.getCode() + " " + (failure.getDetail() == null ? "" : failure.getDetail()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                unknown(info, "interrupted");
            }
            containerBu.get(container).idc(dc == null ? "-" : dc).add(info);
        }
        return response;
    }

    private Map<Long, String> loadBuNames(Set<Long> ids) {
        Map<Long, String> names = new HashMap<>();
        try {
            for (LogicalBuModel bu : LayeredCaller.db(OpStage.LOAD, null, () -> logicalBuService.findAll())) {
                if (ids.contains(bu.getId())) {
                    names.put(bu.getId(), bu.getName());
                }
            }
        } catch (KeeperOpException e) {
            // names are cosmetic; states are still returned
            logger.warn("[keeperState] load names failed: {}", e.getFailure());
        }
        return names;
    }

    private static KeeperStateResult.ContainerInfo containerInfo(KeepercontainerTbl container) {
        String hostname = container.getKeepercontainerHostName();
        String host = hostname == null || hostname.isEmpty() ? container.getKeepercontainerIp() : hostname;
        return new KeeperStateResult.ContainerInfo()
                .setId(container.getKeepercontainerId())
                .setIp(container.getKeepercontainerIp())
                .setHostname(hostname)
                .setAddress(host + ":" + container.getKeepercontainerPort());
    }

    /**
     * Copies the keepercontainer's own aggregation. Its state is the worst published keeper health
     * (DOWN &gt; PENDING &gt; HEALTHY; SICK keepers still serve and count as healthy).
     */
    @VisibleForTesting
    static void apply(KeeperStateResult.ContainerInfo info, KeeperContainerHealthSummary summary) {
        if (summary == null) {
            unknown(info, OpErrorCode.KEEPER_ERROR.name() + " empty health summary");
            return;
        }
        KeeperStateResult.ContainerState state;
        try {
            state = KeeperStateResult.ContainerState.valueOf(summary.getState());
        } catch (RuntimeException e) {
            unknown(info, OpErrorCode.KEEPER_ERROR.name() + " unknown container state " + summary.getState());
            return;
        }
        info.setKeeperCount(summary.getKeeperCount()).setDownKeeperCount(summary.getDownKeeperCount())
                .setPendingKeeperCount(summary.getPendingKeeperCount()).setState(state);
    }

    private static void unknown(KeeperStateResult.ContainerInfo info, String reason) {
        info.setState(KeeperStateResult.ContainerState.UNKNOWN).setReason(reason);
    }

    private KeeperOpResult switchPriority(KeeperOpRequest request, Integer target, String op) {
        validate(request);
        Set<Long> ids = new LinkedHashSet<>(request.getLogicalBuIds());
        SharedContext ctx = loadShared();

        // phase 1, BUs in parallel: DB update
        Map<Long, Future<Prepared>> futures = new LinkedHashMap<>();
        for (Long id : ids) {
            futures.put(id, executor.submit(() -> prepare(id, target, ctx)));
        }
        List<Prepared> prepared = new ArrayList<>();
        for (Map.Entry<Long, Future<Prepared>> entry : futures.entrySet()) {
            try {
                prepared.add(entry.getValue().get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                prepared.add(new Prepared(internalError(entry.getKey(), e), false));
            } catch (ExecutionException e) {
                prepared.add(new Prepared(internalError(entry.getKey(), e.getCause()), false));
            }
        }

        try {
            // phase 2: one reload per IDC touched by any BU whose priority is now 0
            Set<String> dcs = new TreeSet<>();
            for (Prepared p : prepared) {
                if (p.updated) {
                    dcs.addAll(p.result.getIdcs());
                }
            }
            Map<String, OpFailure> reloadFailures = reloadDcs(dcs);

            for (Prepared p : prepared) {
                if (!p.updated) {
                    continue;
                }
                for (String dc : p.result.getIdcs()) {
                    OpFailure failure = reloadFailures.get(dc);
                    if (failure != null) {
                        p.result.addFailure(failure);
                    }
                }
                p.result.finish(p.result.hasFailures() ? LogicalBuOpResult.State.FAILED : LogicalBuOpResult.State.SUCCESS);
            }
        } finally {
            for (Prepared p : prepared) {
                if (p.locked) {
                    runningLogicalBus.remove(p.result.getLogicalBuId());
                }
                logger.info("[{}][{}] target={}, state={}, idcs={}, failures={}", op, p.result.getLogicalBuId(), target, p.result.getState(),
                        p.result.getIdcs(), p.result.getFailures());
            }
        }

        List<LogicalBuOpResult> results = new ArrayList<>();
        for (Prepared p : prepared) {
            results.add(p.result);
        }
        return KeeperOpResult.of(results);
    }

    private void validate(KeeperOpRequest request) {
        if (request == null || request.getLogicalBuIds() == null || request.getLogicalBuIds().isEmpty()) {
            throw new BadRequestException("logicalBuIds is required");
        }
        for (Long id : request.getLogicalBuIds()) {
            if (id == null || id <= 0) {
                throw new BadRequestException("invalid logicalBuId: " + id);
            }
        }
    }

    private LogicalBuOpResult internalError(long logicalBuId, Throwable th) {
        logger.error("[switchBM][{}] task failed", logicalBuId, th);
        LogicalBuOpResult result = new LogicalBuOpResult(logicalBuId);
        result.addFailure(OpFailure.console(OpStage.LOAD, OpErrorCode.INTERNAL_ERROR, null, LayeredCaller.rootMessage(th)));
        result.finish(LogicalBuOpResult.State.FAILED);
        return result;
    }

    // ---------------------------------------------------------------- load

    /** dc names, loaded once and shared read-only by all BU tasks; keepercontainers are loaded per BU */
    @VisibleForTesting
    SharedContext loadShared() {
        SharedContext ctx = new SharedContext();
        try {
            List<DcTbl> dcs = LayeredCaller.db(OpStage.LOAD, null, () -> dcService.findAllDcs());
            if (dcs != null) {
                for (DcTbl dc : dcs) {
                    ctx.dcNames.put(dc.getId(), dc.getDcName());
                }
            }
        } catch (KeeperOpException e) {
            ctx.loadFailure = e.getFailure();
        }
        return ctx;
    }

    /** IDCs hosting this BU's TFS keepercontainers: the only IDCs whose keepers change priority. */
    private Set<String> idcsOf(long logicalBuId, SharedContext ctx) {
        Set<String> idcs = new TreeSet<>();
        for (KeepercontainerTbl container : tfsContainersOf(logicalBuId, ctx)) {
            String dc = ctx.dcNames.get(container.getKeepercontainerDc());
            if (dc != null) {
                idcs.add(dc);
            }
        }
        return idcs;
    }

    // ---------------------------------------------------------------- update DB

    /** Load BU + DB update. The BU lock is held until switchBM finished notifying, released there. */
    private Prepared prepare(long logicalBuId, Integer target, SharedContext ctx) {
        LogicalBuOpResult result = new LogicalBuOpResult(logicalBuId);
        if (!runningLogicalBus.add(logicalBuId)) {
            result.addFailure(OpFailure.console(OpStage.LOAD, OpErrorCode.OPERATION_CONFLICT, null, null));
            result.finish(LogicalBuOpResult.State.BLOCKED);
            return new Prepared(result, false);
        }
        OpStage stage = OpStage.LOAD;
        try {
            if (ctx.loadFailure != null) {
                result.addFailure(ctx.loadFailure);
                result.finish(LogicalBuOpResult.State.BLOCKED);
                return new Prepared(result, true);
            }
            LogicalBuModel logicalBu = loadLogicalBu(logicalBuId, result);
            if (logicalBu == null) {
                result.finish(LogicalBuOpResult.State.BLOCKED);
                return new Prepared(result, true);
            }
            result.setLogicalBuName(logicalBu.getName());
            result.setPriorityBefore(logicalBu.getPriority());
            result.getIdcs().addAll(idcsOf(logicalBuId, ctx));

            stage = OpStage.UPDATE_DB;
            if (!updatePriority(logicalBuId, logicalBu.getPriority(), target, result)) {
                result.finish(LogicalBuOpResult.State.FAILED);
                return new Prepared(result, true);
            }
            if (result.getIdcs().isEmpty()) {
                // no TFS keepercontainer: no keeper changes priority, nothing for MetaServer to reload
                result.finish(LogicalBuOpResult.State.SUCCESS);
                return new Prepared(result, true);
            }
            return new Prepared(result, true).markUpdated();
        } catch (KeeperOpException e) {
            // keepercontainers of this BU could not be loaded (DB); priority untouched
            result.addFailure(e.getFailure());
            result.finish(stage == OpStage.LOAD ? LogicalBuOpResult.State.BLOCKED : LogicalBuOpResult.State.FAILED);
            return new Prepared(result, true);
        } catch (Throwable th) {
            logger.error("[prepare][{}] unexpected failure at {}", logicalBuId, stage, th);
            result.addFailure(OpFailure.console(stage, OpErrorCode.INTERNAL_ERROR, null, LayeredCaller.rootMessage(th)));
            result.finish(stage == OpStage.LOAD ? LogicalBuOpResult.State.BLOCKED : LogicalBuOpResult.State.FAILED);
            return new Prepared(result, true);
        }
    }

    private LogicalBuModel loadLogicalBu(long logicalBuId, LogicalBuOpResult result) {
        try {
            LogicalBuModel logicalBu = LayeredCaller.db(OpStage.LOAD, null, () -> logicalBuService.findById(logicalBuId));
            if (logicalBu == null) {
                result.addFailure(OpFailure.console(OpStage.LOAD, OpErrorCode.LOGICAL_BU_NOT_FOUND, null, null));
            }
            return logicalBu;
        } catch (KeeperOpException e) {
            OpFailure failure = e.getFailure();
            if (failure.getCode() == OpErrorCode.BAD_REQUEST) {
                failure = OpFailure.console(OpStage.LOAD, OpErrorCode.LOGICAL_BU_NOT_FOUND, null, failure.getDetail());
            }
            result.addFailure(failure);
            return null;
        }
    }

    private boolean updatePriority(long logicalBuId, Integer expected, Integer target, LogicalBuOpResult result) {
        if (Objects.equals(expected, target)) {
            // idempotent: still reload, MetaServer may have missed the previous one
            result.setPriorityAfter(target);
            return true;
        }
        try {
            boolean updated = LayeredCaller.db(OpStage.UPDATE_DB, null,
                    () -> logicalBuService.casPriority(logicalBuId, expected, target));
            if (updated) {
                result.setPriorityAfter(target);
                return true;
            }
            Integer actual = rereadPriority(logicalBuId);
            result.setPriorityAfter(actual);
            if (Objects.equals(actual, target)) {
                return true;
            }
            result.addFailure(OpFailure.console(OpStage.UPDATE_DB, OpErrorCode.PRIORITY_STALE, null,
                    "expected=" + expected + ", actual=" + actual));
            return false;
        } catch (KeeperOpException e) {
            OpFailure failure = e.getFailure();
            if (failure.getCode() != OpErrorCode.DB_TIMEOUT) {
                // connect failure / SQL error: statement did not commit
                result.addFailure(failure);
                return false;
            }
            // timeout: the UPDATE may or may not have committed, read it back once
            try {
                Integer actual = rereadPriority(logicalBuId);
                result.setPriorityAfter(actual);
                if (Objects.equals(actual, target)) {
                    return true;
                }
                result.addFailure(failure);
            } catch (KeeperOpException reread) {
                result.addFailure(new OpFailure(OpLayer.CONSOLE_DB, OpStage.UPDATE_DB, OpErrorCode.DB_WRITE_UNKNOWN,
                        LayeredCaller.DB_TARGET, null, failure.getDetail()));
            }
            return false;
        }
    }

    private Integer rereadPriority(long logicalBuId) {
        return LayeredCaller.db(OpStage.UPDATE_DB, null, () -> logicalBuService.findById(logicalBuId).getPriority());
    }

    // ---------------------------------------------------------------- notify MetaServer

    /** @return dc → failure; IDCs that reloaded fine are absent */
    private Map<String, OpFailure> reloadDcs(Set<String> dcs) {
        Map<String, Future<OpFailure>> futures = new LinkedHashMap<>();
        for (String dc : dcs) {
            futures.put(dc, executor.submit(() -> reloadDc(dc)));
        }
        Map<String, OpFailure> failures = new HashMap<>();
        for (Map.Entry<String, Future<OpFailure>> entry : futures.entrySet()) {
            String dc = entry.getKey();
            OpFailure failure;
            try {
                failure = entry.getValue().get(RELOAD_WAIT_MILLI, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                entry.getValue().cancel(true);
                failure = new OpFailure(OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_TIMEOUT,
                        metaServerTarget(dc), dc, "reload exceeded " + RELOAD_WAIT_MILLI + "ms");
            } catch (ExecutionException e) {
                failure = toFailure(e.getCause(), dc);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failure = OpFailure.console(OpStage.NOTIFY_META, OpErrorCode.INTERNAL_ERROR, dc, "interrupted");
            }
            if (failure != null) {
                failures.put(dc, failure);
            }
        }
        return failures;
    }

    /** @return null when every MetaServer of the IDC applied (or had nothing to apply) */
    @VisibleForTesting
    OpFailure reloadDc(String dc) {
        String target = metaServerTarget(dc);
        List<DcMetaReloadResult> results;
        try {
            results = LayeredCaller.metaAt(OpStage.NOTIFY_META, target, dc,
                    () -> metaServerConsoleServiceManagerWrapper.get(dc).reloadDcMeta());
        } catch (KeeperOpException e) {
            HttpStatusCodeException http = LayeredCaller.find(e.getCause(), HttpStatusCodeException.class);
            if (http != null && http.getRawStatusCode() == 404) {
                // MetaServer not upgraded yet: DB already updated, its periodic refresh applies it
                return new OpFailure(OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_RELOAD_UNSUPPORTED,
                        target, dc, "HTTP 404 " + DcMetaReloadResult.PATH_RELOAD);
            }
            throw e;
        }
        if (results == null || results.isEmpty()) {
            return new OpFailure(OpLayer.META_SERVER, OpStage.NOTIFY_META, OpErrorCode.META_ERROR, target, dc,
                    "no MetaServer result");
        }
        List<DcMetaReloadResult> bad = new ArrayList<>();
        boolean anyFailed = false;
        for (DcMetaReloadResult r : results) {
            if (r.getStatus() == null || !r.getStatus().isSuccess()) {
                bad.add(r);
                anyFailed |= r.getStatus() == null || r.getStatus() == DcMetaReloadResult.Status.FAILED;
            }
        }
        if (bad.isEmpty()) {
            return null;
        }
        // the instances that did not apply, by their own address (the entry instance may be fine)
        List<String> badAddresses = new ArrayList<>();
        for (DcMetaReloadResult r : bad) {
            badAddresses.add(r.getAddress() == null ? "server_" + r.getServerId() : r.getAddress());
        }
        return new OpFailure(OpLayer.META_SERVER, OpStage.NOTIFY_META,
                anyFailed ? OpErrorCode.META_ERROR : OpErrorCode.META_RELOAD_NOT_APPLIED,
                String.join(",", badAddresses), dc, bad.toString());
    }

    private OpFailure toFailure(Throwable cause, String dc) {
        if (cause instanceof KeeperOpException) {
            return ((KeeperOpException) cause).getFailure();
        }
        return LayeredCaller.classifyMetaAt(OpStage.NOTIFY_META, metaServerTarget(dc), dc, cause);
    }

    /** MetaServer address configured for the dc (what console actually calls), e.g. 10.2.3.4:8080 or a domain. */
    @VisibleForTesting
    String metaServerTarget(String dc) {
        try {
            Map<String, String> metaservers = consoleConfig.getMetaservers();
            String address = metaservers == null ? null : metaservers.get(dc);
            if (address != null && !address.trim().isEmpty()) {
                return address.trim().replaceFirst("^https?://", "").replaceFirst("/+$", "");
            }
        } catch (Exception e) {
            logger.debug("[metaServerTarget][{}]", dc, e);
        }
        return "metaserver@" + dc;
    }

    // ---------------------------------------------------------------- model

    static class Prepared {
        final LogicalBuOpResult result;
        /** this task holds the BU lock and must release it */
        final boolean locked;
        /** priority is now the target in DB and the BU has IDCs to reload */
        boolean updated;

        Prepared(LogicalBuOpResult result, boolean locked) {
            this.result = result;
            this.locked = locked;
        }

        Prepared markUpdated() {
            this.updated = true;
            return this;
        }
    }

    /** Loaded once per switchBM request and shared read-only by all BU tasks. */
    static class SharedContext {
        /** logical BU id → its TFS keepercontainers, filled by {@link #tfsContainersOf} */
        final Map<Long, List<KeepercontainerTbl>> containersByBu = new ConcurrentHashMap<>();
        final Map<Long, String> dcNames = new HashMap<>();
        /** dc names could not be loaded: every BU of the request is blocked with this. */
        volatile OpFailure loadFailure;
    }
}
