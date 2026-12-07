package com.ctrip.xpipe.redis.keeper.health;

import com.ctrip.xpipe.api.foundation.FoundationService;
import com.ctrip.xpipe.api.lifecycle.TopElement;
import com.ctrip.xpipe.metric.MetricData;
import com.ctrip.xpipe.metric.MetricProxy;
import com.ctrip.xpipe.observer.AbstractLifecycleObservable;
import com.ctrip.xpipe.redis.core.entity.KeeperMeta;
import com.ctrip.xpipe.redis.core.meta.HealthState;
import com.ctrip.xpipe.redis.core.meta.KeeperState;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServerState;
import com.ctrip.xpipe.redis.keeper.config.KeeperContainerConfig;
import com.ctrip.xpipe.redis.keeper.health.rule.IoHealthSettings;
import com.ctrip.xpipe.redis.keeper.health.rule.IoRuleEvaluator;
import com.ctrip.xpipe.redis.keeper.health.rule.RuleContext;
import com.ctrip.xpipe.redis.keeper.health.rule.RuleResult;
import com.ctrip.xpipe.redis.keeper.storage.health.IoTelemetry;
import com.ctrip.xpipe.utils.XpipeThreadFactory;
import com.ctrip.xpipe.utils.job.DynamicDelayPeriodTask;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Container-wide TFS IO health: runs the rule set every tick and drives each keeper's state. */
@Component
public class TfsHealthChecker extends AbstractLifecycleObservable implements TopElement {

    static final String METRIC_TYPE = "keepercontainer.io.healthstate";

    @Autowired
    private KeeperContainerConfig config;

    /** Injected by KeeperContainerService; keeps the dependency one-way. */
    private Supplier<Collection<RedisKeeperServer>> keepers = Collections::emptyList;

    private ScheduledExecutorService scheduled;
    private DynamicDelayPeriodTask checkTask;
    private DynamicDelayPeriodTask metricTask;

    IoTelemetry telemetry = IoTelemetry.INSTANCE;
    LongSupplier nanoClock = System::nanoTime;
    MetricProxy metricProxy = MetricProxy.DEFAULT;

    private final Map<String, HealthState> states = new ConcurrentHashMap<>();
    /** Last state we know reached zk (confirmed by a successful election-data publication). Drives retry. */
    private final Map<String, HealthState> publishedStates = new ConcurrentHashMap<>();

    IoRuleEvaluator evaluator = IoRuleEvaluator.defaults();

    /** Metric dimensions; filled in doInitialize, empty in tests. */
    private String mode = "";
    private String az = "";
    private String group = "";

    public void bindKeepers(Supplier<Collection<RedisKeeperServer>> keepers) {
        this.keepers = keepers;
    }

    @Override
    protected void doInitialize() throws Exception {
        super.doInitialize();
        this.mode = nullToEmpty(config.getMode());
        this.az = nullToEmpty(safeFoundationValue(FoundationService.DEFAULT::getRegion));
        this.group = nullToEmpty(safeFoundationValue(FoundationService.DEFAULT::getGroupId));
        String name = getClass().getSimpleName();
        this.scheduled = Executors.newScheduledThreadPool(1, XpipeThreadFactory.create(name));
        // random phase in the first interval: containers hit by the same TFS incident do not publish in lockstep
        this.checkTask = new DynamicDelayPeriodTask(name + "-check", this::check,
                () -> config.ioHealthCheckStartJitter()
                        ? ThreadLocalRandom.current().nextLong(Math.max(1L, config.ioHealthCheckIntervalMill()))
                        : 0L,
                config::ioHealthCheckIntervalMill, scheduled);
        this.metricTask = new DynamicDelayPeriodTask(name + "-metric", this::reportMetric,
                config::ioHealthMetricIntervalMill, scheduled);
    }

    @Override
    protected void doStart() throws Exception {
        super.doStart();
        checkTask.start();
        metricTask.start();
    }

    @Override
    protected void doStop() throws Exception {
        super.doStop();
        checkTask.stop();
        metricTask.stop();
    }

    @Override
    protected void doDispose() throws Exception {
        super.doDispose();
        scheduled.shutdown();
    }

    public HealthState state(String tenant) {
        return states.getOrDefault(tenant, HealthState.HEALTHY);
    }

    /**
     * Operator recovery gate: only RECOVERED_PENDING may re-enter HEALTHY; HEALTHY is idempotent.
     * Only the decided state changes here. The keeper meta (what {@code /keepers} shows and what the latch
     * node carries) follows when the change is actually published: right away through
     * {@link #markPublishing} when publishing is unlimited, otherwise by a later {@link #check()} within the
     * publish budget.
     *
     * <p>Lock free: an atomic per-tenant update of {@link #states}, so it never waits for a check that is busy
     * publishing to zk. A concurrent check transition of the same tenant is ordered by the map, not by a lock.
     */
    public boolean recoverToHealthy(RedisKeeperServer keeper) {
        String tenant = tenantOf(keeper);
        if (tenant == null) {
            return false;
        }

        // one atomic per-tenant update: a check transition in between is either before or after it, never lost
        HealthState after = states.compute(tenant, (t, current) -> {
            HealthState state = current == null ? seedState(keeper) : current;
            if (state != HealthState.RECOVERED_PENDING) {
                return state;
            }
            // zk still holds RECOVERED_PENDING: keep that recorded so HEALTHY is published until it lands
            publishedStates.putIfAbsent(t, state);
            logger.info("[recoverToHealthy][{}]{} -> HEALTHY", t, state);
            return HealthState.HEALTHY;
        });
        if (after != HealthState.HEALTHY) {
            logger.warn("[recoverToHealthy][{}] reject state {}", tenant, after);
            return false;
        }
        return true;
    }

    /** No publish budget configured: callers may publish right away. */
    public boolean publishUnlimited() {
        return config.ioHealthPublishRatePerSecond() <= 0;
    }

    /** Write the decided state onto the keeper meta just before it is published. */
    public void markPublishing(RedisKeeperServer keeper) {
        String tenant = tenantOf(keeper);
        HealthState decided = tenant == null ? null : states.get(tenant);
        KeeperMeta meta = keeper.getCurrentKeeperMeta();
        if (decided != null && meta != null) {
            meta.setHealthState(decided.name());
        }
    }

    public void check() {
        try {
            check(nanoClock.getAsLong());
        } catch (Throwable th) {
            logger.info("[check] fail", th);
        }
    }

    /**
     * Not synchronized: only {@link #checkTask} calls it, on a single-threaded scheduler that schedules the next
     * run after this one returns, so checks never overlap. The fields only checks touch (publish budget, wave
     * deadline) need no lock; per-keeper state is shared with recoveries through {@link #states} only.
     */
    void check(long nowNanos) {
        doCheck(nowNanos);
    }

    private void doCheck(long nowNanos) {
        // apply first: on a non-TFS container this switches recording off in the telemetry
        IoHealthSettings settings = IoHealthSettings.from(config);
        telemetry.applySettings(settings);
        // BM containers share the same IO pool; their local-disk health belongs to DiskHealthChecker
        if (!settings.enabled()) {
            return;
        }
        if (!warmedUp(nowNanos)) {
            return;
        }

        RuleResult result = evaluator.evaluate(
                new RuleContext(telemetry.snapshot(nowNanos), settings.rules(), nowNanos));
        if (!result.triggerDetails().isEmpty()) {
            logger.info("[check] triggerDetails={}", result.triggerDetails());
        }

        boolean autoRecover = config.ioHealthRecoveredPendingAutoRecover();
        Set<String> seen = new HashSet<>();
        List<Pending> pendings = new ArrayList<>();
        for (RedisKeeperServer keeper : keepers.get()) {
            String tenant = tenantOf(keeper);
            if (tenant == null || !seen.add(tenant)) {
                continue;
            }
            boolean anomalous = result.isAnomalous(tenant);
            // atomic per tenant: an operator recovery in between is never overwritten by a stale transition
            HealthState next = states.compute(tenant, (t, current) -> {
                HealthState state = current == null ? seedState(keeper) : current;
                HealthState decided = next(state, anomalous, autoRecover);
                if (decided != state) {
                    logger.info("[check][{}]{} -> {}", t, state, decided);
                }
                return decided;
            });
            // publish whenever zk lags the decided state, so a throttled/failed publication self-heals here
            if (shouldPublish(next, publishedStates.get(tenant))) {
                pendings.add(new Pending(keeper, tenant, next, urgency(keeper, next)));
            }
        }
        publish(pendings, nowNanos);
        // re-read the keepers: one added (and maybe recovered) during this check must keep its state
        for (RedisKeeperServer keeper : keepers.get()) {
            String tenant = tenantOf(keeper);
            if (tenant != null) {
                seen.add(tenant);
            }
        }
        states.keySet().retainAll(seen);
        publishedStates.keySet().retainAll(seen);
    }

    /**
     * Urgency order. Active keepers going DOWN form a "wave" paced to finish by a deadline (or all at once);
     * everything else goes within the per-container budget. A deferred one is not touched (meta keeps the
     * published state), so the next check finds zk still lagging and offers it again.
     */
    private void publish(List<Pending> pendings, long nowNanos) {
        int activeDown = 0;
        for (Pending p : pendings) {
            if (p.urgency == URGENCY_ACTIVE_DOWN) {
                activeDown++;
            }
        }
        int activeDownQuota = activeDownQuota(activeDown, nowNanos);
        if (pendings.isEmpty()) {
            return;
        }
        pendings.sort(Comparator.comparingInt(p -> p.urgency));
        refillBudget(nowNanos);
        int deferred = 0;
        int activeDownPublished = 0;
        for (Pending p : pendings) {
            boolean publish;
            if (p.urgency == URGENCY_ACTIVE_DOWN) {
                publish = activeDownPublished < activeDownQuota;
                if (publish) {
                    activeDownPublished++;
                }
            } else {
                publish = takeBudget();
            }
            if (publish) {
                onChange(p.keeper, p.tenant, p.next);
            } else {
                deferred++;
            }
        }
        if (deferred > 0) {
            logger.info("[publish][deferred]{} of {}, activeDown {}/{}, rate {}/s", deferred, pendings.size(),
                    activeDownPublished, activeDown, config.ioHealthPublishRatePerSecond());
        }
    }

    // ---- active DOWN wave: paced to finish by a deadline ----

    private long activeDownDeadlineNanos = Long.MIN_VALUE;

    /**
     * How many active-DOWN publications this check may make. The first check of a wave fixes the deadline
     * (now + max seconds); every check then publishes {@code ceil(remaining / checks left)}, so the wave ends by
     * the deadline even when more keepers join it midway. Checks running late only make earlier batches bigger.
     */
    private int activeDownQuota(int remaining, long nowNanos) {
        if (remaining == 0) {
            activeDownDeadlineNanos = Long.MIN_VALUE;   // wave over
            return 0;
        }
        int maxSeconds = config.ioHealthPublishActiveDownMaxSeconds();
        if (maxSeconds <= 0) {
            return remaining;
        }
        if (activeDownDeadlineNanos == Long.MIN_VALUE) {
            activeDownDeadlineNanos = nowNanos + TimeUnit.SECONDS.toNanos(maxSeconds);
            logger.info("[publish][active down wave]{} keepers, within {}s", remaining, maxSeconds);
        }
        long intervalNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, config.ioHealthCheckIntervalMill()));
        long left = activeDownDeadlineNanos - nowNanos;
        long checksLeft = left <= 0 ? 1 : left / intervalNanos + 1;
        return (int) ((remaining + checksLeft - 1) / checksLeft);
    }

    static final int URGENCY_ACTIVE_DOWN = 0;
    static final int URGENCY_BACKUP_DOWN = 1;
    static final int URGENCY_RECOVERED_PENDING = 2;
    static final int URGENCY_HEALTHY = 3;

    private static int urgency(RedisKeeperServer keeper, HealthState next) {
        switch (next) {
            case DOWN:
                return isActive(keeper) ? URGENCY_ACTIVE_DOWN : URGENCY_BACKUP_DOWN;
            case RECOVERED_PENDING:
                return URGENCY_RECOVERED_PENDING;
            default:
                return URGENCY_HEALTHY;
        }
    }

    private static boolean isActive(RedisKeeperServer keeper) {
        try {
            RedisKeeperServerState state = keeper.getRedisKeeperServerState();
            KeeperState keeperState = state == null ? null : state.keeperState();
            return keeperState != null && keeperState.isActive();
        } catch (Throwable th) {
            return false;
        }
    }

    // ---- per-container publish budget (token bucket refilled on each check) ----

    private double budget;
    private long budgetRefilledNanos = Long.MIN_VALUE;

    /** Tokens accrue at the configured rate, capped at one check interval worth. */
    private void refillBudget(long nowNanos) {
        int rate = config.ioHealthPublishRatePerSecond();
        if (rate <= 0) {
            return;
        }
        double cap = Math.max(1d, rate * config.ioHealthCheckIntervalMill() / 1000d);
        if (budgetRefilledNanos == Long.MIN_VALUE) {
            budget = cap;
        } else {
            double elapsedSeconds = Math.max(0L, nowNanos - budgetRefilledNanos) / 1_000_000_000d;
            budget = Math.min(cap, budget + rate * elapsedSeconds);
        }
        budgetRefilledNanos = nowNanos;
    }

    private boolean takeBudget() {
        if (config.ioHealthPublishRatePerSecond() <= 0) {
            return true;
        }
        if (budget >= 1d) {
            budget -= 1d;
            return true;
        }
        return false;
    }

    private static final class Pending {
        final RedisKeeperServer keeper;
        final String tenant;
        final HealthState next;
        final int urgency;

        Pending(RedisKeeperServer keeper, String tenant, HealthState next, int urgency) {
            this.keeper = keeper;
            this.tenant = tenant;
            this.next = next;
            this.urgency = urgency;
        }
    }

    private static boolean shouldPublish(HealthState next, HealthState published) {
        if (next != published && (next == HealthState.DOWN
                || next == HealthState.RECOVERED_PENDING)) {
            return true;
        }
        // Automatic or operator recovery must be retried until HEALTHY reaches zk.
        return next == HealthState.HEALTHY
                && published != null
                && published != HealthState.HEALTHY;
    }

    /**
     * Called by KeeperContainerService once election data reached zk, with the health state that was on the
     * meta when it published, so we stop retrying exactly that state. A state decided meanwhile (e.g. an
     * operator recovery) still differs from it and is published on a later check.
     */
    public void onElectionReset(String tenant, HealthState published) {
        if (tenant != null && published != null) {
            publishedStates.put(tenant, published);
        }
    }

    private boolean warmedUp(long nowNanos) {
        return telemetry.recordedCount() >= config.ioHealthMinRecords()
                && nowNanos - telemetry.startedNanos() >= TimeUnit.MILLISECONDS.toNanos(config.ioHealthWarmupMill());
    }

    private HealthState seedState(RedisKeeperServer keeper) {
        String healthState = null;
        try {
            KeeperMeta meta = keeper.getCurrentKeeperMeta();
            healthState = meta == null ? null : meta.getHealthState();
        } catch (Throwable t) {
            logger.warn("[seedState] keeper {} meta unavailable", keeper, t);
        }
        return HealthState.parse(healthState);
    }

    static HealthState next(HealthState current, boolean anomalous) {
        return next(current, anomalous, false);
    }

    static HealthState next(HealthState current, boolean anomalous,
            boolean autoRecoverRecoveredPending) {
        switch (current) {
            case HEALTHY:
                return anomalous ? HealthState.SICK : HealthState.HEALTHY;
            case SICK:
                return anomalous ? HealthState.DOWN : HealthState.HEALTHY;
            case DOWN:
                return anomalous ? HealthState.DOWN : HealthState.RECOVERED_PENDING;
            default:
                return !anomalous && autoRecoverRecoveredPending
                        ? HealthState.HEALTHY
                        : HealthState.RECOVERED_PENDING;
        }
    }

    private void onChange(RedisKeeperServer keeper, String tenant, HealthState next) {
        // DOWN, RECOVERED_PENDING and an enabled auto-recovery transition to HEALTHY are
        // published. SICK and ordinary HEALTHY ticks are metric/state-machine only.
        // Write the latest decision: an operator recovery after this check's transition wins.
        HealthState decided = states.get(tenant);
        KeeperMeta meta = keeper.getCurrentKeeperMeta();
        if (meta != null) {
            meta.setHealthState((decided == null ? next : decided).name());
        }
        notifyObservers(tenant);
    }

    /** One data point for the container: 0 when healthy, 1 otherwise; the tag carries the worst state. */
    void reportMetric() {
        HealthState state = containerState();
        MetricData data = new MetricData(METRIC_TYPE);
        data.setValue(state == HealthState.HEALTHY ? 0 : 1);
        data.setTimestampMilli(System.currentTimeMillis());
        data.addTag("state", state.name());
        data.addTag("mode", mode);
        data.addTag("az", az);
        data.addTag("group", group);
        try {
            metricProxy.writeBinMultiDataPoint(data);
        } catch (Throwable t) {
            logger.warn("[reportMetric] write failed", t);
        }
    }

    /** Worst state among the tracked keepers; HEALTHY when none is abnormal. */
    private HealthState containerState() {
        HealthState worst = HealthState.HEALTHY;
        for (RedisKeeperServer keeper : keepers.get()) {
            String tenant = tenantOf(keeper);
            if (tenant == null) {
                continue;
            }
            HealthState state = state(tenant);
            if (severity(state) > severity(worst)) {
                worst = state;
            }
        }
        return worst;
    }

    private static int severity(HealthState state) {
        switch (state) {
            case DOWN: return 3;
            case RECOVERED_PENDING: return 2;
            case SICK: return 1;
            default: return 0;
        }
    }

    private static String tenantOf(RedisKeeperServer keeper) {
        return keeper == null || keeper.getReplId() == null ? null : keeper.getReplId().toString();
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    private static String safeFoundationValue(Supplier<String> getter) {
        try {
            return getter.get();
        } catch (Throwable t) {
            return "";
        }
    }
}
