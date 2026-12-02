package com.ctrip.xpipe.redis.core.keeper.container;

import com.ctrip.xpipe.redis.core.meta.HealthState;

/**
 * Health of all keepers of one keepercontainer, aggregated by the keepercontainer itself
 * ({@code GET /keepers/health/summary}): a few counters instead of one entry per keeper.
 *
 * <p>{@link #getState() state} is the worst published keeper health: {@link #STATE_DOWN} when any keeper is DOWN,
 * else {@link #STATE_PENDING} when any is RECOVERED_PENDING, else {@link #STATE_HEALTHY}. SICK keepers still serve
 * and do not change the state; they are counted separately. Null or unknown health counts as HEALTHY, like election.
 */
public class KeeperContainerHealthSummary {

    public static final String PATH = "/keepers/health/summary";

    public static final String STATE_HEALTHY = "HEALTHY";
    public static final String STATE_PENDING = "PENDING";
    public static final String STATE_DOWN = "DOWN";

    private int keeperCount;
    private int healthyKeeperCount;
    private int sickKeeperCount;
    private int pendingKeeperCount;
    private int downKeeperCount;
    private String state = STATE_HEALTHY;

    /** Counts one keeper by its published health state. */
    public KeeperContainerHealthSummary add(String healthState) {
        keeperCount++;
        switch (HealthState.parse(healthState)) {
            case DOWN:
                downKeeperCount++;
                break;
            case RECOVERED_PENDING:
                pendingKeeperCount++;
                break;
            case SICK:
                sickKeeperCount++;
                break;
            default:
                healthyKeeperCount++;
        }
        state = downKeeperCount > 0 ? STATE_DOWN : pendingKeeperCount > 0 ? STATE_PENDING : STATE_HEALTHY;
        return this;
    }

    public int getKeeperCount() {
        return keeperCount;
    }

    public void setKeeperCount(int keeperCount) {
        this.keeperCount = keeperCount;
    }

    public int getHealthyKeeperCount() {
        return healthyKeeperCount;
    }

    public void setHealthyKeeperCount(int healthyKeeperCount) {
        this.healthyKeeperCount = healthyKeeperCount;
    }

    public int getSickKeeperCount() {
        return sickKeeperCount;
    }

    public void setSickKeeperCount(int sickKeeperCount) {
        this.sickKeeperCount = sickKeeperCount;
    }

    public int getPendingKeeperCount() {
        return pendingKeeperCount;
    }

    public void setPendingKeeperCount(int pendingKeeperCount) {
        this.pendingKeeperCount = pendingKeeperCount;
    }

    public int getDownKeeperCount() {
        return downKeeperCount;
    }

    public void setDownKeeperCount(int downKeeperCount) {
        this.downKeeperCount = downKeeperCount;
    }

    public String getState() {
        return state;
    }

    public void setState(String state) {
        this.state = state;
    }

    @Override
    public String toString() {
        return "KeeperContainerHealthSummary{state=" + state + ", keepers=" + keeperCount + ", healthy=" + healthyKeeperCount
                + ", sick=" + sickKeeperCount + ", pending=" + pendingKeeperCount + ", down=" + downKeeperCount + "}";
    }
}
