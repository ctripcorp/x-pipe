package com.ctrip.xpipe.api.network;

import java.util.Collections;
import java.util.List;

/**
 * Snapshot of what an {@link OfficeNetworkService} currently knows.
 *
 * @author lilj
 */
public class OfficeNetworkInfo {

    /** whether segments are being pulled from the remote source */
    private boolean collectEnable;

    private List<String> fetchedCidrs = Collections.emptyList();

    public boolean isCollectEnable() {
        return collectEnable;
    }

    public OfficeNetworkInfo setCollectEnable(boolean collectEnable) {
        this.collectEnable = collectEnable;
        return this;
    }

    private List<String> configCidrs = Collections.emptyList();

    private long lastRefreshTime;

    private String lastRefreshError;

    public List<String> getFetchedCidrs() {
        return fetchedCidrs;
    }

    public OfficeNetworkInfo setFetchedCidrs(List<String> fetchedCidrs) {
        this.fetchedCidrs = fetchedCidrs;
        return this;
    }

    public List<String> getConfigCidrs() {
        return configCidrs;
    }

    public OfficeNetworkInfo setConfigCidrs(List<String> configCidrs) {
        this.configCidrs = configCidrs;
        return this;
    }

    public long getLastRefreshTime() {
        return lastRefreshTime;
    }

    public OfficeNetworkInfo setLastRefreshTime(long lastRefreshTime) {
        this.lastRefreshTime = lastRefreshTime;
        return this;
    }

    public String getLastRefreshError() {
        return lastRefreshError;
    }

    public OfficeNetworkInfo setLastRefreshError(String lastRefreshError) {
        this.lastRefreshError = lastRefreshError;
        return this;
    }
}
