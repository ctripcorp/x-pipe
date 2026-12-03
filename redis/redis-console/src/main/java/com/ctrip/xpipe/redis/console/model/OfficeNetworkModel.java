package com.ctrip.xpipe.redis.console.model;

import com.ctrip.xpipe.api.network.OfficeNetworkInfo;

/**
 * @author lilj
 */
public class OfficeNetworkModel {

    /** console switch: whether /api requests from office network are rejected */
    private boolean blockEnable;

    private OfficeNetworkInfo info;

    public OfficeNetworkModel() {
    }

    public OfficeNetworkModel(boolean blockEnable, OfficeNetworkInfo info) {
        this.blockEnable = blockEnable;
        this.info = info;
    }

    public boolean isBlockEnable() {
        return blockEnable;
    }

    public void setBlockEnable(boolean blockEnable) {
        this.blockEnable = blockEnable;
    }

    public OfficeNetworkInfo getInfo() {
        return info;
    }

    public void setInfo(OfficeNetworkInfo info) {
        this.info = info;
    }
}
