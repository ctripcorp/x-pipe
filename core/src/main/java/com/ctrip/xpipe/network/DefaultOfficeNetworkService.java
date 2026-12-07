package com.ctrip.xpipe.network;

import com.ctrip.xpipe.api.network.OfficeNetworkInfo;
import com.ctrip.xpipe.api.network.OfficeNetworkService;

/**
 * Open source default: no office network is known, so nothing matches.
 *
 * @author lilj
 */
public class DefaultOfficeNetworkService implements OfficeNetworkService {

    @Override
    public boolean isOfficeNetwork(String ip) {
        return false;
    }

    @Override
    public OfficeNetworkInfo getOfficeNetworkInfo() {
        return new OfficeNetworkInfo();
    }

    @Override
    public int getOrder() {
        return LOWEST_PRECEDENCE;
    }
}
