package com.ctrip.xpipe.api.network;

import com.ctrip.xpipe.api.lifecycle.Ordered;
import com.ctrip.xpipe.utils.ServicesUtil;

/**
 * Tells whether an ip belongs to the office network (wifi / pc segments).
 * Implementations are loaded through SPI, the default one never matches.
 *
 * @author lilj
 */
public interface OfficeNetworkService extends Ordered {

    OfficeNetworkService DEFAULT = ServicesUtil.getOfficeNetworkService();

    boolean isOfficeNetwork(String ip);

    OfficeNetworkInfo getOfficeNetworkInfo();

}
