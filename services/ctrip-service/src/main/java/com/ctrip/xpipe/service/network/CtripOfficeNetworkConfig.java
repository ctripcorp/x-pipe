package com.ctrip.xpipe.service.network;

import com.ctrip.xpipe.api.config.Config;
import com.ctrip.xpipe.api.config.ConfigProvider;
import com.ctrip.xpipe.config.AbstractConfigBean;
import com.ctrip.xpipe.utils.StringUtil;
import com.ctrip.xpipe.utils.VisibleForTesting;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.ctrip.xpipe.api.config.ConfigProvider.COMMON_CONFIG;

/**
 * @author lilj
 */
public class CtripOfficeNetworkConfig extends AbstractConfigBean {

    /** comma separated ipam segment urls, each paged by its "next" field; empty means nothing to collect */
    public static final String KEY_OFFICE_NETWORK_URLS = "office.network.urls";

    public static final String KEY_OFFICE_NETWORK_REFRESH_INTERVAL_MILLI = "office.network.refresh.interval.milli";

    /** whether to pull segments from ipam at all */
    public static final String KEY_OFFICE_NETWORK_COLLECT_ENABLE = "office.network.collect.enable";

    /** extra cidrs merged with the ones fetched from ipam, e.g. "10.1.0.0/16,10.2.3.0/24" */
    public static final String KEY_OFFICE_NETWORK_EXTRA_CIDRS = "office.network.extra.cidrs";

    /** regions whose consoles collect segments (same key as console side), e.g. "SHA" or "SHA,SIN" */
    public static final String KEY_OFFICE_NETWORK_REGIONS = "office.network.regions";

    private static final String DEFAULT_OFFICE_NETWORK_REGIONS = "SHA";

    private static final String SPLITTER = "\\s*[,;]\\s*";

    public CtripOfficeNetworkConfig() {
        this(ConfigProvider.DEFAULT.getOrCreateConfig(COMMON_CONFIG));
    }

    @VisibleForTesting
    CtripOfficeNetworkConfig(Config config) {
        super(config);
    }

    public List<String> getOfficeNetworkUrls() {
        return splitToList(getProperty(KEY_OFFICE_NETWORK_URLS, ""));
    }

    public long getOfficeNetworkRefreshIntervalMilli() {
        return getLongProperty(KEY_OFFICE_NETWORK_REFRESH_INTERVAL_MILLI, 30 * 60 * 1000L);
    }

    public boolean isOfficeNetworkCollectEnable() {
        return getBooleanProperty(KEY_OFFICE_NETWORK_COLLECT_ENABLE, true);
    }

    public String getOfficeNetworkExtraCidrs() {
        return getProperty(KEY_OFFICE_NETWORK_EXTRA_CIDRS, "");
    }

    public Set<String> getOfficeNetworkRegions() {
        Set<String> result = new HashSet<>();
        for (String region : splitToList(getProperty(KEY_OFFICE_NETWORK_REGIONS, DEFAULT_OFFICE_NETWORK_REGIONS))) {
            result.add(region.toUpperCase());
        }
        return result;
    }

    static List<String> splitToList(String raw) {
        List<String> result = new ArrayList<>();
        if (StringUtil.isEmpty(raw)) return result;
        for (String item : StringUtil.splitRemoveEmpty(SPLITTER, raw)) {
            result.add(item.trim());
        }
        return result;
    }
}
