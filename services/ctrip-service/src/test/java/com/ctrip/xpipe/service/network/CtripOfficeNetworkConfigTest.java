package com.ctrip.xpipe.service.network;

import com.ctrip.xpipe.config.AbstractConfig;
import com.ctrip.xpipe.service.AbstractServiceTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.*;

/**
 * @author lilj
 */
public class CtripOfficeNetworkConfigTest extends AbstractServiceTest {

    @Test
    public void testSplitToList() {
        Assert.assertEquals(Collections.emptyList(), CtripOfficeNetworkConfig.splitToList(null));
        Assert.assertEquals(Collections.emptyList(), CtripOfficeNetworkConfig.splitToList(""));
        Assert.assertEquals(Collections.emptyList(), CtripOfficeNetworkConfig.splitToList(" , ; "));
        Assert.assertEquals(Arrays.asList("a", "b", "c"), CtripOfficeNetworkConfig.splitToList("a, b;c"));
    }

    @Test
    public void testDefaults() {
        CtripOfficeNetworkConfig config = new CtripOfficeNetworkConfig(new MapConfig(Collections.emptyMap()));
        Assert.assertEquals(Collections.emptyList(), config.getOfficeNetworkUrls());
        Assert.assertTrue(config.isOfficeNetworkCollectEnable());
        Assert.assertEquals("", config.getOfficeNetworkExtraCidrs());
        Assert.assertEquals(30 * 60 * 1000L, config.getOfficeNetworkRefreshIntervalMilli());
        Assert.assertEquals(Collections.singleton("SHA"), config.getOfficeNetworkRegions());
    }

    @Test
    public void testOverrides() {
        Map<String, String> props = new HashMap<>();
        props.put(CtripOfficeNetworkConfig.KEY_OFFICE_NETWORK_URLS, "http://a; http://b ,http://c");
        props.put(CtripOfficeNetworkConfig.KEY_OFFICE_NETWORK_COLLECT_ENABLE, "false");
        props.put(CtripOfficeNetworkConfig.KEY_OFFICE_NETWORK_EXTRA_CIDRS, "10.1.0.0/16,10.2.0.0/16");
        props.put(CtripOfficeNetworkConfig.KEY_OFFICE_NETWORK_REFRESH_INTERVAL_MILLI, "1000");
        props.put(CtripOfficeNetworkConfig.KEY_OFFICE_NETWORK_REGIONS, "sha, Sin");
        CtripOfficeNetworkConfig config = new CtripOfficeNetworkConfig(new MapConfig(props));

        Assert.assertEquals(Arrays.asList("http://a", "http://b", "http://c"), config.getOfficeNetworkUrls());
        Assert.assertFalse(config.isOfficeNetworkCollectEnable());
        Assert.assertEquals("10.1.0.0/16,10.2.0.0/16", config.getOfficeNetworkExtraCidrs());
        Assert.assertEquals(1000L, config.getOfficeNetworkRefreshIntervalMilli());
        Assert.assertEquals(new HashSet<>(Arrays.asList("SHA", "SIN")), config.getOfficeNetworkRegions());
    }

    private static class MapConfig extends AbstractConfig {

        private final Map<String, String> props;

        private MapConfig(Map<String, String> props) {
            this.props = props;
        }

        @Override
        public String get(String key) {
            return props.get(key);
        }
    }
}
