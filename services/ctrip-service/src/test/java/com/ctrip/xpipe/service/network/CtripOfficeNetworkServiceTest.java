package com.ctrip.xpipe.service.network;

import com.ctrip.xpipe.api.network.OfficeNetworkInfo;
import com.ctrip.xpipe.service.AbstractServiceTest;
import com.ctrip.xpipe.utils.IpRange;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestOperations;

import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.concurrent.atomic.AtomicReference;

/**
 * @author lilj
 */
@RunWith(MockitoJUnitRunner.class)
public class CtripOfficeNetworkServiceTest extends AbstractServiceTest {

    private static final String WIFI_URL = "https://ipam/api/network-segments/?limit=50&tags__includes=wifi";

    private static final String WIFI_URL_PAGE2 = "https://ipam/api/network-segments/?limit=50&offset=50&tags__includes=wifi";

    private static final String PC_URL = "https://ipam/api/network-segments/?limit=50&tags__includes=pc";

    @Mock
    private CtripOfficeNetworkConfig config;

    @Mock
    private RestOperations restTemplate;

    private final AtomicReference<String> region = new AtomicReference<>("sha");

    private CtripOfficeNetworkService service;

    @Before
    public void setupCtripOfficeNetworkServiceTest() {
        Mockito.when(config.getOfficeNetworkUrls()).thenReturn(Arrays.asList(WIFI_URL, PC_URL));
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("");
        Mockito.when(config.isOfficeNetworkCollectEnable()).thenReturn(true);
        Mockito.when(config.getOfficeNetworkRegions()).thenReturn(new HashSet<>(Collections.singletonList("SHA")));
        service = new CtripOfficeNetworkService(config, restTemplate, region::get);
    }

    @Test
    public void testOnlyConfiguredRegionsCollect() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null);

        // overseas console: no fetch at all
        region.set("SIN");
        Assert.assertFalse(service.isCollectRegion());
        service.refresh();
        Mockito.verify(restTemplate, Mockito.never()).getForObject(Mockito.any(URI.class), Mockito.eq(String.class));
        Assert.assertTrue(service.getFetchedRanges().isEmpty());

        // unknown region never collects
        region.set(null);
        Assert.assertFalse(service.isCollectRegion());

        // region added via config (case insensitive), realtime
        Mockito.when(config.getOfficeNetworkRegions()).thenReturn(new HashSet<>(Arrays.asList("SHA", "SIN")));
        region.set("sin");
        Assert.assertTrue(service.isCollectRegion());
        service.refresh();
        Assert.assertEquals(1, service.getFetchedRanges().size());
    }

    @Test
    public void testCollectDisabledSkipsFetchButKeepsConfigCidrs() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null);
        Mockito.when(config.isOfficeNetworkCollectEnable()).thenReturn(false);
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.9.0.0/16");

        service.refresh();

        Mockito.verify(restTemplate, Mockito.never()).getForObject(Mockito.any(URI.class), Mockito.eq(String.class));
        Assert.assertTrue(service.getFetchedRanges().isEmpty());
        Assert.assertFalse(service.isOfficeNetwork("10.0.197.5"));
        Assert.assertTrue(service.isOfficeNetwork("10.9.1.1"));
        Assert.assertFalse(service.getOfficeNetworkInfo().isCollectEnable());

        // previously fetched segments stay usable after collect is switched off
        Mockito.when(config.isOfficeNetworkCollectEnable()).thenReturn(true);
        service.refresh();
        Mockito.when(config.isOfficeNetworkCollectEnable()).thenReturn(false);
        service.refresh();
        Assert.assertTrue(service.isOfficeNetwork("10.0.197.5"));
    }

    @Test
    public void testRefreshFollowsPagination() {
        mockPage(WIFI_URL, WIFI_URL_PAGE2, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(WIFI_URL_PAGE2, null, "{\"ip\":\"10.0.200.0\",\"ip_mask\":24}");
        mockPage(PC_URL, null, "{\"ip\":\"10.0.100.0\",\"ip_mask\":22}", "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");

        service.refresh();

        // duplicated segment across urls is kept once
        Assert.assertEquals(3, service.getFetchedRanges().size());
        Assert.assertTrue(service.getFetchedRanges().contains(IpRange.parse("10.0.196.0/22")));
        Assert.assertTrue(service.getFetchedRanges().contains(IpRange.parse("10.0.200.0/24")));
        Assert.assertTrue(service.getFetchedRanges().contains(IpRange.parse("10.0.100.0/22")));

        Assert.assertTrue(service.isOfficeNetwork("10.0.197.5"));
        Assert.assertTrue(service.isOfficeNetwork("10.0.200.77"));
        Assert.assertTrue(service.isOfficeNetwork("10.0.101.1"));
        Assert.assertFalse(service.isOfficeNetwork("10.2.3.4"));
        Assert.assertFalse(service.isOfficeNetwork(null));
    }

    @Test
    public void testNothingLoadedAllowsAll() {
        Assert.assertFalse(service.isOfficeNetwork("10.0.197.5"));
    }

    @Test
    public void testNoUrlConfiguredSkipsFetch() {
        Mockito.when(config.getOfficeNetworkUrls()).thenReturn(Collections.emptyList());
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.9.0.0/16");

        service.refresh();

        Mockito.verify(restTemplate, Mockito.never()).getForObject(Mockito.any(URI.class), Mockito.eq(String.class));
        Assert.assertTrue(service.getFetchedRanges().isEmpty());
        Assert.assertEquals("no url configured", service.getOfficeNetworkInfo().getLastRefreshError());
        Assert.assertTrue(service.isOfficeNetwork("10.9.1.1"));
    }

    @Test
    public void testRefreshFailureKeepsPrevious() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null, "{\"ip\":\"10.0.100.0\",\"ip_mask\":22}");
        service.refresh();
        Assert.assertEquals(2, service.getFetchedRanges().size());
        Assert.assertNull(service.getOfficeNetworkInfo().getLastRefreshError());

        Mockito.when(restTemplate.getForObject(URI.create(PC_URL), String.class))
                .thenThrow(new ResourceAccessException("timeout"));
        service.refresh();
        Assert.assertEquals(2, service.getFetchedRanges().size());
        Assert.assertTrue(service.isOfficeNetwork("10.0.101.1"));
        Assert.assertEquals("timeout", service.getOfficeNetworkInfo().getLastRefreshError());
    }

    @Test
    public void testEmptyResultKeepsPrevious() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null);
        service.refresh();
        Assert.assertEquals(1, service.getFetchedRanges().size());

        mockPage(WIFI_URL, null);
        service.refresh();
        Assert.assertEquals(1, service.getFetchedRanges().size());
    }

    @Test
    public void testSkipInvalidSegments() {
        mockPage(WIFI_URL, null,
                "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}",
                "{\"ip\":null,\"ip_mask\":22}",
                "{\"ip\":\"10.0.1.0\"}",
                "{\"ip\":\"bad-ip\",\"ip_mask\":24}",
                "{\"ip\":\"10.0.2.0\",\"ip_mask\":40}");
        mockPage(PC_URL, null);
        service.refresh();
        Assert.assertEquals(Collections.singletonList(IpRange.parse("10.0.196.0/22")), service.getFetchedRanges());
    }

    @Test
    public void testConfigCidrsMergedAndReloaded() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null);
        service.refresh();

        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.9.0.0/16, bad, 10.8.8.0/24");
        Assert.assertTrue(service.isOfficeNetwork("10.0.197.5"));
        Assert.assertTrue(service.isOfficeNetwork("10.9.1.1"));
        Assert.assertTrue(service.isOfficeNetwork("10.8.8.8"));
        Assert.assertFalse(service.isOfficeNetwork("10.7.7.7"));
        Assert.assertEquals(Arrays.asList(IpRange.parse("10.9.0.0/16"), IpRange.parse("10.8.8.0/24")), service.getConfigRanges());

        // config change takes effect without refresh
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.7.0.0/16");
        Assert.assertTrue(service.isOfficeNetwork("10.7.7.7"));
        Assert.assertFalse(service.isOfficeNetwork("10.9.1.1"));
        Assert.assertTrue(service.isOfficeNetwork("10.0.197.5"));

        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn(null);
        Assert.assertFalse(service.isOfficeNetwork("10.7.7.7"));
    }

    @Test
    public void testConfigCidrsWorkWithoutFetchedSegments() {
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.9.0.0/16");
        Assert.assertTrue(service.isOfficeNetwork("10.9.1.1"));
        Assert.assertFalse(service.isOfficeNetwork("10.0.197.5"));
    }

    @Test
    public void testOfficeNetworkInfo() {
        mockPage(WIFI_URL, null, "{\"ip\":\"10.0.196.0\",\"ip_mask\":22}");
        mockPage(PC_URL, null, "{\"ip\":\"10.0.100.0\",\"ip_mask\":22}");
        Mockito.when(config.getOfficeNetworkExtraCidrs()).thenReturn("10.9.0.0/16");
        service.refresh();

        OfficeNetworkInfo info = service.getOfficeNetworkInfo();
        Assert.assertTrue(info.isCollectEnable());
        Assert.assertEquals(Arrays.asList("10.0.196.0/22", "10.0.100.0/22"), info.getFetchedCidrs());
        Assert.assertEquals(Collections.singletonList("10.9.0.0/16"), info.getConfigCidrs());
        Assert.assertTrue(info.getLastRefreshTime() > 0);
        Assert.assertNull(info.getLastRefreshError());
    }

    private void mockPage(String url, String next, String... segments) {
        String body = "{\"count\":" + segments.length + ",\"next\":" + (next == null ? "null" : "\"" + next + "\"")
                + ",\"results\":[" + String.join(",", segments) + "]}";
        Mockito.when(restTemplate.getForObject(URI.create(url), String.class)).thenReturn(body);
    }
}
