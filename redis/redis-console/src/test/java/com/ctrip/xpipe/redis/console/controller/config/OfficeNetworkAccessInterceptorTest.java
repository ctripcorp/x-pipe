package com.ctrip.xpipe.redis.console.controller.config;

import com.ctrip.xpipe.api.monitor.EventMonitor;
import com.ctrip.xpipe.api.network.OfficeNetworkService;
import com.ctrip.xpipe.redis.console.AbstractConsoleTest;
import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/**
 * @author lilj
 */
@RunWith(MockitoJUnitRunner.class)
public class OfficeNetworkAccessInterceptorTest extends AbstractConsoleTest {

    @Mock
    private ConsoleConfig config;

    @Mock
    private OfficeNetworkService officeNetworkService;

    @Mock
    private EventMonitor eventMonitor;

    private OfficeNetworkAccessInterceptor interceptor;

    private static final String OFFICE_IP = "10.0.196.10";

    private static final String IDC_IP = "10.2.3.4";

    private static final String API_URI = "/api/health/10.0.0.1/6379";

    @Before
    public void setupOfficeNetworkAccessInterceptorTest() {
        interceptor = new OfficeNetworkAccessInterceptor(config, officeNetworkService, eventMonitor);
        Mockito.when(config.isApiOfficeNetworkBlockEnable()).thenReturn(true);
        Mockito.when(config.isOfficeNetworkRegion()).thenReturn(true);
        Mockito.when(officeNetworkService.isOfficeNetwork(OFFICE_IP)).thenReturn(true);
        Mockito.when(officeNetworkService.isOfficeNetwork(IDC_IP)).thenReturn(false);
    }

    @Test
    public void testRejectOfficeRemoteAddr() throws Exception {
        MockHttpServletRequest request = request(OFFICE_IP, null);
        MockHttpServletResponse response = new MockHttpServletResponse();

        Assert.assertFalse(interceptor.preHandle(request, response, null));
        Assert.assertEquals(403, response.getStatus());
        Assert.assertEquals(OfficeNetworkAccessInterceptor.FORBIDDEN_MESSAGE, response.getErrorMessage());
        Mockito.verify(eventMonitor).logEvent(OfficeNetworkAccessInterceptor.EVENT_REJECT_OFFICE_NETWORK, API_URI);
    }

    @Test
    public void testAllowIdcRemoteAddr() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        Assert.assertTrue(interceptor.preHandle(request(IDC_IP, null), response, null));
        Assert.assertEquals(200, response.getStatus());
        Mockito.verify(eventMonitor, Mockito.never()).logEvent(Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testXffFirstIpWins() throws Exception {
        // office client behind a proxy whose address is idc
        Assert.assertFalse(interceptor.preHandle(request(IDC_IP, OFFICE_IP + ", " + IDC_IP), new MockHttpServletResponse(), null));
        // idc client whose proxy address is office
        Assert.assertTrue(interceptor.preHandle(request(OFFICE_IP, IDC_IP + "," + OFFICE_IP), new MockHttpServletResponse(), null));
    }

    @Test
    public void testEmptyXffFallsBackToRemoteAddr() throws Exception {
        Assert.assertFalse(interceptor.preHandle(request(OFFICE_IP, ""), new MockHttpServletResponse(), null));
        Assert.assertFalse(interceptor.preHandle(request(OFFICE_IP, " , "), new MockHttpServletResponse(), null));
    }

    @Test
    public void testSwitchOff() throws Exception {
        Mockito.when(config.isApiOfficeNetworkBlockEnable()).thenReturn(false);
        Assert.assertTrue(interceptor.preHandle(request(OFFICE_IP, null), new MockHttpServletResponse(), null));
        Mockito.verify(officeNetworkService, Mockito.never()).isOfficeNetwork(Mockito.anyString());
    }

    @Test
    public void testNotOfficeNetworkRegionAllowsAll() throws Exception {
        Mockito.when(config.isOfficeNetworkRegion()).thenReturn(false);
        Assert.assertTrue(interceptor.preHandle(request(OFFICE_IP, null), new MockHttpServletResponse(), null));
        Mockito.verify(officeNetworkService, Mockito.never()).isOfficeNetwork(Mockito.anyString());
    }

    @Test
    public void testNoSegmentsLoadedAllowsAll() throws Exception {
        Mockito.when(officeNetworkService.isOfficeNetwork(Mockito.anyString())).thenReturn(false);
        Assert.assertTrue(interceptor.preHandle(request(OFFICE_IP, null), new MockHttpServletResponse(), null));
    }

    private MockHttpServletRequest request(String remoteAddr, String xff) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", API_URI);
        request.setRemoteAddr(remoteAddr);
        if (xff != null) request.addHeader(OfficeNetworkAccessInterceptor.HEADER_X_FORWARDED_FOR, xff);
        return request;
    }
}
