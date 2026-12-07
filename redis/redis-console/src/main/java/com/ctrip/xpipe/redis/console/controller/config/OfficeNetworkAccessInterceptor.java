package com.ctrip.xpipe.redis.console.controller.config;

import com.ctrip.xpipe.api.monitor.EventMonitor;
import com.ctrip.xpipe.api.network.OfficeNetworkService;
import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import com.ctrip.xpipe.utils.StringUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

/**
 * Rejects /api requests whose source ip belongs to the office network.
 * Source ip: first entry of X-Forwarded-For when present, otherwise the remote address.
 *
 * @author lilj
 */
public class OfficeNetworkAccessInterceptor implements HandlerInterceptor {

    private static final Logger logger = LoggerFactory.getLogger(OfficeNetworkAccessInterceptor.class);

    public static final String HEADER_X_FORWARDED_FOR = "X-Forwarded-For";

    public static final int FORBIDDEN_CODE = 403;

    public static final String FORBIDDEN_MESSAGE = "api access from office network is forbidden";

    public static final String EVENT_REJECT_OFFICE_NETWORK = "Api.Reject.OfficeNetwork";

    private final ConsoleConfig config;

    private final OfficeNetworkService officeNetworkService;

    private final EventMonitor eventMonitor;

    public OfficeNetworkAccessInterceptor(ConsoleConfig config, OfficeNetworkService officeNetworkService) {
        this(config, officeNetworkService, EventMonitor.DEFAULT);
    }

    public OfficeNetworkAccessInterceptor(ConsoleConfig config, OfficeNetworkService officeNetworkService, EventMonitor eventMonitor) {
        this.config = config;
        this.officeNetworkService = officeNetworkService;
        this.eventMonitor = eventMonitor;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        if (!config.isApiOfficeNetworkBlockEnable() || !config.isOfficeNetworkRegion()) return true;

        String sourceIp = getSourceIp(request);
        if (officeNetworkService.isOfficeNetwork(sourceIp)) {
            logger.warn("[preHandle][reject office network] ip={}, xff={}, remote={}, uri={}",
                    sourceIp, request.getHeader(HEADER_X_FORWARDED_FOR), request.getRemoteAddr(), request.getRequestURI());
            eventMonitor.logEvent(EVENT_REJECT_OFFICE_NETWORK, request.getRequestURI());
            response.sendError(FORBIDDEN_CODE, FORBIDDEN_MESSAGE);
            return false;
        }
        return true;
    }

    protected String getSourceIp(HttpServletRequest request) {
        String xff = request.getHeader(HEADER_X_FORWARDED_FOR);
        if (!StringUtil.isEmpty(xff)) {
            String first = xff.split(",")[0].trim();
            if (!first.isEmpty()) return first;
        }
        return request.getRemoteAddr();
    }
}
