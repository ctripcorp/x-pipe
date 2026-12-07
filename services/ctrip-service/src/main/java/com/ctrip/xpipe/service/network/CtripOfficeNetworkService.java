package com.ctrip.xpipe.service.network;

import com.ctrip.xpipe.api.foundation.FoundationService;
import com.ctrip.xpipe.api.network.OfficeNetworkInfo;
import com.ctrip.xpipe.api.network.OfficeNetworkService;
import com.ctrip.xpipe.codec.JsonCodec;
import com.ctrip.xpipe.spring.RestTemplateFactory;
import com.ctrip.xpipe.utils.IpRange;
import com.ctrip.xpipe.utils.VisibleForTesting;
import com.ctrip.xpipe.utils.XpipeThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.client.RestOperations;

import java.net.URI;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Periodically pulls office (wifi / pc) network segments from IPAM, merges them
 * with cidrs configured in qconfig, and answers whether an ip falls into one of them.
 * Collecting only happens in regions listed by {@link CtripOfficeNetworkConfig#KEY_OFFICE_NETWORK_REGIONS}
 * (default SHA), since overseas consoles cannot reach IPAM.
 * A failed refresh keeps the last successfully loaded segments.
 *
 * @author lilj
 */
public class CtripOfficeNetworkService implements OfficeNetworkService {

    private static final Logger logger = LoggerFactory.getLogger(CtripOfficeNetworkService.class);

    private static final int MAX_PAGES_PER_URL = 1000;

    private final CtripOfficeNetworkConfig config;

    private final RestOperations restTemplate;

    private final Supplier<String> regionSupplier;

    private volatile List<IpRange> fetchedRanges = Collections.emptyList();

    private volatile long lastRefreshTime;

    private volatile String lastRefreshError;

    /** cache of parsed config cidrs, keyed by the raw config string */
    private volatile ParsedCidrs configRanges = new ParsedCidrs("", Collections.emptyList());

    public CtripOfficeNetworkService() {
        this(new CtripOfficeNetworkConfig(), RestTemplateFactory.createCommonsHttpRestTemplate(2, 4, 3000, 5000),
                () -> FoundationService.DEFAULT.getRegion());
        ScheduledExecutorService scheduled = Executors.newScheduledThreadPool(1,
                XpipeThreadFactory.create("OfficeNetworkRefresh", true));
        scheduled.scheduleWithFixedDelay(this::refresh, 0, config.getOfficeNetworkRefreshIntervalMilli(), TimeUnit.MILLISECONDS);
    }

    @VisibleForTesting
    CtripOfficeNetworkService(CtripOfficeNetworkConfig config, RestOperations restTemplate, Supplier<String> regionSupplier) {
        this.config = config;
        this.restTemplate = restTemplate;
        this.regionSupplier = regionSupplier;
    }

    @VisibleForTesting
    boolean isCollectRegion() {
        String region = regionSupplier.get();
        return region != null && config.getOfficeNetworkRegions().contains(region.toUpperCase());
    }

    @Override
    public boolean isOfficeNetwork(String ip) {
        for (IpRange range : fetchedRanges) {
            if (range.contains(ip)) return true;
        }
        for (IpRange range : getConfigRanges()) {
            if (range.contains(ip)) return true;
        }
        return false;
    }

    @Override
    public OfficeNetworkInfo getOfficeNetworkInfo() {
        return new OfficeNetworkInfo()
                .setCollectEnable(config.isOfficeNetworkCollectEnable())
                .setFetchedCidrs(toStrings(fetchedRanges))
                .setConfigCidrs(toStrings(getConfigRanges()))
                .setLastRefreshTime(lastRefreshTime)
                .setLastRefreshError(lastRefreshError);
    }

    @VisibleForTesting
    List<IpRange> getFetchedRanges() {
        return fetchedRanges;
    }

    @VisibleForTesting
    List<IpRange> getConfigRanges() {
        String raw = config.getOfficeNetworkExtraCidrs();
        if (raw == null) raw = "";
        ParsedCidrs cached = configRanges;
        if (raw.equals(cached.raw)) return cached.ranges;

        List<IpRange> parsed = new ArrayList<>();
        for (String cidr : CtripOfficeNetworkConfig.splitToList(raw)) {
            try {
                parsed.add(IpRange.parse(cidr));
            } catch (Exception e) {
                logger.warn("[getConfigRanges][skip invalid cidr]{}", cidr, e);
            }
        }
        configRanges = new ParsedCidrs(raw, Collections.unmodifiableList(parsed));
        logger.info("[getConfigRanges][reload] {}", parsed);
        return parsed;
    }

    @VisibleForTesting
    void refresh() {
        if (!config.isOfficeNetworkCollectEnable()) {
            logger.debug("[refresh][skip, collect disabled]");
            return;
        }
        if (!isCollectRegion()) {
            logger.debug("[refresh][skip, region {} not in {}]", regionSupplier.get(), config.getOfficeNetworkRegions());
            return;
        }
        List<String> urls = config.getOfficeNetworkUrls();
        if (urls.isEmpty()) {
            lastRefreshError = "no url configured";
            logger.debug("[refresh][skip, no url configured]");
            return;
        }
        try {
            Set<IpRange> loaded = new LinkedHashSet<>();
            for (String url : urls) {
                loaded.addAll(fetchAllPages(url));
            }
            if (loaded.isEmpty()) {
                lastRefreshError = "no segments returned";
                logger.warn("[refresh][no segments loaded, keep previous] previous={}", fetchedRanges.size());
                return;
            }
            fetchedRanges = Collections.unmodifiableList(new ArrayList<>(loaded));
            lastRefreshTime = System.currentTimeMillis();
            lastRefreshError = null;
            logger.info("[refresh][done] segments={}", fetchedRanges.size());
        } catch (Throwable th) {
            lastRefreshError = th.getMessage();
            logger.error("[refresh][fail, keep previous] previous={}", fetchedRanges.size(), th);
        }
    }

    private List<IpRange> fetchAllPages(String url) {
        List<IpRange> result = new ArrayList<>();
        String next = url;
        int pages = 0;
        while (next != null && !next.isEmpty() && pages++ < MAX_PAGES_PER_URL) {
            String body = restTemplate.getForObject(URI.create(next), String.class);
            SegmentPage page = JsonCodec.INSTANCE.decode(body, SegmentPage.class);
            if (page == null || page.getResults() == null) {
                throw new IllegalStateException("unexpected response from " + next);
            }
            for (Segment segment : page.getResults()) {
                IpRange range = toRange(segment);
                if (range != null) result.add(range);
            }
            next = page.getNext();
        }
        logger.debug("[fetchAllPages]{} pages={}, segments={}", url, pages, result.size());
        return result;
    }

    private IpRange toRange(Segment segment) {
        if (segment == null || segment.getIp() == null || segment.getIp_mask() == null) {
            logger.warn("[toRange][skip incomplete segment]{}", segment);
            return null;
        }
        try {
            return new IpRange(segment.getIp(), segment.getIp_mask());
        } catch (Exception e) {
            logger.warn("[toRange][skip invalid segment]{}", segment, e);
            return null;
        }
    }

    private static List<String> toStrings(List<IpRange> ranges) {
        return ranges.stream().map(IpRange::toString).collect(Collectors.toList());
    }

    @Override
    public int getOrder() {
        return HIGHEST_PRECEDENCE;
    }

    private static class ParsedCidrs {

        private final String raw;

        private final List<IpRange> ranges;

        private ParsedCidrs(String raw, List<IpRange> ranges) {
            this.raw = raw;
            this.ranges = ranges;
        }
    }

    public static class SegmentPage {

        private Integer count;

        private String next;

        private List<Segment> results;

        public Integer getCount() {
            return count;
        }

        public void setCount(Integer count) {
            this.count = count;
        }

        public String getNext() {
            return next;
        }

        public void setNext(String next) {
            this.next = next;
        }

        public List<Segment> getResults() {
            return results;
        }

        public void setResults(List<Segment> results) {
            this.results = results;
        }
    }

    public static class Segment {

        private String ip;

        private Integer ip_mask;

        private String description;

        public String getIp() {
            return ip;
        }

        public void setIp(String ip) {
            this.ip = ip;
        }

        public Integer getIp_mask() {
            return ip_mask;
        }

        public void setIp_mask(Integer ip_mask) {
            this.ip_mask = ip_mask;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }

        @Override
        public String toString() {
            return ip + "/" + ip_mask + "(" + description + ")";
        }
    }
}
