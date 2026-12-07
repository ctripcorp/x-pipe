package com.ctrip.xpipe.redis.checker.config.impl;

import com.ctrip.xpipe.api.codec.GenericTypeReference;
import com.ctrip.xpipe.api.config.ConfigProvider;
import com.ctrip.xpipe.api.foundation.FoundationService;
import com.ctrip.xpipe.cluster.ClusterType;
import com.ctrip.xpipe.codec.JsonCodec;
import com.ctrip.xpipe.config.AbstractConfigBean;
import com.ctrip.xpipe.redis.core.route.RouteChooseStrategyFactory;
import com.ctrip.xpipe.utils.StringUtil;
import org.springframework.context.annotation.Configuration;

import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@Configuration
public class CommonConfigBean extends AbstractConfigBean {

    public static final String KEY_USER_ACCESS_WHITE_LIST = "user.access.white.list";

    public static final String KEY_ALERT_WHITE_LIST = "console.alert.whitelist";

    public static final String KEY_ALERT_CLUSTER_EXCLUDED_REGEX = "console.alert.excluded.regex";

    public static final String KEY_ALERT_MESSAGE_RECOVER_TIME = "alert.message.recover.time";

    public static final String KEY_ALERT_MESSAGE_SUSPEND_TIME = "alert.message.suspend.time";

    public static final String KEY_DBA_EMAILS = "redis.dba.emails";

    public static final String KEY_XPIPE_ADMIN_EMAILS = "xpipe.admin.emails";

    public static final String KEY_DOMAIN = "console.domain";

    public static final String KEY_XPIPE_RUNTIME_ENVIRONMENT = "xpipe.runtime.environment";

    public static final String KEY_HICKWALL_CLUSTER_METRIC_FORMAT = "console.hickwall.cluster.metric.format";

    public static final String KEY_DATASOURCE = "datasource";

    public static final String KEY_HICKWALL_METRIC_INFO = "console.hickwall.metric.info";

    private static final String KEY_NOTIFY_CLUSTER_TYPES = "console.notify.cluster.types";

    private static final String KEY_ROUTE_CHOOSE_STRATEGY_TYPE = "route.choose.strategy.type";

    private static final String KEY_OUTER_CLIENT_TOKEN = "console.outer.client.token";

    private static final String KEY_REGIONS_RELATIONS = "regions.relations";

    public static final String KEY_REDIS_ALERT_SENDER_EMAIL = "redis.alert.sender.email";

    public static final String KEY_NO_ALARM_MUNITE_FOR_CLUSTER_UPDATE = "no.alarm.minute.for.cluster.update";

    public static final String KEY_DELAY_METRIC_NEW_INSTANCE_MINUTES = "delay.metric.new.instance.minutes";

    private static final int DEFAULT_DELAY_METRIC_NEW_INSTANCE_MINUTES = 15;

    private static final int MIN_DELAY_METRIC_NEW_INSTANCE_MINUTES = 1;

    private static final int MAX_DELAY_METRIC_NEW_INSTANCE_MINUTES = 24 * 60;

    public static final String KEY_META_SYNC_EXTERNAL_DC = "meta.sync.external.dc";

    public static final String KEY_KEEPERCONTAINER_DISK_INFO_COLLECT_INTERVAL_MILLS = "keeper.disk.info.collect.interval";

    public static final String KEY_BEACON_SHOULD_COMPUTE_EXTRA_IN_HASH = "beacon.should.compute.extra.in.hash";
    public static final String KEY_BEACON_SENTINEL_GRAY_CLUSTERS = "beacon.sentinel.gray.clusters";
    public static final String KEY_BEACON_SENTINEL_GRAY_BU = "beacon.sentinel.gray.bu";
    public static final String KEY_BEACON_SENTINEL_GRAY_IDC_CLUSTER_TYPES = "beacon.sentinel.gray.idc.cluster.types";

    public static final String KEY_ABNORMAL_CLUSTER_STATUS_MONITOR_INTERVAL_MILLI =
            "console.abnormal.cluster.status.monitor.interval.milli";

    public static final String KEY_REDIS_VACANT_AZ_CHECK_DCS = "console.redis.vacant.az.check.dcs";

    public static final String KEY_REDIS_VACANT_AZ_CHECK_INTERVAL_MILLI = "console.redis.vacant.az.check.interval.milli";

    public static final String KEY_API_OFFICE_NETWORK_BLOCK_ENABLE = "console.api.office.network.block.enable";

    /** regions whose consoles collect office network segments and block /api from them, e.g. "SHA" or "SHA,SIN" */
    public static final String KEY_OFFICE_NETWORK_REGIONS = "office.network.regions";

    private static final String DEFAULT_OFFICE_NETWORK_REGIONS = "SHA";

    private static final long DEFAULT_ABNORMAL_CLUSTER_STATUS_MONITOR_INTERVAL_MILLI = 60 * 1000L;

    private String defaultRouteChooseStrategyType = RouteChooseStrategyFactory.RouteStrategyType.CRC32_HASH.name();

    private final AtomicReference<CachedIdcClusterTypes> beaconSentinelGrayIdcClusterTypesCache = new AtomicReference<>();

    public CommonConfigBean() {
        super(ConfigProvider.DEFAULT.getOrCreateConfig(ConfigProvider.COMMON_CONFIG));
    }

    public Set<String> getConsoleUserAccessWhiteList() {
        String whiteList = getProperty(KEY_USER_ACCESS_WHITE_LIST, "*");
        return new HashSet<>(Arrays.asList(whiteList.split(",")));
    }

    public Set<String> getExtraSyncDC() {
        String dcs = getProperty(KEY_META_SYNC_EXTERNAL_DC, "");
        return getSplitStringSet(dcs);
    }

    public boolean disableDb() {
        return getExtraSyncDC().stream()
                .map(String::toUpperCase)
                .collect(Collectors.toSet())
                .contains(FoundationService.DEFAULT.getDataCenter());
    }

    public Set<String> getAlertWhileList() {
        String whitelist = getProperty(KEY_ALERT_WHITE_LIST, "");
        return getSplitStringSet(whitelist);
    }

    public String getClusterExcludedRegex() {
        return getProperty(KEY_ALERT_CLUSTER_EXCLUDED_REGEX, "");
    }

    public long getKeeperContainerDiskInfoCollectIntervalMilli() {
        return getLongProperty(KEY_KEEPERCONTAINER_DISK_INFO_COLLECT_INTERVAL_MILLS, 10 * 60 * 1000L);
    }

    public String getDBAEmails() {
        return getProperty(KEY_DBA_EMAILS, "DBA@email.com");
    }

    public String getXPipeAdminEmails() {
        return getProperty(KEY_XPIPE_ADMIN_EMAILS, "XPipeAdmin@email.com");
    }

    public String getConsoleDomain() {
        return getProperty(KEY_DOMAIN, "127.0.0.1");
    }

    public String getXpipeRuntimeEnvironment() {
        return getProperty(KEY_XPIPE_RUNTIME_ENVIRONMENT, "");
    }

    public String getDatasource() {
        return getProperty(KEY_DATASOURCE, "fxxpipe");
    }

    public Map<String,String> getHickwallClusterMetricFormat() {
        String property = getProperty(KEY_HICKWALL_CLUSTER_METRIC_FORMAT, "{}");
        return JsonCodec.INSTANCE.decode(property, Map.class);
    }

    public String getHickwallMetricInfo() {
        return getProperty(KEY_HICKWALL_METRIC_INFO, "{\"domain\": \"http://hickwall.qa.nt.ctripcorp.com/grafanav2/d/UR32kfjWz/fx-xpipe?fullscreen&orgId=1&from=now-1h&to=now\", \"delayPanelId\": 2, \"crossDcDelayPanelId\": 14, \"proxyPingPanelId\": 4, \"proxyTrafficPanelId\": 6, \"proxyCollectionPanelId\": 8, \"outComingTrafficToPeerPanelId\": \"16\", \"inComingTrafficFromPeerPanelId\": \"18\",\"peerSyncFullPanelId\": \"20\",\"peerSyncPartialPanelId\": \"22\"}");
    }

    public Set<String> shouldNotifyClusterTypes() {
        String clusterTypes = getProperty(KEY_NOTIFY_CLUSTER_TYPES, ClusterType.ONE_WAY.toString()+","+ClusterType.BI_DIRECTION.toString());
        return getSplitStringSet(clusterTypes);
    }

    public int getAlertSystemRecoverMinute() {
        return getIntProperty(KEY_ALERT_MESSAGE_RECOVER_TIME, 5);
    }

    public int getAlertSystemSuspendMinute() {
        return getIntProperty(KEY_ALERT_MESSAGE_SUSPEND_TIME, 30);
    }

    public String getChooseRouteStrategyType() { return getProperty(KEY_ROUTE_CHOOSE_STRATEGY_TYPE, defaultRouteChooseStrategyType);}

    public String getOuterClientToken() {
        return getProperty(KEY_OUTER_CLIENT_TOKEN, "");
    }

    public String getRelations() {
        return getProperty(KEY_REGIONS_RELATIONS, "{}");
    }

    public String getRedisAlertSenderEmail() {
        return getProperty(KEY_REDIS_ALERT_SENDER_EMAIL, "");
    }

    public int getNoAlarmMinutesForClusterUpdate() {
        return getIntProperty(KEY_NO_ALARM_MUNITE_FOR_CLUSTER_UPDATE, 15);
    }

    public int getDelayMetricNewInstanceMinutes() {
        int minutes = getIntProperty(KEY_DELAY_METRIC_NEW_INSTANCE_MINUTES, DEFAULT_DELAY_METRIC_NEW_INSTANCE_MINUTES);
        if (minutes < MIN_DELAY_METRIC_NEW_INSTANCE_MINUTES) {
            logger.warn("[getDelayMetricNewInstanceMinutes] invalid value {}, use {}", minutes,
                    MIN_DELAY_METRIC_NEW_INSTANCE_MINUTES);
            return MIN_DELAY_METRIC_NEW_INSTANCE_MINUTES;
        }
        if (minutes > MAX_DELAY_METRIC_NEW_INSTANCE_MINUTES) {
            logger.warn("[getDelayMetricNewInstanceMinutes] invalid value {}, use {}", minutes,
                    MAX_DELAY_METRIC_NEW_INSTANCE_MINUTES);
            return MAX_DELAY_METRIC_NEW_INSTANCE_MINUTES;
        }
        return minutes;
    }

    public boolean shouldComputeExtraInHash() {
        return getBooleanProperty(KEY_BEACON_SHOULD_COMPUTE_EXTRA_IN_HASH, false);
    }

    public Set<String> getBeaconSentinelGrayClusters() {
        String clusters = getProperty(KEY_BEACON_SENTINEL_GRAY_CLUSTERS, "");
        return getSplitStringSet(clusters).stream().map(String::toLowerCase).collect(Collectors.toSet());
    }

    public Set<Long> getBeaconSentinelGrayBus() {
        String bus = getProperty(KEY_BEACON_SENTINEL_GRAY_BU, "");
        Set<Long> result = new HashSet<>();
        getSplitStringSet(bus).forEach(part -> {
            if (part.isEmpty()) {
                return;
            }
            try {
                result.add(Long.parseLong(part));
            } catch (NumberFormatException e) {
                logger.warn("[getBeaconSentinelGrayBus] invalid bu value {}", part);
            }
        });
        return result;
    }

    public Map<String, Set<String>> getBeaconSentinelGrayIdcClusterTypes() {
        String property = getProperty(KEY_BEACON_SENTINEL_GRAY_IDC_CLUSTER_TYPES, "{}");
        CachedIdcClusterTypes cached = beaconSentinelGrayIdcClusterTypesCache.get();
        if (cached != null && Objects.equals(cached.raw, property)) {
            return cached.parsed;
        }
        Map<String, Set<String>> parsed = parseBeaconSentinelGrayIdcClusterTypes(property);
        beaconSentinelGrayIdcClusterTypesCache.set(new CachedIdcClusterTypes(property, parsed));
        return parsed;
    }

    private Map<String, Set<String>> parseBeaconSentinelGrayIdcClusterTypes(String property) {
        if (StringUtil.isEmpty(property)) {
            return Collections.emptyMap();
        }
        try {
            Map<String, List<String>> raw = JsonCodec.INSTANCE.decode(property,
                    new GenericTypeReference<Map<String, List<String>>>() {});
            if (raw == null || raw.isEmpty()) {
                return Collections.emptyMap();
            }
            Map<String, Set<String>> result = new HashMap<>();
            raw.forEach((idc, types) -> {
                if (StringUtil.isEmpty(idc)) {
                    return;
                }
                Set<String> parsedTypes = new HashSet<>();
                if (types != null) {
                    types.forEach(type -> {
                        if (!StringUtil.isEmpty(type)) {
                            parsedTypes.add(type.trim().toUpperCase());
                        }
                    });
                }
                result.put(idc.trim().toLowerCase(), Collections.unmodifiableSet(parsedTypes));
            });
            return Collections.unmodifiableMap(result);
        } catch (Exception e) {
            logger.warn("[getBeaconSentinelGrayIdcClusterTypes] invalid config {}", property, e);
            return Collections.emptyMap();
        }
    }

    @Override
    public void onChange(String key, String oldValue, String newValue) {
        super.onChange(key, oldValue, newValue);
        if (KEY_BEACON_SENTINEL_GRAY_IDC_CLUSTER_TYPES.equals(key)) {
            beaconSentinelGrayIdcClusterTypesCache.set(null);
        }
    }

    public long getAbnormalClusterStatusMonitorIntervalMilli() {
        return getLongProperty(KEY_ABNORMAL_CLUSTER_STATUS_MONITOR_INTERVAL_MILLI,
                DEFAULT_ABNORMAL_CLUSTER_STATUS_MONITOR_INTERVAL_MILLI);
    }

    public Set<String> getRedisVacantAzCheckDcs() {
        return getSplitStringSet(getProperty(KEY_REDIS_VACANT_AZ_CHECK_DCS, ""));
    }

    public int getRedisVacantAzCheckIntervalMilli() {
        return getIntProperty(KEY_REDIS_VACANT_AZ_CHECK_INTERVAL_MILLI, 5 * 60 * 1000);
    }

    public boolean isApiOfficeNetworkBlockEnable() {
        return getBooleanProperty(KEY_API_OFFICE_NETWORK_BLOCK_ENABLE, false);
    }

    public Set<String> getOfficeNetworkRegions() {
        return getSplitStringSet(getProperty(KEY_OFFICE_NETWORK_REGIONS, DEFAULT_OFFICE_NETWORK_REGIONS).toUpperCase());
    }

    public boolean isOfficeNetworkRegion() {
        String region = FoundationService.DEFAULT.getRegion();
        return region != null && getOfficeNetworkRegions().contains(region.toUpperCase());
    }

    private static final class CachedIdcClusterTypes {
        private final String raw;
        private final Map<String, Set<String>> parsed;

        private CachedIdcClusterTypes(String raw, Map<String, Set<String>> parsed) {
            this.raw = raw;
            this.parsed = parsed;
        }
    }

}
