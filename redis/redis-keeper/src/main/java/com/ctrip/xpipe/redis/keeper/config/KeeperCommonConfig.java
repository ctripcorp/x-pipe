package com.ctrip.xpipe.redis.keeper.config;

import java.util.List;
import java.util.Map;

public interface KeeperCommonConfig {

    List<KeeperReplDelayConfig> getKeeperReplDelayConfigs();

    Map<String, RedisReplDelayConfig> getRedisReplDelayConfigs();

    int getCrossRegionBytesLimit();

    int getCrossRegionMinBytesLimit();

    int getCrossRegionRateCheckInterval();

    int getCrossRegionRateIncreaseCheckRounds();

    int getCrossRegionRateDecreaseCheckRounds();

    boolean isCrossRegionRateLimitEnabled();

    String KEY_CK_SKIP = "keeper.ck.skip";

    /** true：CKStore 不启动、不发送（不初始化 kafka），keeper 启动时读取一次；默认 false。配置在 common.properties */
    boolean ckSkip();

}
