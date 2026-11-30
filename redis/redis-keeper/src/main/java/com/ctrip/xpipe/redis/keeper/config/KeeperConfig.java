package com.ctrip.xpipe.redis.keeper.config;

import com.ctrip.xpipe.redis.core.config.CoreConfig;

import java.util.Set;

/**
 * @author marsqing
 *
 *         May 25, 2016 11:06:45 AM
 */
public interface KeeperConfig extends CoreConfig{

	long DEFAULT_TRAFFIC_REPORT_INTERVAL_MILLIS = 5000L;

	String KEY_LEAKY_BUCKET_INIT_SIZE = "leaky.bucket.init.size";

	String KEY_STOP_WRITE_CK = "keeper.stop.write.ck";
	String KEY_CK_SKIP_DCS = "keeper.ck.skip.dcs";
	String DEFAULT_CK_SKIP_DCS = "INSRB,INSXY,CFTRB,CFTXY";
	String KEY_CMD_BATCH_WRITE_SIZE = "keeper.cmd.batch.write.size";
	String KEY_CMD_BATCH_FLUSH_INTERVAL_MILLIS = "keeper.cmd.batch.flush.interva.millis";
	String KEY_CMD_BATCH_LOW_RATE_BPS = "keeper.cmd.batch.low.rate.bps";
	String KEY_BLOCK_SIZE_THRESHOLD = "keeper.block.size.threshold";



	int getMetaServerConnectTimeout();

	int getMetaServerReadTimeout();

	int getMetaRefreshIntervalMillis();

	String getMetaServerAddress();

	int getReplicationStoreCommandFileSize();

	int getReplicationStoreGcIntervalSeconds();

	int getReplicationStoreCommandFileKeepTimeSeconds();

	int getReplicationStoreCommandFileNumToKeep();

	int getReplicationStoreCommandFileRetainTimeoutMilli();


	/**
	 * max commands transfered before create new rdb
	 * @return
	 */
	long getReplicationStoreMaxCommandsToTransferBeforeCreateRdb();

	long getReplicationStoreMaxLWMDistanceToTransferBeforeCreateRdb();

	int getReplicationStoreMinTimeMilliToGcAfterCreate();

	long getCommandReaderFlyingThreshold();

	boolean isCommandOffsetNotifyCoalescingEnabled();

	int getCommandIndexBytesInterval();

	int getRdbDumpMinIntervalMilli();
	
	int getDelayLogLimitMicro();

    long getTrafficReportIntervalMillis();

    long getReplicationTrafficHighWaterMark();

    long getReplicationTrafficLowWaterMark();

    int getLeakyBucketInitSize();

    boolean isKeeperRateLimitOpen();

    long getReplDownSafeIntervalMilli();

    long getMaxReplKeepSecondsAfterDown();

	int getApplierReadIdleSeconds();

	int getKeeperIdleSeconds();

    int getKeyReplicationTimeoutMilli();

	/**
	 * max redis slaves allowed to loading rdb at the same time
	 * avoid cross region slaves loading RDB at the same time
	 * -1 means no limit
	 */
    int getCrossRegionMaxLoadingSlavesCnt();

    int getCrossRegionFsyncGraceSeconds();

    int getCrossRegionFsyncSettleSeconds();

    boolean fsyncRateLimit();

	boolean tryRorRdb();
	int getXsyncMaxGap();

	int getXsyncMaxGapCrossRegion();

    int getApplierNettyRecvBufferSize();

	boolean getRecordWrongStream();

	boolean stopWriteCk();

	/** 不写 CK 的机房（如没有 kafka 的机房），CKStore 在这些机房不启动也不发送 */
	Set<String> getCkSkipDcs();

	int getRedisMaxBytesLimit();

	int getRedisMinBytesLimit();

	int getRedisRateCheckInterval();

	int getRedisRateIncreaseCheckRounds();

	int getRedisRateDecreaseCheckRounds();

	boolean isRedisRateLimitEnabled();

	int getCmdBatchWriteSize();

	long getCmdBatchFlushIntervalMillis();

	int getCmdBatchLowRateBps();

	boolean dualWrite();

	boolean readV2();

	int getIndexZoneConsecutiveThreshold();

	long getIndexMixedTotalBytesThreshold();

	int getBlockSizeThreshold();
}
