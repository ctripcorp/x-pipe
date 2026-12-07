package com.ctrip.xpipe.redis.integratedtest.keeper;

import com.ctrip.xpipe.api.pool.SimpleObjectPool;
import com.ctrip.xpipe.endpoint.DefaultEndPoint;
import com.ctrip.xpipe.endpoint.HostPort;
import com.ctrip.xpipe.gtid.GtidSet;
import com.ctrip.xpipe.netty.commands.NettyClient;
import com.ctrip.xpipe.redis.core.entity.RedisMeta;
import com.ctrip.xpipe.redis.core.meta.KeeperState;
import com.ctrip.xpipe.redis.core.protocal.cmd.InfoCommand;
import com.ctrip.xpipe.redis.core.protocal.cmd.SetValueCommand;
import com.ctrip.xpipe.redis.core.protocal.cmd.SlaveOfCommand;
import com.ctrip.xpipe.redis.keeper.RedisKeeperServer;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.TestKeeperConfig;
import com.ctrip.xpipe.tuple.Pair;
import org.junit.Assert;
import org.junit.Test;

import static com.ctrip.xpipe.redis.core.protocal.MASTER_STATE.REDIS_REPL_CONNECTED;

/**
 * 切主后下游 keeper 续传定位（fix master switch lead seek miss）。
 *
 * 场景：active keeper 的 backlog 为 old:1-150 | new:1-50（new master 的 entry 从 gno=1 开始），
 * backup keeper 只到 old:1-100，请求里没有 new master 的 uuid。
 * 修复前 IndexReader 在 new:1 处停下，old:101-150 被当作 gap 记入 lost；
 * 修复后应回到 old 的 entry 内定位，从 old:101 续传，无 lost、无全量。
 */
public class KeeperMasterSwitchLeadSeekTest extends AbstractKeeperIntegratedSingleDc {

    private static final String INFO_KEY_GTID_SET = "gtid_set";
    private static final String INFO_KEY_UUID = "gtid_uuid";
    private static final int WAIT_MILLI = 30000;

    @Override
    protected KeeperConfig getKeeperConfig() {
        TestKeeperConfig config = (TestKeeperConfig) super.getKeeperConfig();
        // 允许 gap 续传：修复前旧 master 的尾巴会被记为 lost，而不是触发全量，便于断言
        config.setXsyncMaxGap(10000);
        config.setReplicationStoreMaxCommandsToTransferBeforeCreateRdb(1024 * 1024);
        // backup 断开期间，旧 master 尾巴所在的 cmd 文件不能被 GC
        config.setReplicationStoreCommandFileSize(1024 * 1024);
        config.setReplicationStoreGcIntervalSeconds(1000000);
        return config;
    }

    @Test
    public void testDownstreamWithoutNewMasterUuidShouldContinueFromOldMasterTail() throws Exception {
        RedisKeeperServer activeServer = getRedisKeeperServer(activeKeeper);
        RedisKeeperServer backupServer = getRedisKeeperServer(backupKeeper);

        // 1. 旧 master 写入第一批数据，active <- master，backup <- active，全部追平
        setRedisToGtidEnabled(redisMaster.getIp(), redisMaster.getPort());
        String oldUuid = infoGtid(redisMaster, INFO_KEY_UUID);
        setKeys(redisMaster, 0, 100);

        setKeeperState(activeKeeper, KeeperState.ACTIVE, redisMaster.getIp(), redisMaster.getPort());
        setKeeperState(backupKeeper, KeeperState.ACTIVE, activeKeeper.getIp(), activeKeeper.getPort());
        waitConnected(activeServer);
        waitConnected(backupServer);

        GtidSet backupSnapshot = redisGtidSet(redisMaster);
        waitKeeperGtidSet(backupServer, backupSnapshot);

        // 2. 断开 backup，旧 master 继续写入，backup 落后在 old 上
        setKeeperState(backupKeeper, KeeperState.ACTIVE, "127.0.0.1", randomPort());
        waitConditionUntilTimeOut(() -> !backupServer.getRedisMaster().getMasterState().equals(REDIS_REPL_CONNECTED), WAIT_MILLI);

        setKeys(redisMaster, 100, 150);
        GtidSet oldMasterGtidSet = redisGtidSet(redisMaster);
        waitKeeperGtidSet(activeServer, oldMasterGtidSet);
        Assert.assertEquals(backupSnapshot, backupServer.getReplicationStore().getGtidSet().getKey());

        // 3. 切主：新 redis 先从 active keeper 同步到旧 master 的全部数据，再 slaveof no one
        RedisMeta newMaster = new RedisMeta().setIp("127.0.0.1").setPort(randomPort());
        startRedis(newMaster);
        setRedisToGtidEnabled(newMaster.getIp(), newMaster.getPort());
        setRedisMaster(newMaster, new HostPort(activeKeeper.getIp(), activeKeeper.getPort()));
        waitConditionUntilTimeOut(() -> oldMasterGtidSet.equals(redisGtidSetQuietly(newMaster)), WAIT_MILLI);
        slaveOfNoOne(newMaster);

        String newUuid = infoGtid(newMaster, INFO_KEY_UUID);
        Assert.assertNotEquals(oldUuid, newUuid);

        setKeeperState(activeKeeper, KeeperState.ACTIVE, newMaster.getIp(), newMaster.getPort());
        waitConnected(activeServer);
        setKeys(newMaster, 0, 50);
        GtidSet finalGtidSet = redisGtidSet(newMaster);
        waitKeeperGtidSet(activeServer, finalGtidSet);

        // 前置条件：active backlog 中新 master 的 entry 从 gno=1 开始，backup 请求中没有新 uuid，且在 old 上落后
        Pair<GtidSet, GtidSet> activeGtid = activeServer.getReplicationStore().getGtidSet();
        Assert.assertTrue(activeGtid.getValue().isEmpty());
        Assert.assertEquals(1, activeGtid.getKey().getUUIDSet(newUuid).getIntervals().get(0).getStart());
        Assert.assertNull(backupSnapshot.getUUIDSet(newUuid));
        Assert.assertTrue(oldMasterGtidSet.getUUIDSet(oldUuid).getLastGno() > backupSnapshot.getUUIDSet(oldUuid).getLastGno());

        // 4. backup 重连 active，应从 old 的尾巴续传
        long activeFullSyncBefore = activeServer.getKeeperMonitor().getKeeperStats().getFullSyncCount();
        setKeeperState(backupKeeper, KeeperState.ACTIVE, activeKeeper.getIp(), activeKeeper.getPort());
        waitConnected(backupServer);
        waitConditionUntilTimeOut(() -> {
            Pair<GtidSet, GtidSet> gtid = backupServer.getReplicationStore().getGtidSet();
            return finalGtidSet.equals(gtid.getKey().union(gtid.getValue()));
        }, WAIT_MILLI);

        Pair<GtidSet, GtidSet> backupGtid = backupServer.getReplicationStore().getGtidSet();
        logger.info("[testDownstreamWithoutNewMasterUuid] backup executed:{}, lost:{}", backupGtid.getKey(), backupGtid.getValue());
        Assert.assertEquals("old master tail should not be treated as gap", 0, backupGtid.getValue().itemCnt());
        Assert.assertEquals(finalGtidSet, backupGtid.getKey());
        Assert.assertEquals("should continue by xsync, not full sync",
                activeFullSyncBefore, activeServer.getKeeperMonitor().getKeeperStats().getFullSyncCount());
    }

    private void waitConnected(RedisKeeperServer keeperServer) throws Exception {
        waitConditionUntilTimeOut(() -> keeperServer.getRedisMaster().getMasterState().equals(REDIS_REPL_CONNECTED), WAIT_MILLI);
    }

    private void waitKeeperGtidSet(RedisKeeperServer keeperServer, GtidSet expected) throws Exception {
        waitConditionUntilTimeOut(() -> expected.equals(keeperServer.getReplicationStore().getGtidSet().getKey()), WAIT_MILLI);
    }

    private GtidSet redisGtidSet(RedisMeta redis) throws Exception {
        return new GtidSet(infoGtid(redis, INFO_KEY_GTID_SET));
    }

    private GtidSet redisGtidSetQuietly(RedisMeta redis) {
        try {
            return redisGtidSet(redis);
        } catch (Exception e) {
            return null;
        }
    }

    private String infoGtid(RedisMeta redis, String key) throws Exception {
        return infoRedis(redis.getIp(), redis.getPort(), InfoCommand.INFO_TYPE.GTID, key);
    }

    private void setKeys(RedisMeta redis, int from, int to) throws Exception {
        for (int i = from; i < to; i++) {
            new SetValueCommand(redis.getIp(), redis.getPort(), scheduled, "key_" + redis.getPort() + "_" + i, "test_value").execute().get();
        }
    }

    private void slaveOfNoOne(RedisMeta redis) throws Exception {
        SimpleObjectPool<NettyClient> keyPool = getXpipeNettyClientKeyedObjectPool().getKeyPool(new DefaultEndPoint(redis.getIp(), redis.getPort()));
        new SlaveOfCommand(keyPool, scheduled).execute().get();
    }
}
