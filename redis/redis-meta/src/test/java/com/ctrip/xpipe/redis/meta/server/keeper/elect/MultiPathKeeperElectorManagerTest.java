package com.ctrip.xpipe.redis.meta.server.keeper.elect;

import com.ctrip.xpipe.api.cluster.LeaderElector;
import com.ctrip.xpipe.redis.core.entity.ClusterMeta;
import com.ctrip.xpipe.redis.core.entity.KeeperMeta;
import com.ctrip.xpipe.redis.core.entity.ShardMeta;
import com.ctrip.xpipe.redis.core.meta.clone.MetaCloneFacade;
import com.ctrip.xpipe.redis.meta.server.config.UnitTestServerConfig;
import com.ctrip.xpipe.redis.meta.server.meta.CurrentMetaManager;
import com.ctrip.xpipe.redis.meta.server.meta.DcMetaCache;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.*;
import static org.mockito.Mockito.times;

/**
 * @author lishanglin
 * date 2021/12/4
 */
@RunWith(MockitoJUnitRunner.class)
public class MultiPathKeeperElectorManagerTest extends AbstractKeeperElectorManagerTest {

    @Mock
    private CurrentMetaManager currentMetaManager;

    @Mock
    private DcMetaCache dcMetaCache;

    private DefaultKeeperElectorManager keeperElectorManager;
    private ClusterMeta clusterMeta;
    private ShardMeta shardMeta;

    private AtomicReference<List<KeeperMeta>> surviveKeepers = new AtomicReference<>();
    private AtomicReference<KeeperMeta> activeKeeper = new AtomicReference<>();

    private KeeperMeta keeper1;
    private KeeperMeta keeper2;

    private String clusterId;
    private String shardId;
    private Long clusterDbId;
    private Long shardDbId;

    @Before
    public void beforeDefaultKeeperElectorManagerTest() throws Exception{
        keeper1 = new KeeperMeta().setId("1").setPriority(1);
        keeper2 = new KeeperMeta().setId("2").setPriority(1);

        keeperElectorManager = getBean(DefaultKeeperElectorManager.class);
        keeperElectorManager.initialize();

        keeperElectorManager.setCurrentMetaManager(currentMetaManager);
        keeperElectorManager.setDcMetaCache(dcMetaCache);
        when(dcMetaCache.getShardKeepers(anyLong(), anyLong())).thenReturn(Arrays.asList(keeper1, keeper2));

        DefaultKeeperActiveElectAlgorithmManager algorithmManager = new DefaultKeeperActiveElectAlgorithmManager();
        algorithmManager.setDcMetaCache(dcMetaCache);
        algorithmManager.setMetaServerConfig(new UnitTestServerConfig());
        keeperElectorManager.setKeeperActiveElectAlgorithmManager(algorithmManager);

        clusterMeta = differentCluster(getDc());
        shardMeta = (ShardMeta) clusterMeta.getShards().values().toArray()[0];

        doAnswer(inv -> {
            surviveKeepers.set(inv.getArgument(2, List.class));
            activeKeeper.set(inv.getArgument(3, KeeperMeta.class));
            return true;
        }).when(currentMetaManager).setSurviveKeepers(anyLong(), anyLong(), anyList(), any(KeeperMeta.class));
        when(currentMetaManager.watchKeeperIfNotWatched(anyLong(), anyLong())).thenReturn(true);

        clusterId = clusterMeta.getId();
        shardId = shardMeta.getId();
        clusterDbId = clusterMeta.getDbId();
        shardDbId = shardMeta.getDbId();
    }

    @Test
    public void testLeaderSelect() throws Exception {
        keeperElectorManager.observerShardLeader(clusterDbId, shardDbId);

        LeaderElector active = addKeeperZkNode(shardDbId, getZkClient(), keeper1);
        LeaderElector backup = addKeeperZkNode(shardDbId, getZkClient(), keeper2);
        waitElected("1", keeper1, keeper2);
    }

    @Test
    public void testPathSwitch() throws Exception {
        keeperElectorManager.observerShardLeader(clusterDbId, shardDbId);

        LeaderElector active = addKeeperZkNode(clusterDbId, shardDbId, getZkClient(), keeper1);
        LeaderElector backup = addKeeperZkNode(clusterDbId, shardDbId, getZkClient(), keeper2);
        waitElected("1", keeper1, keeper2);

        // active switch to path for ids
        active.stop();
        waitElected("2", keeper2);

        active = addKeeperZkNode(shardDbId, getZkClient(), keeper1);
        waitElected("2", keeper2, keeper1);

        // backup switch to path for ids
        backup.stop();
        backup = addKeeperZkNode(shardDbId, getZkClient(), keeper2);
        waitElected("1", keeper1, keeper2);
    }

    /**
     * Waits for the outcome, not for a number of setSurviveKeepers calls: the caches may deliver extra events
     * (e.g. CONNECTION_RECONNECTED right after the test zk starts), each re-running the election with the same
     * result, so an exact call count is not stable.
     */
    private void waitElected(String activeId, KeeperMeta... survive) throws Exception {
        List<KeeperMeta> expected = new java.util.ArrayList<>();
        for (KeeperMeta keeper : survive) {
            expected.add(MetaCloneFacade.INSTANCE.clone(keeper));
        }
        waitConditionUntilTimeOut(() -> expected.equals(surviveKeepers.get())
                && activeKeeper.get() != null && activeId.equals(activeKeeper.get().getId()));
    }

}
