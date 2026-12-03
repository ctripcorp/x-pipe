package com.ctrip.xpipe.redis.console.service.meta.impl;

import com.ctrip.xpipe.redis.console.model.KeepercontainerTbl;
import com.ctrip.xpipe.redis.console.service.LogicalBuService;
import com.ctrip.xpipe.redis.core.entity.ClusterMeta;
import com.ctrip.xpipe.redis.core.entity.KeeperMeta;
import com.ctrip.xpipe.redis.core.entity.ShardMeta;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyLong;

public class LogicalBuKeeperPriorityOverriderTest {

    private LogicalBuService buService;

    private LogicalBuKeeperPriorityOverrider overrider;

    @Before
    public void setUp() {
        buService = Mockito.mock(LogicalBuService.class);
        overrider = new LogicalBuKeeperPriorityOverrider();
        ReflectionTestUtils.setField(overrider, "logicalBuService", buService);
    }

    @Test
    public void testOnlyTfsContainersOfBuWithPriorityAreOverridden() {
        Map<Long, Integer> buPriorities = new HashMap<>();
        buPriorities.put(1L, 0);   // BU 1 switched to BM
        buPriorities.put(3L, null); // defensive: NULL priority is skipped
        Mockito.when(buService.findAllPriorities()).thenReturn(buPriorities);
        Mockito.when(buService.findKeeperContainers(1L)).thenReturn(Arrays.asList(
                kc(10, "TFS_1", 1), kc(11, "DEFAULT", 1), kc(14, "TFS_1", 1).setDeleted(true)));

        Assert.assertEquals(Collections.singletonMap(10L, 0), overrider.loadOverrides());
        // only the BU with a priority is queried
        Mockito.verify(buService).findKeeperContainers(1L);
        Mockito.verify(buService, Mockito.never()).findKeeperContainers(3L);
    }

    /** No BU has a priority (the normal case): one LOGICAL_BU_TBL read, no keepercontainer query. */
    @Test
    public void testNoPriorityNoContainerQuery() {
        Mockito.when(buService.findAllPriorities()).thenReturn(Collections.emptyMap());

        Assert.assertEquals(Collections.emptyMap(), overrider.loadOverrides());
        Mockito.verify(buService, Mockito.never()).findKeeperContainers(anyLong());
    }

    /** Nothing cached: a restore takes effect on the next build. */
    @Test
    public void testPrioritiesAndContainersAreReadEveryTime() {
        Mockito.when(buService.findKeeperContainers(1L)).thenReturn(Collections.singletonList(kc(10, "TFS_1", 1)));

        Mockito.when(buService.findAllPriorities()).thenReturn(Collections.singletonMap(1L, 0));
        Assert.assertEquals(Collections.singletonMap(10L, 0), overrider.loadOverrides());
        Mockito.when(buService.findAllPriorities()).thenReturn(Collections.emptyMap());
        Assert.assertEquals(Collections.emptyMap(), overrider.loadOverrides());
        Mockito.when(buService.findAllPriorities()).thenReturn(Collections.singletonMap(1L, 0));
        Assert.assertEquals(Collections.singletonMap(10L, 0), overrider.loadOverrides());

        Mockito.verify(buService, Mockito.times(3)).findAllPriorities();
        Mockito.verify(buService, Mockito.times(2)).findKeeperContainers(1L);
    }

    @Test(expected = RuntimeException.class)
    public void testContainerLoadFailurePropagates() {
        Mockito.when(buService.findAllPriorities()).thenReturn(Collections.singletonMap(1L, 0));
        Mockito.when(buService.findKeeperContainers(1L)).thenThrow(new RuntimeException("db down"));
        overrider.loadOverrides();
    }

    @Test
    public void testApplyKeepsOtherKeepers() {
        ClusterMeta clusterMeta = new ClusterMeta("c1");
        ShardMeta shard = new ShardMeta("s1");
        clusterMeta.addShard(shard);
        KeeperMeta tfs = new KeeperMeta().setKeeperContainerId(10L).setPriority(2);
        KeeperMeta bm = new KeeperMeta().setKeeperContainerId(11L).setPriority(1);
        KeeperMeta noContainer = new KeeperMeta().setPriority(1);
        shard.addKeeper(tfs).addKeeper(bm).addKeeper(noContainer);

        LogicalBuKeeperPriorityOverrider.apply(clusterMeta, Collections.singletonMap(10L, 0));

        Assert.assertEquals(Integer.valueOf(0), tfs.getPriority());
        Assert.assertEquals(Integer.valueOf(1), bm.getPriority());
        Assert.assertEquals(Integer.valueOf(1), noContainer.getPriority());
    }

    private static KeepercontainerTbl kc(long id, String diskType, long buId) {
        return new KeepercontainerTbl().setKeepercontainerId(id).setKeepercontainerDiskType(diskType).setLogicalBuId(buId);
    }
}
