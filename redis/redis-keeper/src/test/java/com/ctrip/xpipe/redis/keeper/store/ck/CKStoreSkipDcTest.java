package com.ctrip.xpipe.redis.keeper.store.ck;

import com.ctrip.xpipe.api.foundation.FoundationService;
import com.ctrip.xpipe.redis.core.redis.operation.op.RedisOpItem;
import com.ctrip.xpipe.redis.core.store.ReplId;
import com.ctrip.xpipe.redis.keeper.config.DefaultKeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

public class CKStoreSkipDcTest {

    private CKStore ckStore;

    @After
    public void tearDown() {
        if (ckStore != null) {
            ckStore.dispose();
        }
    }

    @Test
    public void testDefaultSkipDcs() {
        Assert.assertEquals(new HashSet<>(Arrays.asList("INSRB", "INSXY", "CFTRB", "CFTXY")),
                new DefaultKeeperConfig().getCkSkipDcs());
    }

    @Test
    public void testCurrentDcInSkipDcs_StartAndSendReturnDirectly() throws Exception {
        String currentDc = FoundationService.DEFAULT.getDataCenter();
        KeeperConfig keeperConfig = Mockito.mock(KeeperConfig.class);
        // 大小写不敏感
        Mockito.when(keeperConfig.getCkSkipDcs()).thenReturn(Collections.singleton(currentDc.toLowerCase()));

        ckStore = new CKStore(ReplId.from(1L), null, "", keeperConfig);
        ckStore.start();

        Assert.assertTrue(ckStore.isCkSkipped());
        Assert.assertNull("consumer queue should not be created", getField("queue"));
        Assert.assertNull("kafka service should not be initialized", getField("kafkaService"));
        Mockito.verify(keeperConfig, Mockito.never()).addListener(Mockito.any());

        List<RedisOpItem> items = Collections.singletonList(Mockito.mock(RedisOpItem.class));
        ckStore.sendPayloads(items); // 未启动时 queue 为 null，若未直接返回会 NPE
        Mockito.verify(keeperConfig, Mockito.never()).stopWriteCk();
    }

    @Test
    public void testCurrentDcNotInSkipDcs_StartNormally() throws Exception {
        KeeperConfig keeperConfig = Mockito.mock(KeeperConfig.class);
        Mockito.when(keeperConfig.getCkSkipDcs()).thenReturn(Collections.singleton("NOT_EXIST_DC"));

        ckStore = new CKStore(ReplId.from(1L), null, "", keeperConfig);
        ckStore.start();

        Assert.assertFalse(ckStore.isCkSkipped());
        Assert.assertNotNull(getField("queue"));
        Mockito.verify(keeperConfig).addListener(Mockito.any());
    }

    private Object getField(String name) throws Exception {
        Field field = CKStore.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(ckStore);
    }
}
