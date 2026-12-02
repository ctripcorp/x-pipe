package com.ctrip.xpipe.redis.keeper.store.ck;

import com.ctrip.xpipe.redis.core.redis.operation.op.RedisOpItem;
import com.ctrip.xpipe.redis.core.store.ReplId;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import com.ctrip.xpipe.redis.keeper.config.TestKeeperCommonConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Collections;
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
    public void testCkSkipDefaultFalse() {
        Assert.assertFalse(new TestKeeperCommonConfig().ckSkip());
    }

    @Test
    public void testCkSkipOn_StartAndSendReturnDirectly() throws Exception {
        KeeperConfig keeperConfig = Mockito.mock(KeeperConfig.class);

        ckStore = new CKStore(ReplId.from(1L), null, "", keeperConfig, () -> true);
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
    public void testCkSkipOff_StartNormally() throws Exception {
        KeeperConfig keeperConfig = Mockito.mock(KeeperConfig.class);

        ckStore = new CKStore(ReplId.from(1L), null, "", keeperConfig, () -> false);
        ckStore.start();

        Assert.assertFalse(ckStore.isCkSkipped());
        Assert.assertNotNull(getField("queue"));
        Mockito.verify(keeperConfig).addListener(Mockito.any());
    }

    @Test
    public void testDefaultConstructor_StartNormally() throws Exception {
        ckStore = new CKStore(ReplId.from(1L), null, "", Mockito.mock(KeeperConfig.class));
        ckStore.start();

        Assert.assertFalse(ckStore.isCkSkipped());
        Assert.assertNotNull(getField("queue"));
    }

    @Test
    public void testCkSkipReadFail_StartNormally() throws Exception {
        ckStore = new CKStore(ReplId.from(1L), null, "", Mockito.mock(KeeperConfig.class),
                () -> { throw new IllegalStateException("config not ready"); });
        ckStore.start();

        Assert.assertFalse(ckStore.isCkSkipped());
        Assert.assertNotNull(getField("queue"));
    }

    private Object getField(String name) throws Exception {
        Field field = CKStore.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(ckStore);
    }
}
