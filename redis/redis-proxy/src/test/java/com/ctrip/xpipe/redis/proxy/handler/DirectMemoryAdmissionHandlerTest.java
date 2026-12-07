package com.ctrip.xpipe.redis.proxy.handler;

import com.ctrip.xpipe.redis.proxy.TestProxyConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class DirectMemoryAdmissionHandlerTest {

    private static final long MAX = 1000;

    private TestProxyConfig config;

    private AtomicLong used;

    private DirectMemoryAdmissionHandler handler;

    @Before
    public void setUp() {
        config = new TestProxyConfig().setDirectMemoryRejectPercent(80);
        used = new AtomicLong();
        handler = new DirectMemoryAdmissionHandler(config, used::get, () -> MAX);
    }

    @Test
    public void acceptBelowThreshold() {
        used.set(799);
        ActiveCounter next = new ActiveCounter();
        EmbeddedChannel channel = new EmbeddedChannel(handler, next);

        Assert.assertTrue(channel.isOpen());
        Assert.assertEquals(1, next.count.get());
        channel.finishAndReleaseAll();
    }

    @Test
    public void rejectAtThreshold() {
        used.set(800);
        ActiveCounter next = new ActiveCounter();
        EmbeddedChannel channel = new EmbeddedChannel(handler, next);

        Assert.assertFalse(channel.isOpen());
        // later handlers (TLS, proxy protocol) never see the connection
        Assert.assertEquals(0, next.count.get());
    }

    @Test
    public void acceptAgainAfterUsageDrops() {
        used.set(900);
        Assert.assertFalse(new EmbeddedChannel(handler).isOpen());

        used.set(500);
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        Assert.assertTrue(channel.isOpen());
        channel.finishAndReleaseAll();
    }

    @Test
    public void disabledWhenPercentNotPositive() {
        config.setDirectMemoryRejectPercent(0);
        used.set(MAX);
        EmbeddedChannel channel = new EmbeddedChannel(handler);

        Assert.assertTrue(channel.isOpen());
        channel.finishAndReleaseAll();
    }

    @Test
    public void acceptWhenUsageUnavailable() {
        // PooledByteBufAllocator.pinnedDirectMemory() returns -1 when the allocator has no direct arenas
        used.set(-1);
        EmbeddedChannel channel = new EmbeddedChannel(handler);

        Assert.assertTrue(channel.isOpen());
        channel.finishAndReleaseAll();
    }

    @Test
    public void sharedAcrossChannels() {
        used.set(100);
        EmbeddedChannel first = new EmbeddedChannel(handler);
        EmbeddedChannel second = new EmbeddedChannel(handler);

        Assert.assertTrue(first.isOpen());
        Assert.assertTrue(second.isOpen());
        first.finishAndReleaseAll();
        second.finishAndReleaseAll();
    }

    /**
     * Regression: after a peak the pool keeps its chunks (the allocator's used memory stays high), but the memory held
     * by live buffers drops, and new connections must be accepted again.
     */
    @Test
    public void acceptAgainAfterBuffersReleasedAlthoughPoolKeepsChunks() {
        PooledByteBufAllocator allocator = new PooledByteBufAllocator(true);
        long max = 4L * allocator.metric().chunkSize();
        DirectMemoryAdmissionHandler pooled = new DirectMemoryAdmissionHandler(config, allocator::pinnedDirectMemory, () -> max);

        List<ByteBuf> held = new ArrayList<>();
        while (allocator.pinnedDirectMemory() * 100 < max * 80) {
            held.add(allocator.directBuffer(64 * 1024));
        }
        Assert.assertFalse("over 80% pinned, should reject", new EmbeddedChannel(pooled).isOpen());

        held.forEach(ByteBuf::release);
        Assert.assertTrue("pool keeps its chunks after release", allocator.metric().usedDirectMemory() > 0);
        Assert.assertEquals(0, allocator.pinnedDirectMemory());

        EmbeddedChannel channel = new EmbeddedChannel(pooled);
        Assert.assertTrue("buffers released, should accept again", channel.isOpen());
        channel.finishAndReleaseAll();
    }

    private static class ActiveCounter extends ChannelInboundHandlerAdapter {
        private final AtomicInteger count = new AtomicInteger();

        @Override
        public void channelActive(ChannelHandlerContext ctx) throws Exception {
            count.incrementAndGet();
            super.channelActive(ctx);
        }
    }
}
