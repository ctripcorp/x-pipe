package com.ctrip.xpipe.redis.proxy.handler;

import com.ctrip.xpipe.redis.proxy.Tunnel;
import com.ctrip.xpipe.redis.proxy.session.DefaultFrontendSession;
import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.EncoderException;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.ThreadLocalRandom;

import static org.mockito.Mockito.mock;

/**
 * Forwarding path: AbstractSessionNettyHandler.channelRead -> ... -> AbstractSession.doWrite, which does
 * writeAndFlush(msg.retain(), voidPromise()), and then ctx.fireChannelRead(msg) lets the pipeline tail release the
 * original reference. The encoder must release the retained reference even when it cannot allocate its output buffer.
 */
public class ZstdEncoderAllocateOomTest {

    private static final int READ_SIZE = 4096;

    /** Allocates the forwarded read buffers, isolated from PooledByteBufAllocator.DEFAULT so pinned bytes are exact. */
    private PooledByteBufAllocator readAllocator;

    /** Channel allocator, used by ZstdEncoder for its block buffer and its output buffers. */
    private FailingAllocator channelAllocator;

    private EmbeddedChannel channel;

    private DefaultFrontendSession session;

    @Before
    public void setUp() {
        readAllocator = new PooledByteBufAllocator(true);
        channelAllocator = new FailingAllocator();
        channel = new EmbeddedChannel();
        channel.config().setAllocator(channelAllocator);
        // handlerAdded allocates the 64KB block buffer, before allocation starts to fail
        channel.pipeline().addLast(new ZstdEncoder());
        session = new DefaultFrontendSession(mock(Tunnel.class), channel, 30000);
    }

    @After
    public void tearDown() {
        channelAllocator.fail = false;
        channel.finishAndReleaseAll();
    }

    @Test
    public void forwardedBufferReturnsToPoolAfterSuccessfulEncode() {
        ByteBuf read = readBuffer();

        session.doWrite(read);
        read.release(); // pipeline tail

        Assert.assertEquals(0, read.refCnt());
        Assert.assertEquals(0, readAllocator.pinnedDirectMemory());
    }

    @Test
    public void forwardedBufferReturnsToPoolWhenEncoderAllocationFails() {
        ByteBuf read = readBuffer();
        channelAllocator.fail = true;

        session.doWrite(read);

        // voidPromise turns the failure into exceptionCaught on this channel
        try {
            channel.checkException();
            Assert.fail("expected the encoder allocation failure to reach exceptionCaught");
        } catch (EncoderException expected) {
            Assert.assertTrue(expected.getCause() instanceof OutOfMemoryError);
        }

        read.release(); // pipeline tail

        Assert.assertEquals("reference retained by doWrite was not released", 0, read.refCnt());
        Assert.assertEquals("read buffer still pinned in the pool", 0, readAllocator.pinnedDirectMemory());
    }

    @Test
    public void forwardedBufferReturnsToPoolWhenEncodeSizeExceedsLimit() {
        EmbeddedChannel limited = new EmbeddedChannel(new ZstdEncoder(ZstdConstants.DEFAULT_BLOCK_SIZE, READ_SIZE / 2));
        DefaultFrontendSession limitedSession = new DefaultFrontendSession(mock(Tunnel.class), limited, 30000);
        ByteBuf read = readBuffer();

        limitedSession.doWrite(read);

        try {
            limited.checkException();
            Assert.fail("expected the encode size check to reach exceptionCaught");
        } catch (EncoderException expected) {
            Assert.assertTrue(expected.getMessage().contains("exceeds the maximum"));
        }

        read.release(); // pipeline tail

        Assert.assertEquals(0, read.refCnt());
        Assert.assertEquals(0, readAllocator.pinnedDirectMemory());
        limited.finishAndReleaseAll();
    }

    private ByteBuf readBuffer() {
        byte[] payload = new byte[READ_SIZE];
        ThreadLocalRandom.current().nextBytes(payload);
        ByteBuf read = readAllocator.directBuffer(READ_SIZE).writeBytes(payload);
        Assert.assertEquals(1, read.refCnt());
        Assert.assertTrue(readAllocator.pinnedDirectMemory() >= READ_SIZE);
        return read;
    }

    private static class FailingAllocator extends AbstractByteBufAllocator {

        private final ByteBufAllocator delegate = new UnpooledByteBufAllocator(true);

        private volatile boolean fail;

        FailingAllocator() {
            super(true);
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            if (fail) {
                // stands in for io.netty.util.internal.OutOfDirectMemoryError, whose constructor is not public;
                // MessageToByteEncoder.write handles every Throwable from allocateBuffer the same way
                throw new OutOfMemoryError("simulated direct memory exhaustion");
            }
            return delegate.directBuffer(initialCapacity, maxCapacity);
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            if (fail) {
                throw new OutOfMemoryError("simulated heap exhaustion");
            }
            return delegate.heapBuffer(initialCapacity, maxCapacity);
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }
}
