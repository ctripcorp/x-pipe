package com.ctrip.xpipe.redis.proxy.handler;

import com.ctrip.xpipe.api.monitor.EventMonitor;
import com.ctrip.xpipe.redis.proxy.config.ProxyConfig;
import com.ctrip.xpipe.utils.VisibleForTesting;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.internal.PlatformDependent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Closes newly accepted connections while the direct memory held by live buffers is at or above
 * {@link ProxyConfig#getDirectMemoryRejectPercent()} of the direct memory limit, so the memory left is kept for
 * existing tunnels.
 *
 * Usage is {@link PooledByteBufAllocator#pinnedDirectMemory()} of the allocator every proxy channel uses, not
 * Netty's direct memory counter: the pool keeps the chunks it has allocated after the buffers in them are released
 * (and reuses them), so the counter stays near the limit after a traffic peak and would reject forever.
 * pinnedDirectMemory() walks the chunk lists of every arena, about 0.1-0.4 ms with a 4 GB pool, which is fine for
 * the connection rate of a proxy.
 * The limit is -XX:MaxDirectMemorySize ({@link PlatformDependent#maxDirectMemory()} with -Dio.netty.maxDirectMemory=-1).
 */
@ChannelHandler.Sharable
public class DirectMemoryAdmissionHandler extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(DirectMemoryAdmissionHandler.class);

    public static final String EVENT_TYPE = "proxy.reject";

    public static final String EVENT_DIRECT_MEMORY_OVERLOAD = "direct.memory.overload";

    private final ProxyConfig config;

    private final LongSupplier pinnedDirectMemory;

    private final LongSupplier maxDirectMemory;

    private final AtomicBoolean rejecting = new AtomicBoolean(false);

    private final AtomicLong rejectedInCurrentOverload = new AtomicLong();

    private final AtomicBoolean usageUnavailableLogged = new AtomicBoolean(false);

    public DirectMemoryAdmissionHandler(ProxyConfig config) {
        this(config, PooledByteBufAllocator.DEFAULT::pinnedDirectMemory, PlatformDependent::maxDirectMemory);
    }

    @VisibleForTesting
    public DirectMemoryAdmissionHandler(ProxyConfig config, LongSupplier pinnedDirectMemory, LongSupplier maxDirectMemory) {
        this.config = config;
        this.pinnedDirectMemory = pinnedDirectMemory;
        this.maxDirectMemory = maxDirectMemory;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        if (shouldReject()) {
            logger.debug("[channelActive][direct memory overload] close {}", ctx.channel().remoteAddress());
            EventMonitor.DEFAULT.logEvent(EVENT_TYPE, EVENT_DIRECT_MEMORY_OVERLOAD);
            ctx.channel().close();
            return;
        }
        super.channelActive(ctx);
    }

    @VisibleForTesting
    protected boolean shouldReject() {
        int percent = config.getDirectMemoryRejectPercent();
        if (percent <= 0) {
            return false;
        }

        long pinned = pinnedDirectMemory.getAsLong();
        long max = maxDirectMemory.getAsLong();
        if (pinned < 0 || max <= 0) {
            if (usageUnavailableLogged.compareAndSet(false, true)) {
                logger.warn("[shouldReject] pooled direct memory usage unavailable (pinned: {}, max: {}), "
                        + "admission check skipped", pinned, max);
            }
            return false;
        }

        boolean overload = pinned * 100 >= max * percent;
        if (overload) {
            rejectedInCurrentOverload.incrementAndGet();
            if (rejecting.compareAndSet(false, true)) {
                logger.warn("[shouldReject][start rejecting new connections] pinned: {}, max: {}, threshold: {}%",
                        pinned, max, percent);
            }
        } else if (rejecting.compareAndSet(true, false)) {
            logger.info("[shouldReject][stop rejecting new connections] pinned: {}, max: {}, threshold: {}%, rejected: {}",
                    pinned, max, percent, rejectedInCurrentOverload.getAndSet(0));
        }
        return overload;
    }
}
