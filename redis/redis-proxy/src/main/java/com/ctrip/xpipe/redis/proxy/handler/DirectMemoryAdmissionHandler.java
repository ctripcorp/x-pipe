package com.ctrip.xpipe.redis.proxy.handler;

import com.ctrip.xpipe.api.monitor.EventMonitor;
import com.ctrip.xpipe.redis.proxy.config.ProxyConfig;
import com.ctrip.xpipe.utils.VisibleForTesting;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PoolChunkListMetric;
import io.netty.buffer.PoolChunkMetric;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocatorMetric;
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
 * Closes newly accepted connections while the direct memory that is no longer available to new allocations is at or
 * above {@link ProxyConfig#getDirectMemoryRejectPercent()} of the direct memory limit, so the memory left is kept for
 * existing tunnels.
 *
 * Occupied memory is derived from what is still free, see {@link #occupiedDirectMemory}:
 * occupied = limit - (whole chunks the Netty counter still allows) - (free pages in the chunks the pool holds).
 * - Netty's own counter alone is wrong after a peak: the pool keeps chunks whose buffers were released, and reuses them.
 * - Live buffers (pinned memory) alone is too low: buffers in thread caches and unused slots of subpages are not
 *   counted, but they cannot serve other allocations.
 * The free-based value is still an estimate: free pages may sit in another arena or be too fragmented for a request.
 * Walking the chunk lists of every arena costs about 0.1-0.4 ms with a 4 GB pool, fine for a proxy's connection rate.
 */
@ChannelHandler.Sharable
public class DirectMemoryAdmissionHandler extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(DirectMemoryAdmissionHandler.class);

    public static final String EVENT_TYPE = "proxy.reject";

    public static final String EVENT_DIRECT_MEMORY_OVERLOAD = "direct.memory.overload";

    private final ProxyConfig config;

    private final LongSupplier occupiedDirectMemory;

    private final LongSupplier maxDirectMemory;

    private final AtomicBoolean rejecting = new AtomicBoolean(false);

    private final AtomicLong rejectedInCurrentOverload = new AtomicLong();

    private final AtomicBoolean usageUnavailableLogged = new AtomicBoolean(false);

    public DirectMemoryAdmissionHandler(ProxyConfig config) {
        this(config, DirectMemoryAdmissionHandler::occupiedDirectMemory, PlatformDependent::maxDirectMemory);
    }

    @VisibleForTesting
    public DirectMemoryAdmissionHandler(ProxyConfig config, LongSupplier occupiedDirectMemory, LongSupplier maxDirectMemory) {
        this.config = config;
        this.occupiedDirectMemory = occupiedDirectMemory;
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

        long occupied = occupiedDirectMemory.getAsLong();
        long max = maxDirectMemory.getAsLong();
        if (occupied < 0 || max <= 0) {
            if (usageUnavailableLogged.compareAndSet(false, true)) {
                logger.warn("[shouldReject] pooled direct memory usage unavailable (occupied: {}, max: {}), "
                        + "admission check skipped", occupied, max);
            }
            return false;
        }

        boolean overload = occupied * 100 >= max * percent;
        if (overload) {
            rejectedInCurrentOverload.incrementAndGet();
            if (rejecting.compareAndSet(false, true)) {
                logger.warn("[shouldReject][start rejecting new connections] occupied: {}, max: {}, threshold: {}%",
                        occupied, max, percent);
            }
        } else if (rejecting.compareAndSet(true, false)) {
            logger.info("[shouldReject][stop rejecting new connections] occupied: {}, max: {}, threshold: {}%, rejected: {}",
                    occupied, max, percent, rejectedInCurrentOverload.getAndSet(0));
        }
        return overload;
    }

    /** free-based occupied direct memory of {@link PooledByteBufAllocator#DEFAULT}, -1 if unknown */
    static long occupiedDirectMemory() {
        PooledByteBufAllocator allocator = PooledByteBufAllocator.DEFAULT;
        long used = PlatformDependent.usedDirectMemory();
        if (used < 0) {
            // Netty's counter only exists on the no-cleaner path; fall back to the chunks the pool holds
            used = allocator.metric().usedDirectMemory();
        }
        return occupiedDirectMemory(allocator, used, PlatformDependent.maxDirectMemory());
    }

    /**
     * @param used direct memory reserved so far, the number Netty compares with max before allocating a new chunk
     * @return max - (whole chunks still allowed by max - used) - (free pages of every chunk), or -1 if unknown
     */
    @VisibleForTesting
    static long occupiedDirectMemory(PooledByteBufAllocator allocator, long used, long max) {
        if (used < 0 || max <= 0) {
            return -1;
        }
        PooledByteBufAllocatorMetric metric = allocator.metric();
        long chunkSize = metric.chunkSize();
        // a new chunk needs chunkSize of headroom; less than that cannot be used
        long newChunkQuota = Math.max(0, (max - used) / chunkSize) * chunkSize;
        long freeInChunks = 0;
        for (PoolArenaMetric arena : metric.directArenas()) {
            for (PoolChunkListMetric chunkList : arena.chunkLists()) {
                for (PoolChunkMetric chunk : chunkList) {
                    freeInChunks += chunk.freeBytes();
                }
            }
        }
        return Math.max(0, max - newChunkQuota - freeInChunks);
    }
}
