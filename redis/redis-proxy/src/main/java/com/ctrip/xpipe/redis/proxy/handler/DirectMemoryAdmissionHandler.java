package com.ctrip.xpipe.redis.proxy.handler;

import com.ctrip.xpipe.api.monitor.EventMonitor;
import com.ctrip.xpipe.redis.proxy.config.ProxyConfig;
import com.ctrip.xpipe.utils.VisibleForTesting;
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
 * Closes newly accepted connections while Netty direct memory usage is at or above
 * {@link ProxyConfig#getDirectMemoryRejectPercent()} of its limit, so the memory left is kept for existing tunnels.
 *
 * Usage and limit are the numbers Netty itself uses to throw OutOfDirectMemoryError: pooled chunks plus unpooled
 * no-cleaner buffers, counted against -XX:MaxDirectMemorySize (because of -Dio.netty.maxDirectMemory=-1).
 * The counter only exists when Netty can use its no-cleaner allocation path (requires
 * --add-opens java.base/java.nio=ALL-UNNAMED); without it the check lets every connection through.
 */
@ChannelHandler.Sharable
public class DirectMemoryAdmissionHandler extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(DirectMemoryAdmissionHandler.class);

    public static final String EVENT_TYPE = "proxy.reject";

    public static final String EVENT_DIRECT_MEMORY_OVERLOAD = "direct.memory.overload";

    private final ProxyConfig config;

    private final LongSupplier usedDirectMemory;

    private final LongSupplier maxDirectMemory;

    private final AtomicBoolean rejecting = new AtomicBoolean(false);

    private final AtomicLong rejectedInCurrentOverload = new AtomicLong();

    private final AtomicBoolean counterUnavailableLogged = new AtomicBoolean(false);

    public DirectMemoryAdmissionHandler(ProxyConfig config) {
        this(config, PlatformDependent::usedDirectMemory, PlatformDependent::maxDirectMemory);
    }

    @VisibleForTesting
    public DirectMemoryAdmissionHandler(ProxyConfig config, LongSupplier usedDirectMemory, LongSupplier maxDirectMemory) {
        this.config = config;
        this.usedDirectMemory = usedDirectMemory;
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

        long used = usedDirectMemory.getAsLong();
        long max = maxDirectMemory.getAsLong();
        if (used < 0 || max <= 0) {
            if (counterUnavailableLogged.compareAndSet(false, true)) {
                logger.warn("[shouldReject] netty direct memory counter unavailable (used: {}, max: {}), "
                        + "check --add-opens java.base/java.nio=ALL-UNNAMED; admission check skipped", used, max);
            }
            return false;
        }

        boolean overload = used * 100 >= max * percent;
        if (overload) {
            rejectedInCurrentOverload.incrementAndGet();
            if (rejecting.compareAndSet(false, true)) {
                logger.warn("[shouldReject][start rejecting new connections] used: {}, max: {}, threshold: {}%",
                        used, max, percent);
            }
        } else if (rejecting.compareAndSet(true, false)) {
            logger.info("[shouldReject][stop rejecting new connections] used: {}, max: {}, threshold: {}%, rejected: {}",
                    used, max, percent, rejectedInCurrentOverload.getAndSet(0));
        }
        return overload;
    }
}
