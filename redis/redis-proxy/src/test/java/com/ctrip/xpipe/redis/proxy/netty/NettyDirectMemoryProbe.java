package com.ctrip.xpipe.redis.proxy.netty;

import com.sun.management.GarbageCollectionNotificationInfo;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.EventLoop;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.internal.PlatformDependent;

import javax.management.NotificationEmitter;
import javax.management.openmbean.CompositeData;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs in a child JVM started by {@link NettyDirectMemoryStartupOptionsTest}, because the JVM flags under test
 * (--add-opens, -Dio.netty.*) are only read once, when Netty's PlatformDependent class initializes.
 *
 * It allocates direct memory the same way the proxy does (PooledByteBufAllocator.DEFAULT on a NIO event loop),
 * drives the allocator to OOM, and prints what happened as "PROBE key=value" lines.
 */
public final class NettyDirectMemoryProbe {

    static final String OUTPUT_PREFIX = "PROBE ";

    static final int BUFFER_SIZE = 1024 * 1024;

    /** Failing allocations queued on the worker before the probe task, like reads of several channels. */
    static final int QUEUED_FAILED_ALLOCATIONS = 3;

    private NettyDirectMemoryProbe() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("javaVersion", PlatformDependent.javaVersion());
        result.put("useDirectBufferNoCleaner", PlatformDependent.useDirectBufferNoCleaner());
        result.put("nettyMaxDirectMemory", PlatformDependent.maxDirectMemory());

        BufferPoolMXBean jdkDirectPool = jdkDirectBufferPool();
        AtomicInteger systemGcCount = countSystemGc();

        PooledByteBufAllocator allocator = PooledByteBufAllocator.DEFAULT;
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        EventLoop worker = group.next();
        // only touched on the worker thread
        List<ByteBuf> held = new ArrayList<>();

        try {
            // 1. One allocation. java.nio.Bits.reserveMemory is the only code that updates the JDK "direct"
            //    buffer pool counters, so the delta shows whether the allocation went through it.
            long jdkUsedBefore = jdkDirectPool.getMemoryUsed();
            long nettyUsedBefore = PlatformDependent.usedDirectMemory();
            worker.submit(() -> held.add(allocator.directBuffer(BUFFER_SIZE))).get(30, TimeUnit.SECONDS);
            result.put("jdkDirectDelta", jdkDirectPool.getMemoryUsed() - jdkUsedBefore);
            result.put("nettyDirectDelta", nettyUsedBefore < 0 ? -1 : PlatformDependent.usedDirectMemory() - nettyUsedBefore);

            // 2. Fill direct memory on the worker until the allocator fails.
            Failure failure = worker.submit(() -> fillUntilFailure(allocator, held)).get(60, TimeUnit.SECONDS);
            result.put("oomType", failure.error == null ? "none" : failure.error.getClass().getName());
            result.put("oomMessage", failure.error == null ? "" : String.valueOf(failure.error.getMessage()));
            result.put("oomCostMs", TimeUnit.NANOSECONDS.toMillis(failure.costNanos));

            // 3. While memory is exhausted, queue a few more failing allocations and then a probe task on the
            //    same worker. The probe latency is how long every other channel on this worker waits.
            long submittedAt = System.nanoTime();
            for (int i = 0; i < QUEUED_FAILED_ALLOCATIONS; i++) {
                worker.execute(() -> {
                    try {
                        held.add(allocator.directBuffer(BUFFER_SIZE));
                    } catch (Throwable expected) {
                        // memory is still exhausted
                    }
                });
            }
            Future<Long> probe = worker.submit(() -> System.nanoTime() - submittedAt);
            result.put("workerProbeLatencyMs", TimeUnit.NANOSECONDS.toMillis(probe.get(60, TimeUnit.SECONDS)));

            // GC notifications are delivered asynchronously
            Thread.sleep(500);
            result.put("systemGcCount", systemGcCount.get());
        } finally {
            worker.submit(() -> held.forEach(ReferenceCountUtil::safeRelease)).get(30, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }

        for (Map.Entry<String, Object> entry : result.entrySet()) {
            System.out.println(OUTPUT_PREFIX + entry.getKey() + "=" + String.valueOf(entry.getValue()).replaceAll("[\\r\\n]+", " "));
        }
        System.out.flush();
    }

    private static Failure fillUntilFailure(PooledByteBufAllocator allocator, List<ByteBuf> held) {
        // upper bound so a broken limit cannot eat the machine's memory
        for (int i = 0; i < 4096; i++) {
            long start = System.nanoTime();
            try {
                held.add(allocator.directBuffer(BUFFER_SIZE));
            } catch (Throwable t) {
                return new Failure(t, System.nanoTime() - start);
            }
        }
        return new Failure(null, 0);
    }

    private static BufferPoolMXBean jdkDirectBufferPool() {
        for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
            if ("direct".equals(pool.getName())) {
                return pool;
            }
        }
        throw new IllegalStateException("JDK direct buffer pool MXBean not found");
    }

    /** Counts GC cycles triggered by System.gc(), which java.nio.Bits.reserveMemory calls when it is over the limit. */
    private static AtomicInteger countSystemGc() {
        AtomicInteger count = new AtomicInteger();
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            if (!(gc instanceof NotificationEmitter)) {
                continue;
            }
            ((NotificationEmitter) gc).addNotificationListener((notification, handback) -> {
                if (!GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION.equals(notification.getType())) {
                    return;
                }
                GarbageCollectionNotificationInfo info =
                        GarbageCollectionNotificationInfo.from((CompositeData) notification.getUserData());
                if ("System.gc()".equals(info.getGcCause())) {
                    count.incrementAndGet();
                }
            }, null, null);
        }
        return count;
    }

    private static final class Failure {
        private final Throwable error;
        private final long costNanos;

        private Failure(Throwable error, long costNanos) {
            this.error = error;
            this.costNanos = costNanos;
        }
    }
}
