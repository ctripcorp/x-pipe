package com.ctrip.xpipe.redis.proxy.netty;

import io.netty.util.internal.OutOfDirectMemoryError;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Guards the Netty related JVM flags in redis-proxy-package/src/main/scripts/startup.sh.
 *
 * Without "--add-opens java.base/java.nio=ALL-UNNAMED", Netty cannot make the private
 * java.nio.DirectByteBuffer(long, long|int) constructor accessible, so -Dio.netty.maxDirectMemory=-1 cannot enable
 * the no-cleaner path. Netty then falls back to ByteBuffer.allocateDirect, and when direct memory is exhausted
 * java.nio.Bits.reserveMemory runs System.gc() and sleeps about 0.5s before every OutOfMemoryError, on the Netty
 * worker thread.
 *
 * Each case runs {@link NettyDirectMemoryProbe} in a child JVM, because these flags are read once per JVM.
 */
public class NettyDirectMemoryStartupOptionsTest {

    private static final String JAVA_NIO_OPENS = "java.base/java.nio=ALL-UNNAMED";

    private static final Pattern ADD_OPENS = Pattern.compile("--add-opens[ =]([^\\s\"]+)");

    private static final Pattern NETTY_PROPERTY = Pattern.compile("(-Dio\\.netty\\.[\\w.]+=[^\\s\"]+)");

    /** java.nio.Bits.reserveMemory sleeps 1+2+...+256 ms before it gives up. */
    private static final long JDK_BITS_MIN_BACKOFF_MS = 511;

    private static final long CHILD_JVM_TIMEOUT_SECONDS = 120;

    private static List<String> startupFlags;

    @BeforeClass
    public static void readStartupScript() throws IOException {
        startupFlags = nettyFlagsOf(locateStartupScript());
    }

    @Test
    public void startupScriptOpensJavaNio() {
        Assert.assertTrue("startup.sh must contain --add-opens " + JAVA_NIO_OPENS + ", flags found: " + startupFlags,
                startupFlags.contains("--add-opens=" + JAVA_NIO_OPENS));
        Assert.assertTrue(startupFlags.contains("-Dio.netty.tryReflectionSetAccessible=true"));
        Assert.assertTrue(startupFlags.contains("-Dio.netty.maxDirectMemory=-1"));
    }

    @Test
    public void startupFlagsBypassJdkBitsAndFailFastOnOom() throws Exception {
        Map<String, String> probe = runProbe(startupFlags);

        // no-cleaner path: Unsafe.allocateMemory + DirectByteBuffer(long, long|int), counted by Netty itself
        Assert.assertEquals(probe.toString(), "true", probe.get("useDirectBufferNoCleaner"));
        Assert.assertTrue(probe.toString(), Long.parseLong(probe.get("nettyDirectDelta")) > 0);
        // java.nio.Bits.reserveMemory was not called for the buffer (the JDK counter may move by a few bytes,
        // e.g. when the 1-byte buffer Netty allocates during class init is freed)
        Assert.assertTrue(probe.toString(),
                Long.parseLong(probe.get("jdkDirectDelta")) < NettyDirectMemoryProbe.BUFFER_SIZE);

        // OOM comes from Netty's own counter, without System.gc() and back-off sleeps
        Assert.assertEquals(probe.toString(), OutOfDirectMemoryError.class.getName(), probe.get("oomType"));
        Assert.assertEquals(probe.toString(), 0, Integer.parseInt(probe.get("systemGcCount")));
        Assert.assertTrue(probe.toString(), Long.parseLong(probe.get("oomCostMs")) < 200);

        // other tasks on the worker are not held up by the failing allocations
        Assert.assertTrue(probe.toString(), Long.parseLong(probe.get("workerProbeLatencyMs")) < 500);
    }

    /**
     * Control case: reproduces the production problem, and proves the assertions above can tell the two paths apart.
     */
    @Test
    public void withoutJavaNioOpensOomBlocksWorkerInJdkBits() throws Exception {
        List<String> flags = startupFlags.stream()
                .filter(flag -> !flag.equals("--add-opens=" + JAVA_NIO_OPENS))
                .collect(Collectors.toList());
        Map<String, String> probe = runProbe(flags);

        // -Dio.netty.maxDirectMemory=-1 has no effect, Netty uses ByteBuffer.allocateDirect
        Assert.assertEquals(probe.toString(), "false", probe.get("useDirectBufferNoCleaner"));
        Assert.assertTrue(probe.toString(),
                Long.parseLong(probe.get("jdkDirectDelta")) >= NettyDirectMemoryProbe.BUFFER_SIZE);

        // OOM comes from java.nio.Bits after System.gc() and back-off sleeps on the worker thread
        Assert.assertEquals(probe.toString(), OutOfMemoryError.class.getName(), probe.get("oomType"));
        Assert.assertTrue(probe.toString(), Integer.parseInt(probe.get("systemGcCount")) > 0);
        Assert.assertTrue(probe.toString(), Long.parseLong(probe.get("oomCostMs")) >= JDK_BITS_MIN_BACKOFF_MS);
        Assert.assertTrue(probe.toString(), Long.parseLong(probe.get("workerProbeLatencyMs"))
                >= NettyDirectMemoryProbe.QUEUED_FAILED_ALLOCATIONS * JDK_BITS_MIN_BACKOFF_MS);
    }

    private static Map<String, String> runProbe(List<String> flags) throws Exception {
        List<String> jvmArgs = new ArrayList<>(flags);
        jvmArgs.add("-Xmx256m");
        // with 1 arena and 4MB chunks the pool runs out after about 64 x 1MB buffers
        jvmArgs.add("-XX:MaxDirectMemorySize=64m");
        jvmArgs.add("-Dio.netty.allocator.numDirectArenas=1");
        jvmArgs.add("-cp");
        jvmArgs.add(System.getProperty("java.class.path"));
        jvmArgs.add(NettyDirectMemoryProbe.class.getName());

        // the test classpath can exceed the Windows command line limit, so pass everything through an @argfile
        Path argFile = Files.createTempFile("netty-direct-memory-probe", ".args");
        Path output = Files.createTempFile("netty-direct-memory-probe", ".out");
        try {
            Files.write(argFile, jvmArgs.stream().map(NettyDirectMemoryStartupOptionsTest::quoteArg)
                    .collect(Collectors.toList()), StandardCharsets.UTF_8);
            String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
            Process process = new ProcessBuilder(java, "@" + argFile.toAbsolutePath())
                    .redirectErrorStream(true)
                    .redirectOutput(output.toFile())
                    .start();
            if (!process.waitFor(CHILD_JVM_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                Assert.fail("probe JVM timed out, output:\n" + read(output));
            }
            String text = read(output);
            Assert.assertEquals("probe JVM failed, args: " + flags + ", output:\n" + text, 0, process.exitValue());

            Map<String, String> result = new HashMap<>();
            for (String line : text.split("\\R")) {
                if (line.startsWith(NettyDirectMemoryProbe.OUTPUT_PREFIX)) {
                    String kv = line.substring(NettyDirectMemoryProbe.OUTPUT_PREFIX.length());
                    int eq = kv.indexOf('=');
                    result.put(kv.substring(0, eq), kv.substring(eq + 1));
                }
            }
            Assert.assertTrue("probe printed no result, output:\n" + text, result.containsKey("workerProbeLatencyMs"));
            return result;
        } finally {
            Files.deleteIfExists(argFile);
            Files.deleteIfExists(output);
        }
    }

    /** Extracts --add-opens and -Dio.netty.* from the JAVA_OPTS assignments of startup.sh. */
    private static List<String> nettyFlagsOf(Path script) throws IOException {
        Set<String> flags = new LinkedHashSet<>();
        for (String line : Files.readAllLines(script, StandardCharsets.UTF_8)) {
            String trimmed = line.trim();
            if (trimmed.startsWith("#") || !trimmed.contains("JAVA_OPTS=")) {
                continue;
            }
            Matcher opens = ADD_OPENS.matcher(trimmed);
            while (opens.find()) {
                flags.add("--add-opens=" + opens.group(1));
            }
            Matcher netty = NETTY_PROPERTY.matcher(trimmed);
            while (netty.find()) {
                flags.add(netty.group(1));
            }
        }
        Assert.assertFalse("no netty flags found in " + script, flags.isEmpty());
        return new ArrayList<>(flags);
    }

    private static Path locateStartupScript() {
        String[] candidates = {
                "redis/package/redis-proxy-package/src/main/scripts/startup.sh",
                "package/redis-proxy-package/src/main/scripts/startup.sh"
        };
        for (Path dir = Paths.get(System.getProperty("user.dir")).toAbsolutePath(); dir != null; dir = dir.getParent()) {
            for (String candidate : candidates) {
                Path script = dir.resolve(candidate);
                if (Files.isRegularFile(script)) {
                    return script;
                }
            }
        }
        throw new IllegalStateException("redis-proxy startup.sh not found from " + System.getProperty("user.dir"));
    }

    /** @argfile syntax: quote every argument; backslashes are escapes inside quotes, so use forward slashes. */
    private static String quoteArg(String arg) {
        return "\"" + arg.replace('\\', '/') + "\"";
    }

    private static String read(Path file) throws IOException {
        return new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
    }
}
