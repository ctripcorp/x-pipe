package com.ctrip.xpipe.redis.console.keeperops;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Local network-fault proxy: put it between two local processes and cut that one link at runtime.
 * Windows does not firewall loopback traffic, so this is how "MetaServer loses ZK" etc. is simulated locally.
 * JDK only, no build needed (single-file source launch, JDK 11+):
 * <pre>
 * java redis/redis-console/src/test/java/com/ctrip/xpipe/redis/console/keeperops/NetChaosProxy.java \
 *      [--control 18099] zk=12181:127.0.0.1:2181 meta-jq=19747:127.0.0.1:9747 console=18080:127.0.0.1:8080
 * </pre>
 * Each route is {@code name=listenPort:targetHost:targetPort}; listen sockets bind 127.0.0.1 only.
 *
 * <p>Modes, per route, switched with {@code GET http://127.0.0.1:18099/mode?route=<name|all>&value=<mode>}:
 * <ul>
 *     <li>{@code pass} (default): forward both directions. Coming back from {@code drop}, connections that lost
 *     bytes are closed so the clients reconnect on a clean stream.</li>
 *     <li>{@code drop}: like a pulled cable. Connections stay open, everything is read and thrown away in both
 *     directions, new connections are accepted but never reach the target. Peers see read timeouts and
 *     ZK sessions expire.</li>
 *     <li>{@code reject}: like the target host being gone. Existing connections are closed and the listen
 *     socket is closed, so new connections are refused.</li>
 * </ul>
 * {@code GET /status} lists routes, modes and connections; {@code GET /stop} exits.
 */
public class NetChaosProxy {

    enum Mode { PASS, DROP, REJECT }

    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final Map<String, Route> ROUTES = new LinkedHashMap<>();
    private static final CountDownLatch STOPPED = new CountDownLatch(1);

    public static void main(String[] args) throws Exception {
        int controlPort = 18099;
        for (int i = 0; i < args.length; i++) {
            if ("--control".equals(args[i]) && i + 1 < args.length) {
                controlPort = Integer.parseInt(args[++i]);
            } else {
                Route route = Route.parse(args[i]);
                ROUTES.put(route.name, route);
            }
        }
        if (ROUTES.isEmpty()) {
            System.err.println("usage: NetChaosProxy [--control port] name=listenPort:targetHost:targetPort ...");
            System.exit(1);
        }
        for (Route route : ROUTES.values()) {
            route.start();
        }
        HttpServer control = HttpServer.create(new InetSocketAddress(LOOPBACK, controlPort), 0);
        control.createContext("/mode", NetChaosProxy::handleMode);
        control.createContext("/status", ex -> reply(ex, 200, status()));
        control.createContext("/stop", ex -> {
            reply(ex, 200, "stopping\n");
            STOPPED.countDown();
        });
        control.start();
        log("control http://127.0.0.1:%d  (/status, /mode?route=<name|all>&value=pass|drop|reject, /stop)", controlPort);
        for (Route route : ROUTES.values()) {
            log("route %s", route);
        }
        STOPPED.await();
        control.stop(0);
        for (Route route : ROUTES.values()) {
            route.shutdown();
        }
        log("stopped");
        System.exit(0);
    }

    private static void handleMode(HttpExchange ex) throws IOException {
        Map<String, String> query = query(ex.getRequestURI());
        String name = query.getOrDefault("route", "all");
        Mode mode;
        try {
            mode = Mode.valueOf(query.getOrDefault("value", "").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            reply(ex, 400, "value must be pass|drop|reject\n");
            return;
        }
        List<Route> targets = new ArrayList<>();
        if ("all".equalsIgnoreCase(name)) {
            targets.addAll(ROUTES.values());
        } else if (ROUTES.containsKey(name)) {
            targets.add(ROUTES.get(name));
        } else {
            reply(ex, 404, "unknown route " + name + ", routes: " + ROUTES.keySet() + "\n");
            return;
        }
        for (Route route : targets) {
            route.setMode(mode);
        }
        reply(ex, 200, status());
    }

    private static String status() {
        StringBuilder sb = new StringBuilder();
        for (Route route : ROUTES.values()) {
            sb.append(route).append('\n');
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------ route

    static final class Route {
        final String name;
        final int listenPort;
        final String targetHost;
        final int targetPort;
        volatile Mode mode = Mode.PASS;
        private volatile ServerSocket server;
        private volatile boolean running = true;
        final Set<Conn> conns = ConcurrentHashMap.newKeySet();
        final AtomicLong accepted = new AtomicLong();

        Route(String name, int listenPort, String targetHost, int targetPort) {
            this.name = name;
            this.listenPort = listenPort;
            this.targetHost = targetHost;
            this.targetPort = targetPort;
        }

        static Route parse(String spec) {
            String[] nameAndRest = spec.split("=", 2);
            String[] parts = nameAndRest.length == 2 ? nameAndRest[1].split(":") : new String[0];
            if (parts.length != 3) {
                throw new IllegalArgumentException("route must be name=listenPort:targetHost:targetPort, got " + spec);
            }
            return new Route(nameAndRest[0], Integer.parseInt(parts[0]), parts[1], Integer.parseInt(parts[2]));
        }

        void start() throws IOException {
            openServer();
            Thread acceptor = new Thread(this::acceptLoop, "accept-" + name);
            acceptor.setDaemon(true);
            acceptor.start();
        }

        private synchronized void openServer() throws IOException {
            if (server == null) {
                ServerSocket socket = new ServerSocket();
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress(LOOPBACK, listenPort));
                server = socket;
            }
        }

        private synchronized void closeServer() {
            closeQuietly(server);
            server = null;
        }

        private void acceptLoop() {
            while (running) {
                ServerSocket current = server;
                if (current == null) {
                    sleep(100);
                    continue;
                }
                try {
                    Socket client = current.accept();
                    accepted.incrementAndGet();
                    onAccept(client);
                } catch (IOException e) {
                    // closed by reject/stop: loop and wait for the next server socket
                }
            }
        }

        private void onAccept(Socket client) {
            Mode now = mode;
            if (now == Mode.REJECT) {
                closeQuietly(client);
                return;
            }
            Conn conn = new Conn(this, client);
            conns.add(conn);
            if (now == Mode.DROP) {
                conn.tainted = true;
                conn.pump(client, null, "c>x");     // swallow what the client sends, never reach the target
                return;
            }
            try {
                Socket upstream = new Socket();
                upstream.connect(new InetSocketAddress(targetHost, targetPort), 3000);
                conn.upstream = upstream;
                conn.pump(client, upstream, "c>s");
                conn.pump(upstream, client, "s>c");
            } catch (IOException e) {
                log("[%s] connect %s:%d failed: %s", name, targetHost, targetPort, e.getMessage());
                conn.close();
            }
        }

        void setMode(Mode next) {
            Mode prev = mode;
            mode = next;
            try {
                switch (next) {
                    case REJECT:
                        closeServer();
                        closeConns(false);
                        break;
                    case DROP:
                        openServer();
                        break;
                    case PASS:
                        openServer();
                        // streams that lost bytes while dropping are garbage for the protocol on top
                        closeConns(true);
                        break;
                    default:
                }
            } catch (IOException e) {
                log("[%s] %s failed: %s", name, next, e.getMessage());
            }
            log("[%s] %s -> %s, %d connections", name, prev, next, conns.size());
        }

        private void closeConns(boolean onlyTainted) {
            for (Conn conn : conns) {
                if (!onlyTainted || conn.tainted || conn.upstream == null) {
                    conn.close();
                }
            }
        }

        void shutdown() {
            running = false;
            closeServer();
            closeConns(false);
        }

        @Override
        public String toString() {
            return String.format("%-10s 127.0.0.1:%d -> %s:%d  mode=%s  connections=%d  accepted=%d",
                    name, listenPort, targetHost, targetPort, mode.name().toLowerCase(Locale.ROOT),
                    conns.size(), accepted.get());
        }
    }

    // ------------------------------------------------------------------ connection

    static final class Conn {
        final Route route;
        final Socket client;
        volatile Socket upstream;
        /** some bytes were thrown away: the stream cannot be resumed */
        volatile boolean tainted;
        private volatile boolean closed;

        Conn(Route route, Socket client) {
            this.route = route;
            this.client = client;
        }

        /** Copy from -> to while the route passes; read and discard while it drops. {@code to == null}: discard. */
        void pump(Socket from, Socket to, String dir) {
            Thread t = new Thread(() -> {
                byte[] buf = new byte[16 * 1024];
                try {
                    InputStream in = from.getInputStream();
                    OutputStream out = to == null ? null : to.getOutputStream();
                    int n;
                    while ((n = in.read(buf)) >= 0) {
                        if (out == null || route.mode != Mode.PASS) {
                            tainted = true;
                            continue;
                        }
                        out.write(buf, 0, n);
                        out.flush();
                    }
                } catch (SocketException e) {
                    // closed by the other side or by a mode switch
                } catch (IOException e) {
                    log("[%s] %s %s", route.name, dir, e.getMessage());
                } finally {
                    close();
                }
            }, "pump-" + route.name + "-" + dir);
            t.setDaemon(true);
            t.start();
        }

        void close() {
            if (closed) {
                return;
            }
            closed = true;
            closeQuietly(client);
            closeQuietly(upstream);
            route.conns.remove(this);
        }
    }

    // ------------------------------------------------------------------ helpers

    private static Map<String, String> query(URI uri) {
        Map<String, String> result = new HashMap<>();
        String raw = uri.getRawQuery();
        if (raw == null) {
            return result;
        }
        for (String pair : raw.split("&")) {
            String[] kv = pair.split("=", 2);
            result.put(kv[0], kv.length == 2 ? kv[1] : "");
        }
        return result;
    }

    private static void reply(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void log(String format, Object... args) {
        String time = new SimpleDateFormat("HH:mm:ss.SSS").format(new Date());
        System.out.println(time + " " + String.format(format, args));
    }
}
