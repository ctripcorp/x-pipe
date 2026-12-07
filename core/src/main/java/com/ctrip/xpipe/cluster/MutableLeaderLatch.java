/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.ctrip.xpipe.cluster;

import com.ctrip.xpipe.utils.VisibleForTesting;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.WatcherRemoveCuratorFramework;
import org.apache.curator.framework.api.CuratorEvent;
import org.apache.curator.framework.listen.StandardListenerManager;
import org.apache.curator.framework.recipes.AfterConnectionEstablished;
import org.apache.curator.framework.recipes.leader.LeaderLatchListener;
import org.apache.curator.framework.recipes.locks.LockInternals;
import org.apache.curator.framework.recipes.locks.LockInternalsSorter;
import org.apache.curator.framework.recipes.locks.StandardLockInternalsDriver;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.curator.utils.ZKPaths;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Curator 5.9 {@code LeaderLatch} with mutable node data, adapted. Same node layout as LeaderLatch
 * ({@code <latchPath>/_c_<uuid>-latch-<seq>}, protected EPHEMERAL_SEQUENTIAL), so readers sorting by "latch-" and
 * mixed old/new participants see no difference.
 *
 * <p>Changes from LeaderLatch:
 * <ul>
 *     <li><b>Data from a supplier.</b> Every (re)create of the node reads the supplier, and {@link #refreshData}
 *     writes its current value in place; a change read while a create is in flight is written right after it. A
 *     session loss or any internal reset therefore never brings stale data back, without any reconnect hook in the
 *     caller. Writes are serialized (one in flight), so they cannot land out of order, and only target the node
 *     of this latch's current session. A session loss re-creates the node behind all other participants, as in
 *     LeaderLatch; a same-session reconnect only re-reads (no write).</li>
 *     <li><b>Every participant watches its own node</b>, not only the leader: a node deleted (by an operator, or an
 *     old session ending after the client already moved to a new one) or not owned by this session resets the
 *     latch, instead of a participant left without a node, or a leader claiming leadership forever.
 *     {@link #hasLeadership} also requires a connected client; {@link #checkLeadership()} verifies against the
 *     server: connected, our node first in the sorted children, owned by this session.</li>
 *     <li><b>No dead ends.</b> A failed create / getChildren / watch read is retried after
 *     {@code retryDelayMilli} instead of being logged and dropped.</li>
 * </ul>
 */
public class MutableLeaderLatch implements Closeable {

    private static final Logger logger = LoggerFactory.getLogger(MutableLeaderLatch.class);

    static final String LOCK_NAME = "latch-";
    public static final long DEFAULT_RETRY_DELAY_MILLI = 1000L;

    public enum State { LATENT, STARTED, CLOSED }

    private static final LockInternalsSorter SORTER = (str, lockName) ->
            StandardLockInternalsDriver.standardFixForSorting(str, lockName);

    private final WatcherRemoveCuratorFramework client;
    private final String latchPath;
    private final ScheduledExecutorService retryScheduler;
    private final long retryDelayMilli;

    private final AtomicReference<State> state = new AtomicReference<>(State.LATENT);
    private final AtomicBoolean hasLeadership = new AtomicBoolean(false);
    private final AtomicReference<String> ourPath = new AtomicReference<>();
    private final AtomicReference<Future<?>> startTask = new AtomicReference<>();
    private final StandardListenerManager<LeaderLatchListener> listeners = StandardListenerManager.standard();
    private final ConnectionStateListener connectionStateListener = (c, newState) -> handleStateChange(newState);

    /** Source of the node data: read by every (re)create and by {@link #refreshData}. */
    private final Supplier<byte[]> dataSupplier;

    /** Guards the data fields below and is the monitor {@link #refreshData} waits on. */
    private final Object dataLock = new Object();
    /** Last value read from {@link #dataSupplier}. */
    private byte[] data;
    /** Incremented every time {@link #data} changes. */
    private long dataVersion;
    /** Version the node at {@link #ourPath} is known to hold; -1: no node / unknown. */
    private long nodeDataVersion = -1;
    /** A setData is in flight; at most one, so writes cannot land out of order. */
    private boolean writing;

    public MutableLeaderLatch(CuratorFramework client, String latchPath, Supplier<byte[]> dataSupplier) {
        this(client, latchPath, dataSupplier, RebuildableLeaderLatch.sharedProbeScheduler(), DEFAULT_RETRY_DELAY_MILLI);
    }

    public MutableLeaderLatch(CuratorFramework client, String latchPath, Supplier<byte[]> dataSupplier,
                              ScheduledExecutorService retryScheduler, long retryDelayMilli) {
        this.client = client.newWatcherRemoveCuratorFramework();
        this.latchPath = ZKPaths.makePath(latchPath, null);
        this.dataSupplier = dataSupplier;
        this.data = copy(dataSupplier.get());
        this.retryScheduler = retryScheduler;
        this.retryDelayMilli = retryDelayMilli;
    }

    public void start() {
        if (!state.compareAndSet(State.LATENT, State.STARTED)) {
            throw new IllegalStateException("Cannot be started more than once");
        }
        try {
            startTask.set(AfterConnectionEstablished.execute(client, this::internalStart));
        } catch (Exception e) {
            state.set(State.CLOSED);
            throw new IllegalStateException("[start]" + latchPath, e);
        }
    }

    @Override
    public synchronized void close() {
        if (!state.compareAndSet(State.STARTED, State.CLOSED)) {
            return;
        }
        Future<?> task = startTask.getAndSet(null);
        if (task != null) {
            task.cancel(true);
        }
        try {
            setNode(null);
            client.removeWatchers();
        } catch (Exception e) {
            logger.warn("[close]{}", latchPath, e);
        } finally {
            client.getConnectionStateListenable().removeListener(connectionStateListener);
            setLeadership(false);
            listeners.clear();
            synchronized (dataLock) {
                dataLock.notifyAll();
            }
        }
    }

    public void addListener(LeaderLatchListener listener, Executor executor) {
        listeners.addListener(listener, executor);
    }

    /**
     * Writes the supplier's current value into the current node (same path, same sequence). Every later
     * (re)create reads the supplier again anyway.
     *
     * @return true when the node holds this value (or a newer one) within {@code timeoutMilli}; false when not
     * connected, not started, or not confirmed in time; the next refresh or (re)create writes it then
     */
    public boolean refreshData(long timeoutMilli) throws InterruptedException {
        long version;
        synchronized (dataLock) {
            version = pullLatest();
            if (nodeDataVersion == version) {
                return true;
            }
        }
        if (state.get() != State.STARTED || !client.getZookeeperClient().isConnected()) {
            return false;
        }
        writeIfStale();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMilli);
        synchronized (dataLock) {
            while (nodeDataVersion < version && state.get() == State.STARTED) {
                long waitNanos = deadline - System.nanoTime();
                if (waitNanos <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.timedWait(dataLock, waitNanos);
            }
            return nodeDataVersion >= version;
        }
    }

    /** Under {@link #dataLock}: reads the supplier; a changed value gets a new version. */
    private long pullLatest() {
        byte[] latest = copy(dataSupplier.get());
        if (!Arrays.equals(data, latest)) {
            data = latest;
            dataVersion++;
        }
        return dataVersion;
    }

    /** Local view, no server round trip: started, connected, and last seen as the first node owned by us. */
    public boolean hasLeadership() {
        return state.get() == State.STARTED && hasLeadership.get() && client.getZookeeperClient().isConnected();
    }

    /**
     * Verified against the server, for decisions that must not run on two instances at once: connected, our
     * node is the first of the sorted children and its ephemeral owner is this session. Never throws.
     */
    public boolean checkLeadership() {
        String path = ourPath.get();
        if (state.get() != State.STARTED || path == null || !client.getZookeeperClient().isConnected()) {
            return false;
        }
        try {
            List<String> sorted = LockInternals.getSortedChildren(LOCK_NAME, SORTER,
                    client.getChildren().forPath(latchPath));
            if (sorted.isEmpty() || !sorted.get(0).equals(ZKPaths.getNodeFromPath(path))) {
                return false;
            }
            Stat stat = client.checkExists().forPath(path);
            return stat != null
                    && stat.getEphemeralOwner() == client.getZookeeperClient().getZooKeeper().getSessionId();
        } catch (Exception e) {
            logger.info("[checkLeadership]{} fail", path, e);
            return false;
        }
    }

    public String getOurPath() {
        return ourPath.get();
    }

    public State getState() {
        return state.get();
    }

    public String getLatchPath() {
        return latchPath;
    }

    // ------------------------------------------------------------------ internals (LeaderLatch flow)

    private synchronized void internalStart() {
        if (state.get() == State.STARTED) {
            client.getConnectionStateListenable().addListener(connectionStateListener);
            try {
                reset();
            } catch (Exception e) {
                logger.error("[internalStart]{}", latchPath, e);
                retry(this::resetQuietly);
            }
        }
    }

    @VisibleForTesting
    void reset() throws Exception {
        setLeadership(false);
        setNode(null);
        if (state.get() != State.STARTED) {
            return;
        }
        byte[] createData;
        long createVersion;
        synchronized (dataLock) {
            createVersion = pullLatest();
            createData = data;
        }
        client.create()
                .creatingParentContainersIfNeeded()
                .withProtection()
                .withMode(CreateMode.EPHEMERAL_SEQUENTIAL)
                .inBackground((c, event) -> onCreated(event, createVersion))
                .forPath(ZKPaths.makePath(latchPath, LOCK_NAME), createData);
    }

    private void onCreated(CuratorEvent event, long createVersion) throws Exception {
        if (event.getResultCode() != KeeperException.Code.OK.intValue()) {
            logger.error("[onCreated]{} create failed, rc={}, retry", latchPath, event.getResultCode());
            retry(this::resetQuietly);
            return;
        }
        setNode(event.getName());
        if (state.get() == State.CLOSED) {
            setNode(null);
            return;
        }
        synchronized (dataLock) {
            nodeDataVersion = createVersion;
            dataLock.notifyAll();
        }
        // setData calls made while the create was in flight
        writeIfStale();
        getChildren();
    }

    private void getChildren() throws Exception {
        client.getChildren().inBackground((c, event) -> {
            int rc = event.getResultCode();
            if (rc == KeeperException.Code.OK.intValue()) {
                checkLeadership(event.getChildren());
            } else if (rc == KeeperException.Code.NONODE.intValue()) {
                // latch path gone (e.g. zk scaled to 0 and back, CURATOR-724)
                reset();
            } else {
                logger.error("[getChildren]{} rc={}, retry", latchPath, rc);
                retry(this::getChildrenQuietly);
            }
        }).forPath(latchPath);
    }

    private void checkLeadership(List<String> children) throws Exception {
        final String localOurPath = ourPath.get();
        List<String> sortedChildren = LockInternals.getSortedChildren(LOCK_NAME, SORTER, children);
        int ourIndex = localOurPath != null ? sortedChildren.indexOf(ZKPaths.getNodeFromPath(localOurPath)) : -1;
        if (ourIndex < 0) {
            logger.info("[checkLeadership]{} our node {} not found, reset", latchPath, localOurPath);
            reset();
            return;
        }
        // every participant, not only the leader, watches its own node: a node deleted while the session lives
        // (removed by hand, an old session ending after the client moved to a new one) is noticed and re-created
        watchOwnNode(localOurPath, ourIndex == 0);
        if (ourIndex == 0) {
            return;
        }
        setLeadership(false);
        String watchPath = ZKPaths.makePath(latchPath, sortedChildren.get(ourIndex - 1));
        // getData, not exists: no watch is left on a node that is already gone
        client.getData().usingWatcher(recheckWatcher).inBackground((c, event) -> {
            int rc = event.getResultCode();
            if (rc == KeeperException.Code.NONODE.intValue()) {
                getChildren();
            } else if (rc != KeeperException.Code.OK.intValue()) {
                retry(this::getChildrenQuietly);
            }
        }).forPath(watchPath);
    }

    /** Our node must exist and belong to this session; the first one also takes the leadership. */
    private void watchOwnNode(String path, boolean first) throws Exception {
        client.getData().usingWatcher(recheckWatcher).inBackground((c, event) -> {
            int rc = event.getResultCode();
            if (rc == KeeperException.Code.OK.intValue()
                    && event.getStat().getEphemeralOwner() == c.getZookeeperClient().getZooKeeper().getSessionId()) {
                if (first && path.equals(ourPath.get())) {
                    setLeadership(true);
                }
            } else if (rc == KeeperException.Code.OK.intValue() || rc == KeeperException.Code.NONODE.intValue()) {
                if (path.equals(ourPath.get())) {
                    logger.info("[watchOwnNode]{} gone or not of this session, reset", path);
                    reset();
                }
            } else {
                setLeadership(false);
                retry(this::getChildrenQuietly);
            }
        }).forPath(path);
    }

    /**
     * One instance for all watches: zk keeps a watcher once per path, so re-checks never pile up watchers on our
     * node or the predecessor.
     */
    private final Watcher recheckWatcher = event -> {
        if (state.get() == State.STARTED && event.getType() != Watcher.Event.EventType.None) {
            getChildrenQuietly();
        }
    };

    /** Writes the latest data to the current node unless it already holds it or a write is in flight. */
    private void writeIfStale() {
        String path = ourPath.get();
        byte[] toWrite;
        long version;
        synchronized (dataLock) {
            if (writing || path == null || state.get() != State.STARTED || nodeDataVersion >= dataVersion) {
                return;
            }
            writing = true;
            toWrite = data;
            version = dataVersion;
        }
        try {
            client.setData().inBackground((c, event) -> onWritten(path, version, event.getResultCode()))
                    .forPath(path, toWrite);
        } catch (Exception e) {
            logger.warn("[writeIfStale]{}", path, e);
            onWritten(path, version, KeeperException.Code.SYSTEMERROR.intValue());
        }
    }

    private void onWritten(String path, long version, int rc) {
        boolean retry = false;
        synchronized (dataLock) {
            writing = false;
            if (rc == KeeperException.Code.OK.intValue()) {
                if (path.equals(ourPath.get()) && version > nodeDataVersion) {
                    nodeDataVersion = version;
                }
            } else if (rc != KeeperException.Code.NONODE.intValue()) {
                // NONODE: the node is gone, its re-create carries the latest data
                retry = true;
            }
            dataLock.notifyAll();
        }
        if (retry) {
            logger.warn("[onWritten]{} rc={}, retry", path, rc);
            retry(this::writeIfStale);
        } else {
            writeIfStale();
        }
    }

    @VisibleForTesting
    protected void handleStateChange(ConnectionState newState) {
        switch (newState) {
            case RECONNECTED:
                // a new session finds its node gone in checkLeadership and re-creates it with the latest data
                getChildrenQuietly();
                break;
            case SUSPENDED:
                if (client.getConnectionStateErrorPolicy().isErrorState(ConnectionState.SUSPENDED)) {
                    setLeadership(false);
                }
                break;
            case LOST:
                setLeadership(false);
                break;
            default:
                break;
        }
    }

    private synchronized void setLeadership(boolean newValue) {
        boolean oldValue = hasLeadership.getAndSet(newValue);
        if (oldValue && !newValue) {
            listeners.forEach(LeaderLatchListener::notLeader);
        } else if (!oldValue && newValue) {
            listeners.forEach(LeaderLatchListener::isLeader);
        }
    }

    private void setNode(String newValue) throws Exception {
        String oldPath = ourPath.getAndSet(newValue);
        if (oldPath != null && !oldPath.equals(newValue)) {
            synchronized (dataLock) {
                nodeDataVersion = -1;
            }
            client.delete().guaranteed().inBackground().forPath(oldPath);
        }
    }

    private void resetQuietly() {
        try {
            reset();
        } catch (Exception e) {
            logger.error("[reset]{}", latchPath, e);
            retry(this::resetQuietly);
        }
    }

    private void getChildrenQuietly() {
        try {
            getChildren();
        } catch (Exception e) {
            logger.error("[getChildren]{}", latchPath, e);
            retry(this::getChildrenQuietly);
        }
    }

    private void retry(Runnable action) {
        if (state.get() != State.STARTED) {
            return;
        }
        try {
            retryScheduler.schedule(() -> {
                if (state.get() == State.STARTED) {
                    action.run();
                }
            }, retryDelayMilli, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            logger.error("[retry]{} rejected", latchPath, e);
        }
    }

    private static byte[] copy(byte[] bytes) {
        return bytes == null ? new byte[0] : Arrays.copyOf(bytes, bytes.length);
    }
}
