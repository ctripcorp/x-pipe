package com.ctrip.xpipe.cluster;

import com.ctrip.xpipe.api.cluster.LeaderElector;
import com.ctrip.xpipe.lifecycle.AbstractLifecycle;
import org.apache.curator.framework.CuratorFramework;

import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

/**
 * A participant on a {@link MutableLeaderLatch}. The latch reads its node data from the context supplier on every
 * (re)create, so this class needs no reconnect handling.
 *
 * @author marsqing
 *
 *         May 25, 2016 11:01:39 AM
 */
public class DefaultLeaderElector extends AbstractLifecycle implements LeaderElector {

	static final long PUBLISH_WAIT_MILLI = 3000L;

	private volatile MutableLeaderLatch latch;

	/** Read on every (re)create of the node and every publication, so the node carries the latest election id. */
	private final Supplier<ElectContext> ctxSupplier;

	private final CuratorFramework zkClient;

	public DefaultLeaderElector(ElectContext ctx, CuratorFramework zkClient) {
		this(() -> ctx, zkClient);
	}

	public DefaultLeaderElector(Supplier<ElectContext> ctxSupplier, CuratorFramework zkClient) {
		this.ctxSupplier = ctxSupplier;
		this.zkClient = zkClient;
	}

	@Override
	protected void doStart() throws Exception {
		elect();
	}

	@Override
	public synchronized void elect() throws Exception {
		closeLatch();
		ElectContext ctx = ctxSupplier.get();
		zkClient.createContainers(ctx.getLeaderElectionZKPath());
		MutableLeaderLatch fresh = new MutableLeaderLatch(zkClient, ctx.getLeaderElectionZKPath(),
				() -> ctxSupplier.get().getLeaderElectionID().getBytes(StandardCharsets.UTF_8));
		latch = fresh;
		fresh.start();
		logger.info("[elect]{}", ctx);
	}

	@Override
	public boolean hasLeaderShip() {
		MutableLeaderLatch current = latch;
		return null != current && current.hasLeadership();
	}

	/** Same node, same sequence. */
	@Override
	public boolean publishElectionData() {
		MutableLeaderLatch current = latch;
		if (current == null || current.getState() != MutableLeaderLatch.State.STARTED) {
			logger.info("[publishElectionData][latch not started]");
			return false;
		}
		try {
			boolean written = current.refreshData(PUBLISH_WAIT_MILLI);
			if (!written) {
				logger.info("[publishElectionData][not confirmed, the next refresh or re-create writes it]{}",
						current.getOurPath());
			}
			return written;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

	@Override
	public synchronized void doStop() throws Exception {
		closeLatch();
	}

	private void closeLatch() {
		MutableLeaderLatch current = latch;
		if (current != null) {
			current.close();
			latch = null;
		}
	}

}
