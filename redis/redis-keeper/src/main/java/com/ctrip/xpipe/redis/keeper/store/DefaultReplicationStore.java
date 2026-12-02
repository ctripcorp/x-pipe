package com.ctrip.xpipe.redis.keeper.store;

import com.ctrip.xpipe.api.command.Command;
import com.ctrip.xpipe.exception.ExceptionUtils;
import com.ctrip.xpipe.exception.XpipeRuntimeException;
import com.ctrip.xpipe.gtid.GtidSet;
import com.ctrip.xpipe.redis.core.protocal.protocal.EofType;
import com.ctrip.xpipe.redis.core.protocal.protocal.LenEofType;
import com.ctrip.xpipe.redis.core.redis.operation.RedisOpParser;
import com.ctrip.xpipe.redis.core.store.*;
import com.ctrip.xpipe.redis.keeper.SERVER_TYPE;
import com.ctrip.xpipe.redis.keeper.store.ck.CKStore;
import com.ctrip.xpipe.redis.keeper.config.KeeperConfig;
import com.ctrip.xpipe.redis.keeper.exception.replication.KeeperReplicationStoreRuntimeException;
import com.ctrip.xpipe.redis.keeper.monitor.KeeperMonitor;
import com.ctrip.xpipe.redis.keeper.ratelimit.SyncRateManager;
import com.ctrip.xpipe.redis.keeper.storage.AsyncFileSystem;
import com.ctrip.xpipe.redis.keeper.storage.AsyncFileSystemHelper;
import com.ctrip.xpipe.redis.keeper.store.cmd.OffsetCommandReaderWriterFactory;
import com.ctrip.xpipe.redis.core.store.OffsetReplicationProgress;
import com.ctrip.xpipe.redis.keeper.store.meta.DefaultMetaStore;
import com.ctrip.xpipe.redis.keeper.pubsub.KeeperPubSubParseHook;
import com.ctrip.xpipe.redis.keeper.store.readonly.ReadOnlyCommandStore;
import com.ctrip.xpipe.api.utils.IOSupplier;
import com.ctrip.xpipe.tuple.Pair;
import com.ctrip.xpipe.utils.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.channel.nio.NioEventLoopGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.unidal.tuple.Triple;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;

// TODO make methods correctly sequenced
public class DefaultReplicationStore extends AbstractStore implements ReplicationStore {

	private final static Logger logger = LoggerFactory.getLogger(DefaultReplicationStore.class);

	private static final long UNKNOWN_RDB_FILE_SIZE = -1L;

	private File baseDir;

	protected AtomicReference<RdbStore> rdbStoreRef = new AtomicReference<>();

	protected AtomicReference<RdbStore> rordbStoreRef = new AtomicReference<>();

	private ConcurrentMap<RdbStore, Boolean> previousRdbStores = new ConcurrentHashMap<>();

	private final AtomicReference<RdbStore> dumpingRdbRef = new AtomicReference<>();

	protected volatile CommandStore cmdStore;

	protected MetaStore metaStore;

	private int cmdFileSize;

	private KeeperConfig config;

	protected final Object lock = new Object();

	private AtomicInteger rdbUpdateCount = new AtomicInteger();

	private KeeperMonitor keeperMonitor;

	protected IntSupplier commandsRetainTimeoutMilli;

	private CommandReaderWriterFactory cmdReaderWriterFactory;

	protected SyncRateManager syncRateManager;

	protected RedisOpParser redisOpParser;

	protected CKStore ckStore;

	protected NioEventLoopGroup masterEventLoopGroup;

	protected final AsyncFileSystem asyncFileSystem;

	protected final ReplId fileSystemReplId;

	protected final IntSupplier asyncWriteMaxBytes;

	static final String READ_ONLY_STORE_MSG = "read only store";

	protected final boolean readOnly;

	private volatile KeeperPubSubParseHook pubSubParseHook;

	public DefaultReplicationStore(CKStore ckStore, File baseDir, KeeperConfig config, String keeperRunid,
								   CommandReaderWriterFactory cmdReaderWriterFactory,
								   KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
								   AsyncFileSystem asyncFileSystem,
								   ReplId fileSystemReplId) throws IOException {
		this(ckStore, baseDir, config, keeperRunid, cmdReaderWriterFactory, keeperMonitor, syncRateManager, redisOp,
				asyncFileSystem, fileSystemReplId, false);
	}

	public DefaultReplicationStore(CKStore ckStore, File baseDir, KeeperConfig config, String keeperRunid,
								   CommandReaderWriterFactory cmdReaderWriterFactory,
								   KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
								   AsyncFileSystem asyncFileSystem,
								   ReplId fileSystemReplId, boolean readOnly) throws IOException {
		this(ckStore, null, baseDir, config, keeperRunid, cmdReaderWriterFactory, keeperMonitor, syncRateManager, redisOp,
				asyncFileSystem, fileSystemReplId, readOnly);
	}

	public DefaultReplicationStore(CKStore ckStore, NioEventLoopGroup masterEventLoopGroup, File baseDir, KeeperConfig config, String keeperRunid,
								   CommandReaderWriterFactory cmdReaderWriterFactory,
								   KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
								   AsyncFileSystem asyncFileSystem,
								   ReplId fileSystemReplId) throws IOException {
		this(ckStore, masterEventLoopGroup, baseDir, config, keeperRunid, cmdReaderWriterFactory, keeperMonitor, syncRateManager, redisOp,
				asyncFileSystem, fileSystemReplId, false);
	}

	public DefaultReplicationStore(CKStore ckStore, NioEventLoopGroup masterEventLoopGroup, File baseDir, KeeperConfig config, String keeperRunid,
								   CommandReaderWriterFactory cmdReaderWriterFactory,
								   KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
								   AsyncFileSystem asyncFileSystem,
								   ReplId fileSystemReplId, boolean readOnly) throws IOException {
		this.baseDir = baseDir;
		this.cmdFileSize = config.getReplicationStoreCommandFileSize();
		this.commandsRetainTimeoutMilli = config::getReplicationStoreCommandFileRetainTimeoutMilli;
		this.config = config;
		this.keeperMonitor = keeperMonitor;
		this.cmdReaderWriterFactory = cmdReaderWriterFactory;
		this.syncRateManager = syncRateManager;
		this.redisOpParser = redisOp;
		this.ckStore = ckStore;
		this.masterEventLoopGroup = masterEventLoopGroup;
		this.asyncFileSystem = Objects.requireNonNull(asyncFileSystem, "asyncFileSystem");
		this.fileSystemReplId = Objects.requireNonNull(fileSystemReplId, "fileSystemReplId");
		this.asyncWriteMaxBytes = config::getAsyncWriteMaxBytes;
		this.readOnly = readOnly;

		try {
			this.metaStore = createMetaStore(baseDir, keeperRunid);

			ReplicationStoreMeta meta = metaStore.dupReplicationStoreMeta();

			if (!readOnly) {
				Pair<RdbStore,RdbStore> rdbStores = recoverRdbStores(baseDir, meta);
				if (rdbStores.getKey() != null) {
					this.rdbStoreRef.set(rdbStores.getKey());
				}
				if (rdbStores.getValue() != null) {
					this.rordbStoreRef.set(rdbStores.getValue());
				}
			}

			if (null != meta && null != meta.getCmdFilePrefix()) {
				cmdStore = openCommandStore(baseDir, meta, cmdFileSize, config, cmdReaderWriterFactory, keeperMonitor,
						metaStore.generateGtidCmdFilter());
			}
		} catch (Throwable t) {
			closeCreatedStoresOnConstructFail();
			throw wrapInitFail(t, "replication store construct fail");
		}
	}

	protected DefaultReplicationStore(File baseDir, KeeperConfig config,String keeperRunid,
									  KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
									  AsyncFileSystem asyncFileSystem, ReplId fileSystemReplId
	) throws IOException {
		this(baseDir, config, keeperRunid, keeperMonitor, syncRateManager, redisOp, asyncFileSystem, fileSystemReplId, false);
	}

	protected DefaultReplicationStore(File baseDir, KeeperConfig config,String keeperRunid,
									  KeeperMonitor keeperMonitor, SyncRateManager syncRateManager, RedisOpParser redisOp,
									  AsyncFileSystem asyncFileSystem, ReplId fileSystemReplId, boolean readOnly
	) throws IOException {
		this(null,baseDir, config,keeperRunid, new OffsetCommandReaderWriterFactory(), keeperMonitor, syncRateManager, redisOp, asyncFileSystem, fileSystemReplId, readOnly);
	}


	protected Pair<RdbStore,RdbStore> recoverRdbStores(File baseDir, ReplicationStoreMeta meta) throws IOException{
		RdbStore rdbStore = null, rordbStore = null;

		try {
			if (meta != null && meta.getRdbFile() != null) {
				File rdb = new File(baseDir, meta.getRdbFile());
				if (rdbFileExists(rdb)) {
					rdbStore = createRdbStore(rdb, meta.getReplId(), 0, initRdbEofType(meta)); //TODO recover masterUuid, gtidLost, replProto...
					rdbStore.updateRdbType(RdbStore.Type.NORMAL);
					rdbStore.updateRdbGtidSet(null != meta.getRdbGtidSet() ? meta.getRdbGtidSet() : GtidSet.EMPTY_GTIDSET);
				}
			}

			if (meta != null && meta.getRordbFile() != null) {
				File rordb = new File(baseDir, meta.getRordbFile());
				if (rdbFileExists(rordb)) {
					rordbStore = createRdbStore(rordb, meta.getReplId(), 0, initRordbEofType(meta)); //TODO recover masterUuid, gtidLost, replProto...
					rordbStore.updateRdbType(RdbStore.Type.RORDB);
					rordbStore.updateRdbGtidSet(null != meta.getRordbGtidSet() ? meta.getRordbGtidSet() : GtidSet.EMPTY_GTIDSET);
				}
			}
			return new Pair<>(rdbStore,rordbStore);
		} catch (Throwable t) {
			closeAfterInitFail(rdbStore, "recover rdb");
			closeAfterInitFail(rordbStore, "recover rordb");
			throw wrapInitFail(t, "recover rdb fail");
		}
	}

	protected XSyncContinue buildXSyncContinue(Pair<Long, GtidSet> continuePoint) {
		Triple<GtidSet, GtidSet, GtidSet> gtidSets = getBeginGtidSetAndFixedAndLost();
		GtidSet begin = gtidSets.getFirst();
		GtidSet fixed = gtidSets.getMiddle();
		GtidSet continueGtidSet = continuePoint.getValue().union(begin).union(fixed);
		logger.info("[buildXSyncContinue] continueGtidSet: {}, begin: {}, backlogOffset: {}", continueGtidSet, begin, continuePoint.getKey());
		return new XSyncContinue(continueGtidSet, continuePoint.getKey());
	}

	@Override
	public XSyncContinue locateContinueGtidSet(GtidSet gtidSet) throws IOException {
		Pair<Long, GtidSet> continuePoint = cmdStore.locateContinueGtidSet(gtidSet);
        return buildXSyncContinue(continuePoint);
	}

	@Override
	public XSyncContinue locateContinueGtidSetWithFallbackToEnd(GtidSet gtidSet) throws IOException {
		Pair<Long, GtidSet> continuePoint = cmdStore.locateContinueGtidSetWithFallbackToEnd(gtidSet);
		return buildXSyncContinue(continuePoint);
	}

	@Override
	public XSyncContinue locateTailOfCmd() {
		Pair<Long, GtidSet> lastPoint = cmdStore.locateTailOfCmd();
		Triple<GtidSet, GtidSet, GtidSet> gtidSets = getBeginGtidSetAndFixedAndLost();
		GtidSet begin = gtidSets.getFirst();
		GtidSet fixed = gtidSets.getMiddle();
		GtidSet continueGtidSet = lastPoint.getValue().union(begin).union(fixed);
		return new XSyncContinue(continueGtidSet, lastPoint.getKey());
	}

	@Override
	public long getCurReplStageReplOff() {
		ReplStage curStage = metaStore.getCurrentReplStage();
		long backlogEnd = backlogEndOffset();
		if (getLogger().isDebugEnabled()) {
			getLogger().debug("getCurReplStageReplOff: {}, {}, {}", curStage.getBegOffsetRepl(), backlogEnd, curStage.getBegOffsetBacklog());
		}
		return curStage.getBegOffsetRepl() - 1 + backlogEnd - curStage.getBegOffsetBacklog();
	}

	@Override
	public boolean increaseLost(GtidSet lost) throws IOException {
		getLogger().info("[increaseLost] {}", lost);

		return cmdStore.increaseLostNotInCmdStore(lost, () ->
			metaStore.increaseLost(lost)
		);
	}

	protected final void checkNotReadOnly() {
		if (readOnly) {
			throw new IllegalStateException(READ_ONLY_STORE_MSG);
		}
	}

	@Override
	public void psyncContinue(String newReplId) throws IOException {
		makeSureOpen();
		getLogger().info("[psyncContinue] newReplId:{}", newReplId);
		if (newReplId == null) return;
		long backlogEnd = backlogEndOffset();

		// T-H2.B2: already PSYNC — prepare → Cmd switchToPsync (no-op) → saveMeta(CAS); no Index restore
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared = metaStore.preparePsyncContinue(newReplId, backlogEnd);
		if (prepared == null) {
			return;
		}
		try {
			cmdStore.switchToPsync(newReplId, backlogEnd);
			if (!metaStore.saveMeta(prepared.getKey(), prepared.getValue())) {
				throw new IOException("psyncContinue meta CAS fail, concurrent meta update, replId=" + newReplId);
			}
		} catch (Throwable t) {
			if (t instanceof IOException) {
				throw (IOException) t;
			}
			if (t instanceof RuntimeException) {
				throw (RuntimeException) t;
			}
			throw new XpipeRuntimeException("psyncContinue commit fail, replId=" + newReplId, t);
		}
	}

	@Override
	public void switchToPSync(String replId, long replOff) throws IOException {
		checkNotReadOnly();
		makeSureOpen();
		getLogger().info("[switchToPSync] replId:{}, replOff:{}", replId, replOff);

		// T-H2.B2 / T-H3.CP4: XSYNC→PSYNC — prepare → Cmd switchToPsync (close Index) → saveMeta(CAS);
		// meta fail → restoreXsyncIndex (buildIndex only, no openWriter)
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared =
				metaStore.prepareSwitchToPsync(replId, replOff + 1, backlogEndOffset());
		try {
			cmdStore.switchToPsync(replId, replOff);
			if (!metaStore.saveMeta(prepared.getKey(), prepared.getValue())) {
				throw new IOException("switchToPSync meta CAS fail, concurrent meta update, replId=" + replId);
			}
		} catch (Throwable t) {
			try {
				cmdStore.restoreXsyncIndex();
			} catch (Throwable rollbackError) {
				getLogger().warn("[switchToPSync][rollback] restore XSYNC Index fail, replId={}", replId, rollbackError);
			}
			if (t instanceof IOException) {
				throw (IOException) t;
			}
			if (t instanceof RuntimeException) {
				throw (RuntimeException) t;
			}
			throw new XpipeRuntimeException("switchToPSync commit fail, replId=" + replId, t);
		}
	}

	@Override
	public void xsyncContinueFrom(String replId, long replOff, String masterUuid, GtidSet gtidCont, GtidSet gtidLost) throws IOException {
		checkNotReadOnly();
		makeSureOpen();

		getLogger().info("[xsyncContinueFrom] replId:{}, replOff:{}, masterUuid:{}, gtidCont:{}", replId, replOff, masterUuid, gtidCont);
		ensureBaseDir();

		String cmdFilePrefix = "cmd_" + UUID.randomUUID() + "_";

		GtidSet gtidEmpty = new GtidSet(GtidSet.EMPTY_GTIDSET);
		GtidSet gtidExecuted = gtidCont.subtract(gtidLost);
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared = metaStore.prepareXsyncContinueFrom(
				replId, replOff + 1, backlogEndOffset(), masterUuid, gtidLost, gtidExecuted, cmdFilePrefix);
		CommandStore newCmdStore = commitContinueNewCmdThenMeta(replId, -1L, true, gtidEmpty, prepared.getKey(), prepared.getValue());
		setCmdStoreIfOpen(newCmdStore);
	}

	@Override
	public void switchToXSync(String replId, long replOff, String masterUuid, GtidSet gtidCont, GtidSet gtidLost) throws IOException {
		checkNotReadOnly();
		makeSureOpen();
		getLogger().info("[switchToXSync] replId:{}, replOff:{}, masterUuid:{}, gtidCont:{}, gtidLost:{}",
				replId, replOff, masterUuid, gtidCont, gtidLost);

		// T-H2.B1: prepare → Cmd switchToXSync (Index) → saveMeta(CAS); meta fail → roll Index back to PSYNC
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared = metaStore.prepareSwitchToXsync(
				replId, replOff + 1, backlogEndOffset(), masterUuid, gtidCont, gtidLost);
		boolean cmdSwitched = false;
		try {
			cmdStore.switchToXSync(new GtidSet(GtidSet.EMPTY_GTIDSET));
			cmdSwitched = true;
			if (!metaStore.saveMeta(prepared.getKey(), prepared.getValue())) {
				throw new IOException("switchToXSync meta CAS fail, concurrent meta update, replId=" + replId);
			}
		} catch (Throwable t) {
			if (cmdSwitched) {
				try {
					// close newly opened Index / restore buildIndex=false (PSYNC); rolled segment kept
					cmdStore.switchToPsync(prepared.getKey().getCurReplStage().getReplId(), replOff);
				} catch (Throwable rollbackError) {
					getLogger().warn("[switchToXSync][rollback] restore PSYNC Index fail, replId={}", replId, rollbackError);
				}
			}
			if (t instanceof IOException) {
				throw (IOException) t;
			}
			if (t instanceof RuntimeException) {
				throw (RuntimeException) t;
			}
			throw new XpipeRuntimeException("switchToXSync commit fail, replId=" + replId, t);
		}
	}

	@Override
	public boolean xsyncContinue(String replId, long replOff, String masterUuid, GtidSet gtidCont) throws IOException {
		getLogger().info("[xsyncContinue] replId:{}, replOff:{}, masterUuid:{}, gtidCont:{}", replId, replOff, masterUuid, gtidCont);
		// T-H3.CP3: rebind before getIndexGtidSet — unbound writers would read empty tip header
		cmdStore.rebindIndexWritersIfUnbound();
		return metaStore.xsyncContinue(replId,replOff+1, backlogEndOffset(),masterUuid,gtidCont,cmdStore.getIndexGtidSet());
	}

	@Override
	public Pair<GtidSet, GtidSet> getGtidSet() {
		Triple<GtidSet, GtidSet, GtidSet> gtidSets = getBeginGtidSetAndFixedAndLost();
		GtidSet beginGtidSet = gtidSets.getFirst();
		GtidSet fixedGtidSet = gtidSets.getMiddle();
		GtidSet lostGtidSet = gtidSets.getLast();
		GtidSet executedGtidSet = beginGtidSet.union(fixedGtidSet);
		if (null != cmdStore) {
			executedGtidSet = executedGtidSet.union(cmdStore.getIndexGtidSet());
		}
		return Pair.of(executedGtidSet, lostGtidSet);
	}

	private Triple<GtidSet, GtidSet, GtidSet> getBeginGtidSetAndFixedAndLost() {
		GtidSet beginGtidSet, fixedGtidSet, lostGtidSet;
		if (metaStore.getCurrentReplStage() != null &&
				metaStore.getCurrentReplStage().getProto() == ReplStage.ReplProto.XSYNC) {
			beginGtidSet = metaStore.getCurrentReplStage().getBeginGtidset();
			lostGtidSet = metaStore.getCurrentReplStage().getGtidLost();
			fixedGtidSet = metaStore.getCurrentReplStage().getFixedGtidset();
		} else if (metaStore.getPreReplStage() != null &&
				metaStore.getPreReplStage().getProto() == ReplStage.ReplProto.XSYNC) {
			beginGtidSet = metaStore.getPreReplStage().getBeginGtidset();
			lostGtidSet = metaStore.getPreReplStage().getGtidLost();
			fixedGtidSet = metaStore.getPreReplStage().getFixedGtidset();
		} else {
			beginGtidSet = new GtidSet(GtidSet.EMPTY_GTIDSET);
			lostGtidSet = new GtidSet(GtidSet.EMPTY_GTIDSET);
			fixedGtidSet = new GtidSet(GtidSet.EMPTY_GTIDSET);
		}
		return new Triple<>(beginGtidSet, fixedGtidSet, lostGtidSet);
	}

	protected EofType initRdbEofType(ReplicationStoreMeta meta) {

		// must has length field
		getLogger().info("[initRdbEofType][leneof]{}", meta);
		return new LenEofType(meta.getRdbFileSize());
	}

	protected EofType initRordbEofType(ReplicationStoreMeta meta) {

		// must has length field
		getLogger().info("[initRordbEofType][leneof]{}", meta);
		return new LenEofType(meta.getRordbFileSize());
	}

	private void removeUnusedRdbFiles() {
		long minTimeToGc = config.getReplicationStoreMinTimeMilliToGcAfterCreate();
		for (String rdbFileName : rdbFilesOnFS()) {
			File rdbFile = new File(baseDir, rdbFileName);
			if (isRdbFileInUse(rdbFile)) continue;

			String path = rdbFile.getAbsolutePath();
			try {
				long lastModified = AsyncFileSystemHelper.await(() -> asyncFileSystem.lastModified(path),
						"lastModified unused rdb " + rdbFile);
				if (System.currentTimeMillis() - lastModified <= minTimeToGc) {
					getLogger().info("[removeUnusedRdbFile][modified too recently, skip] {}, {}", rdbFile, lastModified);
					continue;
				}
				if (isRdbFileInUse(rdbFile)) continue;
				getLogger().info("[removeUnusedRdbFile] {}", rdbFile);
				AsyncFileSystemHelper.await(() -> asyncFileSystem.delete(path), "delete unused rdb " + rdbFile);
			} catch (IOException e) {
				getLogger().error("[removeUnusedRdbFile][{}]", rdbFile, e);
			}
		}
	}

	private boolean isRdbFileInUse(File rdbFile) {
		if (sameRdbFile(rdbStoreRef.get(), rdbFile)) return true;
		if (sameRdbFile(rordbStoreRef.get(), rdbFile)) return true;
		if (sameRdbFile(dumpingRdbRef.get(), rdbFile)) return true;
		for (RdbStore previous : previousRdbStores.keySet()) {
			if (previous.sameRdbFile(rdbFile)) return true;
		}
		return false;
	}

	private static boolean sameRdbFile(RdbStore rdbStore, File rdbFile) {
		return rdbStore != null && rdbStore.sameRdbFile(rdbFile);
	}

	protected <T extends RdbStore> T startDumpingRdb(T dumpedRdbStore) {
		RdbStore replaced = dumpingRdbRef.getAndSet(dumpedRdbStore);
		if (replaced != null) {
			getLogger().info("[startDumpingRdb][replace, to previous] {}", replaced);
			previousRdbStores.put(replaced, Boolean.TRUE);
		}
		return dumpedRdbStore;
	}

	/** A cancelled dumper may discard its rdb before its event loop adopts it. */
	private void checkNotDiscarded(RdbStore rdbStore) {
		if (previousRdbStores.containsKey(rdbStore)) {
			throw new IllegalStateException("dumped rdb already discarded: " + rdbStore);
		}
	}

	private void adoptRdb(AtomicReference<RdbStore> storeRef, RdbStore rdbStore) {
		RdbStore oldRdbStore = storeRef.getAndSet(rdbStore);
		dumpingRdbRef.compareAndSet(rdbStore, null);
		if (null != oldRdbStore) previousRdbStores.put(oldRdbStore, Boolean.TRUE);
	}

	/** A dump is adopted at aux end, so a failed one may already be the current rdb. */
	public void discardDumpedRdb(RdbStore dumpedRdbStore) {
		if (dumpedRdbStore == null) {
			return;
		}
		synchronized (lock) {
			if (dumpingRdbRef.compareAndSet(dumpedRdbStore, null)) {
				getLogger().info("[discardDumpedRdb][dumping, to previous] {}", dumpedRdbStore);
				previousRdbStores.put(dumpedRdbStore, Boolean.TRUE);
				return;
			}
			AtomicReference<RdbStore> storeRef = dumpedRdbStore == rdbStoreRef.get() ? rdbStoreRef
					: dumpedRdbStore == rordbStoreRef.get() ? rordbStoreRef : null;
			if (storeRef == null) {
				getLogger().info("[discardDumpedRdb][not held, skip] {}", dumpedRdbStore);
				return;
			}
			try {
				metaStore.releaseRdbFile(dumpedRdbStore.getRdbFileName());
			} catch (Throwable th) {
				getLogger().warn("[discardDumpedRdb][release meta fail, keep current] {} cause: {}", dumpedRdbStore,
						ExceptionUtils.getTypeAndMessage(th));
				return;
			}
			storeRef.compareAndSet(dumpedRdbStore, null);
			getLogger().info("[discardDumpedRdb][current, released to previous] {}", dumpedRdbStore);
			previousRdbStores.put(dumpedRdbStore, Boolean.TRUE);
		}
	}

	@Override
	public RdbStore prepareRdb(String replId, long rdbOffset, EofType eofType, ReplStage.ReplProto replProto,
							   GtidSet gtidLost, String masterUuid) throws IOException {
		checkNotReadOnly();
		throw new UnsupportedOperationException();
	}

	@Override
	public RdbStore prepareRdb(String replId, long rdbOffset, EofType eofType) throws IOException {
		checkNotReadOnly();
		makeSureOpen();
		ensureBaseDir();

		getLogger().info("[makeRdb] replId:{}, rdbOffset:{}, eof:{}", replId, rdbOffset, eofType);
		String rdbFile = newRdbFileName();
		return createRdbStore(new File(baseDir, rdbFile), replId, rdbOffset, eofType);
	}

	public void confirmRdb(RdbStore rdbStore) throws IOException {
		checkNotReadOnly();
		makeSureOpen();

		getLogger().info("[confirmRdb] type:{}, replId:{}, rdbOffset:{}, eof:{}",
				rdbStore.getRdbType(), rdbStore.getReplId(), rdbStore.getRdbOffset(), rdbStore.getEofType());
		AtomicReference<RdbStore> storeRef = RdbStore.Type.NORMAL.equals(rdbStore.getRdbType()) ? rdbStoreRef : rordbStoreRef;

		String cmdFilePrefix = "cmd_" + UUID.randomUUID().toString() + "_";
		// T-H2.A1: prepare meta → createCmd(+switch) → saveMeta(CAS) → storeRef
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared = metaStore.prepareRdbConfirm(
				rdbStore.getReplId(), rdbStore.getRdbOffset() + 1, rdbStore.getGtidSet(),
				rdbStore.getRdbFile().getName(), rdbStore.getRdbType(), rdbStore.getEofType(), cmdFilePrefix);
		CommandStore newCmdStore = commitNewCmdThenMeta(rdbStore, storeRef, prepared.getKey(), prepared.getValue());
		setCmdStoreIfOpen(newCmdStore);
	}

	public void confirmRdbGapAllowed(RdbStore rdbStore) throws IOException {
		checkNotReadOnly();
		makeSureOpen();

		getLogger().info("[confirmRdbGapAllowed] type:{}, replId:{}, rdbOffset:{}, eof:{}, repl-proto:{}, gtid-executed:{} gtid-lost:{}",
				rdbStore.getRdbType(), rdbStore.getReplId(), rdbStore.getRdbOffset(), rdbStore.getEofType(),
				rdbStore.getReplProto(), rdbStore.getGtidSet(), rdbStore.getGtidLost());
		AtomicReference<RdbStore> storeRef = RdbStore.Type.NORMAL.equals(rdbStore.getRdbType()) ? rdbStoreRef : rordbStoreRef;

		String cmdFilePrefix = "cmd_" + UUID.randomUUID().toString() + "_";

		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared;
		long rdbNextByte = backlogEndOffset();
		if (rdbStore.getReplProto() == ReplStage.ReplProto.XSYNC) {
			prepared = metaStore.prepareRdbConfirmXsync(rdbStore.getReplId(), rdbStore.getRdbOffset() + 1, rdbNextByte,
					rdbStore.getMasterUuid(), new GtidSet(rdbStore.getGtidLost()), new GtidSet(rdbStore.getGtidSet()),
					rdbStore.getRdbFile().getName(), rdbStore.getRdbType(), rdbStore.getEofType(), cmdFilePrefix);
		} else {
			prepared = metaStore.prepareRdbConfirmPsync(rdbStore.getReplId(), rdbStore.getRdbOffset() + 1, rdbNextByte,
					rdbStore.getRdbFile().getName(), rdbStore.getRdbType(), rdbStore.getEofType(), cmdFilePrefix);
		}
		rdbStore.setContiguousBacklogOffset(rdbNextByte);

		// T-H2.A1: prepare meta → createCmd(+switch) → saveMeta(CAS) → storeRef
		CommandStore newCmdStore = commitNewCmdThenMeta(rdbStore, storeRef, prepared.getKey(), prepared.getValue());
		setCmdStoreIfOpen(newCmdStore);
	}

	/**
	 * H2.A1: create CmdStore first, then CAS-persist meta, then publish RDB ref.
	 * On any failure: close the new cmd (do not assign {@link #cmdStore}), do not leave storeRef mounted;
	 * if meta was already saved, CAS-rewrite the previous meta.
	 */
	private CommandStore commitNewCmdThenMeta(RdbStore rdbStore, AtomicReference<RdbStore> storeRef,
										 ReplicationStoreMeta expectedOld, ReplicationStoreMeta newMeta) throws IOException {
		String replId = rdbStore.getReplId();
		CommandStore newCmdStore = null;
		boolean metaSaved = false;
		try {
			newCmdStore = openCommandStore(baseDir, newMeta, cmdFileSize, config, cmdReaderWriterFactory, keeperMonitor,
					metaStore.generateGtidCmdFilter());
			if (rdbStore.getReplProto() == ReplStage.ReplProto.XSYNC) {
				newCmdStore.switchToXSync(new GtidSet(GtidSet.EMPTY_GTIDSET));
			} else {
				newCmdStore.switchToPsync(rdbStore.getReplId(), rdbStore.getRdbOffset());
			}

			if (!metaStore.saveMeta(expectedOld, newMeta)) {
				throw new IOException("confirmRdb meta CAS fail, concurrent meta update, replId=" + replId);
			}
			metaSaved = true;

			rdbStore.addListener(createRdbStoreListener(rdbStore));
			storeRef.set(rdbStore);
			return newCmdStore;
		} catch (Throwable t) {
			if (newCmdStore != null) {
				try {
					newCmdStore.close();
				} catch (Throwable closeError) {
					getLogger().warn("[confirmRdb][rollback] close new cmdStore fail, replId={}", replId, closeError);
				}
			}
			if (metaSaved) {
				try {
					if (!metaStore.saveMeta(newMeta, expectedOld)) {
						getLogger().error("[confirmRdb][rollback] rewrite old meta CAS fail, replId={}, expectedOld={}, current={}",
								replId, expectedOld, metaStore.dupReplicationStoreMeta());
					}
				} catch (Throwable rewriteError) {
					getLogger().error("[confirmRdb][rollback] rewrite old meta fail, replId={}, oldMeta={}",
							replId, expectedOld, rewriteError);
				}
			}
			if (t instanceof IOException) {
				throw (IOException) t;
			}
			if (t instanceof RuntimeException) {
				throw (RuntimeException) t;
			}
			throw new XpipeRuntimeException("confirmRdb commit fail, replId=" + replId, t);
		}
	}

	private void setCmdStoreIfOpen(CommandStore newCmdStore) {
		synchronized (lock) {
			if (isClosed()) {
				try {
					newCmdStore.close();
				} catch (Throwable closeError) {
					getLogger().warn("[setCmdStoreIfOpen][rollback] close new cmdStore fail", closeError);
				}
				makeSureOpen();
			} else {
				this.cmdStore = newCmdStore;
			}
		}
	}

	/**
	 * H2.A2/A3: create CmdStore (+ protocol switch) first, then CAS-persist meta; no RDB storeRef.
	 * On failure: close the new cmd only — leave {@link #cmdStore} at the pre-call reference;
	 * if meta was already saved, CAS-rewrite the previous meta.
	 *
	 * @return the new CommandStore after successful meta CAS (caller assigns {@link #cmdStore})
	 */
	private CommandStore commitContinueNewCmdThenMeta(String replId, long psyncOffset, boolean xsync, GtidSet xsyncGtid,
													  ReplicationStoreMeta expectedOld, ReplicationStoreMeta newMeta) throws IOException {
		CommandStore newCmdStore = null;
		boolean metaSaved = false;
		String op = xsync ? "xsyncContinueFrom" : "continueFrom";
		try {
			newCmdStore = openCommandStore(baseDir, newMeta, cmdFileSize, config, cmdReaderWriterFactory, keeperMonitor,
					metaStore.generateGtidCmdFilter());
			if (xsync) {
				newCmdStore.switchToXSync(xsyncGtid);
			} else {
				newCmdStore.switchToPsync(replId, psyncOffset);
			}

			if (!metaStore.saveMeta(expectedOld, newMeta)) {
				throw new IOException(op + " meta CAS fail, concurrent meta update, replId=" + replId);
			}
			metaSaved = true;

			CommandStore committed = newCmdStore;
			newCmdStore = null;
			return committed;
		} catch (Throwable t) {
			if (newCmdStore != null) {
				try {
					newCmdStore.close();
				} catch (Throwable closeError) {
					getLogger().warn("[{}][rollback] close new cmdStore fail, replId={}", op, replId, closeError);
				}
			}
			if (metaSaved) {
				try {
					if (!metaStore.saveMeta(newMeta, expectedOld)) {
						getLogger().error("[{}][rollback] rewrite old meta CAS fail, replId={}, expectedOld={}, current={}",
								op, replId, expectedOld, metaStore.dupReplicationStoreMeta());
					}
				} catch (Throwable rewriteError) {
					getLogger().error("[{}][rollback] rewrite old meta fail, replId={}, oldMeta={}",
							op, replId, expectedOld, rewriteError);
				}
			}
			if (t instanceof IOException) {
				throw (IOException) t;
			}
			if (t instanceof RuntimeException) {
				throw (RuntimeException) t;
			}
			throw new XpipeRuntimeException(op + " commit fail, replId=" + replId, t);
		}
	}

	@Override
	public UPDATE_RDB_RESULT checkReplIdAndUpdateRdbGapAllowed(RdbStore rdbStore) throws IOException {
		makeSureOpen();

		synchronized (lock) {
			rdbUpdateCount.incrementAndGet();
			checkNotDiscarded(rdbStore);

			File dumpedRdbFile = rdbStore.getRdbFile();
			if (!baseDir.equals(dumpedRdbFile.getParentFile())) {
				throw new IllegalStateException("update rdb error, filePath:" + dumpedRdbFile.getAbsolutePath()
						+ ", baseDir:" + baseDir.getAbsolutePath());
			}

			ReplStage.ReplProto replProto = rdbStore.getReplProto();
			EofType eofType = rdbStore.getEofType();
			long rdbOffset = rdbStore.rdbOffset();
			RdbStore.Type rdbType = rdbStore.getRdbType();
			String rdbReplId = rdbStore.getReplId();
			AtomicReference<RdbStore> storeRef = RdbStore.Type.NORMAL.equals(rdbType) ? rdbStoreRef : rordbStoreRef;

			UPDATE_RDB_RESULT result;
			long rdbContBacklogOffset;
			long backlogEnd = backlogEndOffset();
			if (replProto == ReplStage.ReplProto.PSYNC) {
				result = metaStore.checkReplIdAndUpdateRdbInfoPsync(dumpedRdbFile.getName(),
						rdbType, eofType, rdbOffset, rdbReplId, backlogBeginOffset(), backlogEnd);
				Long rdbContBacklogOffsetTmp = getMetaStore().replOffsetToBacklogOffset(rdbOffset);
				rdbContBacklogOffset = rdbContBacklogOffsetTmp == null ? 0 : rdbContBacklogOffsetTmp;
			} else {
				String gtidExecutedRepr = rdbStore.getGtidSet();
				String gtidLostRepr = rdbStore.getGtidLost();

				GtidSet rdbGtidExecuted = new GtidSet(gtidExecutedRepr);
				GtidSet rdbGtidLost = new GtidSet(gtidLostRepr);
				GtidSet rdbGtidSet = rdbGtidExecuted.union(rdbGtidLost);

				XSyncContinue cont;
				try {
					cont = locateContinueGtidSetWithFallbackToEnd(rdbGtidSet);
				} catch (Exception e) {
					throw new KeeperReplicationStoreRuntimeException(e.toString());
				}

				rdbContBacklogOffset = cont.getBacklogOffset();
				if (rdbContBacklogOffset < 0) {
					// repl proto will be checked before backlogOffset, so we can assume that repl proto is XSYNC.
					logger.info("[checkReplIdAndUpdateRdbGapAllowed] adjust rdbContinuouseBacklogOffset from {} to {}",
							rdbContBacklogOffset, backlogEnd);
					rdbContBacklogOffset = backlogEnd;
				}
				result = metaStore.checkReplIdAndUpdateRdbInfoXsync(dumpedRdbFile.getName(),
						rdbType, eofType, rdbOffset, rdbReplId, rdbStore.getMasterUuid(), rdbGtidExecuted, rdbGtidLost,
						backlogBeginOffset(), backlogEnd, rdbContBacklogOffset, cont.getContinueGtidSet());
			}
			if (result != UPDATE_RDB_RESULT.OK) return result;
			rdbStore.setContiguousBacklogOffset(rdbContBacklogOffset);

			rdbStore.addListener(createRdbStoreListener(rdbStore));

			// T-H2.D1: meta persisted first (disk-first via T-H2.0); only after that do we switch storeRef.
			// meta write failure throws above → storeRef keeps the old RDB. The steps between the meta save
			// and storeRef.set are non-throwing (in-memory setter/listener/atomic set), so meta-success ⟺ ref-switched.
			getLogger().info("[checkReplIdAndUpdateRdbGapAllowed] new file:{}, type:{} eofType:{}, rdbOffset:{}", dumpedRdbFile, rdbType, eofType, rdbOffset);
			adoptRdb(storeRef, rdbStore);
			return UPDATE_RDB_RESULT.OK;
		}
	}

	@Override
	public void checkReplIdAndUpdateRdb(RdbStore rdbStore) throws IOException {
		makeSureOpen();

		synchronized (lock) {
			rdbUpdateCount.incrementAndGet();
			checkNotDiscarded(rdbStore);

			File dumpedRdbFile = rdbStore.getRdbFile();
			if (!baseDir.equals(dumpedRdbFile.getParentFile())) {
				throw new IllegalStateException("update rdb error, filePath:" + dumpedRdbFile.getAbsolutePath()
						+ ", baseDir:" + baseDir.getAbsolutePath());
			}
			EofType eofType = rdbStore.getEofType();
			long rdbOffset = rdbStore.rdbOffset();
			RdbStore.Type rdbType = rdbStore.getRdbType();
			String gtidSet = rdbStore.getGtidSet();
			AtomicReference<RdbStore> storeRef = RdbStore.Type.NORMAL.equals(rdbType) ? rdbStoreRef : rordbStoreRef;

			@SuppressWarnings("unused")
			ReplicationStoreMeta metaDup = metaStore.checkReplIdAndUpdateRdbInfo(dumpedRdbFile.getName(),
					rdbType, eofType, rdbOffset, gtidSet, rdbStore.getReplId());

			rdbStore.addListener(createRdbStoreListener(rdbStore));

			// T-H2.D1: meta persisted first (disk-first via T-H2.0); only after that do we switch storeRef.
			// meta write failure throws above → storeRef keeps the old RDB.
			getLogger().info("[checkReplIdAndUpdateRdb] new file:{}, type:{} eofType:{}, rdbOffset:{}", dumpedRdbFile, rdbType, eofType, rdbOffset);
			adoptRdb(storeRef, rdbStore);
		}
	}

	@Override
	public void continueFromOffset(String replId, long continueOffset) throws IOException{
		checkNotReadOnly();
		makeSureOpen();

		getLogger().info("[continueFromOffset] {}:{}", replId, continueOffset);
		ensureBaseDir();

		String cmdFilePrefix = "cmd_" + UUID.randomUUID().toString() + "_";
		// T-H2.A2: prepare → createCmd(+switchToPsync) → saveMeta(CAS); no RDB storeRef
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared =
				metaStore.prepareContinueFromOffset(replId, continueOffset, cmdFilePrefix);
		CommandStore newCmdStore = commitContinueNewCmdThenMeta(replId, continueOffset, false, null,
				prepared.getKey(), prepared.getValue());
		setCmdStoreIfOpen(newCmdStore);
	}

	@Override
	public void psyncContinueFrom(String replId, long replOff) throws IOException{
		checkNotReadOnly();
		makeSureOpen();

		getLogger().info("[psyncContinueFrom] {}:{}", replId, replOff);
		ensureBaseDir();

		String cmdFilePrefix = "cmd_" + UUID.randomUUID().toString() + "_";
		// T-H2.A2: prepare → createCmd(+switchToPsync) → saveMeta(CAS); no RDB storeRef
		Pair<ReplicationStoreMeta, ReplicationStoreMeta> prepared =
				metaStore.preparePsyncContinueFrom(replId, replOff, backlogEndOffset(), cmdFilePrefix);
		CommandStore newCmdStore = commitContinueNewCmdThenMeta(replId, replOff, false, null,
				prepared.getKey(), prepared.getValue());
		setCmdStoreIfOpen(newCmdStore);
	}

	protected MetaStore createMetaStore(File baseDir, String keeperRunid) throws IOException {
		DefaultMetaStore store = new DefaultMetaStore(baseDir, keeperRunid, asyncFileSystem, fileSystemReplId, readOnly);
		try {
			store.initialize();
		} catch (Throwable t) {
			closeAfterInitFail(store, "createMetaStore");
			throw wrapInitFail(t, "metaStore init fail");
		}
		return store;
	}

	protected void initializeCommandStore(CommandStore cmdStore) throws IOException {
		try {
			cmdStore.initialize();
		} catch (Throwable t) {
			logger.info("[createCommandStore] init fail", t);
			closeAfterInitFail(cmdStore, "createCommandStore");
			if (t instanceof Error) {
				throw (Error) t;
			}
			throw new XpipeRuntimeException("cmdStore init fail", t);
		}
	}

	protected void initializeRdbStore(DefaultRdbStore rdbStore) throws IOException {
		try {
			rdbStore.initialize();
		} catch (Throwable t) {
			closeAfterInitFail(rdbStore, "createRdbStore");
			throw wrapInitFail(t, "rdbStore init fail");
		}
	}

	private void closeCreatedStoresOnConstructFail() {
		closeAfterInitFail(cmdStore, "construct cmd");
		closeAfterInitFail(rdbStoreRef.get(), "construct rdb");
		closeAfterInitFail(rordbStoreRef.get(), "construct rordb");
		closeAfterInitFail(metaStore, "construct meta");
	}

	protected void closeAfterInitFail(Closeable closeable, String op) {
		if (closeable == null) {
			return;
		}
		try {
			closeable.close();
		} catch (Throwable t) {
			logger.warn("[{}] close after init fail", op, t);
		}
	}

	protected static IOException wrapInitFail(Throwable t, String wrapMessage) {
		if (t instanceof IOException) {
			return (IOException) t;
		}
		if (t instanceof RuntimeException) {
			throw (RuntimeException) t;
		}
		if (t instanceof Error) {
			throw (Error) t;
		}
		return new IOException(wrapMessage, t);
	}

	protected long resolveCmdStoreStartOffset(ReplicationStoreMeta replMeta) {
		ReplStage stage = replMeta != null ? replMeta.getCurReplStage() : null;
		if (stage != null && stage.getProto() == ReplStage.ReplProto.XSYNC) {
			return stage.getBegOffsetBacklog();
		}
		return 0L;
	}

	private CommandStore openCommandStore(File baseDir, ReplicationStoreMeta replMeta, int cmdFileSize,
												KeeperConfig config, CommandReaderWriterFactory cmdReaderWriterFactory,
												KeeperMonitor keeperMonitor, GtidCmdFilter gtidCmdFilter) throws IOException {
		if (readOnly) {
			return createReadOnlyCommandStore(replMeta.getCmdFilePrefix());
		}
		return createCommandStore(baseDir, replMeta, cmdFileSize, config, cmdReaderWriterFactory, keeperMonitor, gtidCmdFilter);
	}

	private ReadOnlyCommandStore createReadOnlyCommandStore(String cmdFilePrefix) throws IOException {
		ReadOnlyCommandStore readOnlyStore = new ReadOnlyCommandStore(
				new File(baseDir, cmdFilePrefix), asyncFileSystem, fileSystemReplId);
		initializeCommandStore(readOnlyStore);
		return readOnlyStore;
	}

	protected CommandStore createCommandStore(File baseDir, ReplicationStoreMeta replMeta, int cmdFileSize,
											  KeeperConfig config, CommandReaderWriterFactory cmdReaderWriterFactory,
											  KeeperMonitor keeperMonitor, GtidCmdFilter gtidCmdFilter) throws IOException {
		DefaultCommandStore cmdStore = new DefaultCommandStore(this.ckStore, this.masterEventLoopGroup ,config, new File(baseDir, replMeta.getCmdFilePrefix()), cmdFileSize,
				config::getRecordWrongStream,
				config::getReplicationStoreCommandFileKeepTimeSeconds,
				config.getReplicationStoreMinTimeMilliToGcAfterCreate(),
				config::getReplicationStoreCommandFileNumToKeep,
				config.getCommandReaderFlyingThreshold(),
				this::isCmdNotifyCoalescingEnabled,
				cmdReaderWriterFactory, keeperMonitor, this.redisOpParser, gtidCmdFilter, true,
				resolveCmdStoreStartOffset(replMeta), asyncFileSystem, config::getAsyncWriteMaxBytes, fileSystemReplId
		);
		cmdStore.attachRateLimiter(syncRateManager.generatePsyncRateLimiter());
		initializeCommandStore(cmdStore);
		return cmdStore;
	}

	protected boolean isCmdNotifyCoalescingEnabled() {
		return keeperMonitor.getMasterStats().currentMasterType().equals(SERVER_TYPE.REDIS)
				&& config.isCommandOffsetNotifyCoalescingEnabled();
	}

	//TODO remove rdbOffset
	protected RdbStore createRdbStore(File rdb, String replId, long rdbOffset, EofType eofType) throws IOException {
		DefaultRdbStore rdbStore = new DefaultRdbStore(rdb, replId, rdbOffset, eofType, asyncFileSystem, asyncWriteMaxBytes, fileSystemReplId);
		initializeRdbStore(rdbStore);
		rdbStore.attachRateLimiter(syncRateManager.generateFsyncRateLimiter());
		return rdbStore;
	}

	protected RdbStore createRdbStore(File rdb, String replId, long rdbOffset, EofType eofType, ReplStage.ReplProto replProto,
									  GtidSet gtidLost, String masterUuid) throws IOException {
		throw new UnsupportedOperationException();
	}

	protected RdbStoreListener createRdbStoreListener(RdbStore rdbStore) {
		return new ReplicationStoreRdbFileListener(rdbStore);
	}

	@Override
	public DumpedRdbStore prepareNewRdb() throws IOException {
		makeSureOpen();

		DefaultDumpedRdbStore rdbStore = new DefaultDumpedRdbStore(new File(baseDir, newRdbFileName()), asyncFileSystem, asyncWriteMaxBytes, fileSystemReplId);
		synchronized (lock) {
			initializeRdbStore(rdbStore);
			rdbStore.attachRateLimiter(syncRateManager.generateFsyncRateLimiter());
			return startDumpingRdb(rdbStore);
		}
	}

	public RdbStore getRdbStore() {
		return rdbStoreRef.get();
	}

	@Override
	public long getEndOffset() {
		if (metaStore == null || metaStore.beginOffset() == null || cmdStore == null) {
			// TODO
			return ReplicationStoreMeta.DEFAULT_END_OFFSET;
		} else {
			long beginOffset = metaStore.beginOffset();
			long totalLength = cmdStore.totalLength();

			getLogger().debug("[getEndOffset]B:{}, L:{}", beginOffset, totalLength);
			return beginOffset + totalLength - 1;
		}
	}

	protected long beginOffset() {
		return metaStore == null? ReplicationStoreMeta.DEFAULT_BEGIN_OFFSET : metaStore.beginOffset();
	}

	@Override
	public long firstAvailableOffset() {

		long beginOffset = metaStore.getCurrentReplStage().getBegOffsetRepl();

		long minCmdOffset = cmdStore == null ? 0 : cmdStore.lowestAvailableOffset();
		long firstAvailableOffset = minCmdOffset + beginOffset;

		return firstAvailableOffset;
	}

	@Override
	public long backlogBeginOffset() {
		makeSureOpen();
		if (null == cmdStore) return -1;
		else return cmdStore.lowestAvailableOffset();
	}

	@Override
	public long backlogEndOffset() {
		makeSureOpen();
		if (null == cmdStore) {
			return ReplicationStoreMeta.DEFAULT_END_OFFSET;
		}
		return cmdStore.totalLength();
	}

	@Override
	public void flushPendingData() throws IOException {
		makeSureOpen();
		if (cmdStore != null) {
			cmdStore.flushPendingData();
		}
	}

	@Override
	public MetaStore getMetaStore() {
		return metaStore;
	}

	@Override
	public void shiftReplicationId(String newReplId) throws IOException {

		getLogger().info("[shiftReplicationId]{}", newReplId);
		if(newReplId != null){
			this.metaStore.shiftReplicationId(newReplId, getEndOffset());
		}
	}

	@Override
	public long lastReplDataUpdatedAt() {
		if (null != cmdStore) {
			return cmdStore.getCommandsLastUpdatedAt();
		}

		RdbStore rdbStore = rdbStoreRef.get();
		if (null != rdbStore) {
			return rdbStore.getRdbFileLastModified();
		}

		RdbStore rordbStore = rordbStoreRef.get();
		if (null != rordbStore) {
			return rordbStore.getRdbFileLastModified();
		}

		return 0L;
	}

	private List<String> rdbFilesOnFS() {
		List<String> entries;
		try {
			entries = AsyncFileSystemHelper.awaitList(() -> asyncFileSystem.list(baseDir.getAbsolutePath()),
					"list rdb files in " + baseDir);
		} catch (IOException e) {
			getLogger().error("[rdbFilesOnFS][{}]", baseDir, e);
			return Collections.emptyList();
		}
		if (entries == null || entries.isEmpty()) {
			return Collections.emptyList();
		}
		List<String> rdbFiles = new ArrayList<>();
		for (String name : entries) {
			if (name != null && name.startsWith("rdb_")) {
				rdbFiles.add(name);
			}
		}
		return rdbFiles;
	}

	protected FullSyncContext lockAndCheckIfRordbFullSyncPossible() {
		synchronized (lock) {
			getLogger().info("[lockAndCheckIfRordbFullSyncPossible]");
			return lockAndCheckIfFullSyncPossible(rordbStoreRef.get());
		}
	}

	protected FullSyncContext lockAndCheckIfRdbFullSyncPossible() {
		synchronized (lock) {
			getLogger().info("[lockAndCheckIfRdbFullSyncPossible]");
			return lockAndCheckIfFullSyncPossible(rdbStoreRef.get());
		}
	}

	protected FullSyncContext lockAndCheckIfFullSyncPossible(RdbStore rdbStore) {
		if (rdbStore == null || !rdbStore.checkOk()) {
			getLogger().info("[lockAndCheckIfFullSyncPossible][false]{}", rdbStore);
			return new FullSyncContext(false, FULLSYNC_FAIL_CAUSE.RDB_NOT_OK);
		}

		rdbStore.incrementRefCount();
		ReplStage beginStage = metaStore.getPreReplStage();
		if (null == beginStage) beginStage = metaStore.getCurrentReplStage();
		long rdbNextByte = rdbStore.getContiguousBacklogOffset();
		long minOffset = backlogBeginOffset();
		long maxOffset = backlogEndOffset();

		ReplStage rdbReplStage, curReplStage = metaStore.getCurrentReplStage(), preReplStage = metaStore.getPreReplStage();
		if (rdbNextByte >= curReplStage.getBegOffsetBacklog()) {
			rdbReplStage = curReplStage;
		} else if (preReplStage != null && rdbNextByte >= preReplStage.getBegOffsetBacklog()) {
			rdbReplStage = preReplStage;
		} else {
			rdbReplStage = null;
		}


		/**
		 * rdb and cmd is continuous AND not so much cmd after rdb
		 */
		long cmdAfterRdbThreshold = config.getReplicationStoreMaxCommandsToTransferBeforeCreateRdb();
		FullSyncContext context;
		if (minOffset > rdbNextByte) {
			getLogger().info("minOffset > rdbNextByte");
			getLogger().info("[isFullSyncPossible][false][miss cmd after rdb] {} > {}", minOffset, rdbNextByte);
			context = new FullSyncContext(false, FULLSYNC_FAIL_CAUSE.MISS_CMD_AFTER_RDB);
		} else if (maxOffset - rdbNextByte > cmdAfterRdbThreshold) {
			getLogger().info("maxOffset - rdbNextByte > cmdAfterRdbThreshold");
			getLogger().info("[isFullSyncPossible][false][too much cmd after rdb] {} - {} > {}",
					maxOffset, rdbNextByte, cmdAfterRdbThreshold);
			context = new FullSyncContext(false, FULLSYNC_FAIL_CAUSE.TOO_MUCH_CMD_AFTER_RDB);
		} else if (beginStage.getBegOffsetBacklog() > rdbNextByte) {
			getLogger().info("beginStage.begOffsetBacklog > rdbNextByte");
			getLogger().info("[isFullSyncPossible][false][rdb not continue with replStage] {} > {}", beginStage.getBeginGtidset(), rdbNextByte);
			context = new FullSyncContext(false, FULLSYNC_FAIL_CAUSE.MISS_REPL_STAGE);
		} else if (rdbReplStage == null || rdbStore.getReplProto() != rdbReplStage.getProto()){
			if (rdbReplStage == null) {
				getLogger().info("[isFullSyncPossible][false][rdbReplStage null]");
			} else {
				getLogger().info("[isFullSyncPossible][false][replProto not match], store {} != rdb {}", rdbStore.getReplProto(), rdbReplStage.getProto());
			}
			context = new FullSyncContext(false, FULLSYNC_FAIL_CAUSE.PROTO_NOT_MATCH);
		} else {
			getLogger().info("minOffset <= rdbNextByte && maxOffset - rdbNextByte < cmdAfterRdbThreshold");
			getLogger().info("[isFullSyncPossible][true] {} <= {} && {} - {} <= {}",
					minOffset, rdbNextByte, maxOffset, rdbNextByte, cmdAfterRdbThreshold);
			context = new FullSyncContext(true, rdbStore);
		}

		if (!context.isFullSyncPossible()) rdbStore.decrementRefCount();
		return context;
	}

	protected String newRdbFileName() {
		return "rdb_" + System.currentTimeMillis() + "_" + UUID.randomUUID().toString();
	}

	protected boolean rdbFileExists(File rdb) throws IOException {
		return AsyncFileSystemHelper.await(() -> asyncFileSystem.exists(rdb.getAbsolutePath()), "exists rdb " + rdb);
	}

	protected void ensureBaseDir() throws IOException {
		AsyncFileSystemHelper.mkdir(asyncFileSystem, baseDir.getAbsolutePath(), true, "mkdir " + baseDir);
	}

	@Override
	public FULLSYNC_FAIL_CAUSE fullSyncIfPossible(FullSyncListener fullSyncListener) throws IOException {
		return fullSyncIfPossible(fullSyncListener, false);
	}

	@Override
	public FULLSYNC_FAIL_CAUSE fullSyncIfPossible(FullSyncListener fullSyncListener, boolean tryRordb) throws IOException {
		makeSureOpen();

		if (fullSyncListener.supportProgress(BacklogOffsetReplicationProgress.class)
				|| fullSyncListener.supportProgress(OffsetReplicationProgress.class)) {
			return doFullSyncIfPossible(fullSyncListener, tryRordb);
		} else {
			return FULLSYNC_FAIL_CAUSE.FULLSYNC_PROGRESS_NOT_SUPPORTED;
		}
	}

	protected FULLSYNC_FAIL_CAUSE doFullSyncIfPossible(FullSyncListener fullSyncListener, boolean tryRordb) throws IOException {
		if (fullSyncListener.supportRdb(RdbStore.Type.RORDB)) {
			final FullSyncContext ctx = lockAndCheckIfRordbFullSyncPossible();
			if (ctx.isFullSyncPossible()) return tryDoFullSync(ctx, fullSyncListener);
			else if (tryRordb) return ctx.getCause();
		}

		final FullSyncContext ctx = lockAndCheckIfRdbFullSyncPossible();
		if (ctx.isFullSyncPossible()) {
			return tryDoFullSync(ctx, fullSyncListener);
		} else {
			return ctx.getCause();
		}
	}

	protected FULLSYNC_FAIL_CAUSE tryDoFullSync(FullSyncContext ctx, FullSyncListener fullSyncListener) throws IOException {
		RdbStore rdbStore = ctx.getRdbStore();
		if (null != cmdStore && !cmdStore.retainCommands(
				new DefaultCommandsGuarantee(fullSyncListener, rdbStore.getContiguousBacklogOffset(), commandsRetainTimeoutMilli))) {
			getLogger().info("[fullSyncToSlave][{}][cmd file deleted and terminate]{}", rdbStore.getRdbType().name(), fullSyncListener);
			rdbStore.decrementRefCount();
			return FULLSYNC_FAIL_CAUSE.MISS_CMD_AFTER_RDB;
		}

		try {
			getLogger().info("[fullSyncToSlave][{}][reuse current rdb to full sync]{}", rdbStore.getRdbType().name(), fullSyncListener);
			// after rdb send over, command will be sent automatically
			rdbStore.readRdbFile(fullSyncListener);
		} finally {
			rdbStore.decrementRefCount();
		}
		return null;
	}

	public void addCommandsListener(ReplicationProgress<?> progress, CommandsListener commandsListener) throws IOException {

		makeSureOpen();

		if (progress instanceof OffsetReplicationProgress) {
			long realOffset = ((OffsetReplicationProgress) progress).getProgress() - metaStore.beginOffset();
			cmdStore.addCommandsListener(new OffsetReplicationProgress(realOffset), commandsListener);
		} else {
			cmdStore.addCommandsListener(progress, commandsListener);
		}
	}

	@Override
	public List<BacklogOffsetReplicationProgress> locateCmdSegment(String uuid, long begGno, long endGno) throws IOException {
		return cmdStore.locateCmdSegment(uuid, begGno, endGno);
	}

	@Override
	public boolean retainCommands(CommandsGuarantee commandsGuarantee) {
		return cmdStore.retainCommands(commandsGuarantee);
	}

	@Override
	public GtidSet getEndGtidSet() {
		throw new UnsupportedOperationException();
	}

	@Override
	public boolean isFresh() {
		if (readOnly) {
			return metaStore == null || metaStore.getCurrentReplStage() == null || cmdStore == null;
		}
		return metaStore == null || metaStore.isFresh();
	}

	@Override
	public int appendCommands(ByteBuf byteBuf) throws IOException {
		checkNotReadOnly();
		makeSureOpen();
		KeeperPubSubParseHook hook = this.pubSubParseHook;
		ByteBuf snapshot = hook != null ? byteBuf.retainedDuplicate() : null;
		try {
			int wrote = cmdStore.appendCommands(byteBuf);
			if (hook != null && snapshot != null) {
				try {
					hook.onCommands(snapshot);
				} catch (Throwable th) {
					getLogger().warn("[appendCommands][pubsub parse]{}", this, th);
				}
			}
			return wrote;
		} finally {
			if (snapshot != null) {
				snapshot.release();
			}
		}
	}

	/**
	 * ACTIVE/BACKUP 写盘成功后的 PUBLISH 解析钩子。开关关闭时为 null，零额外开销。
	 */
	public void setPubSubParseHook(KeeperPubSubParseHook pubSubParseHook) {
		this.pubSubParseHook = pubSubParseHook;
	}

	@VisibleForTesting
	public KeeperPubSubParseHook getPubSubParseHook() {
		return pubSubParseHook;
	}

	@Override
	public boolean awaitCommandsOffset(long offset, int timeMilli) throws InterruptedException {
		return cmdStore.awaitCommandsOffset(offset, timeMilli);
	}

	public int getRdbUpdateCount() {
		return rdbUpdateCount.get();
	}

	public File getBaseDir() {
		return baseDir;
	}

	public CommandStore getCommandStore() {
		return cmdStore;
	}

	/** Read-only only: builds and publishes the cmd store while it is still null. Does FS IO. */
	public ReadOnlyCommandStore openReadOnlyCommandStore(String cmdFilePrefix) throws IOException {
		if (!readOnly) {
			throw new IllegalStateException("not a read only store: " + this);
		}
		makeSureOpen();
		if (cmdStore != null) {
			throw new IllegalStateException("cmd store already opened: " + this);
		}
		ReadOnlyCommandStore opened;
		synchronized (lock) {
			makeSureOpen();
			opened = createReadOnlyCommandStore(cmdFilePrefix);
			this.cmdStore = opened;
		}
		getLogger().info("[openReadOnlyCommandStore] prefix={}, {}", cmdFilePrefix, this);
		return opened;
	}

	@Override
	public boolean checkOk() {
		return !isClosed();
	}

	@Override
	public void flushMeta() {
		if (readOnly || isClosed()) {
			return;
		}
		MetaStore meta = metaStore;
		if (meta == null) {
			return;
		}
		String path = new File(baseDir, MetaStore.META_V2_FILE).getAbsolutePath();

		try {
			alignRdbFileSizeIfNeeded();
		} catch (Throwable th) {
			getLogger().warn("[flushMeta][alignRdbSize][fail] repl_id={} file={} cause: {}", fileSystemReplId,
					path, ExceptionUtils.getTypeAndMessage(th));
		}

		try {
			alignRordbFileSizeIfNeeded();
		} catch (Throwable th) {
			getLogger().warn("[flushMeta][alignRordbSize][fail] repl_id={} file={} cause: {}", fileSystemReplId,
					path, ExceptionUtils.getTypeAndMessage(th));
		}

		try {
			meta.flushMeta();
			getLogger().debug("[flushMeta][ok] repl_id={} path={}", fileSystemReplId, path);
		} catch (Throwable th) {
			getLogger().warn("[flushMeta][fail] repl_id={} path={} cause: {}", fileSystemReplId, path,
					ExceptionUtils.getTypeAndMessage(th));
		}
	}

	private void alignRdbFileSizeIfNeeded() throws IOException {
		RdbStore rdbStore = rdbStoreRef.get();
		if (rdbStore == null) {
			return;
		}
		String rdbFileName = rdbStore.getRdbFile().getName();
		ReplicationStoreMeta meta = metaStore.dupReplicationStoreMeta();
		if (meta == null || meta.getRdbFileSize() != UNKNOWN_RDB_FILE_SIZE || !rdbFileName.equals(meta.getRdbFile())) {
			return;
		}
		// keeper-tfs-m6 §11.6: checkOk() is also true while writing
		if (rdbStore.isWriting() || !rdbStore.checkOk()) {
			return;
		}
		long len = rdbStore.rdbFileLength();
		if (len <= 0) {
			return;
		}
		boolean written = metaStore.setRdbFileSizeIfMatch(rdbFileName, len);
		if (written) {
			getLogger().info("[flushMeta][alignRdbSize] repl_id={} file={} size={}", fileSystemReplId, rdbFileName, len);
		}
	}

	private void alignRordbFileSizeIfNeeded() throws IOException {
		RdbStore rordbStore = rordbStoreRef.get();
		if (rordbStore == null) {
			return;
		}
		String rordbFileName = rordbStore.getRdbFile().getName();
		ReplicationStoreMeta meta = metaStore.dupReplicationStoreMeta();
		if (meta == null || meta.getRordbFileSize() != UNKNOWN_RDB_FILE_SIZE
				|| !rordbFileName.equals(meta.getRordbFile())) {
			return;
		}
		if (rordbStore.isWriting() || !rordbStore.checkOk()) {
			return;
		}
		long len = rordbStore.rdbFileLength();
		if (len <= 0) {
			return;
		}
		boolean written = metaStore.setRordbFileSizeIfMatch(rordbFileName, len);
		if (written) {
			getLogger().info("[flushMeta][alignRordbSize] repl_id={} file={} size={}", fileSystemReplId, rordbFileName, len);
		}
	}

	@Override
	public String toString() {
		return String.format("ReplicationStore:%s", baseDir);
	}

	public class ReplicationStoreRdbFileListener implements RdbStoreListener {

		protected RdbStore rdbStore;

		public ReplicationStoreRdbFileListener(RdbStore rdbStore) {
			this.rdbStore = rdbStore;
		}

		@Override
		public void onEndRdb() {
			try {
				getLogger().info("[onEndRdb]{}, {}", rdbStore, DefaultReplicationStore.this);
				if(RdbStore.Type.NORMAL.equals(rdbStore.getRdbType())) {
					metaStore.setRdbFileSize(rdbStore.rdbFileLength());
				} else {
					metaStore.setRordbFileSize(rdbStore.rdbFileLength());
				}
			} catch (Exception e) {
				getLogger().error("[onEndRdb]", e);
			}
		}
	}

	/**
	 * keeper-tfs-m6 §3.1: closes every part even if an earlier one fails. Any failure is thrown (the first,
	 * with the rest suppressed); otherwise returns whether cmd and meta closed their write handles.
	 */
	@Override
	public boolean close(boolean ignoreCloseFail) throws IOException {
		synchronized (lock) {
			if (!cmpAndSetClosed()) {
				getLogger().warn("[close][already closed!]{}", this);
				return true;
			}
			getLogger().info("[close]{}", this);
			boolean allClosed = true;
			List<IOException> errors = new ArrayList<>();
				for (Pair<String, IOSupplier<Boolean>> part : partsInCloseOrder(ignoreCloseFail)) {
					try {
						allClosed &= part.getValue().get();
					} catch (Throwable t) {
						getLogger().error("[close][{}]{}", part.getKey(), this, t);
						errors.add(t instanceof IOException ? (IOException) t : new IOException("close " + part.getKey() + " failed", t));
					}
				}
				previousRdbStores.clear();
				dumpingRdbRef.set(null);
			if (!errors.isEmpty()) {
				IOException first = errors.getFirst();
				errors.subList(1, errors.size()).forEach(first::addSuppressed);
				throw first;
			}
			return allClosed;
		}
	}

	/** rdb handles are never reported (§3.1), so rdb parts always count as closed. */
	private List<Pair<String, IOSupplier<Boolean>>> partsInCloseOrder(boolean ignoreCloseFail) {
		List<Pair<String, IOSupplier<Boolean>>> parts = new ArrayList<>();
		addRdbPart(parts, "rdb", rdbStoreRef.get());
		addRdbPart(parts, "rordb", rordbStoreRef.get());
		for (RdbStore previous : previousRdbStores.keySet()) {
			addRdbPart(parts, "previousRdb", previous);
		}
		CommandStore cmd = cmdStore;
		if (cmd != null) {
			parts.add(Pair.from("cmdStore", () -> cmd.close(ignoreCloseFail)));
		}
		MetaStore meta = metaStore;
		if (meta != null) {
			parts.add(Pair.from("metaStore", () -> meta.close(ignoreCloseFail)));
		}
		return parts;
	}

	private static void addRdbPart(List<Pair<String, IOSupplier<Boolean>>> parts, String tag, RdbStore rdbStore) {
		if (rdbStore != null) {
			parts.add(Pair.from(tag, () -> {
				rdbStore.close();
				return true;
			}));
		}
	}

	@Override
	public void destroy() throws Exception {
		checkNotReadOnly();
		getLogger().info("[destroy]{}", this);
		if (cmdStore != null) {
			try {
				cmdStore.destroy();
			} catch (Exception e) {
				getLogger().error("[destroy][cmdStore]" + cmdStore, e);
			}
		}
		destroyActiveRdb(rdbStoreRef, "rdb");
		destroyActiveRdb(rordbStoreRef, "rordb");
		for (RdbStore rdbStore : previousRdbStores.keySet()) {
			try {
				rdbStore.destroy();
			} catch (Exception e) {
				getLogger().error("[destroy][previousRdb]" + rdbStore, e);
			}
		}
		if (metaStore != null) {
			try {
				metaStore.destroy();
			} catch (Exception e) {
				getLogger().error("[destroy][metaStore]" + metaStore, e);
			}
		}
		AsyncFileSystemHelper.await(() -> asyncFileSystem.rmdir(baseDir.getAbsolutePath(), true),
				"rmdir replication store " + baseDir);
	}

	private void destroyActiveRdb(AtomicReference<RdbStore> ref, String tag) {
		RdbStore rdbStore = ref.getAndSet(null);
		if (rdbStore == null) return;
		try {
			rdbStore.destroy();
		} catch (Exception e) {
			getLogger().error("[destroy][" + tag + "]" + rdbStore, e);
		}
	}

	public void releaseRdb() throws IOException {
		synchronized (lock) {
			tryReleaseRdb(rdbStoreRef);
			tryReleaseRdb(rordbStoreRef);
		}
	}

	private void tryReleaseRdb(AtomicReference<RdbStore> rdbStoreRef) throws IOException {
		RdbStore originRdbStore = rdbStoreRef.get();
		if (null != originRdbStore && !originRdbStore.isWriting()
				&& rdbStoreRef.compareAndSet(originRdbStore, null)) {
			getLogger().info("[releaseRdb] {}", originRdbStore);
			previousRdbStores.put(originRdbStore, Boolean.TRUE);
			metaStore.releaseRdbFile(originRdbStore.getRdbFileName());
		}
	}

	private void gcRdbIfNeeded(AtomicReference<RdbStore> rdbStoreRef) throws IOException {
		RdbStore originRdbStore = rdbStoreRef.get();
		ReplStage beginStage = metaStore.getPreReplStage();
		if (null == beginStage) beginStage = metaStore.getCurrentReplStage();

		if (null != originRdbStore && !originRdbStore.isWriting()
				&& (originRdbStore.getContiguousBacklogOffset() < backlogBeginOffset()
					|| originRdbStore.getContiguousBacklogOffset() < beginStage.getBegOffsetBacklog())
				&& rdbStoreRef.compareAndSet(originRdbStore, null)) {
			getLogger().info("[gc][release rdb for cmd not continue] {}", originRdbStore);
			previousRdbStores.put(originRdbStore, Boolean.TRUE);
			metaStore.releaseRdbFile(originRdbStore.getRdbFileName());
		}
	}

	@Override
	public boolean gc() throws IOException {
		checkNotReadOnly();
		synchronized (lock) {
			gcRdbIfNeeded(rdbStoreRef);
			gcRdbIfNeeded(rordbStoreRef);
		}

		// delete old rdb files
		for (RdbStore rdbStore : previousRdbStores.keySet()) {
			if (rdbStore.refCount() == 0) {
				try {
					rdbStore.destroy();
				} catch (Exception e) {
					getLogger().error("[gc]" + rdbStore, e);
				}
				previousRdbStores.remove(rdbStore);
			}
		}

		removeUnusedRdbFiles();

		// delete old command file
		if (cmdStore != null) {
			cmdStore.gc();
		}
		return true;
	}

	@Override
	public void resetStateForContinue() {
		cmdStore.resetStateForContinue();
	}

	protected Logger getLogger() {
		return logger;
	}

	@VisibleForTesting
	public void setCommandsRetainTimeoutMilli(IntSupplier timeoutMilli) {
		this.commandsRetainTimeoutMilli = timeoutMilli;
	}

}
