package com.ctrip.xpipe.redis.meta.server.meta;

import com.ctrip.xpipe.redis.core.entity.DcMeta;

/**
 * Pull DcMeta from console and apply it through the same compare/apply path as the periodic refresh, split in two
 * steps so one instance can pull once and hand the same DcMeta to its peers (one console build per dc).
 */
public interface DcMetaReloader {

    final class Pulled {
        private final DcMeta dcMeta;
        /** taken right before the console call, on this instance's clock: the "data as of" time used by apply */
        private final long loadTime;

        public Pulled(DcMeta dcMeta, long loadTime) {
            this.dcMeta = dcMeta;
            this.loadTime = loadTime;
        }

        public DcMeta getDcMeta() {
            return dcMeta;
        }

        public long getLoadTime() {
            return loadTime;
        }
    }

    /** @throws Exception when console cannot be reached */
    Pulled pull() throws Exception;

    /**
     * Apply a DcMeta pulled at {@code loadTime} (on THIS instance's clock), by this instance or a peer. Serialized
     * with the periodic refresh. A DcMeta older than the last one applied here is ignored: the newer one already
     * contains everything that was in the DB at that time, so it counts as live.
     *
     * @return null when the DcMeta is live afterwards (applied, nothing differed, or older than the one applied);
     * otherwise why it was not applied (cluster modified after the pull started, too many changes)
     */
    String apply(DcMeta future, long loadTime);
}
