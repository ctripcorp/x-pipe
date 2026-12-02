package com.ctrip.xpipe.redis.core.metaserver;

/**
 * Result of one MetaServer instance for {@code POST /api/dcmeta/reload}: the entry instance pulled DcMeta from console
 * once and every instance of the dc applied it right away (same apply path as the periodic refresh).
 * {@link #isSuccess()} means that DcMeta is live there (applied, or nothing differed); otherwise
 * {@link #getMessage()} says why (pull failed, recent cluster modify, too many changes, peer unreachable ...).
 */
public class DcMetaReloadResult {

    public static final String PATH_RELOAD = "/api/dcmeta/reload";

    private int serverId;
    private String address;
    private boolean success;
    private String message;

    public DcMetaReloadResult() {
    }

    public DcMetaReloadResult(int serverId, String address, boolean success, String message) {
        this.serverId = serverId;
        this.address = address;
        this.success = success;
        this.message = message;
    }

    public static DcMetaReloadResult success(int serverId, String address) {
        return new DcMetaReloadResult(serverId, address, true, null);
    }

    public static DcMetaReloadResult failed(int serverId, String address, String message) {
        return new DcMetaReloadResult(serverId, address, false, message);
    }

    public int getServerId() {
        return serverId;
    }

    public DcMetaReloadResult setServerId(int serverId) {
        this.serverId = serverId;
        return this;
    }

    public String getAddress() {
        return address;
    }

    public DcMetaReloadResult setAddress(String address) {
        this.address = address;
        return this;
    }

    public boolean isSuccess() {
        return success;
    }

    public DcMetaReloadResult setSuccess(boolean success) {
        this.success = success;
        return this;
    }

    public String getMessage() {
        return message;
    }

    public DcMetaReloadResult setMessage(String message) {
        this.message = message;
        return this;
    }

    @Override
    public String toString() {
        return "server_" + serverId + "(" + address + ")=" + (success ? "OK" : "FAILED") + (message == null ? "" : ":" + message);
    }
}
