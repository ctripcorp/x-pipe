package com.ctrip.xpipe.redis.console.service;

import com.ctrip.xpipe.redis.core.entity.KeeperDiskInfo;
import com.ctrip.xpipe.redis.core.entity.KeeperInstanceMeta;
import com.ctrip.xpipe.redis.core.keeper.container.KeeperContainerHealthSummary;
import org.springframework.web.client.RestClientException;

import java.util.List;
import java.util.Map;

/**
 * Console 直连 KeeperContainer 的服务接口
 * 提供 REST 操作：磁盘信息、IO限流、keeper实例管理、election重置、rdb释放
 */
public interface KeeperContainerCheckerService {

    KeeperDiskInfo getKeeperDiskInfo(String keeperContainerIp) throws RestClientException;

    /**
     * 设置 KeeperContainer IO 限流。hostname 非空时按机房解析实时 IP，并携带目标 hostname 校验头。
     */
    boolean setKeeperContainerDiskIOLimit(String dcName, String keeperContainerIp, String hostname,
                                          int keeperContainerPort, int limitInByte);

    List<KeeperInstanceMeta> getAllKeepers(String keeperContainerIp);

    /**
     * @param dcName keeper 所在机房，hostname 非空时用于定向反查 IP；为空则退化为查询所有机房
     */
    void resetKeeper(String dcName, String ip, String hostname, Long replId);

    void releaseRdb(String dcName, String ip, String hostname, int port, Long replId);

    /** Keepers hosted by a keepercontainer, addressed like {@link #resetKeeper} (hostname resolved in dcName). */
    List<KeeperInstanceMeta> getAllKeepers(String dcName, String ip, String hostname, int port);

    /**
     * POST /keepers/health/recover: RECOVERED_PENDING → HEALTHY, HEALTHY is a no-op, other states are rejected.
     * @return "OK" on success, otherwise the reason given by the keepercontainer
     */
    String recoverHealthState(String dcName, String ip, String hostname, int port, Long replId);

    /**
     * POST /keepers/health/recover/all: {@link #recoverHealthState} for every keeper of the keepercontainer in one call.
     * @return replId → "OK", or the reason that keeper was not recovered
     */
    Map<Long, String> recoverAllHealthState(String dcName, String ip, String hostname, int port);

    /** GET /keepers/health/summary: health of all keepers of the keepercontainer, counted by the keepercontainer. */
    KeeperContainerHealthSummary getHealthSummary(String dcName, String ip, String hostname, int port);
}
