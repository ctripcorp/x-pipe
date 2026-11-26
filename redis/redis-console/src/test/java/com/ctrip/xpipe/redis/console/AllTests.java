package com.ctrip.xpipe.redis.console;


import com.ctrip.xpipe.redis.console.alert.EmailSentCounterTest;
import com.ctrip.xpipe.redis.console.beacon.DefaultMonitorManagerTest;
import com.ctrip.xpipe.redis.console.cache.impl.AzGroupCacheImplTest;
import com.ctrip.xpipe.redis.console.cache.impl.RegionCacheImplTest;
import com.ctrip.xpipe.redis.console.checker.DefaultCheckerManagerTest;
import com.ctrip.xpipe.redis.console.cluster.ConsoleCrossDcServerTest;
import com.ctrip.xpipe.redis.console.config.impl.DefaultConsoleConfigTest;
import com.ctrip.xpipe.redis.console.config.impl.DefaultConsoleDbConfigTest;
import com.ctrip.xpipe.redis.console.console.impl.ConsoleServiceManagerTest;
import com.ctrip.xpipe.redis.console.console.impl.DefaultConsoleServiceBeaconMasterSwitchTest;
import com.ctrip.xpipe.redis.console.controller.api.BeaconRouteControllerTest;
import com.ctrip.xpipe.redis.console.controller.api.ChangeConfigTest;
import com.ctrip.xpipe.redis.console.controller.api.checker.ConsoleCheckerControllerDcAllMetaTest;
import com.ctrip.xpipe.redis.console.controller.api.data.*;
import com.ctrip.xpipe.redis.console.controller.api.data.meta.CheckPrepareRequestTest;
import com.ctrip.xpipe.redis.console.controller.api.data.meta.ClusterCreateInfoTest;
import com.ctrip.xpipe.redis.console.controller.api.data.meta.RedisCreateInfoTest;
import com.ctrip.xpipe.redis.console.controller.api.data.meta.RedisInstanceInfoTest;
import com.ctrip.xpipe.redis.console.controller.api.migrate.MigrationApiIntegrationTest;
import com.ctrip.xpipe.redis.console.controller.api.migrate.MigrationApiTest;
import com.ctrip.xpipe.redis.console.controller.config.ClusterCheckInterceptorTest;
import com.ctrip.xpipe.redis.console.controller.config.OfficeNetworkAccessInterceptorTest;
import com.ctrip.xpipe.redis.console.controller.consoleportal.RedisControllerTest;
import com.ctrip.xpipe.redis.console.controller.consoleportal.RouteInfoControllerTest;
import com.ctrip.xpipe.redis.console.controller.consoleportal.migration.ExclusiveThreadsForMigrationTest;
import com.ctrip.xpipe.redis.console.dao.*;
import com.ctrip.xpipe.redis.console.election.CrossDcLeaderElectionActionTest;
import com.ctrip.xpipe.redis.console.healthcheck.NettyKeyedPoolClientFactoryTest;
import com.ctrip.xpipe.redis.console.healthcheck.availablezone.RedisVacantAzCheckerTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.availablezone.KeeperAvailableZoneCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.beacon.BeaconClusterMonitorCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.beacon.SentinelBeaconClusterMonitorCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.clientconfig.CheckClusterTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.cluster.ClusterHealthStateTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.cluster.impl.DefaultClusterHealthMonitorManagerTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.cluster.impl.DefaultClusterHealthMonitorTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.cluster.impl.DefaultLeveledEmbededSetTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.clusterstatus.AbnormalClusterStatusMonitorTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.clusterstatus.OperatingShardMonitorTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.console.AutoMigrationOffCheckerTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.dbvariables.DBVariablesCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.dbvariables.checker.VariablesCheckerTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.metacache.MetaCacheCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.migration.MigrationSystemAvailableCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.redisconfig.RedisConfigCheckMonitorTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.sentinelconfig.SentinelConfigCheckTest;
import com.ctrip.xpipe.redis.console.healthcheck.nonredis.unhealthycluster.UnhealthyClusterCheckerTest;
import com.ctrip.xpipe.redis.console.healthcheck.stability.NetworkStabilityHolderTest;
import com.ctrip.xpipe.redis.console.healthcheck.stability.NetworkStabilityInspectorTest;
import com.ctrip.xpipe.redis.console.keeper.AutoMigrateOverloadKeeperContainerActionTest;
import com.ctrip.xpipe.redis.console.keeper.impl.*;
import com.ctrip.xpipe.redis.console.migration.MigrationShardRollbackTest;
import com.ctrip.xpipe.redis.console.migration.MultiClusterMigrationTest;
import com.ctrip.xpipe.redis.console.migration.SingleShardMigrationTest;
import com.ctrip.xpipe.redis.console.migration.auto.DefaultBeaconManagerSentinelExcludeTest;
import com.ctrip.xpipe.redis.console.migration.auto.DefaultBeaconManagerTest;
import com.ctrip.xpipe.redis.console.migration.auto.DefaultMonitorClusterManagerTest;
import com.ctrip.xpipe.redis.console.migration.command.ReactorMigrationCommandBuilderImplAddSentinelTest;
import com.ctrip.xpipe.redis.console.migration.manager.DefaultMigrationEventManagerTest;
import com.ctrip.xpipe.redis.console.migration.model.DefaultMigrationClusterTest;
import com.ctrip.xpipe.redis.console.migration.model.DefaultMigrationShardTest;
import com.ctrip.xpipe.redis.console.migration.model.impl.DefaultShardMigrationResultTest;
import com.ctrip.xpipe.redis.console.migration.status.MigrationStatTest;
import com.ctrip.xpipe.redis.console.migration.status.MigrationStatusTest;
import com.ctrip.xpipe.redis.console.migration.status.migration.*;
import com.ctrip.xpipe.redis.console.migration.status.migration.statemachine.StateMachineTest;
import com.ctrip.xpipe.redis.console.model.DcClusterShardTest;
import com.ctrip.xpipe.redis.console.notifier.*;
import com.ctrip.xpipe.redis.console.notifier.cluster.ClusterTypeUpdateEventListenerTest;
import com.ctrip.xpipe.redis.console.proxy.ProxyPingRecorderTest;
import com.ctrip.xpipe.redis.console.proxy.impl.*;
import com.ctrip.xpipe.redis.console.reporter.DefaultMigrationProcessReporterTest;
import com.ctrip.xpipe.redis.console.resources.*;
import com.ctrip.xpipe.redis.console.sentinel.impl.DefaultSentinelBalanceServiceTest;
import com.ctrip.xpipe.redis.console.service.BasicServiceTest;
import com.ctrip.xpipe.redis.console.service.MetaServiceTest;
import com.ctrip.xpipe.redis.console.service.ShardModelServiceTest;
import com.ctrip.xpipe.redis.console.service.ShardServiceTest2;
import com.ctrip.xpipe.redis.console.service.impl.*;
import com.ctrip.xpipe.redis.console.service.meta.impl.*;
import com.ctrip.xpipe.redis.console.service.migration.cmd.beacon.*;
import com.ctrip.xpipe.redis.console.service.migration.impl.*;
import com.ctrip.xpipe.redis.console.service.migration.support.HeteroMigrationSupportCrossRegionTest;
import com.ctrip.xpipe.redis.console.service.vo.DcMetaBuilderCrossRegionAzGroupTest;
import com.ctrip.xpipe.redis.console.service.vo.DcMetaBuilderHeteroMigrationTest;
import com.ctrip.xpipe.redis.console.service.vo.DcMetaBuilderTest;
import com.ctrip.xpipe.redis.console.spring.KeeperContainerAddressAssemblyTest;
import com.ctrip.xpipe.redis.console.spring.XPipeHandlerMethodCommandTest;
import com.ctrip.xpipe.redis.core.metaserver.impl.DefaultReactorMetaServerConsoleServiceEmptyBodyTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;
import com.ctrip.xpipe.redis.console.service.impl.LogicalBuPriorityIntegrationTest;
import com.ctrip.xpipe.redis.console.service.logicalbu.LayeredCallerTest;
import com.ctrip.xpipe.redis.console.service.logicalbu.LogicalBuKeeperOpsServiceTest;
import com.ctrip.xpipe.redis.console.service.meta.impl.LogicalBuKeeperPriorityOverriderTest;
import org.junit.runners.Suite.SuiteClasses;

/**
 * @author wenchao.meng
 * <p>
 * Jun 23, 2016
 */
@RunWith(Suite.class)
@SuiteClasses(value = {
        ConsoleCrossDcServerTest.class,

        BasicServiceTest.class,
        ClusterServiceImplTest.class,
        ClusterServiceImplTest2.class,
        ClusterServiceImplHeteroMigrationEnrichTest.class,
        ClusterServiceImplHeteroListEnrichTest.class,
        ClusterServiceImplHeteroGetClustersPreferRegionTest.class,
        RedisServiceImplTest.class,
        RedisServiceImplValidateKeepersTest.class,
        KeeperContainerServiceImplPoolTest.class,
        KeeperContainerServiceImplAzFilterTest.class,
        KeeperContainerServiceImplLogicalBuTest.class,
        DefaultKeeperContainerServiceTest.class,
        LogicalBuServiceImplResolveTest.class,
        LogicalBuServiceWithoutDBTest.class,
        LogicalBuPriorityIntegrationTest.class,
        LogicalBuKeeperPriorityOverriderTest.class,
        LayeredCallerTest.class,
        LogicalBuKeeperOpsServiceTest.class,
        DefaultKeeperAdvancedServiceGetNewKeepersTest.class,
        DefaultKeeperAdvancedServiceFindBestKeepersTest.class,
        KeeperContainerCheckerServiceImplTest.class,
        ShardServiceImplTest.class,
        ShardServiceImplTest2.class,
        ShardServiceImplTest3.class,
        ShardServiceTest2.class,
        SentinelServiceImplTest.class,
        ClusterMetaServiceImplTest.class,
        ClusterMetaServiceMigrationStatusChangeTest.class,
        DcServiceImplTest.class,
        ConfigServiceImplTest.class,
        BeaconCheckConfigServiceImplTest.class,
        DcClusterShardServiceImplBatchUpdateOperatingUntilTest.class,
        DcClusterShardServiceImplInsertBatchTest.class,
        DcClusterShardServiceImplTest.class,
        AutoMigrationOffCheckerTest.class,
        AppliercontainerServiceImplTest.class,
        ReplDirectionServiceImplTest.class,
        ApplierServiceImplTest.class,

        StateMachineTest.class,
        MigrationStatusTest.class,
        ClusterMetaModifiedNotifierTest.class,
        MetaServiceTest.class,
        ClusterMetaModifiedNotifierTest.class,
        MetaNotifyTaskTest.class,
        MigrationCheckingStateTest.class,
        MigrationPartialSuccessStateTest.class,
        DefaultMigrationClusterTest.class,
        DefaultMigrationShardTest.class,
        MigrationStatTest.class,
        MigrationInitiatedStateTest.class,
        MigrationPreMigratingStateTest.class,
        MigrationPublishStatTest.class,
        SingleShardMigrationTest.class,
        MigrationShardRollbackTest.class,
        DefaultShardMigrationResultTest.class,
        ClusterCreateInfoTest.class,
        ClusterServiceImplTest3.class,
        ClusterServiceImplTest4.class,

        CheckPrepareRequestTest.class,
        ConfigDaoTest.class,
        MigrationClusterDaoTest.class,
        MigrationEventDaoTest.class,
        DefaultConsoleDbConfigTest.class,
        DefaultConsoleConfigTest.class,
        RedisDaoTest.class,
        CheckClusterTest.class,

        RedisCreateInfoTest.class,
        RedisInstanceInfoTest.class,
        KeeperUpdateControllerTest.class,
        AzServiceImplTest.class,
        AzGroupUpdateControllerTest.class,
        ClusterUpdateControllerTest.class,
        ClusterUpdateControllerCrossRegionAzGroupTest.class,
        ShardUpdateControllerTest.class,
        MetaUpdateTest4.class,

        ProxyDaoTest.class,
        RouteDaoTest.class,
        RouteServiceImplTest.class,
        RouteServiceImplTest.class,
        ProxyServiceImplTest.class,
        ProxyServiceImplTest2.class,

        AdvancedDcMetaServiceTestForRoute.class,
        AdvancedDcMetaServiceTest.class,
        AdvancedDcMetaServiceHeteroTest.class,
        HeteroDcMetaProcessorTest.class,
        ClusterMetaServiceImplTest.class,

        DefaultProxyChainTest.class,
        DefaultProxyMonitorCollectorManagerTest.class,
        DefaultProxyChainAnalyzerTest.class,
        ProxyPingRecorderTest.class,
        DcClusterShardTest.class,
        TestForAbstractMultiValueTunnelSocketStatsAnalyzer.class,
        TestForAbstractNormalKeyValueTunnelSocketStatsAnalyzer.class,
        DefaultTunnelSocketStatsAnalyzerManagerTest.class,
        TunnelSocketStatsAnalyzersTest.class,
        ClusterHealthStateTest.class,
        DefaultLeveledEmbededSetTest.class,
        DefaultClusterHealthMonitorTest.class,
        DefaultClusterHealthMonitorManagerTest.class,
        MigrationSystemAvailableCheckTest.class,
        DefaultCheckMigrationCommandBuilderTest.class,
        SentinelUpdateControllerTest.class,
        MetaCacheCheckTest.class,
        DefaultMigrationEventManagerTest.class,
        MigrationServiceImplPaginationTest.class,
        MigrationServiceImplSentinelBeaconTest.class,
        ReactorMigrationCommandBuilderImplAddSentinelTest.class,
        MigrationServiceImplHeteroPreCheckTest.class,
        SentinelConfigCheckTest.class,
        DelayServiceTest.class,
        ShardMetaServiceImplTest.class,
        RedisMetaServiceImplTest.class,
        CrossDcLeaderElectionActionTest.class,
        ShardDaoTest.class,
        VariablesCheckerTest.class,
        DBVariablesCheckTest.class,
        DcMetaBuilderTest.class,
        DcMetaBuilderHeteroMigrationTest.class,
        DcMetaBuilderCrossRegionAzGroupTest.class,
        ClusterMetaServiceImplHeteroMigrationTest.class,
        DcClusterServiceImplTest.class,
        CrossMasterDelayServiceTest.class,
        DefaultMetaCacheTest.class,
        ContainerKeeperIpResolveTest.class,
        MetaCacheAddressServiceCycleTest.class,
        KeeperContainerAddressAssemblyTest.class,
        DcMetaSynchronizerTest.class,
        RedisMetaSynchronizerTest.class,
        ConsoleServiceManagerTest.class,
        DefaultConsoleServiceBeaconMasterSwitchTest.class,
        RemoteDcKeeperContainerAddressCacheTest.class,
        ChangeConfigTest.class,
        NettyKeyedPoolClientFactoryTest.class,
        UnhealthyClusterCheckerTest.class,
        ClusterCheckInterceptorTest.class,
        OfficeNetworkAccessInterceptorTest.class,
        DefaultReactorMetaServerConsoleServiceEmptyBodyTest.class,

        MigrationEventConcurrentCreateTest.class,
        BeaconMetaServiceImplTest.class,
        BeaconMetaServiceImplHeteroTest.class,
        BeaconMigrationServiceImplTest.class,
        MigrationApiTest.class,
        MigrationApiIntegrationTest.class,
        ExclusiveThreadsForMigrationTest.class,
        XPipeHandlerMethodCommandTest.class,

        MigrationPreCheckCmdTest.class,
        MigrationPreCheckCmdHeteroTest.class,
        MigrationFetchProcessingEventCmdTest.class,
        MigrationChooseTargetDcCmdTest.class,
        MigrationChooseTargetDcCmdHeteroTest.class,
        HeteroMigrationSupportCrossRegionTest.class,
        MigrationBuildEventCmdTest.class,
        MigrationDoExecuteCmdTest.class,
        MultiClusterMigrationTest.class,

        DefaultMonitorManagerTest.class,
        DefaultMonitorClusterManagerTest.class,
        BeaconClusterMonitorCheckTest.class,
        SentinelBeaconClusterMonitorCheckTest.class,
        DefaultClusterMonitorModifiedNotifierTest.class,
        DrBeaconClusterMonitorNotifierTest.class,
        SentinelBeaconClusterMonitorNotifierTest.class,
        DefaultBeaconManagerTest.class,
        DefaultBeaconManagerSentinelExcludeTest.class,
        BeaconRouteControllerTest.class,
        ConsoleCheckerControllerDcAllMetaTest.class,

        DefaultPersistenceCacheTest.class,
        CheckerPersistenceCacheTest.class,
        DefaultCheckerManagerTest.class,
        DefaultSentinelBalanceServiceTest.class,

        KeeperAvailableZoneCheckTest.class,
        RedisVacantAzCheckerTest.class,
        AbnormalClusterStatusMonitorTest.class,
        OperatingShardMonitorTest.class,
        RedisConfigCheckMonitorTest.class,
        RedisCheckRuleServiceImplTest.class,
        RedisCheckRuleServiceWithoutDBTest.class,
        DcClusterServiceWithoutDBTest.class,
        EmailSentCounterTest.class,

        ClusterTypeUpdateEventListenerTest.class,

        DefaultKeeperContainerMigrationServiceTest.class,
        AutoMigrateOverloadKeeperContainerActionTest.class,
        DefaultKeeperUsedInfoAnalyzerTest.class,
        GetAllDcCommandTest.class,
        AbstractKeeperCommandTest.class,
        CheckerKeeperActiveCommandTest.class,

        RouteInfoControllerTest.class,
        RedisControllerTest.class,
        RelationsServiceTest.class,
        DefaultMigrationProcessReporterTest.class,
        ShardModelServiceTest.class,
        KeeperContainerUsedInfoMsgCollectorTest.class,

        NetworkStabilityInspectorTest.class,
        NetworkStabilityHolderTest.class,

        AzGroupCacheImplTest.class,
        RegionCacheImplTest.class
})
public class AllTests {

}
