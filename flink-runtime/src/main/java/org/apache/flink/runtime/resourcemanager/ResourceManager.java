/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.resourcemanager;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.blob.TransientBlobKey;
import org.apache.flink.runtime.blocklist.BlockedNode;
import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.blocklist.BlocklistHandler;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceIDRetrievable;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.entrypoint.ClusterInformation;
import org.apache.flink.runtime.heartbeat.HeartbeatListener;
import org.apache.flink.runtime.heartbeat.HeartbeatManager;
import org.apache.flink.runtime.heartbeat.HeartbeatSender;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.heartbeat.NoOpHeartbeatManager;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.io.network.partition.DataSetMetaInfo;
import org.apache.flink.runtime.io.network.partition.ResourceManagerPartitionTracker;
import org.apache.flink.runtime.io.network.partition.ResourceManagerPartitionTrackerFactory;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobmaster.JobMaster;
import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.jobmaster.JobMasterId;
import org.apache.flink.runtime.jobmaster.JobMasterRegistrationSuccess;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.ResourceManagerMetricGroup;
import org.apache.flink.runtime.registration.RegistrationResponse;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;
import org.apache.flink.runtime.resourcemanager.exceptions.UnknownTaskExecutorException;
import org.apache.flink.runtime.resourcemanager.registration.JobManagerRegistration;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.resourcemanager.registration.WorkerRegistration;
import org.apache.flink.runtime.resourcemanager.slotmanager.ResourceAllocator;
import org.apache.flink.runtime.resourcemanager.slotmanager.ResourceEventListener;
import org.apache.flink.runtime.resourcemanager.slotmanager.SlotManager;
import org.apache.flink.runtime.rest.messages.LogInfo;
import org.apache.flink.runtime.rest.messages.ProfilingInfo;
import org.apache.flink.runtime.rest.messages.ThreadDumpInfo;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerInfo;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.FencedRpcEndpoint;
import org.apache.flink.runtime.rpc.Local;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.rpc.RpcServiceUtils;
import org.apache.flink.runtime.security.token.DelegationTokenManager;
import org.apache.flink.runtime.shuffle.ShuffleDescriptor;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.FileType;
import org.apache.flink.runtime.taskexecutor.SlotReport;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TaskExecutorHeartbeatPayload;
import org.apache.flink.runtime.taskexecutor.TaskExecutorRegistrationRejection;
import org.apache.flink.runtime.taskexecutor.TaskExecutorRegistrationSuccess;
import org.apache.flink.runtime.taskexecutor.TaskExecutorThreadInfoGateway;
import org.apache.flink.runtime.taskexecutor.partition.ClusterPartitionReport;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkExpectedException;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.MdcUtils.MdcCloseable;
import org.apache.flink.util.concurrent.FutureUtils;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 *
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                    Flink 集群架构                                    │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 *                     ┌─────────────────────────┐
 *                     │   外部资源管理系统         │
 *                     │   (YARN/K8s/Mesos)      │
 *                     └───────────┬─────────────┘
 *                                 │ 申请/释放资源
 *                     ┌───────────▼─────────────┐
 *                     │    ResourceManager      │  ← 核心协调者
 *                     │      (资源管理器)         │
 *                     └───────────┬─────────────┘
 *                                 │
 *                 ┌───────────────┼───────────────┐
 *                 │               │               │
 *                 │               │               │
 *         ┌───────▼────────┐   ┌──▼──────┐   ┌───▼──────────┐
 *         │  JobManager-1  │   │  JM-2   │   │   JM-N       │
 *         │  (JobMaster)   │   │         │   │              │
 *         │                │   │         │   │              │
 *         │  - Job-1 执行   │   │ - Job-2 │   │  - Job-N     │
 *         └────────┬───────┘   └────┬────┘   └──────┬───────┘
 *                  │                │               │
 *                  │                │               │  申请 Slot
 *                  └────────────────┼───────────────┘
 *                                   │
 *                     ┌─────────────▼─────────────┐
 *                     │    ResourceManager        │
 *                     │    (SlotManager)          │
 *                     └─────────────┬─────────────┘
 *                                   │ 分配 Slot
 *                 ┌─────────────────┼─────────────────┐
 *                 │                 │                 │
 *         ┌───────▼────────┐  ┌────▼─────────┐  ┌───▼──────────┐
 *         │ TaskManager-1  │  │  TM-2        │  │   TM-N       │
 *         │ (TaskExecutor) │  │              │  │              │
 *         │                │  │              │  │              │
 *         │  - 提供 Slot    │  │  - 提供 Slot │  │  - 提供 Slot  │
 *         │  - 执行 Task    │  │  - 执行 Task │  │  - 执行 Task  │
 *         └────────────────┘  └──────────────┘  └──────────────┘
 *
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                    ResourceManager 核心职责                          │
 * ├─────────────────────────────────────────────────────────────────────┤
 * │                                                                     │
 * │  1. 组件注册管理                                                      │
 * │     ├─ JobMaster 注册 (registerJobMaster)                            │
 * │     └─ TaskExecutor 注册 (registerTaskExecutor)                      │
 * │                                                                     │
 * │  2. Slot 资源管理                                                    │
 * │     ├─ 维护全局 Slot 视图 (通过 SlotManager)                           │
 * │     ├─ 接收 TaskExecutor 的 SlotReport                               │
 * │     └─ 处理 JobMaster 的资源需求 (ResourceRequirements)               │
 * │                                                                     │
 * │  3. 资源分配与调度                                                    │
 * │     ├─ 根据需求分配 Slot 给 JobMaster                                 │
 * │     ├─ 启动新的 TaskExecutor (如果资源不足)                            │
 * │     └─ 释放空闲的 TaskExecutor                                        │
 * │                                                                     │
 * │  4. 心跳监控                                                         │
 * │     ├─ 监控 JobMaster 心跳                                           │
 * │     ├─ 监控 TaskExecutor 心跳                                        │
 * │     └─ 超时则断开连接                                                 │
 * │                                                                     │
 * │  5. 故障处理                                                         │
 * │     ├─ TaskExecutor 失败处理                                         │
 * │     ├─ JobMaster 失败处理                                            │
 * │     └─ 资源回收                                                      │
 * │                                                                     │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 * ------------------------------------------------------------------------------------
 * JobMaster                    ResourceManager                    SlotManager
 *     │                              │                                 │
 *     │ registerJobMaster()          │                                 │
 *     │─────────────────────────────>│                                 │
 *     │                              │                                 │
 *     │                              │ 1. 验证 JobMaster 身份           │
 *     │                              │    (通过 JobLeaderIdService)     │
 *     │                              │                                 │
 *     │                              │ 2. 建立 RPC 连接                 │
 *     │                              │    (JobMasterGateway)           │
 *     │                              │                                 │
 *     │                              │ 3. 注册到内部表                   │
 *     │                              │    jobManagerRegistrations      │
 *     │                              │                                 │
 *     │                              │ 4. 启动心跳监控                   │
 *     │                              │                                 │
 *     │ JobMasterRegistrationSuccess │                                 │
 *     │<─────────────────────────────│                                 │
 *     │                              │                                 │
 *     │ 后续可以声明资源需求            │                                  │
 *     │ declareRequiredResources()  │                                 │
 *     │─────────────────────────────>│                                 │
 *     │                              │ processResourceRequirements()   │
 *     │                              │────────────────────────────────>│
 *     │                              │                                 │
 *     │                              │                                 │ 计算资源缺口
 *     │                              │                                 │ 触发资源分配
 *     │                              │<────────────────────────────────│
 *     │                              │                                 │
 *
 *
 * #### **3.2 TaskExecutor 注册流程**
 *
 * TaskExecutor                 ResourceManager                   SlotManager
 *     │                              │                               │
 *     │ registerTaskExecutor()       │                               │
 *     │─────────────────────────────>│                               │
 *     │                              │                               │
 *     │                              │ 1. 建立 RPC 连接               │
 *     │                              │    (TaskExecutorGateway)      │
 *     │                              │                               │
 *     │                              │ 2. 注册到内部表                 │
 *     │                              │    taskExecutors              │
 *     │                              │                               │
 *     │                              │ 3. 启动心跳监控                 │
 *     │                              │                               │
 *     │ TaskExecutorRegistrationSuccess                              │
 *     │<─────────────────────────────│                               │
 *     │                              │                               │
 *     │ sendSlotReport()             │                               │
 *     │─────────────────────────────>│                               │
 *     │                              │                               │
 *     │                              │ registerTaskManager()         │
 *     │                              │──────────────────────────────>│
 *     │                              │                               │
 *     │                              │                               │ 记录 Slot 信息
 *     │                              │                               │ 尝试匹配待处理请求
 *     │                              │<──────────────────────────────│
 *     │                              │                               │
 *
 * ### 4. 资源分配流程
 *
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                      资源分配完整流程                                  │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 * JobMaster (SlotPool)                       ResourceManager                  SlotManager
 *     │                                            │                               │
 *     │ 1. 声明资源需求                              │                               │
 *     │ declareRequiredResources()                 │                               │
 *     │─────────────────────────────>              │                               │
 *     │   ResourceRequirements {                   │                               │
 *     │     JobID: xxx                             │                               │
 *     │     Requirements: [                        │                               │
 *     │       {ResourceProfile: 1核2G, count: 5}   │                               │
 *     │       {ResourceProfile: 2核4G, count: 2}   │                               │
 *     │     ]                                      │                               │
 *     │   }                                        │                               │
 *     │                                            │                               │
 *     │                                            │ processResourceRequirements() │
 *     │                                            │──────────────────────────>    │
 *     │                                            │                               │
 *     │                                            │                               │ 2. 计算资源缺口
 *     │                                            │                               │    需要: 5个1核2G + 2个2核4G
 *     │                                            │                               │    已有: 3个1核2G
 *     │                                            │                               │    缺口: 2个1核2G + 2个2核4G
 *     │                                            │                               │
 *     │                                            │ declareResourceNeeded()       │
 *     │                                            │<──────────────────────────────│
 *     │                                            │                               │
 *     │ 3. 启动新的 TaskExecutor                    │                               │
 *     │    (如果是 YARN/K8s 模式)                    │                               │
 *     │                                            │                               │
 *     │                                            │                               │
 *     │                                            │ 新 TaskExecutor 启动并注册      │
 *     │                                            │                               │
 *     │                                            │ registerTaskExecutor()        │
 *     │                                            │<──────────────────────────────│
 *     │                                            │                               │
 *     │                                            │ sendSlotReport()              │
 *     │                                           │<───────────────────────────────│
 *     │                                           │                                │
 *     │                                           │       registerTaskManager()    │
 *     │                                           │───────────────────────────────>│
 *     │                                           │                                │
 *     │                                           │                                │ 4. 新 Slot 可用
 *     │                                           │                                │    触发资源匹配
 *     │                                           │                                │
 *     │                                           │ offerSlots()                   │
 *     │<──────────────────────────────────────────│<───────────────────────────────│
 *     │   SlotOffer {                             │                                │
 *     │     AllocationID: xxx                     │                                │
 *     │     SlotID: yyy                           │                                │
 *     │     ResourceProfile: 1核2G                │                                │
 *     │   }                                       │                                │
 *     │                                           │                                │
 *     │ 5. SlotPool 接受 Slot                      │                                │
 *     │ acceptSlot()                              │                                │
 *     │──────────────────────────────────────────>│                                │
 *     │                                           │                                │
 * <p>It offers the following methods as part of its rpc interface to interact with him remotely:
 *
 * <ul>
 *   <li>{@link #registerJobMaster(JobMasterId, ResourceID, String, JobID, Duration)} registers a
 *       {@link JobMaster} at the resource manager
 * </ul>
 */
public abstract class ResourceManager<WorkerType extends ResourceIDRetrievable> extends FencedRpcEndpoint<ResourceManagerId>
        implements DelegationTokenManager.Listener, ResourceManagerGateway {

    public static final String RESOURCE_MANAGER_NAME = "resourcemanager";

    /** Unique id of the resource manager. */
    private final ResourceID resourceId;

    /// ////////////     组件注册信息  //////////////////////////

    private final Map<JobID, JobManagerRegistration>               jobManagerRegistrations;         // JobMaster 注册表 (按 JobID 索引)
    private final Map<ResourceID, JobManagerRegistration>          jmResourceIdRegistrations;       // JobMaster 注册表 (按 ResourceID 索引)

    private final Map<ResourceID, WorkerRegistration<WorkerType>>  taskExecutors;                        // TaskExecutor 注册表
    private final Map<ResourceID, CompletableFuture<TaskExecutorGateway>> taskExecutorGatewayFutures;

    /// ///////////////      资源管理        /// ///////////////

    private final SlotManager slotManager;                      // Slot 管理器 (核心组件)
    private final ResourceAllocator resourceAllocator;          // 资源分配器

    /// /////////////////   心跳管理      ////////////////////

    private HeartbeatManager<TaskExecutorHeartbeatPayload, Void> taskManagerHeartbeatManager;       // TaskManager 心跳管理器
    private HeartbeatManager<Void, Void> jobManagerHeartbeatManager;                                // JobManager 心跳管理器

    /// //////////////     其他            /////////////////

    private final JobLeaderIdService jobLeaderIdService;                      // Job Leader 服务 (用于验证 JobMaster 身份)
    protected final BlocklistHandler blocklistHandler;   // 黑名单处理器        // 黑名单 处理器

    /** Ongoing registration of TaskExecutors per resource ID. */


    private final HeartbeatServices heartbeatServices;

    /** Fatal error handler. */
    private final FatalErrorHandler fatalErrorHandler;
    private final ResourceManagerPartitionTracker clusterPartitionTracker;
    private final ClusterInformation clusterInformation;
    protected final ResourceManagerMetricGroup resourceManagerMetricGroup;
    protected final Executor ioExecutor;
    private final CompletableFuture<Void> startedFuture;
    private final DelegationTokenManager delegationTokenManager;
    private final AtomicReference<byte[]> latestTokens = new AtomicReference<>();

    public ResourceManager(
            RpcService rpcService,
            UUID leaderSessionId,
            ResourceID resourceId,
            HeartbeatServices heartbeatServices,
            DelegationTokenManager delegationTokenManager,
            SlotManager slotManager,
            ResourceManagerPartitionTrackerFactory clusterPartitionTrackerFactory,
            BlocklistHandler.Factory blocklistHandlerFactory,
            JobLeaderIdService jobLeaderIdService,
            ClusterInformation clusterInformation,
            FatalErrorHandler fatalErrorHandler,
            ResourceManagerMetricGroup resourceManagerMetricGroup,
            Duration rpcTimeout,
            Executor ioExecutor) {

        super(  rpcService,
                RpcServiceUtils.createRandomName(RESOURCE_MANAGER_NAME),
                ResourceManagerId.fromUuid(leaderSessionId));

        this.resourceId = checkNotNull(resourceId);
        this.heartbeatServices = checkNotNull(heartbeatServices);
        this.slotManager = checkNotNull(slotManager);
        this.jobLeaderIdService = checkNotNull(jobLeaderIdService);
        this.clusterInformation = checkNotNull(clusterInformation);
        this.fatalErrorHandler = checkNotNull(fatalErrorHandler);
        this.resourceManagerMetricGroup = checkNotNull(resourceManagerMetricGroup);

        this.jobManagerRegistrations = CollectionUtil.newHashMapWithExpectedSize(4);
        this.jmResourceIdRegistrations = CollectionUtil.newHashMapWithExpectedSize(4);
        this.taskExecutors = CollectionUtil.newHashMapWithExpectedSize(8);
        this.taskExecutorGatewayFutures = CollectionUtil.newHashMapWithExpectedSize(8);

        this.blocklistHandler = blocklistHandlerFactory.create(new ResourceManagerBlocklistContext(), this::getNodeIdOfTaskManager, getMainThreadExecutor(), log);

        this.jobManagerHeartbeatManager = NoOpHeartbeatManager.getInstance();
        this.taskManagerHeartbeatManager = NoOpHeartbeatManager.getInstance();

        this.clusterPartitionTracker = checkNotNull(clusterPartitionTrackerFactory)
                        .get(
                                (taskExecutorResourceId, dataSetIds) ->
                                        taskExecutors.get(taskExecutorResourceId)
                                                .getTaskExecutorGateway()
                                                .releaseClusterPartitions(dataSetIds, rpcTimeout)
                                                .exceptionally(
                                                        throwable -> {
                                                            log.debug("Request for release of cluster partitions belonging to data sets {} was not successful.", dataSetIds, throwable);
                                                            throw new CompletionException(throwable);
                                                        }
                                                )
                        );

        this.ioExecutor = ioExecutor;
        this.startedFuture = new CompletableFuture<>();
        this.delegationTokenManager = delegationTokenManager;
        this.resourceAllocator = getResourceAllocator();
    }

    @Override
    public final void onStart() throws Exception {
        try {
            log.info("Starting the resource manager.");
            startResourceManagerServices();
            startedFuture.complete(null);
        } catch (Throwable t) {

            final ResourceManagerException exception = new ResourceManagerException(String.format("Could not start the ResourceManager %s", getAddress()), t);
            onFatalError(exception);
            throw exception;
        }
    }

    private void startResourceManagerServices() throws Exception {
        try {
            // 启动 JobLeader 监听服务， 监听 JobMaster 的Leader 选举
            // 跟踪每个 Job 的 Leader ID (JobMasterId)
            jobLeaderIdService.start(new JobLeaderIdActionsImpl());

            // 注册监控指标
            registerMetrics();

            // 启动心跳服务
            startHeartbeatServices();

            // 启动 SlotManager
            slotManager.start(getFencingToken(), getMainThreadExecutor(), resourceAllocator, new ResourceEventListenerImpl(), blocklistHandler::isBlockedTaskManager);

            // 启动 DelegationToken 管理器
            delegationTokenManager.start(this);

            // 子类扩展实现
            initialize();
        } catch (Exception e) {
            handleStartResourceManagerServicesException(e);
        }
    }

    private void handleStartResourceManagerServicesException(Exception e) throws Exception {
        try {
            stopResourceManagerServices();
        } catch (Exception inner) {
            e.addSuppressed(inner);
        }

        throw e;
    }

    //////////////////////////////////////////
    ///   注册一个JobMaster       /////////////
    //////////////////////////////////////////
    @Override
    public CompletableFuture<RegistrationResponse> registerJobMaster(
            final JobMasterId jobMasterId, final ResourceID jobManagerResourceId, final String jobManagerAddress, final JobID jobId, final Duration timeout) {

        checkNotNull(jobMasterId);
        checkNotNull(jobManagerResourceId);
        checkNotNull(jobManagerAddress);
        checkNotNull(jobId);

        try (MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {


            // • 如果这个Job还没在LeaderIdService中，就添加进去
            // • LeaderIdService用于追踪Job的Leader身份（HA场景下可能有多个JobMaster竞争）

            if (!jobLeaderIdService.containsJob(jobId)) {
                try {
                    jobLeaderIdService.addJob(jobId);
                } catch (Exception e) {

                    ResourceManagerException exception = new ResourceManagerException("Could not add the job " + jobId + " to the job id leader service.", e);
                    onFatalError(exception);
                    log.error("Could not add job {} to job leader id service.", jobId, e);
                    return FutureUtils.completedExceptionally(exception);
                }
            }

            log.info("Registering job manager {}@{} for job {}.", jobMasterId, jobManagerAddress, jobId);

            CompletableFuture<JobMasterId> jobMasterIdFuture;

            // 获取当前Job的Leader ID
            try {
                jobMasterIdFuture = jobLeaderIdService.getLeaderId(jobId);
            } catch (Exception e) {
                ResourceManagerException exception = new ResourceManagerException("Cannot obtain the job leader id future to verify the correct job leader.", e);

                onFatalError(exception);

                log.debug("Could not obtain the job leader id future to verify the correct job leader.");
                return FutureUtils.completedExceptionally(exception);
            }

            // 通过RPC服务连接到JobMaster的地址

            CompletableFuture<JobMasterGateway> jobMasterGatewayFuture = getRpcService().connect(jobManagerAddress, jobMasterId, JobMasterGateway.class);

            // 连接到 JobMaster 以后， 进行 Leader 匹配， 执行实际注册

            CompletableFuture<RegistrationResponse> registrationResponseFuture = jobMasterGatewayFuture.thenCombineAsync(
                    jobMasterIdFuture,
                    (JobMasterGateway jobMasterGateway, JobMasterId leadingJobMasterId) -> {
                        if (Objects.equals(leadingJobMasterId, jobMasterId)) {

                            return registerJobMasterInternal(jobMasterGateway, jobId, jobManagerAddress, jobManagerResourceId);

                        } else {
                            final String declineMessage =
                                    String.format("The leading JobMaster id %s did not match the received JobMaster id %s. This indicates that a JobMaster leader change has happened.", leadingJobMasterId, jobMasterId);
                            log.debug(declineMessage);

                            return new RegistrationResponse.Failure(new FlinkException(declineMessage));
                        }
                    },
                    getMainThreadExecutor(jobId));

            // 异常处理
            return registrationResponseFuture.handleAsync( (RegistrationResponse registrationResponse, Throwable throwable) -> {
                        if (throwable != null) {
                            if (log.isDebugEnabled()) {
                                log.debug("Registration of job manager {}@{} failed.", jobMasterId, jobManagerAddress, throwable);
                            } else {
                                log.info("Registration of job manager {}@{} failed.", jobMasterId, jobManagerAddress);
                            }
                            return new RegistrationResponse.Failure(throwable);
                        } else {
                            return registrationResponse;
                        }
                    },
                    ioExecutor);
        }
    }


    //////////////////////////////////////////
    ///  JobMaster 申请资源       /////////////
    //////////////////////////////////////////
    @Override
    public CompletableFuture<Acknowledge> declareRequiredResources(JobMasterId jobMasterId, ResourceRequirements resourceRequirements, Duration timeout) {

        final JobID jobId = resourceRequirements.getJobId();

        try (MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {

            final JobManagerRegistration jobManagerRegistration = jobManagerRegistrations.get(jobId);

            if (null != jobManagerRegistration) {
                if (Objects.equals(jobMasterId, jobManagerRegistration.getJobMasterId())) {
                    return getReadyToServeFuture().thenApply(
                            acknowledge -> {
                                validateRunsInMainThread();
                                slotManager.processResourceRequirements(resourceRequirements);
                                return null;
                            }
                    );
                } else {
                    return FutureUtils.completedExceptionally(new ResourceManagerException("The job leader's id " + jobManagerRegistration.getJobMasterId() + " does not match the received id " + jobMasterId + '.'));
                }
            } else {
                return FutureUtils.completedExceptionally(new ResourceManagerException("Could not find registered job manager for job " + jobId + '.'));
            }
        }
    }

    //////////////////////////////////////////
    ///  注册一个 TaskManager     /////////////
    //////////////////////////////////////////
    @Override
    public CompletableFuture<RegistrationResponse> registerTaskExecutor(final TaskExecutorRegistration taskExecutorRegistration, final Duration timeout) {

        // 通过拿到 TaskExecutor RPC 链接
        CompletableFuture<TaskExecutorGateway> taskExecutorGatewayFuture = getRpcService().connect(taskExecutorRegistration.getTaskExecutorAddress(), TaskExecutorGateway.class);

        // 维护 TaskExecutor Gateway
        taskExecutorGatewayFutures.put(taskExecutorRegistration.getResourceId(), taskExecutorGatewayFuture);

        return taskExecutorGatewayFuture.handleAsync(
                (TaskExecutorGateway taskExecutorGateway, Throwable throwable) -> {
                    final ResourceID resourceId = taskExecutorRegistration.getResourceId();
                    if (taskExecutorGatewayFuture == taskExecutorGatewayFutures.get(resourceId)) {
                        taskExecutorGatewayFutures.remove(resourceId);
                        if (throwable != null) {
                            return new RegistrationResponse.Failure(throwable);
                        } else {
                            return registerTaskExecutorInternal(taskExecutorGateway, taskExecutorRegistration);
                        }
                    } else {
                        log.debug("Ignoring outdated TaskExecutorGateway connection for {}.", resourceId.getStringWithMetadata());
                        return new RegistrationResponse.Failure(
                                new FlinkException("Decline outdated task executor registration."));
                    }
                },
                getMainThreadExecutor());
    }


    //////////////////////////////////////////
    ///  TaskManager 上报 Slot信息  ///////////
    //////////////////////////////////////////
    @Override
    public CompletableFuture<Acknowledge> sendSlotReport(
            ResourceID taskManagerResourceId,
            InstanceID taskManagerRegistrationId,
            SlotReport slotReport,
            Duration timeout) {

        // 查找当前 TaskExecutor 注册信息
        final WorkerRegistration<WorkerType> workerTypeWorkerRegistration = taskExecutors.get(taskManagerResourceId);

        // 检查报告中的InstanceID是否与当前注册的InstanceID匹配
        // 旧的SlotReport可能延迟到达，但已经过期
        if (workerTypeWorkerRegistration.getInstanceID().equals(taskManagerRegistrationId)) {

            // 注册到SlotManager- 会发生slot调度行为
            SlotManager.RegistrationResult registrationResult =
                    slotManager.registerTaskManager(workerTypeWorkerRegistration,
                            slotReport, workerTypeWorkerRegistration.getTotalResourceProfile(), workerTypeWorkerRegistration.getDefaultSlotResourceProfile());

            if (registrationResult == SlotManager.RegistrationResult.SUCCESS) {   // 处理注册成功

                WorkerResourceSpec workerResourceSpec = WorkerResourceSpec.fromTotalResourceProfile(
                        workerTypeWorkerRegistration.getTotalResourceProfile(),
                        slotReport.getNumSlotStatus()
                );

                // 调用 onWorkerRegistered 钩子方法
                //• 这是一个**模板方法**，子类可以覆盖
                //• **YarnResourceManager**: 可能记录Container与Slot的对应关系
                //• **KubernetesResourceManager**: 可能更新Pod的资源标记
                //• **默认实现**（Base类）：noop（什么都不做，见547行）
                onWorkerRegistered(workerTypeWorkerRegistration.getWorker(), workerResourceSpec);

            } else if (registrationResult == SlotManager.RegistrationResult.REJECTED) {
                closeTaskManagerConnection(taskManagerResourceId, new FlinkExpectedException("Task manager could not be registered to SlotManager."))
                        .ifPresent(ResourceManager.this::stopWorkerIfSupported);
            } else {
                log.debug("TaskManager {} is ignored by SlotManager.", taskManagerResourceId);
            }

            return CompletableFuture.completedFuture(Acknowledge.get());

        } else {
            return FutureUtils.completedExceptionally(new ResourceManagerException(String.format("Unknown TaskManager registration id %s.", taskManagerRegistrationId)));
        }
    }

    /**
     * Completion of this future indicates that the resource manager is fully started and is ready
     * to serve.
     */
    public CompletableFuture<Void> getStartedFuture() {
        return startedFuture;
    }

    @Override
    public final CompletableFuture<Void> onStop() {
        try {
            stopResourceManagerServices();
        } catch (Exception exception) {
            return FutureUtils.completedExceptionally(new FlinkException("Could not properly shut down the ResourceManager.", exception));
        }

        return CompletableFuture.completedFuture(null);
    }

    private void stopResourceManagerServices() throws Exception {
        Exception exception = null;

        try {
            terminate();
        } catch (Exception e) {
            exception = new ResourceManagerException("Error while shutting down resource manager", e);
        }

        try {
            delegationTokenManager.stop();
        } catch (Exception e) {
            exception = ExceptionUtils.firstOrSuppressed(e, exception);
        }

        stopHeartbeatServices();

        try {
            slotManager.close();
        } catch (Exception e) {
            exception = ExceptionUtils.firstOrSuppressed(e, exception);
        }

        try {
            jobLeaderIdService.stop();
        } catch (Exception e) {
            exception = ExceptionUtils.firstOrSuppressed(e, exception);
        }

        resourceManagerMetricGroup.close();

        clearStateInternal();

        ExceptionUtils.tryRethrowException(exception);
    }

    // ------------------------------------------------------------------------
    //  RPC methods
    // ------------------------------------------------------------------------



    protected void onWorkerRegistered(WorkerType worker, WorkerResourceSpec workerResourceSpec) {
        // noop
    }

    @Override
    public CompletableFuture<Void> heartbeatFromTaskManager(
            final ResourceID resourceID, final TaskExecutorHeartbeatPayload heartbeatPayload) {
        return taskManagerHeartbeatManager.receiveHeartbeat(resourceID, heartbeatPayload);
    }

    @Override
    public CompletableFuture<Void> heartbeatFromJobManager(final ResourceID resourceID) {
        return jobManagerHeartbeatManager.receiveHeartbeat(resourceID, null);
    }

    @Override
    public void disconnectTaskManager(final ResourceID resourceId, final Exception cause) {
        closeTaskManagerConnection(resourceId, cause)
                .ifPresent(ResourceManager.this::stopWorkerIfSupported);
    }

    @Override
    public void disconnectJobManager(
            final JobID jobId, JobStatus jobStatus, final Exception cause) {
        try (MdcUtils.MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {
            if (jobStatus.isGloballyTerminalState()) {
                removeJob(jobId, cause);
            } else {
                closeJobManagerConnection(jobId, ResourceRequirementHandling.RETAIN, cause);
            }
        }
    }

    @Override
    public void notifySlotAvailable(
            final InstanceID instanceID, final SlotID slotId, final AllocationID allocationId) {

        final ResourceID resourceId = slotId.getResourceID();
        WorkerRegistration<WorkerType> registration = taskExecutors.get(resourceId);

        if (registration != null) {
            InstanceID registrationId = registration.getInstanceID();

            if (Objects.equals(registrationId, instanceID)) {
                slotManager.freeSlot(slotId, allocationId);
            } else {
                log.debug(
                        "Invalid registration id for slot available message. This indicates an"
                                + " outdated request.");
            }
        } else {
            log.debug(
                    "Could not find registration for resource id {}. Discarding the slot available"
                            + "message {}.",
                    resourceId.getStringWithMetadata(),
                    slotId);
        }
    }

    /**
     * Cleanup application and shut down cluster.
     *
     * @param finalStatus of the Flink application
     * @param diagnostics diagnostics message for the Flink application or {@code null}
     */
    @Override
    public CompletableFuture<Acknowledge> deregisterApplication(
            final ApplicationStatus finalStatus, @Nullable final String diagnostics) {
        log.info(
                "Shut down cluster because application is in {}, diagnostics {}.",
                finalStatus,
                diagnostics);

        try {
            internalDeregisterApplication(finalStatus, diagnostics);
        } catch (ResourceManagerException e) {
            log.warn("Could not properly shutdown the application.", e);
        }

        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    @Override
    public CompletableFuture<Integer> getNumberOfRegisteredTaskManagers() {
        return CompletableFuture.completedFuture(taskExecutors.size());
    }

    @Override
    public CompletableFuture<Collection<TaskManagerInfo>> requestTaskManagerInfo(Duration timeout) {

        final ArrayList<TaskManagerInfo> taskManagerInfos = new ArrayList<>(taskExecutors.size());

        for (Map.Entry<ResourceID, WorkerRegistration<WorkerType>> taskExecutorEntry :
                taskExecutors.entrySet()) {
            final ResourceID resourceId = taskExecutorEntry.getKey();
            final WorkerRegistration<WorkerType> taskExecutor = taskExecutorEntry.getValue();

            taskManagerInfos.add(
                    new TaskManagerInfo(
                            resourceId,
                            taskExecutor.getTaskExecutorGateway().getAddress(),
                            taskExecutor.getDataPort(),
                            taskExecutor.getJmxPort(),
                            taskManagerHeartbeatManager.getLastHeartbeatFrom(resourceId),
                            slotManager.getNumberRegisteredSlotsOf(taskExecutor.getInstanceID()),
                            slotManager.getNumberFreeSlotsOf(taskExecutor.getInstanceID()),
                            slotManager.getRegisteredResourceOf(taskExecutor.getInstanceID()),
                            slotManager.getFreeResourceOf(taskExecutor.getInstanceID()),
                            taskExecutor.getHardwareDescription(),
                            taskExecutor.getMemoryConfiguration(),
                            blocklistHandler.isBlockedTaskManager(taskExecutor.getResourceID())));
        }

        return CompletableFuture.completedFuture(taskManagerInfos);
    }

    @Override
    public CompletableFuture<TaskManagerInfoWithSlots> requestTaskManagerDetailsInfo(
            ResourceID resourceId, Duration timeout) {

        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(resourceId);

        if (taskExecutor == null) {
            return FutureUtils.completedExceptionally(new UnknownTaskExecutorException(resourceId));
        } else {
            final InstanceID instanceId = taskExecutor.getInstanceID();
            final TaskManagerInfoWithSlots taskManagerInfoWithSlots =
                    new TaskManagerInfoWithSlots(
                            new TaskManagerInfo(
                                    resourceId,
                                    taskExecutor.getTaskExecutorGateway().getAddress(),
                                    taskExecutor.getDataPort(),
                                    taskExecutor.getJmxPort(),
                                    taskManagerHeartbeatManager.getLastHeartbeatFrom(resourceId),
                                    slotManager.getNumberRegisteredSlotsOf(instanceId),
                                    slotManager.getNumberFreeSlotsOf(instanceId),
                                    slotManager.getRegisteredResourceOf(instanceId),
                                    slotManager.getFreeResourceOf(instanceId),
                                    taskExecutor.getHardwareDescription(),
                                    taskExecutor.getMemoryConfiguration(),
                                    blocklistHandler.isBlockedTaskManager(
                                            taskExecutor.getResourceID())),
                            slotManager.getAllocatedSlotsOf(instanceId));

            return CompletableFuture.completedFuture(taskManagerInfoWithSlots);
        }
    }

    @Override
    public CompletableFuture<ResourceOverview> requestResourceOverview(Duration timeout) {
        final int numberSlots = slotManager.getNumberRegisteredSlots();
        final ResourceProfile totalResource = slotManager.getRegisteredResource();

        int numberFreeSlots = slotManager.getNumberFreeSlots();
        ResourceProfile freeResource = slotManager.getFreeResource();

        int blockedTaskManagers = 0;
        int totalBlockedFreeSlots = 0;
        if (!blocklistHandler.getAllBlockedNodeIds().isEmpty()) {
            for (WorkerRegistration<WorkerType> registration : taskExecutors.values()) {
                if (blocklistHandler.isBlockedTaskManager(registration.getResourceID())) {
                    blockedTaskManagers++;
                    int blockedFreeSlots =
                            slotManager.getNumberFreeSlotsOf(registration.getInstanceID());
                    totalBlockedFreeSlots += blockedFreeSlots;
                    numberFreeSlots -= blockedFreeSlots;
                    freeResource =
                            freeResource.subtract(
                                    slotManager.getFreeResourceOf(registration.getInstanceID()));
                }
            }
        }
        return CompletableFuture.completedFuture(
                new ResourceOverview(
                        taskExecutors.size(),
                        numberSlots,
                        numberFreeSlots,
                        blockedTaskManagers,
                        totalBlockedFreeSlots,
                        totalResource,
                        freeResource));
    }

    @Override
    public CompletableFuture<Collection<Tuple2<ResourceID, String>>> requestTaskManagerMetricQueryServiceAddresses(Duration timeout) {

        final ArrayList<CompletableFuture<Optional<Tuple2<ResourceID, String>>>>
                metricQueryServiceAddressFutures = new ArrayList<>(taskExecutors.size());

        for (Map.Entry<ResourceID, WorkerRegistration<WorkerType>> workerRegistrationEntry :
                taskExecutors.entrySet()) {
            final ResourceID tmResourceId = workerRegistrationEntry.getKey();
            final WorkerRegistration<WorkerType> workerRegistration =
                    workerRegistrationEntry.getValue();
            final TaskExecutorGateway taskExecutorGateway =
                    workerRegistration.getTaskExecutorGateway();

            final CompletableFuture<Optional<Tuple2<ResourceID, String>>>
                    metricQueryServiceAddressFuture =
                            taskExecutorGateway
                                    .requestMetricQueryServiceAddress(timeout)
                                    .thenApply(
                                            o ->
                                                    o.toOptional()
                                                            .map(
                                                                    address ->
                                                                            Tuple2.of(
                                                                                    tmResourceId,
                                                                                    address)));

            metricQueryServiceAddressFutures.add(metricQueryServiceAddressFuture);
        }

        return FutureUtils.combineAll(metricQueryServiceAddressFutures)
                .thenApply(
                        collection ->
                                collection.stream()
                                        .filter(Optional::isPresent)
                                        .map(Optional::get)
                                        .collect(Collectors.toList()));
    }

    @Override
    public CompletableFuture<TransientBlobKey> requestTaskManagerFileUploadByType(ResourceID taskManagerId, FileType fileType, Duration timeout) {

        log.debug("Request {} file upload from TaskExecutor {}.", fileType, taskManagerId.getStringWithMetadata());

        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {

            log.debug("Request upload of file {} from unregistered TaskExecutor {}.",
                    fileType,
                    taskManagerId.getStringWithMetadata());

            return FutureUtils.completedExceptionally(
                    new UnknownTaskExecutorException(taskManagerId));
        } else {
            return taskExecutor.getTaskExecutorGateway().requestFileUploadByType(fileType, timeout);
        }
    }

    @Override
    public CompletableFuture<TransientBlobKey> requestTaskManagerFileUploadByNameAndType(ResourceID taskManagerId, String fileName, FileType fileType, Duration timeout) {

        log.debug("Request upload of file {} (type: {}) from TaskExecutor {}.", fileName, fileType, taskManagerId.getStringWithMetadata());

        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {
            log.debug("Request upload of file {} (type: {}) from unregistered TaskExecutor {}.", fileName, fileType, taskManagerId.getStringWithMetadata());

            return FutureUtils.completedExceptionally(new UnknownTaskExecutorException(taskManagerId));

        } else {
            return taskExecutor.getTaskExecutorGateway().requestFileUploadByNameAndType(fileName, fileType, timeout);
        }
    }

    @Override
    public CompletableFuture<Collection<LogInfo>> requestTaskManagerLogList(ResourceID taskManagerId, Duration timeout) {

        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {
            log.debug("Requested log list from unregistered TaskExecutor {}.", taskManagerId.getStringWithMetadata());

            return FutureUtils.completedExceptionally(new UnknownTaskExecutorException(taskManagerId));
        } else {
            return taskExecutor.getTaskExecutorGateway().requestLogList(timeout);
        }
    }

    @Override
    public CompletableFuture<Void> releaseClusterPartitions(IntermediateDataSetID dataSetId) {
        return clusterPartitionTracker.releaseClusterPartitions(dataSetId);
    }

    @Override
    public CompletableFuture<Void> reportClusterPartitions(
            ResourceID taskExecutorId, ClusterPartitionReport clusterPartitionReport) {
        clusterPartitionTracker.processTaskExecutorClusterPartitionReport(
                taskExecutorId, clusterPartitionReport);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<List<ShuffleDescriptor>> getClusterPartitionsShuffleDescriptors(
            IntermediateDataSetID intermediateDataSetID) {
        return CompletableFuture.completedFuture(
                clusterPartitionTracker.getClusterPartitionShuffleDescriptors(
                        intermediateDataSetID));
    }

    @Override
    public CompletableFuture<Map<IntermediateDataSetID, DataSetMetaInfo>> listDataSets() {
        return CompletableFuture.completedFuture(clusterPartitionTracker.listDataSets());
    }

    @Override
    public CompletableFuture<ThreadDumpInfo> requestThreadDump(
            ResourceID taskManagerId, Duration timeout) {
        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {
            log.debug(
                    "Requested thread dump from unregistered TaskExecutor {}.",
                    taskManagerId.getStringWithMetadata());
            return FutureUtils.completedExceptionally(
                    new UnknownTaskExecutorException(taskManagerId));
        } else {
            return taskExecutor.getTaskExecutorGateway().requestThreadDump(timeout);
        }
    }

    @Override
    public CompletableFuture<Collection<ProfilingInfo>> requestTaskManagerProfilingList(
            ResourceID taskManagerId, Duration timeout) {
        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);
        if (taskExecutor == null) {
            log.debug(
                    "Requested profiling list from unregistered TaskExecutor {}.",
                    taskManagerId.getStringWithMetadata());
            return FutureUtils.completedExceptionally(
                    new UnknownTaskExecutorException(taskManagerId));
        } else {
            return taskExecutor.getTaskExecutorGateway().requestProfilingList(timeout);
        }
    }

    @Override
    public CompletableFuture<ProfilingInfo> requestProfiling(
            ResourceID taskManagerId,
            int duration,
            ProfilingInfo.ProfilingMode mode,
            Duration timeout) {
        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {
            log.debug(
                    "Requested profiling from unregistered TaskExecutor {}.",
                    taskManagerId.getStringWithMetadata());
            return FutureUtils.completedExceptionally(
                    new UnknownTaskExecutorException(taskManagerId));
        } else {
            return taskExecutor.getTaskExecutorGateway().requestProfiling(duration, mode, timeout);
        }
    }

    @Override
    @Local // Bug; see FLINK-27954
    public CompletableFuture<TaskExecutorThreadInfoGateway> requestTaskExecutorThreadInfoGateway(
            ResourceID taskManagerId, Duration timeout) {

        final WorkerRegistration<WorkerType> taskExecutor = taskExecutors.get(taskManagerId);

        if (taskExecutor == null) {
            return FutureUtils.completedExceptionally(
                    new UnknownTaskExecutorException(taskManagerId));
        } else {
            return CompletableFuture.completedFuture(taskExecutor.getTaskExecutorGateway());
        }
    }

    @Override
    public CompletableFuture<Acknowledge> notifyNewBlockedNodes(Collection<BlockedNode> newNodes) {
        blocklistHandler.addNewBlockedNodes(newNodes);
        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    // ------------------------------------------------------------------------
    //  Internal methods
    // ------------------------------------------------------------------------

    @VisibleForTesting
    String getNodeIdOfTaskManager(ResourceID taskManagerId) {
        checkState(taskExecutors.containsKey(taskManagerId));
        return taskExecutors.get(taskManagerId).getNodeId();
    }

    /**
     * 注册一个新的 JobMaster 到 ResourceManager 中.
     */
    private RegistrationResponse registerJobMasterInternal(final JobMasterGateway jobMasterGateway, JobID jobId, String jobManagerAddress, ResourceID jobManagerResourceId) {

        if (jobManagerRegistrations.containsKey(jobId)) {    //
            JobManagerRegistration oldJobManagerRegistration = jobManagerRegistrations.get(jobId);

            if (Objects.equals(oldJobManagerRegistration.getJobMasterId(), jobMasterGateway.getFencingToken())) {   // 如果已经存在并且 leader 没有发生变化， 元信息不变

                log.debug("Job manager {}@{} was already registered.", jobMasterGateway.getFencingToken(), jobManagerAddress);

            } else {   // 如果已经存在并且 leader 发生变化， 变更元信息

                // 关闭就得 JobManager 链接
                closeJobManagerConnection(oldJobManagerRegistration.getJobID(), ResourceRequirementHandling.RETAIN, new Exception("New job leader for job " + jobId + " found."));

                // 构建新的 JobManager 元信息
                JobManagerRegistration jobManagerRegistration = new JobManagerRegistration(jobId, jobManagerResourceId, jobMasterGateway);
                jobManagerRegistrations.put(jobId, jobManagerRegistration);
                jmResourceIdRegistrations.put(jobManagerResourceId, jobManagerRegistration);
                blocklistHandler.registerBlocklistListener(jobMasterGateway);
            }
        } else {

            // 构建新的 JobManager 元信息
            JobManagerRegistration jobManagerRegistration = new JobManagerRegistration(jobId, jobManagerResourceId, jobMasterGateway);
            jobManagerRegistrations.put(jobId, jobManagerRegistration);
            jmResourceIdRegistrations.put(jobManagerResourceId, jobManagerRegistration);
            blocklistHandler.registerBlocklistListener(jobMasterGateway);
        }

        log.info("Registered job manager {}@{} for job {}.", jobMasterGateway.getFencingToken(), jobManagerAddress, jobId);

        // 启动心跳监控
        jobManagerHeartbeatManager.monitorTarget(
                jobManagerResourceId, new JobMasterHeartbeatSender(jobMasterGateway));

        return new JobMasterRegistrationSuccess(getFencingToken(), resourceId);
    }

    /**
     * 注册一个新的 TaskExecutor, 只发生注册行为，并不告知 SlotManager
     */
    private RegistrationResponse registerTaskExecutorInternal(TaskExecutorGateway taskExecutorGateway, TaskExecutorRegistration taskExecutorRegistration) {
        // 从注册信息中提取TaskExecutor的唯一标识符
        ResourceID taskExecutorResourceId = taskExecutorRegistration.getResourceId();

        // • 从 taskExecutors Map中**移除**旧的注册记录（如果存在）
        WorkerRegistration<WorkerType> oldRegistration = taskExecutors.remove(taskExecutorResourceId);

        // 处理重复注册行为 : 如果存在旧注册（TaskExecutor重启或网络恢复导致重连）
        if (oldRegistration != null) {

            log.debug("Replacing old registration of TaskExecutor {}.", taskExecutorResourceId.getStringWithMetadata());

            slotManager.unregisterTaskManager(oldRegistration.getInstanceID(),
                    new ResourceManagerException(String.format("TaskExecutor %s re-connected to the ResourceManager.", taskExecutorResourceId.getStringWithMetadata())));
        }

        // 验证TaskExecutor合法性
        final Optional<WorkerType> newWorkerOptional = getWorkerNodeIfAcceptRegistration(taskExecutorResourceId);

        String taskExecutorAddress = taskExecutorRegistration.getTaskExecutorAddress();

        if (!newWorkerOptional.isPresent()) {  // 拒绝非法注册

            log.warn("Discard registration from TaskExecutor {} at ({}) because the framework did " + "not recognize it", taskExecutorResourceId.getStringWithMetadata(), taskExecutorAddress);

            return new TaskExecutorRegistrationRejection("The ResourceManager does not recognize this TaskExecutor.");
        } else {
            WorkerType newWorker = newWorkerOptional.get();

            // 创建注册对象
            WorkerRegistration<WorkerType> registration = new WorkerRegistration<>(
                            taskExecutorGateway,
                            newWorker,
                            taskExecutorRegistration.getDataPort(),
                            taskExecutorRegistration.getJmxPort(),
                            taskExecutorRegistration.getHardwareDescription(),
                            taskExecutorRegistration.getMemoryConfiguration(),
                            taskExecutorRegistration.getTotalResourceProfile(),
                            taskExecutorRegistration.getDefaultSlotResourceProfile(),
                            taskExecutorRegistration.getNodeId());

            log.info("Registering TaskManager with ResourceID {} ({}) at ResourceManager", taskExecutorResourceId.getStringWithMetadata(), taskExecutorAddress);
            taskExecutors.put(taskExecutorResourceId, registration);

            taskManagerHeartbeatManager.monitorTarget(taskExecutorResourceId, new TaskExecutorHeartbeatSender(taskExecutorGateway));

            return new TaskExecutorRegistrationSuccess(
                    registration.getInstanceID(),
                    resourceId,
                    clusterInformation,
                    latestTokens.get());
        }
    }

    protected void registerMetrics() {
        resourceManagerMetricGroup.gauge(
                MetricNames.NUM_REGISTERED_TASK_MANAGERS, () -> (long) taskExecutors.size());
    }

    private void clearStateInternal() {
        jobManagerRegistrations.clear();
        jmResourceIdRegistrations.clear();
        taskExecutors.clear();

        try {
            jobLeaderIdService.clear();
        } catch (Exception e) {
            onFatalError(new ResourceManagerException("Could not properly clear the job leader id service.", e));
        }
    }

    /**
     * This method should be called by the framework once it detects that a currently registered job
     * manager has failed.
     *
     * @param jobId identifying the job whose leader shall be disconnected.
     * @param resourceRequirementHandling indicating how existing resource requirements for the
     *     corresponding job should be handled
     * @param cause The exception which cause the JobManager failed.
     */
    protected void closeJobManagerConnection(JobID jobId, ResourceRequirementHandling resourceRequirementHandling, Exception cause) {

        JobManagerRegistration jobManagerRegistration = jobManagerRegistrations.remove(jobId);

        if (jobManagerRegistration != null) {
            final ResourceID jobManagerResourceId =
                    jobManagerRegistration.getJobManagerResourceID();
            final JobMasterGateway jobMasterGateway = jobManagerRegistration.getJobManagerGateway();
            final JobMasterId jobMasterId = jobManagerRegistration.getJobMasterId();

            log.info("Disconnect job manager {}@{} for job {} from the resource manager.", jobMasterId, jobMasterGateway.getAddress(), jobId);

            jobManagerHeartbeatManager.unmonitorTarget(jobManagerResourceId);

            jmResourceIdRegistrations.remove(jobManagerResourceId);
            blocklistHandler.deregisterBlocklistListener(jobMasterGateway);

            if (resourceRequirementHandling == ResourceRequirementHandling.CLEAR) {
                slotManager.clearResourceRequirements(jobId);
            }

            // tell the job manager about the disconnect
            jobMasterGateway.disconnectResourceManager(getFencingToken(), cause);
        } else {
            log.debug("There was no registered job manager for job {}.", jobId);
        }
    }

    /**
     * This method should be called by the framework once it detects that a currently registered
     * task executor has failed.
     *
     * @param resourceID Id of the TaskManager that has failed.
     * @param cause The exception which cause the TaskManager failed.
     * @return The {@link WorkerType} of the closed connection, or empty if already removed.
     */
    protected Optional<WorkerType> closeTaskManagerConnection(final ResourceID resourceID, final Exception cause) {

        taskManagerHeartbeatManager.unmonitorTarget(resourceID);

        WorkerRegistration<WorkerType> workerRegistration = taskExecutors.remove(resourceID);

        if (workerRegistration != null) {

            log.info("Closing TaskExecutor connection {} because: {}", resourceID.getStringWithMetadata(), cause.getMessage(), ExceptionUtils.returnExceptionIfUnexpected(cause.getCause()));

            ExceptionUtils.logExceptionIfExcepted(cause.getCause(), log);

            // TODO :: suggest failed task executor to stop itself
            slotManager.unregisterTaskManager(workerRegistration.getInstanceID(), cause);
            clusterPartitionTracker.processTaskExecutorShutdown(resourceID);

            jobManagerRegistrations
                    .values()
                    .forEach(
                            jobManagerRegistration ->
                                    jobManagerRegistration
                                            .getJobManagerGateway()
                                            .disconnectTaskManager(resourceID, cause));

            workerRegistration.getTaskExecutorGateway().disconnectResourceManager(cause);
        } else {
            log.debug("No open TaskExecutor connection {}. Ignoring close TaskExecutor connection. Closing reason was: {}", resourceID.getStringWithMetadata(), cause.getMessage());
        }

        return Optional.ofNullable(workerRegistration).map(WorkerRegistration::getWorker);
    }

    protected void removeJob(JobID jobId, Exception cause) {
        try {
            jobLeaderIdService.removeJob(jobId);
        } catch (Exception e) {
            log.warn(
                    "Could not properly remove the job {} from the job leader id service.",
                    jobId,
                    e);
        }

        if (jobManagerRegistrations.containsKey(jobId)) {
            closeJobManagerConnection(jobId, ResourceRequirementHandling.CLEAR, cause);
        }
    }

    protected void jobLeaderLostLeadership(JobID jobId, JobMasterId oldJobMasterId) {
        if (jobManagerRegistrations.containsKey(jobId)) {
            JobManagerRegistration jobManagerRegistration = jobManagerRegistrations.get(jobId);

            if (Objects.equals(jobManagerRegistration.getJobMasterId(), oldJobMasterId)) {
                closeJobManagerConnection(jobId, ResourceRequirementHandling.RETAIN, new Exception("Job leader lost leadership."));
            } else {
                log.debug("Discarding job leader lost leadership, because a new job leader was found for job {}. ", jobId);
            }
        } else {
            log.debug("Discard job leader lost leadership for outdated leader {} for job {}.", oldJobMasterId, jobId);
        }
    }

    @VisibleForTesting
    public Optional<InstanceID> getInstanceIdByResourceId(ResourceID resourceID) {
        return Optional.ofNullable(taskExecutors.get(resourceID))
                .map(TaskExecutorConnection::getInstanceID);
    }

    protected WorkerType getWorkerByInstanceId(InstanceID instanceId) {
        WorkerType worker = null;
        // TODO: Improve performance by having an index on the instanceId
        for (Map.Entry<ResourceID, WorkerRegistration<WorkerType>> entry :
                taskExecutors.entrySet()) {
            if (entry.getValue().getInstanceID().equals(instanceId)) {
                worker = entry.getValue().getWorker();
                break;
            }
        }

        return worker;
    }

    private enum ResourceRequirementHandling {
        RETAIN,
        CLEAR
    }

    // ------------------------------------------------------------------------
    //  Error Handling
    // ------------------------------------------------------------------------

    /**
     * Notifies the ResourceManager that a fatal error has occurred and it cannot proceed.
     *
     * @param t The exception describing the fatal error
     */
    protected void onFatalError(Throwable t) {
        try {
            log.error("Fatal error occurred in ResourceManager.", t);
        } catch (Throwable ignored) {
        }

        // The fatal error handler implementation should make sure that this call is non-blocking
        fatalErrorHandler.onFatalError(t);
    }

    private void startHeartbeatServices() {
        taskManagerHeartbeatManager = heartbeatServices.createHeartbeatManagerSender(resourceId, new TaskManagerHeartbeatListener(), getMainThreadExecutor(), log);

        jobManagerHeartbeatManager = heartbeatServices.createHeartbeatManagerSender(resourceId, new JobManagerHeartbeatListener(), getMainThreadExecutor(), log);
    }

    private void stopHeartbeatServices() {
        taskManagerHeartbeatManager.stop();
        jobManagerHeartbeatManager.stop();
    }

    // ------------------------------------------------------------------------
    //  Framework specific behavior
    // ------------------------------------------------------------------------

    /**
     * Initializes the framework specific components.
     *
     * @throws ResourceManagerException which occurs during initialization and causes the resource
     *     manager to fail.
     */
    protected abstract void initialize() throws ResourceManagerException;

    /**
     * Terminates the framework specific components.
     *
     * @throws Exception which occurs during termination.
     */
    protected abstract void terminate() throws Exception;

    /**
     * The framework specific code to deregister the application. This should report the
     * application's final status and shut down the resource manager cleanly.
     *
     * <p>This method also needs to make sure all pending containers that are not registered yet are
     * returned.
     *
     * @param finalStatus The application status to report.
     * @param optionalDiagnostics A diagnostics message or {@code null}.
     * @throws ResourceManagerException if the application could not be shut down.
     */
    protected abstract void internalDeregisterApplication(
            ApplicationStatus finalStatus, @Nullable String optionalDiagnostics)
            throws ResourceManagerException;

    /**
     * Get worker node if the worker resource is accepted.
     *
     * @param resourceID The worker resource id
     */
    protected abstract Optional<WorkerType> getWorkerNodeIfAcceptRegistration(
            ResourceID resourceID);

    /**
     * Stops the given worker if supported.
     *
     * @param worker The worker.
     */
    public void stopWorkerIfSupported(WorkerType worker) {
        if (resourceAllocator.isSupported()) {
            resourceAllocator.cleaningUpDisconnectedResource(worker.getResourceID());
        }
    }

    /**
     * Get the ready to serve future of the resource manager.
     *
     * @return The ready to serve future of the resource manager, which indicated whether it is
     *     ready to serve.
     */
    protected abstract CompletableFuture<Void> getReadyToServeFuture();

    protected abstract ResourceAllocator getResourceAllocator();

    /**
     * Set {@link SlotManager} whether to fail unfulfillable slot requests.
     *
     * @param failUnfulfillableRequest whether to fail unfulfillable requests
     */
    protected void setFailUnfulfillableRequest(boolean failUnfulfillableRequest) {
        slotManager.setFailUnfulfillableRequest(failUnfulfillableRequest);
    }

    // ------------------------------------------------------------------------
    //  Static utility classes
    // ------------------------------------------------------------------------

    private static final class JobMasterHeartbeatSender extends HeartbeatSender<Void> {
        private final JobMasterGateway jobMasterGateway;

        private JobMasterHeartbeatSender(JobMasterGateway jobMasterGateway) {
            this.jobMasterGateway = jobMasterGateway;
        }

        @Override
        public CompletableFuture<Void> requestHeartbeat(ResourceID resourceID, Void payload) {
            return jobMasterGateway.heartbeatFromResourceManager(resourceID);
        }
    }

    private static final class TaskExecutorHeartbeatSender extends HeartbeatSender<Void> {
        private final TaskExecutorGateway taskExecutorGateway;

        private TaskExecutorHeartbeatSender(TaskExecutorGateway taskExecutorGateway) {
            this.taskExecutorGateway = taskExecutorGateway;
        }

        @Override
        public CompletableFuture<Void> requestHeartbeat(ResourceID resourceID, Void payload) {
            return taskExecutorGateway.heartbeatFromResourceManager(resourceID);
        }
    }

    private class ResourceEventListenerImpl implements ResourceEventListener {
        @Override
        public void notEnoughResourceAvailable(
                JobID jobId, Collection<ResourceRequirement> acquiredResources) {
            validateRunsInMainThread();

            JobManagerRegistration jobManagerRegistration = jobManagerRegistrations.get(jobId);
            if (jobManagerRegistration != null) {
                jobManagerRegistration
                        .getJobManagerGateway()
                        .notifyNotEnoughResourcesAvailable(acquiredResources);
            }
        }
    }

    private class JobLeaderIdActionsImpl implements JobLeaderIdActions {

        @Override
        public void jobLeaderLostLeadership(final JobID jobId, final JobMasterId oldJobMasterId) {
            runAsync(
                    MdcUtils.wrapRunnable(
                            MdcUtils.asContextData(jobId),
                            () ->
                                    ResourceManager.this.jobLeaderLostLeadership(
                                            jobId, oldJobMasterId)));
        }

        @Override
        public void notifyJobTimeout(final JobID jobId, final UUID timeoutId) {
            runAsync(
                    MdcUtils.wrapRunnable(
                            MdcUtils.asContextData(jobId),
                            () -> {
                                if (jobLeaderIdService.isValidTimeout(jobId, timeoutId)) {
                                    removeJob(
                                            jobId,
                                            new Exception(
                                                    "Job "
                                                            + jobId
                                                            + "was removed because of timeout"));
                                }
                            }));
        }

        @Override
        public void handleError(Throwable error) {
            onFatalError(error);
        }
    }

    private class TaskManagerHeartbeatListener
            implements HeartbeatListener<TaskExecutorHeartbeatPayload, Void> {

        @Override
        public void notifyHeartbeatTimeout(final ResourceID resourceID) {
            final String message =
                    String.format(
                            "The heartbeat of TaskManager with id %s timed out.",
                            resourceID.getStringWithMetadata());
            log.info(message);

            handleTaskManagerConnectionLoss(resourceID, new TimeoutException(message));
        }

        private void handleTaskManagerConnectionLoss(ResourceID resourceID, Exception cause) {
            validateRunsInMainThread();
            closeTaskManagerConnection(resourceID, cause)
                    .ifPresent(ResourceManager.this::stopWorkerIfSupported);
        }

        @Override
        public void notifyTargetUnreachable(ResourceID resourceID) {
            final String message =
                    String.format(
                            "TaskManager with id %s is no longer reachable.",
                            resourceID.getStringWithMetadata());
            log.info(message);

            handleTaskManagerConnectionLoss(resourceID, new ResourceManagerException(message));
        }

        @Override
        public void reportPayload(
                final ResourceID resourceID, final TaskExecutorHeartbeatPayload payload) {
            validateRunsInMainThread();
            final WorkerRegistration<WorkerType> workerRegistration = taskExecutors.get(resourceID);

            if (workerRegistration == null) {
                log.debug(
                        "Received slot report from TaskManager {} which is no longer registered.",
                        resourceID.getStringWithMetadata());
            } else {
                InstanceID instanceId = workerRegistration.getInstanceID();

                slotManager.reportSlotStatus(instanceId, payload.getSlotReport());
                clusterPartitionTracker.processTaskExecutorClusterPartitionReport(
                        resourceID, payload.getClusterPartitionReport());
            }
        }

        @Override
        public Void retrievePayload(ResourceID resourceID) {
            return null;
        }
    }

    private class JobManagerHeartbeatListener implements HeartbeatListener<Void, Void> {

        @Override
        public void notifyHeartbeatTimeout(final ResourceID resourceID) {
            final String message =
                    String.format(
                            "The heartbeat of JobManager with id %s timed out.",
                            resourceID.getStringWithMetadata());
            log.info(message);

            handleJobManagerConnectionLoss(resourceID, new TimeoutException(message));
        }

        private void handleJobManagerConnectionLoss(ResourceID resourceID, Exception cause) {
            validateRunsInMainThread();
            if (jmResourceIdRegistrations.containsKey(resourceID)) {
                JobManagerRegistration jobManagerRegistration =
                        jmResourceIdRegistrations.get(resourceID);

                if (jobManagerRegistration != null) {
                    try (MdcUtils.MdcCloseable ignored =
                            MdcUtils.withContext(
                                    MdcUtils.asContextData(jobManagerRegistration.getJobID()))) {
                        closeJobManagerConnection(
                                jobManagerRegistration.getJobID(),
                                ResourceRequirementHandling.RETAIN,
                                cause);
                    }
                }
            }
        }

        @Override
        public void notifyTargetUnreachable(ResourceID resourceID) {
            final String message =
                    String.format(
                            "JobManager with id %s is no longer reachable.",
                            resourceID.getStringWithMetadata());
            log.info(message);

            handleJobManagerConnectionLoss(resourceID, new ResourceManagerException(message));
        }

        @Override
        public void reportPayload(ResourceID resourceID, Void payload) {
            // nothing to do since there is no payload
        }

        @Override
        public Void retrievePayload(ResourceID resourceID) {
            return null;
        }
    }

    private class ResourceManagerBlocklistContext implements BlocklistContext {
        @Override
        public void blockResources(Collection<BlockedNode> blockedNodes) {}

        @Override
        public void unblockResources(Collection<BlockedNode> unBlockedNodes) {
            // when a node is unblocked, we should trigger the resource requirements because the
            // slots on this node become available again.
            slotManager.triggerResourceRequirementsCheck();
        }
    }

    // ------------------------------------------------------------------------
    //  Resource Management
    // ------------------------------------------------------------------------

    @Override
    public void onNewTokensObtained(byte[] tokens) throws Exception {
        latestTokens.set(tokens);

        log.info("Updating delegation tokens for {} task manager(s).", taskExecutors.size());

        if (!taskExecutors.isEmpty()) {
            final List<CompletableFuture<Acknowledge>> futures =
                    new ArrayList<>(taskExecutors.size());

            for (Map.Entry<ResourceID, WorkerRegistration<WorkerType>> workerRegistrationEntry :
                    taskExecutors.entrySet()) {
                WorkerRegistration<WorkerType> registration = workerRegistrationEntry.getValue();
                log.info("Updating delegation tokens for node {}.", registration.getNodeId());
                final TaskExecutorGateway taskExecutorGateway =
                        registration.getTaskExecutorGateway();
                futures.add(taskExecutorGateway.updateDelegationTokens(getFencingToken(), tokens));
            }

            FutureUtils.combineAll(futures).get();
        }
    }
}
