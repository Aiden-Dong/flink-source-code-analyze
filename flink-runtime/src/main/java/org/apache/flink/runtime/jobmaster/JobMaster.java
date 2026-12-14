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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.events.Events;
import org.apache.flink.queryablestate.KvStateID;
import org.apache.flink.runtime.accumulators.AccumulatorSnapshot;
import org.apache.flink.runtime.blob.BlobWriter;
import org.apache.flink.runtime.blocklist.BlockedNode;
import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.blocklist.BlocklistHandler;
import org.apache.flink.runtime.blocklist.BlocklistUtils;
import org.apache.flink.runtime.checkpoint.CheckpointMetrics;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.checkpoint.SubTaskInitializationMetrics;
import org.apache.flink.runtime.checkpoint.TaskStateSnapshot;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.heartbeat.HeartbeatListener;
import org.apache.flink.runtime.heartbeat.HeartbeatManager;
import org.apache.flink.runtime.heartbeat.HeartbeatReceiver;
import org.apache.flink.runtime.heartbeat.HeartbeatSender;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.heartbeat.NoOpHeartbeatManager;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.io.network.partition.JobMasterPartitionTracker;
import org.apache.flink.runtime.io.network.partition.PartitionTrackerFactory;
import org.apache.flink.runtime.io.network.partition.ResultPartitionID;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobmanager.OnCompletionActions;
import org.apache.flink.runtime.jobmanager.PartitionProducerDisposedException;
import org.apache.flink.runtime.jobmaster.factories.JobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.jobmaster.slotpool.BlocklistDeclarativeSlotPoolFactory;
import org.apache.flink.runtime.jobmaster.slotpool.DeclarativeSlotPoolFactory;
import org.apache.flink.runtime.jobmaster.slotpool.DefaultDeclarativeSlotPoolFactory;
import org.apache.flink.runtime.jobmaster.slotpool.SlotPoolService;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalListener;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalService;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.messages.checkpoint.DeclineCheckpoint;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.query.KvStateLocation;
import org.apache.flink.runtime.query.UnknownKvStateLocation;
import org.apache.flink.runtime.registration.RegisteredRpcConnection;
import org.apache.flink.runtime.registration.RegistrationResponse;
import org.apache.flink.runtime.registration.RetryingRegistration;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.FencedRpcEndpoint;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.rpc.RpcServiceUtils;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.scheduler.SchedulerNG;
import org.apache.flink.runtime.shuffle.JobShuffleContext;
import org.apache.flink.runtime.shuffle.JobShuffleContextImpl;
import org.apache.flink.runtime.shuffle.PartitionWithMetrics;
import org.apache.flink.runtime.shuffle.ShuffleDescriptor;
import org.apache.flink.runtime.shuffle.ShuffleMaster;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TaskExecutorToJobManagerHeartbeatPayload;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.TaskExecutionState;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation.ResolutionMode;
import org.apache.flink.runtime.taskmanager.UnresolvedTaskManagerLocation;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.FutureUtils;

import org.slf4j.Logger;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.checkpoint.TaskStateSnapshot.deserializeTaskStateSnapshot;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 **************
 *
 * JobMaster 是 单个作业运行的大脑，协调所有与作业执行相关的组件（Scheduler、SlotPool、TaskManager、Checkpoint 等），是作业级别的核心管理组件。
 *
 * JobMaster (作业级别) ← 单个作业的核心管理者
 *     ├── SchedulerNG (调度器)
 *     │   └── ExecutionGraph (执行图)
 *     ├── SlotPoolService (资源池)
 *     ├── CheckpointCoordinator (Checkpoint 协调)
 *     ├── ShuffleMaster (数据交换)
 *     └── 与 TaskManager 通信
 *------------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 1: JobMaster 启动                                                       │
 * └─────────────────────────────────────────────────────────────────────────────┘
 * Dispatcher.submitJob(JobGraph)
 *          │
 *          ├─> 创建 JobMasterServiceLeadershipRunner
 *          ├─> 参与 Leader 选举
 *          └─> grantLeadership() 获得 Leadership
 *                     │
 *                     ├─> 创建 JobMasterServiceProcess
 *                     └─> 创建 JobMaster 实例
 *                               │
 *                               ├─> 构造函数初始化组件:
 *                               │   ├─ SchedulerNG (调度器)
 *                               │   ├─ SlotPoolService (资源池)
 *                               │   ├─ ShuffleMaster (数据交换)
 *                               │   └─ PartitionTracker (分区跟踪)
 *                               └─> start() 启动 RPC 服务
 *                                         └─> onStart()
 *                                                 └─> startJobExecution()
 *-----------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 2: 作业执行准备 (startJobExecution)                                       │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *  startJobExecution()
 *          │
 *          ├─> shuffleMaster.registerJob()  // 注册 Shuffle 服务
 *          ├─> startJobMasterServices()     // 启动心跳管理器
 *          │   ├─ taskManagerHeartbeatManager
 *          │   └─ resourceManagerHeartbeatManager
 *          └─> startScheduling()
 *                     └─> schedulerNG.startScheduling()  // 核心调度逻辑
 *----------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 3: 调度器启动 (SchedulerNG.startScheduling)                              │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 *   SchedulerNG.startScheduling()
 *          │
 *          ├─> 从 JobGraph 创建 ExecutionGraph
 *          │   ├─ JobVertex → ExecutionJobVertex
 *          │   ├─ ExecutionJobVertex → ExecutionVertex[]
 *          │   └─ ExecutionVertex → Execution (执行尝试)
 *          │
 *          ├─> 初始化 CheckpointCoordinator (如果启用 Checkpoint)
 *          ├─> 计算资源需求
 *          │   └─ 向 SlotPool 请求 Slot
 *          └─> 开始调度 Task
 *                     └─> allocateSlotsAndDeploy()
 *----------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 4: 资源分配 (Slot 分配)                                                  │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 *   SlotPool 资源分配流程:
 *
 *   ┌──────────────┐         ┌──────────────┐         ┌───────────────┐
 *   │  JobMaster   │         │  SlotPool    │         │ResourceManager│
 *   └──────┬───────┘         └──────┬───────┘         └──────┬────────┘
 *          │ requestSlot()          │                        │
 *          ├───────────────────────>│                        │
 *          │                        │ requestSlot()          │
 *          │                        ├───────────────────────>│
 *          │                        │                        │ 分配 TaskManager, 启动 Container
 *          │                        │<───────────────────────┤
 *          │                        │  SlotOffer             │
 *          │<───────────────────────┤                        │
 *          │  SlotOffer             │                        │
 *---------------------------------------------------------------------------------
 * ┌──────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 5: Task 部署                                                             │
 * └──────────────────────────────────────────────────────────────────────────────┘
 *
 *   allocateSlotsAndDeploy()
 *          │
 *          ├─> 为每个 Execution 分配 Slot
 *          └─> deploy(Execution)
 *                     │
 *                     ├─> 创建 TaskDeploymentDescriptor
 *                     │   ├─ Task 配置信息
 *                     │   ├─ 输入 Gate 描述符
 *                     │   ├─ 输出 Partition 描述符
 *                     │   └─ Checkpoint 状态
 *                     │
 *                     └─> TaskExecutorGateway.submitTask(TaskDeploymentDescriptor)
 *                               │
 *                               └─> TaskManager 接收并启动 Task
 *--------------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 6: Task 执行监控                                                         │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *   Task 执行状态流转:
 *       CREATED → SCHEDULED → DEPLOYING → INITIALIZING → RUNNING → FINISHED
 *                                           ↓
 *                                     FAILED/CANCELED
 *   TaskManager 向 JobMaster 报告状态:
 *   ┌──────────────┐                    ┌──────────────┐
 *   │ TaskManager  │                    │  JobMaster   │
 *   └──────┬───────┘                    └──────┬───────┘
 *          │                                   │
 *          │ updateTaskExecutionState()        │
 *          ├──────────────────────────────────>│
 *          │      (DEPLOYING → RUNNING)        │
 *          │                                   ├─> schedulerNG.updateTaskExecutionState()
 *          │                                   ├─> 更新 ExecutionGraph
 *          │                                   ├─> 触发后续调度决策
 *          │<──────────────────────────────────┤
 *          │       Acknowledge                 │
 *--------------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 7: Checkpoint 协调 (流式作业)                                             │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *   CheckpointCoordinator 定期触发 Checkpoint:
 *
 *   JobMaster (CheckpointCoordinator)
 *          │
 *          ├─> triggerCheckpoint()
 *          │        │
 *          │        ├─> 向所有 Source Task 发送 Checkpoint Barrier
 *          │        └─> Task 执行 Checkpoint:
 *          │                 ├─ 保存 State 到 StateBackend
 *          │                 ├─- 向下游传播 Barrier
 *          │                 └─> 报告 acknowledgeCheckpoint()
 *          │
 *          ├─> 收集所有 Task 的 Checkpoint 确认
 *          └─> completePendingCheckpoint()
 *                   │
 *                   └─> 持久化 Checkpoint 元数据到外部存储
 *---------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 8: 数据交换 (Shuffle)                                                    │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *   上游 Task 生产数据:
 *
 *   Task (Producer)
 *          │
 *          ├─> 写入 ResultPartition
 *          │        └─> 通知 JobMaster 分区可用
 *   JobMaster.scheduleOrUpdateConsumers()
 *          └─> 调度下游 Task
 *
 *   下游 Task 消费数据:
 *
 *   Task (Consumer)
 *          │
 *          ├─> 向 JobMaster 请求 InputChannel 位置
 *          │        └─> JobMaster.requestPartitionState()
 *          └─> 从 TaskManager 读取数据
 * -------------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 9: 故障恢复                                                              │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *   Task 失败处理:
 *
 *   TaskManager 报告 Task FAILED
 *          │
 *          └─> JobMaster.updateTaskExecutionState(FAILED)
 *                     └─> SchedulerNG.handleTaskFailure()
 *                               │
 *                               ├─> FailoverStrategy 计算需要重启的 Task (Region Failover / Full Restart)
 *                               ├─> 取消相关 Task
 *                               ├─> 从 Checkpoint 恢复状态
 *                               └─> 重新调度 Task
 * -----------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │ 阶段 10: 作业完成                                                             │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 *   所有 Task 完成:
 *
 *   最后一个 Task 报告 FINISHED
 *          │
 *          └─> JobMaster.updateTaskExecutionState(FINISHED)
 *                     │
 *                     └─> SchedulerNG 检测到所有 Task 完成
 *                               │
 *                               ├─> 归档 ExecutionGraph
 *                               ├─> 清理资源 (释放 Slot)
 *                               ├─> 通知 jobCompletionActions
 *                               └─> Dispatcher 持久化作业结果到 JobResultStore
 *-----------------------------------------------------------------------------------
 * ╔═════════════════════════════════════════════════════════════════════════════╗
 * ║                         核心组件交互总结                                       ║
 * ╚═════════════════════════════════════════════════════════════════════════════╝
 *
 *   ┌─────────────────────────────────────────────────────────────────────┐
 *   │                          JobMaster                                  │
 *   │  ┌────────────────────────────────────────────────────────────┐     │
 *   │  │                      SchedulerNG                           │     │
 *   │  │  ┌──────────────────────────────────────────────────┐      │     │
 *   │  │  │            ExecutionGraph                        │      │     │
 *   │  │  │  ┌────────────┐  ┌────────────┐  ┌────────────┐  │      │     │
 *   │  │  │  │ Execution  │  │ Execution  │  │ Execution  │  │      │     │
 *   │  │  │  │  (Task 1)  │  │  (Task 2)  │  │  (Task 3)  │  │      │     │
 *   │  │  │  └────────────┘  └────────────┘  └────────────┘  │      │     │
 *   │  │  └──────────────────────────────────────────────────┘      │     │
 *   │  │                                                            │     │
 *   │  │     CheckpointCoordinator  │  FailoverStrategy             │     │
 *   │  └────────────────────────────────────────────────────────────┘     │
 *   │                                                                     │
 *   │      SlotPoolService  │  ShuffleMaster  │  PartitionTracker         │
 *   └─────────────────────────────────────────────────────────────────────┘
 *            │                    │                   │
 *            │                    │                   │
 *   ┌────────▼────────┐  ┌────────▼────────┐  ┌───────▼────────┐
 *   │ ResourceManager │  │  TaskManager 1  │  │ TaskManager 2  │
 *   └─────────────────┘  └─────────────────┘  └────────────────┘
 * -----------------------------------------------------------------------------------
 */

public class JobMaster extends FencedRpcEndpoint<JobMasterId>
        implements JobMasterGateway, JobMasterService {

    /** Default names for Flink's distributed components. */
    public static final String JOB_MANAGER_NAME = "jobmanager";

    // ------------------------------------------------------------------------

    // ============ 作业信息 ============
    private final ExecutionPlan executionPlan;                       // 作业执行计划
    private final JobMasterConfiguration jobMasterConfiguration;     // JobMaster 配置
    private final ResourceID resourceId;                             // JobMaster 的资源 ID
    private final long initializationTimestamp;                      // 初始化时间戳

    // ============ 调度器 ============
    // 负责:
    // - ExecutionGraph 管理
    // - 任务调度决策
    // - Slot 分配
    // - 故障恢复
    private final SchedulerNG schedulerNG;                          // 调度器 (DefaultScheduler)

    // ============ 资源管理 ============

    // 负责:
    // - 管理可用 Slot
    // - 向 ResourceManager 声明资源需求
    // - 接收 ResourceManager offer 的 Slot
    // - 分配 Slot 给任务
    private final SlotPoolService slotPoolService;                  // Slot 池服务

    private final LeaderRetrievalService resourceManagerLeaderRetriever;     //  用于发现当前的 ResourceManager Leader
    @Nullable private ResourceManagerAddress resourceManagerAddress;         //  ResouceManager  访问地址
    @Nullable private ResourceManagerConnection resourceManagerConnection;   //  与 ResourceManager 的连接
    @Nullable private EstablishedResourceManagerConnection establishedResourceManagerConnection;  // 已建立的 ResourceManager 连接

    // ============ TaskManager 管理 ============

    private final Map<ResourceID, TaskManagerRegistration> registeredTaskManagers;                                        // 所有已注册的 TaskManager
    private HeartbeatManager<TaskExecutorToJobManagerHeartbeatPayload, AllocatedSlotReport> taskManagerHeartbeatManager;   // TaskManager 心跳管理器

    // ============ Shuffle 管理 ============
    private final ShuffleMaster<?> shuffleMaster;                     // Shuffle 服务
    private final JobMasterPartitionTracker partitionTracker;         // 跟踪作业的 ResultPartition

    // ============ 部署跟踪 ============
    private final ExecutionDeploymentTracker executionDeploymentTracker;        // 跟踪哪些 Execution 已经部署到哪些 TaskManager
    private final ExecutionDeploymentReconciler executionDeploymentReconciler;  // 协调 Execution 的部署状态

    // ============ 监控与指标 ============
    private final JobManagerJobMetricGroup jobManagerJobMetricGroup;          // 作业指标组
    private final Map<String, Object> accumulators;                           // 累加器
    private final JobManagerJobStatusListener jobStatusListener;              // 作业状态监听器

    // ============ 高可用 ============
    private final HighAvailabilityServices highAvailabilityServices;          // 高可用服务

    // ============ 其他服务 ============
    private final HeartbeatServices heartbeatServices;                        // 心跳服务
    private final BlobWriter blobWriter;                                      // blob 存储
    private final FatalErrorHandler fatalErrorHandler;                        // 致命错误处理
    private final BlocklistHandler blocklistHandler;                          // 黑名单处理器

    private final Duration rpcTimeout;

    private final ScheduledExecutorService futureExecutor;
    private final Executor ioExecutor;
    private final OnCompletionActions jobCompletionActions;
    private final ClassLoader userCodeLoader;
    private final boolean retrieveTaskManagerHostName;

    private final Collection<FailureEnricher> failureEnrichers;

    // -------- Mutable fields ---------
    private HeartbeatManager<Void, Void> resourceManagerHeartbeatManager;

    private final Map<ResultPartitionID, PartitionWithMetrics> fetchedPartitionsWithMetrics = new HashMap<>();

    /**
     * A flag that indicates whether to fetch and retain partitions on task managers. This will
     * apply to future TaskManager registrations as well as already registered TaskManagers. The
     * flag will be set to true when starting batch job recovery and set to false after all required
     * partitions, as defined in {@code requireToFetchPartitions}, are either fetched or when a
     * timeout occurs.
     */
    private boolean fetchAndRetainPartitions = false;
    private Set<ResultPartitionID> partitionsToFetch;
    private CompletableFuture<Collection<PartitionWithMetrics>> fetchPartitionsFuture;

    // ------------------------------------------------------------------------

    public JobMaster(
            RpcService rpcService,
            JobMasterId jobMasterId,
            JobMasterConfiguration jobMasterConfiguration,
            ResourceID resourceId,
            ExecutionPlan executionPlan,
            HighAvailabilityServices highAvailabilityService,
            SlotPoolServiceSchedulerFactory slotPoolServiceSchedulerFactory,
            JobManagerSharedServices jobManagerSharedServices,
            HeartbeatServices heartbeatServices,
            JobManagerJobMetricGroupFactory jobMetricGroupFactory,
            OnCompletionActions jobCompletionActions,
            FatalErrorHandler fatalErrorHandler,
            ClassLoader userCodeLoader,
            ShuffleMaster<?> shuffleMaster,
            PartitionTrackerFactory partitionTrackerFactory,
            ExecutionDeploymentTracker executionDeploymentTracker,
            ExecutionDeploymentReconciler.Factory executionDeploymentReconcilerFactory,
            BlocklistHandler.Factory blocklistHandlerFactory,
            Collection<FailureEnricher> failureEnrichers,
            long initializationTimestamp)
            throws Exception {

        super(rpcService, RpcServiceUtils.createRandomName(JOB_MANAGER_NAME),
                jobMasterId, MdcUtils.asContextData(executionPlan.getJobID()));

        final ExecutionDeploymentReconciliationHandler executionStateReconciliationHandler = new ExecutionDeploymentReconciliationHandler() {

                    @Override
                    public void onMissingDeploymentsOf(Collection<ExecutionAttemptID> executionAttemptIds, ResourceID host) {

                        log.debug("Failing deployments {} due to no longer being deployed.", executionAttemptIds);

                        for (ExecutionAttemptID executionAttemptId : executionAttemptIds) {
                            schedulerNG.updateTaskExecutionState(new TaskExecutionState(executionAttemptId, ExecutionState.FAILED, new FlinkException(String.format("Execution %s is unexpectedly no longer running on task executor %s.", executionAttemptId, host))));
                        }
                    }

                    @Override
                    public void onUnknownDeploymentsOf(Collection<ExecutionAttemptID> executionAttemptIds, ResourceID host) {

                        log.debug("Canceling left-over deployments {} on task executor {}.", executionAttemptIds, host);

                        for (ExecutionAttemptID executionAttemptId : executionAttemptIds) {
                            TaskManagerRegistration taskManagerRegistration = registeredTaskManagers.get(host);
                            if (taskManagerRegistration != null) {
                                taskManagerRegistration.getTaskExecutorGateway().cancelTask(executionAttemptId, rpcTimeout);
                            }
                        }
                    }
                };

        final String jobName = executionPlan.getName();
        final JobID jid = executionPlan.getJobID();

        this.executionPlan = checkNotNull(executionPlan);

        log.info("Initializing job '{}' ({}).", jobName, jid);

        this.executionDeploymentTracker = executionDeploymentTracker;
        this.executionDeploymentReconciler = executionDeploymentReconcilerFactory.create(executionStateReconciliationHandler);

        this.jobMasterConfiguration = checkNotNull(jobMasterConfiguration);
        this.resourceId = checkNotNull(resourceId);
        this.rpcTimeout = jobMasterConfiguration.getRpcTimeout();
        this.highAvailabilityServices = checkNotNull(highAvailabilityService);
        this.blobWriter = jobManagerSharedServices.getBlobWriter();
        this.futureExecutor = MdcUtils.scopeToJob(jid, jobManagerSharedServices.getFutureExecutor());
        this.ioExecutor = MdcUtils.scopeToJob(jid, jobManagerSharedServices.getIoExecutor());
        this.jobCompletionActions = checkNotNull(jobCompletionActions);
        this.fatalErrorHandler = checkNotNull(fatalErrorHandler);
        this.userCodeLoader = checkNotNull(userCodeLoader);
        this.initializationTimestamp = initializationTimestamp;

        this.retrieveTaskManagerHostName = jobMasterConfiguration.getConfiguration().get(JobManagerOptions.RETRIEVE_TASK_MANAGER_HOSTNAME);

        resourceManagerLeaderRetriever = highAvailabilityServices.getResourceManagerLeaderRetriever();

        this.registeredTaskManagers = new HashMap<>();

        this.blocklistHandler = blocklistHandlerFactory.create(new JobMasterBlocklistContext(), this::getNodeIdOfTaskManager, getMainThreadExecutor(), log);

        this.slotPoolService = checkNotNull(slotPoolServiceSchedulerFactory) .createSlotPoolService(jid,
                                createDeclarativeSlotPoolFactory(jobMasterConfiguration.getConfiguration()), getMainThreadExecutor());

        this.partitionTracker = checkNotNull(partitionTrackerFactory).create(
                resourceID -> {
                                    return Optional.ofNullable(registeredTaskManagers.get(resourceID)).map(TaskManagerRegistration::getTaskExecutorGateway);
                });

        this.shuffleMaster = checkNotNull(shuffleMaster);

        this.jobManagerJobMetricGroup = jobMetricGroupFactory.create(executionPlan);
        this.jobStatusListener = new JobManagerJobStatusListener();

        this.failureEnrichers = checkNotNull(failureEnrichers);

        JobStatusListener schedulerListener = JobStatusListener.combine(
                jobStatusListener,

                (jobId, newJobStatus, timestamp) ->
                        jobManagerJobMetricGroup.addEvent(
                                Events.JobStatusChangeEvent.builder(JobMaster.class)
                                        .setObservedTsMillis(timestamp)
                                        .setSeverity("INFO")
                                        .setAttribute("newJobStatus", newJobStatus.name()))
        );

        this.schedulerNG = createScheduler(slotPoolServiceSchedulerFactory, executionDeploymentTracker,
                jobManagerJobMetricGroup, schedulerListener);

        this.heartbeatServices = checkNotNull(heartbeatServices);
        this.taskManagerHeartbeatManager = NoOpHeartbeatManager.getInstance();
        this.resourceManagerHeartbeatManager = NoOpHeartbeatManager.getInstance();

        this.resourceManagerConnection = null;
        this.establishedResourceManagerConnection = null;

        this.accumulators = new HashMap<>();
    }

    private SchedulerNG createScheduler(
            SlotPoolServiceSchedulerFactory slotPoolServiceSchedulerFactory,
            ExecutionDeploymentTracker executionDeploymentTracker,
            JobManagerJobMetricGroup jobManagerJobMetricGroup,
            JobStatusListener jobStatusListener)
            throws Exception {

        final SchedulerNG scheduler = slotPoolServiceSchedulerFactory.createScheduler(log, executionPlan, ioExecutor,
                jobMasterConfiguration.getConfiguration(), slotPoolService, futureExecutor, userCodeLoader,
                highAvailabilityServices.getCheckpointRecoveryFactory(), rpcTimeout, blobWriter, jobManagerJobMetricGroup,
                jobMasterConfiguration.getSlotRequestTimeout(), shuffleMaster, partitionTracker, executionDeploymentTracker,
                initializationTimestamp, getMainThreadExecutor(), fatalErrorHandler, jobStatusListener, failureEnrichers,
                blocklistHandler::addNewBlockedNodes);

        return scheduler;
    }

    // =======================================================================================
    // 生命周期管理
    // =======================================================================================

    /*********************************
     * 作用: JobMaster 启动时调用
     *   - 启动 SlotPoolService
     *   - 启动 Scheduler
     *   - 开始寻找 ResourceManager
     *   - 启动心跳服务
     *********************************/
    @Override
    protected void onStart() throws JobMasterException {
        try {
            startJobExecution();
        } catch (Exception e) {
            final JobMasterException jobMasterException = new JobMasterException("Could not start the JobMaster.", e);
            handleJobMasterError(jobMasterException);
            throw jobMasterException;
        }
    }

    /*********************************
     // 作用: JobMaster 停止时调用
     // - 停止 Scheduler
     // - 断开所有连接
     // - 清理资源
     *********************************/
    @Override
    public CompletableFuture<Void> onStop() {
        try (MdcUtils.MdcCloseable ignored =
                     MdcUtils.withContext(MdcUtils.asContextData(executionPlan.getJobID()))) {
            log.info("Stopping the JobMaster for job '{}' ({}).", executionPlan.getName(), executionPlan.getJobID());

            // make sure there is a graceful exit
            return stopJobExecution(
                    new FlinkException(String.format("Stopping JobMaster for job '%s' (%s).", executionPlan.getName(), executionPlan.getJobID())))
                    .exceptionally(
                            exception -> {
                                throw new CompletionException(new JobMasterException("Could not properly stop the JobMaster.", exception));
                            });
        }
    }

    /*********************************
     // 作用: 取消作业
     // - 调用 Scheduler 取消所有任务
     // - 释放所有 Slot
     // - 清理状态
     *********************************/
    @Override
    public CompletableFuture<Acknowledge> cancel(Duration timeout) {
        schedulerNG.cancel();

        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    // =======================================================================================
    // 任务状态更新
    // =======================================================================================

    /************************************************************************
     // 作用: 接收 TaskManager 发来的任务状态更新
     // 参数: taskExecutionState - 任务执行状态 (RUNNING, FINISHED, FAILED 等)
     // - 转发给 Scheduler 更新 ExecutionGraph
     // - 触发后续调度决策 (如失败重启)
     // 调用方: TaskExecutor
     // 示例状态: SCHEDULED → DEPLOYING → RUNNING → FINISHED
     *****************************************************************************/
    @Override
    public CompletableFuture<Acknowledge> updateTaskExecutionState(final TaskExecutionState taskExecutionState) {
        FlinkException taskExecutionException;
        try {
            checkNotNull(taskExecutionState, "taskExecutionState");

            if (schedulerNG.updateTaskExecutionState(taskExecutionState)) {
                return CompletableFuture.completedFuture(Acknowledge.get());
            } else {
                taskExecutionException = new ExecutionGraphException("The execution attempt " + taskExecutionState.getID() + " was not found.");
            }
        } catch (Exception e) {
            taskExecutionException = new JobMasterException("Could not update the state of task execution for JobMaster.", e);
            handleJobMasterError(taskExecutionException);
        }
        return FutureUtils.completedExceptionally(taskExecutionException);
    }

    /*******************************************************
     * 作用: 通知某个任务的输入数据已结束
     *   - 用于 Batch 模式优化
     *   - 可以提前释放上游资源
     *******************************************************/
    @Override
    public void notifyEndOfData(final ExecutionAttemptID executionAttempt) {
        schedulerNG.notifyEndOfData(executionAttempt);
    }

    /*************************************************************
     * 作用: 任务请求下一个输入分片 (用于 Source 算子)
     *   - 从 InputSplitAssigner 获取下一个分片
     *   - 返回序列化的 InputSplit
     * 调用方: SourceStreamTask
     **************************************************************/
    @Override
    public CompletableFuture<SerializedInputSplit> requestNextInputSplit(final JobVertexID vertexID, final ExecutionAttemptID executionAttempt) {

        try {

            return CompletableFuture.completedFuture(schedulerNG.requestNextInputSplit(vertexID, executionAttempt));

        } catch (IOException e) {
            log.warn("Error while requesting next input split", e);
            return FutureUtils.completedExceptionally(e);
        }
    }

    /*************************************************************
     // 作用: 查询分区状态
     // - 检查上游分区是否可用
     // - 用于动态调度决策
     **************************************************************/
    @Override
    public CompletableFuture<ExecutionState> requestPartitionState(final IntermediateDataSetID intermediateResultId, final ResultPartitionID resultPartitionId) {

        try {
            return CompletableFuture.completedFuture(
                    schedulerNG.requestPartitionState(intermediateResultId, resultPartitionId));
        } catch (PartitionProducerDisposedException e) {
            log.info("Error while requesting partition state", e);
            return FutureUtils.completedExceptionally(e);
        }
    }


    // ============================================================
    // Slot 分配和管理
    // ============================================================

    /**
     // 作用: 接收 ResourceManager offer 的 Slot
     // 参数:
     // - taskManagerId: 提供 Slot 的 TaskManager
     // - slots: 提供的 Slot 列表
     // 流程:
     // 1. SlotPool 接收 Slot offer
     // 2. 匹配待处理的 Slot 请求
     // 3. 分配给对应的 ExecutionVertex
     // 4. 返回接受的 Slot 列表
     // 调用方: ResourceManager
     */
    @Override
    public CompletableFuture<Collection<SlotOffer>> offerSlots(final ResourceID taskManagerId, final Collection<SlotOffer> slots, final Duration timeout) {

        TaskManagerRegistration taskManagerRegistration = registeredTaskManagers.get(taskManagerId);

        if (taskManagerRegistration == null) {
            return FutureUtils.completedExceptionally(new Exception("Unknown TaskManager " + taskManagerId));
        }

        final RpcTaskManagerGateway rpcTaskManagerGateway = new RpcTaskManagerGateway(taskManagerRegistration.getTaskExecutorGateway(), getFencingToken());

        return CompletableFuture.completedFuture(slotPoolService.offerSlots(taskManagerRegistration.getTaskManagerLocation(), rpcTaskManagerGateway, slots));
    }

    /************************************************************************
     // 作用: 标记某个 Slot 失败
     // - 释放 Slot
     // - 触发任务重新调度
     *************************************************************************/
    @Override
    public void failSlot(final ResourceID taskManagerId, final AllocationID allocationId, final Exception cause) {

        if (registeredTaskManagers.containsKey(taskManagerId)) {
            internalFailAllocation(taskManagerId, allocationId, cause);
        } else {
            log.warn("Cannot fail slot " + allocationId + " because the TaskManager " + taskManagerId + " is unknown.");
        }
    }

    private void internalFailAllocation(@Nullable ResourceID resourceId, AllocationID allocationId, Exception cause) {

        final Optional<ResourceID> resourceIdOptional = slotPoolService.failAllocation(resourceId, allocationId, cause);

        resourceIdOptional.ifPresent(
                taskManagerId -> {
                    if (!partitionTracker.isTrackingPartitionsFor(taskManagerId)) {
                        releaseEmptyTaskManager(taskManagerId);
                    }
                });
    }


    /**********************************************
     // 作用: 断开与 TaskManager 的连接
     // - 释放该 TM 上的所有 Slot
     // - 失败运行在该 TM 上的所有任务
     // 调用时机: TaskManager 下线、超时、异常
     ***********************************************/
    @Override
    public CompletableFuture<Acknowledge> disconnectTaskManager(final ResourceID resourceID, final Exception cause) {

        taskManagerHeartbeatManager.unmonitorTarget(resourceID);
        slotPoolService.releaseTaskManager(resourceID, cause);
        partitionTracker.stopTrackingPartitionsFor(resourceID);

        TaskManagerRegistration taskManagerRegistration = registeredTaskManagers.remove(resourceID);

        if (taskManagerRegistration != null) {
            log.info("Disconnect TaskExecutor {} because: {}", resourceID.getStringWithMetadata(), cause.getMessage(), ExceptionUtils.returnExceptionIfUnexpected(cause.getCause()));
            ExceptionUtils.logExceptionIfExcepted(cause.getCause(), log);

            taskManagerRegistration.getTaskExecutorGateway().disconnectJobManager(executionPlan.getJobID(), cause);
        }

        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    // ============================================================
    // TaskManager 注册和心跳
    // ============================================================

    /********************************************************************
     // 作用: 接收 TaskManager 注册请求
     // 参数: taskExecutorRegistration - TM 注册信息 (资源、地址等)
     // 流程:
     // 1. 验证 TM 信息
     // 2. 记录到 registeredTaskManagers
     // 3. 启动心跳监控
     // 4. 返回 TaskManagerRegistrationSuccess
     // 调用方: TaskExecutor
     *****************************************************************/
    @Override
    public CompletableFuture<RegistrationResponse> registerTaskManager(final JobID jobId,
            final TaskManagerRegistrationInformation taskManagerRegistrationInformation,
            final Duration timeout) {

        if (!executionPlan.getJobID().equals(jobId)) {

            log.debug("Rejecting TaskManager registration attempt because of wrong job id {}.", jobId);

            return CompletableFuture.completedFuture(new JMTMRegistrationRejection(String.format("The JobManager is not responsible for job %s. Maybe the TaskManager used outdated connection information.", jobId)));
        }

        final TaskManagerLocation taskManagerLocation;
        try {

            taskManagerLocation = resolveTaskManagerLocation(taskManagerRegistrationInformation.getUnresolvedTaskManagerLocation());

        } catch (FlinkException exception) {
            log.error("Could not accept TaskManager registration.", exception);
            return CompletableFuture.completedFuture(new RegistrationResponse.Failure(exception));
        }

        final ResourceID taskManagerId = taskManagerLocation.getResourceID();
        final UUID sessionId = taskManagerRegistrationInformation.getTaskManagerSession();
        final TaskManagerRegistration taskManagerRegistration =
                registeredTaskManagers.get(taskManagerId);

        if (taskManagerRegistration != null) {
            if (taskManagerRegistration.getSessionId().equals(sessionId)) {
                log.debug(
                        "Ignoring registration attempt of TaskManager {} with the same session id {}.",
                        taskManagerId,
                        sessionId);
                final RegistrationResponse response = new JMTMRegistrationSuccess(resourceId);
                return CompletableFuture.completedFuture(response);
            } else {
                disconnectTaskManager(
                        taskManagerId,
                        new FlinkException(
                                String.format(
                                        "A registered TaskManager %s re-registered with a new session id. This indicates a restart of the TaskManager. Closing the old connection.",
                                        taskManagerId)));
            }
        }

        CompletableFuture<RegistrationResponse> registrationResponseFuture =
                getRpcService()
                        .connect(
                                taskManagerRegistrationInformation.getTaskManagerRpcAddress(),
                                TaskExecutorGateway.class)
                        .handleAsync(
                                (TaskExecutorGateway taskExecutorGateway, Throwable throwable) -> {
                                    if (throwable != null) {
                                        return new RegistrationResponse.Failure(throwable);
                                    }

                                    slotPoolService.registerTaskManager(taskManagerId);
                                    registeredTaskManagers.put(
                                            taskManagerId,
                                            TaskManagerRegistration.create(
                                                    taskManagerLocation,
                                                    taskExecutorGateway,
                                                    sessionId));

                                    // monitor the task manager as heartbeat target
                                    taskManagerHeartbeatManager.monitorTarget(
                                            taskManagerId,
                                            new TaskExecutorHeartbeatSender(taskExecutorGateway));

                                    return new JMTMRegistrationSuccess(resourceId);
                                },
                                getMainThreadExecutor());

        if (fetchAndRetainPartitions) {
            registrationResponseFuture.whenComplete(
                    (ignored, throwable) ->
                            fetchAndRetainPartitionWithMetricsOnTaskManager(taskManagerId));
        }

        return registrationResponseFuture;
    }


    /****
     * // 作用: 接收 TaskManager 的心跳
     * // 参数:
     * // - resourceID: TM 的资源 ID
     * // - payload: 心跳负载 (AccumulatorReport, 执行状态等)
     * // - 更新心跳时间戳
     * // - 处理 Accumulator 数据
     * // 超时处理: 断开连接，失败所有任务
     */
    @Override
    public CompletableFuture<Void> heartbeatFromTaskManager(final ResourceID resourceID, TaskExecutorToJobManagerHeartbeatPayload payload) {
        return taskManagerHeartbeatManager.receiveHeartbeat(resourceID, payload);
    }

    /*********
     // 作用: 断开与 ResourceManager 的连接
     // - 停止心跳
     // - 清理连接状态
     // - 重新寻找 ResourceManager
     */
    @Override
    public void disconnectResourceManager(final ResourceManagerId resourceManagerId, final Exception cause) {

        if (resourceManagerAddress == null) {

            log.debug("Disconnecting ResourceManager {} was triggered with no ResourceManager address  being set (anymore). That either indicates that the ResourceManager "
                            + "lost leadership in the mean time or the message was received while  shutting down the JobMaster. No reconnect will be initiated.", resourceManagerId);


        } else if (!resourceManagerAddress.getResourceManagerId().equals(resourceManagerId)) {
            log.debug("Disconnecting ResourceManager {} was received while this instance is currently  connected to another ResourceManager {} indicating that a ResourceManager "
                            + "leader change happened. No reconnect will be initiated.", resourceManagerId, resourceManagerAddress.getResourceManagerId());
        } else {
            reconnectToResourceManager(cause);
        }
    }

    // ============================================================
    // Checkpoint 协调
    // ============================================================

    /*****
     // 作用: 接收任务的 Checkpoint 确认
     // 参数:
     // - checkpointId: Checkpoint ID
     // - checkpointMetrics: Checkpoint 指标 (大小、时长)
     // - subtaskState: 任务状态快照
     // 流程:
     // 1. 转发给 CheckpointCoordinator
     // 2. CheckpointCoordinator 收集所有 ACK
     // 3. 完成 Checkpoint
     // 调用方: TaskExecutor
     */
    @Override
    public void acknowledgeCheckpoint(final JobID jobID, final ExecutionAttemptID executionAttemptID, final long checkpointId,
                                      final CheckpointMetrics checkpointMetrics,
                                      @Nullable final SerializedValue<TaskStateSnapshot> checkpointState) {

        try (MdcUtils.MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobID))) {
            schedulerNG.acknowledgeCheckpoint(jobID, executionAttemptID, checkpointId, checkpointMetrics, deserializeTaskStateSnapshot(checkpointState, getClass().getClassLoader()));
        }
    }

    /************************
     // 作用: 报告 Checkpoint 指标
     // - 用于监控和统计
     ************************/
    @Override
    public void reportCheckpointMetrics(JobID jobID, ExecutionAttemptID executionAttemptID, long checkpointId, CheckpointMetrics checkpointMetrics) {

        schedulerNG.reportCheckpointMetrics(
                jobID, executionAttemptID, checkpointId, checkpointMetrics);
    }

    /********************
     // 作用: 手动触发 Checkpoint
     // - 通常用于测试或管理操作
     // 调用方: REST API, CLI
     */
    @Override
    public CompletableFuture<CompletedCheckpoint> triggerCheckpoint(
            final CheckpointType checkpointType, final Duration timeout) {
        return schedulerNG.triggerCheckpoint(checkpointType);
    }


    /*****
     // 作用: 停止作业并保存 Savepoint
     // - 先触发 Savepoint
     // - Savepoint 完成后停止作业
     */
    @Override
    public CompletableFuture<String> stopWithSavepoint(
            @Nullable final String targetDirectory,
            final SavepointFormatType formatType,
            final boolean terminate,
            final Duration timeout) {

        return schedulerNG.stopWithSavepoint(targetDirectory, terminate, formatType);
    }


    // ============================================================
    // Operator Coordinator 交互
    // ============================================================

    /*****
     // 作用: 从任务发送事件到 OperatorCoordinator
     // 使用场景:
     // - Source Coordinator 接收 SourceEvent
     // - 自定义 Coordinator 接收自定义事件
     // 调用方: TaskExecutor (任务内)
     */
    @Override
    public CompletableFuture<Acknowledge> sendOperatorEventToCoordinator(final ExecutionAttemptID task,
            final OperatorID operatorID, final SerializedValue<OperatorEvent> serializedEvent) {

        try {
            final OperatorEvent evt = serializedEvent.deserializeValue(userCodeLoader);
            schedulerNG.deliverOperatorEventToCoordinator(task, operatorID, evt);
            return CompletableFuture.completedFuture(Acknowledge.get());
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    /*****
     // 作用: 从任务发送请求到 OperatorCoordinator
     // - 双向通信，需要响应
     // 示例: 任务向 Source Coordinator 请求新的 Split
     */
    @Override
    public CompletableFuture<CoordinationResponse> sendRequestToCoordinator(
            OperatorID operatorID, SerializedValue<CoordinationRequest> serializedRequest) {
        try {
            final CoordinationRequest request = serializedRequest.deserializeValue(userCodeLoader);
            return schedulerNG.deliverCoordinationRequestToCoordinator(operatorID, request);
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    // ============================================================
    // 可查询状态管理
    // ============================================================

    /****************************************
     // 作用: 查询 KvState 的位置
     // - 返回存储该 State 的 TaskManager 地址
     // - 用于外部查询 Flink 的状态
     *****************************************/
    @Override
    public CompletableFuture<KvStateLocation> requestKvStateLocation(final JobID jobId, final String registrationName) {

        try {
            return CompletableFuture.completedFuture(schedulerNG.requestKvStateLocation(jobId, registrationName));
        } catch (UnknownKvStateLocation | FlinkJobNotFoundException e) {
            log.info("Error while request key-value state location", e);
            return FutureUtils.completedExceptionally(e);
        }
    }

    /*********************************
     // 作用: 任务通知注销了 KvState
     // - 清理 State 位置信息
     *********************************/
    @Override
    public CompletableFuture<Acknowledge> notifyKvStateUnregistered(
            JobID jobId,
            JobVertexID jobVertexId,
            KeyGroupRange keyGroupRange,
            String registrationName) {
        try {
            schedulerNG.notifyKvStateUnregistered(jobId, jobVertexId, keyGroupRange, registrationName);
            return CompletableFuture.completedFuture(Acknowledge.get());
        } catch (FlinkJobNotFoundException e) {
            log.info("Error while receiving notification about key-value state de-registration", e);
            return FutureUtils.completedExceptionally(e);
        }
    }


    // ============================================================
    // 作业状态查询
    // ============================================================


    /***********
     // 作用: 查询作业状态
     // 返回: CREATED, RUNNING, FINISHED, FAILED, CANCELED 等
     // 调用方: REST API, CLI
     */
    @Override
    public CompletableFuture<JobStatus> requestJobStatus(Duration timeout) {
        return CompletableFuture.completedFuture(schedulerNG.requestJobStatus());
    }

    /**************************************
     // 作用: 查询完整的作业信息
     // 返回: ExecutionGraph 快照
     // - 包含所有 Vertex、Execution、状态等
     // 调用方: Web UI
     *************************************/
    @Override
    public CompletableFuture<ExecutionGraphInfo> requestJob(Duration timeout) {
        return CompletableFuture.completedFuture(schedulerNG.requestJob());
    }


    /******
     // 作用: 查询 Checkpoint 统计信息
     // 返回: Checkpoint 历史、成功率、时长等
     // 调用方: Web UI
     */
    @Override
    public CompletableFuture<CheckpointStatsSnapshot> requestCheckpointStats(Duration timeout) {
        return CompletableFuture.completedFuture(schedulerNG.requestCheckpointStats());
    }


    /****
     // 作用: 更新全局聚合值
     // - 用于用户自定义的全局累加器
     // 示例: 计数器、求和等
     */
    @Override
    public CompletableFuture<Object> updateGlobalAggregate(String aggregateName, Object aggregand, byte[] serializedAggregateFunction) {

        AggregateFunction aggregateFunction = null;
        try {
            aggregateFunction = InstantiationUtil.deserializeObject(serializedAggregateFunction, userCodeLoader);
        } catch (Exception e) {
            log.error("Error while attempting to deserialize user AggregateFunction.");
            return FutureUtils.completedExceptionally(e);
        }

        Object accumulator = accumulators.get(aggregateName);
        if (null == accumulator) {
            accumulator = aggregateFunction.createAccumulator();
        }
        accumulator = aggregateFunction.add(aggregand, accumulator);
        accumulators.put(aggregateName, accumulator);
        return CompletableFuture.completedFuture(aggregateFunction.getResult(accumulator));
    }


    // ============================================================
    // 资源需求管理
    // ============================================================


    /****
     // 作用: ResourceManager 通知资源不足
     // - 无法满足作业的资源需求
     // - JobMaster 可以调整策略或等待
     // 调用方: ResourceManager
     */
    @Override
    public void notifyNotEnoughResourcesAvailable(Collection<ResourceRequirement> acquiredResources) {
        slotPoolService.notifyNotEnoughResourcesAvailable(acquiredResources);
    }

    /*****
     // 作用: 查询作业的资源需求
     // 返回: 当前声明的资源需求
     */
    @Override
    public CompletableFuture<JobResourceRequirements> requestJobResourceRequirements() {
        return CompletableFuture.completedFuture(schedulerNG.requestJobResourceRequirements());
    }

    /****
     * // 作用: 更新作业的资源需求
     * // - 用于动态调整并行度
     * // - Adaptive Scheduler 使用
     * // 调用方: REST API, Adaptive Scheduler
     */
    @Override
    public CompletableFuture<Acknowledge> updateJobResourceRequirements(JobResourceRequirements jobResourceRequirements) {
        schedulerNG.updateJobResourceRequirements(jobResourceRequirements);
        return CompletableFuture.completedFuture(Acknowledge.get());
    }


    // ============================================================
    // 分区和 Shuffle 管理
    // ============================================================

    /*****
     // 作用: 停止跟踪并释放分区
     // - 通知 TaskManager 释放分区数据
     // - 清理 PartitionTracker 记录
     // 调用时机: 下游任务消费完成
     */
    @Override
    public CompletableFuture<?> stopTrackingAndReleasePartitions(Collection<ResultPartitionID> partitionIds) {

        CompletableFuture<?> future = new CompletableFuture<>();
        try {
            partitionTracker.stopTrackingAndReleasePartitions(partitionIds, false);
            future.complete(null);
        } catch (Throwable throwable) {
            future.completeExceptionally(throwable);
        }
        return future;
    }


    /*****
     // 作用: 获取分区及其指标
     // - 分区大小、记录数等
     // - 用于 Adaptive Batch Scheduler 动态决策
     */
    @Override
    public CompletableFuture<Collection<PartitionWithMetrics>> getPartitionWithMetrics(
            Duration timeout, Set<ResultPartitionID> expectedPartitions) {
        this.partitionsToFetch = expectedPartitions;
        this.fetchPartitionsFuture = new CompletableFuture<>();

        // check already fetched partitions
        checkPartitionOnTaskManagerReportFinished();

        return FutureUtils.orTimeout(
                        fetchPartitionsFuture, timeout.toMillis(), TimeUnit.MILLISECONDS, null)
                .handleAsync(
                        (metrics, throwable) -> {
                            stopFetchAndRetainPartitionWithMetricsOnTaskManager();

                            if (throwable != null) {
                                if (throwable instanceof TimeoutException) {
                                    log.warn(
                                            "Timeout occurred after {} ms "
                                                    + "while fetching partition(s) ({}) from task managers.",
                                            timeout.toMillis(),
                                            expectedPartitions);

                                    return new ArrayList<>(fetchedPartitionsWithMetrics.values());
                                }
                                throw new CompletionException(throwable);
                            }

                            return new ArrayList<>(fetchedPartitionsWithMetrics.values());
                        },
                        getMainThreadExecutor());
    }

    private HeartbeatManager<Void, Void> createResourceManagerHeartbeatManager(HeartbeatServices heartbeatServices) {
        return heartbeatServices.createHeartbeatManager(resourceId, new ResourceManagerHeartbeatListener(), getMainThreadExecutor(), log);
    }

    private HeartbeatManager<TaskExecutorToJobManagerHeartbeatPayload, AllocatedSlotReport> createTaskManagerHeartbeatManager(HeartbeatServices heartbeatServices) {
        return heartbeatServices.createHeartbeatManagerSender(
                resourceId, new TaskManagerHeartbeatListener(), getMainThreadExecutor(), log);
    }

    private DeclarativeSlotPoolFactory createDeclarativeSlotPoolFactory(
            Configuration configuration) {
        if (BlocklistUtils.isBlocklistEnabled(configuration)) {
            return new BlocklistDeclarativeSlotPoolFactory(blocklistHandler::isBlockedTaskManager);
        } else {
            return new DefaultDeclarativeSlotPoolFactory();
        }
    }

    // TODO: This method needs a leader session ID




    @Override
    public void reportInitializationMetrics(JobID jobId, ExecutionAttemptID executionAttemptId, SubTaskInitializationMetrics initializationMetrics) {

        schedulerNG.reportInitializationMetrics(jobId, executionAttemptId, initializationMetrics);
    }

    // TODO: This method needs a leader session ID
    @Override
    public void declineCheckpoint(DeclineCheckpoint decline) {
        schedulerNG.declineCheckpoint(decline);
    }





    @Override
    public CompletableFuture<Acknowledge> notifyKvStateRegistered(
            final JobID jobId,
            final JobVertexID jobVertexId,
            final KeyGroupRange keyGroupRange,
            final String registrationName,
            final KvStateID kvStateId,
            final InetSocketAddress kvStateServerAddress) {

        try {
            schedulerNG.notifyKvStateRegistered(
                    jobId,
                    jobVertexId,
                    keyGroupRange,
                    registrationName,
                    kvStateId,
                    kvStateServerAddress);
            return CompletableFuture.completedFuture(Acknowledge.get());
        } catch (FlinkJobNotFoundException e) {
            log.info("Error while receiving notification about key-value state registration", e);
            return FutureUtils.completedExceptionally(e);
        }
    }




    private void releaseEmptyTaskManager(ResourceID resourceId) {
        disconnectTaskManager(
                resourceId,
                new FlinkException(
                        String.format(
                                "No more slots registered at JobMaster %s.",
                                resourceId.getStringWithMetadata())));
    }



    @Nonnull
    private TaskManagerLocation resolveTaskManagerLocation(
            UnresolvedTaskManagerLocation unresolvedTaskManagerLocation) throws FlinkException {
        try {
            if (retrieveTaskManagerHostName) {
                return TaskManagerLocation.fromUnresolvedLocation(
                        unresolvedTaskManagerLocation, ResolutionMode.RETRIEVE_HOST_NAME);
            } else {
                return TaskManagerLocation.fromUnresolvedLocation(
                        unresolvedTaskManagerLocation, ResolutionMode.USE_IP_ONLY);
            }
        } catch (Throwable throwable) {
            final String errMsg =
                    String.format(
                            "TaskManager address %s cannot be resolved. %s",
                            unresolvedTaskManagerLocation.getExternalAddress(),
                            throwable.getMessage());
            throw new FlinkException(errMsg, throwable);
        }
    }



    private void shutdownResourceManagerConnection(Exception cause) {
        // unsetting the resourceManagerAddress will prevent reconnection
        resourceManagerAddress = null;
        closeResourceManagerConnection(cause);
    }



    @Override
    public CompletableFuture<Void> heartbeatFromResourceManager(final ResourceID resourceID) {
        return resourceManagerHeartbeatManager.requestHeartbeat(resourceID, null);
    }






    @Override
    public CompletableFuture<String> triggerSavepoint(
            @Nullable final String targetDirectory,
            final boolean cancelJob,
            final SavepointFormatType formatType,
            final Duration timeout) {

        return schedulerNG.triggerSavepoint(targetDirectory, cancelJob, formatType);
    }





    @Override
    public CompletableFuture<CoordinationResponse> deliverCoordinationRequestToCoordinator(
            OperatorID operatorId,
            SerializedValue<CoordinationRequest> serializedRequest,
            Duration timeout) {
        return this.sendRequestToCoordinator(operatorId, serializedRequest);
    }





    @VisibleForTesting
    Map<ResultPartitionID, PartitionWithMetrics> getPartitionWithMetricsOnTaskManagers() {
        return fetchedPartitionsWithMetrics;
    }

    @Override
    public void startFetchAndRetainPartitionWithMetricsOnTaskManager() {
        fetchAndRetainPartitions = true;

        // process all already registered task managers
        registeredTaskManagers
                .keySet()
                .forEach(this::fetchAndRetainPartitionWithMetricsOnTaskManager);
    }

    private void fetchAndRetainPartitionWithMetricsOnTaskManager(ResourceID resourceId) {
        TaskManagerRegistration taskManager = registeredTaskManagers.get(resourceId);
        checkNotNull(taskManager);

        taskManager
                .getTaskExecutorGateway()
                .getAndRetainPartitionWithMetrics(executionPlan.getJobID())
                .thenAccept(
                        partitionWithMetrics -> {
                            if (fetchAndRetainPartitions) {
                                for (PartitionWithMetrics partitionWithMetric :
                                        partitionWithMetrics) {
                                    log.debug(
                                            "Received partition metrics for {} from Task Manager {}.",
                                            partitionWithMetric
                                                    .getPartition()
                                                    .getResultPartitionID(),
                                            resourceId);
                                    fetchedPartitionsWithMetrics.put(
                                            partitionWithMetric
                                                    .getPartition()
                                                    .getResultPartitionID(),
                                            partitionWithMetric);
                                }
                                checkPartitionOnTaskManagerReportFinished();
                            } else {
                                log.info(
                                        "Received late report of partition metrics from {}. Release the partitions.",
                                        resourceId);

                                taskManager
                                        .getTaskExecutorGateway()
                                        .releasePartitions(
                                                executionPlan.getJobID(),
                                                partitionWithMetrics.stream()
                                                        .map(PartitionWithMetrics::getPartition)
                                                        .map(
                                                                ShuffleDescriptor
                                                                        ::getResultPartitionID)
                                                        .collect(Collectors.toSet()));
                            }
                        });
    }

    private void stopFetchAndRetainPartitionWithMetricsOnTaskManager() {
        fetchAndRetainPartitions = false;
    }

    private void checkPartitionOnTaskManagerReportFinished() {
        if (fetchPartitionsFuture != null) {
            if (fetchedPartitionsWithMetrics.keySet().containsAll(partitionsToFetch)
                    && !fetchPartitionsFuture.isDone()) {
                fetchPartitionsFuture.complete(fetchedPartitionsWithMetrics.values());
            }
        }
    }

    @Override
    public CompletableFuture<Acknowledge> notifyNewBlockedNodes(Collection<BlockedNode> newNodes) {
        blocklistHandler.addNewBlockedNodes(newNodes);
        return CompletableFuture.completedFuture(Acknowledge.get());
    }





    // ----------------------------------------------------------------------------------------------
    // Internal methods
    // ----------------------------------------------------------------------------------------------

    // -- job starting and stopping
    // -----------------------------------------------------------------

    private void startJobExecution() throws Exception {
        validateRunsInMainThread();

        JobShuffleContext context = new JobShuffleContextImpl(executionPlan.getJobID(), this);
        shuffleMaster.registerJob(context);

        startJobMasterServices();

        log.info(
                "Starting execution of job '{}' ({}) under job master id {}.",
                executionPlan.getName(),
                executionPlan.getJobID(),
                getFencingToken());

        startScheduling();
    }

    private void startJobMasterServices() throws Exception {
        try {
            this.taskManagerHeartbeatManager = createTaskManagerHeartbeatManager(heartbeatServices);
            this.resourceManagerHeartbeatManager = createResourceManagerHeartbeatManager(heartbeatServices);

            // start the slot pool make sure the slot pool now accepts messages for this leader
            slotPoolService.start(getFencingToken(), getAddress());

            // job is ready to go, try to establish connection with resource manager
            //   - activate leader retrieval for the resource manager
            //   - on notification of the leader, the connection will be established and
            //     the slot pool will start requesting slots
            resourceManagerLeaderRetriever.start(new ResourceManagerLeaderListener());
        } catch (Exception e) {
            handleStartJobMasterServicesError(e);
        }
    }

    private void handleStartJobMasterServicesError(Exception e) throws Exception {
        try {
            stopJobMasterServices();
        } catch (Exception inner) {
            e.addSuppressed(inner);
        }

        throw e;
    }

    private void stopJobMasterServices() throws Exception {
        Exception resultingException = null;

        try {
            resourceManagerLeaderRetriever.stop();
        } catch (Exception e) {
            resultingException = e;
        }

        // TODO: Distinguish between job termination which should free all slots and a loss of
        // leadership which should keep the slots
        slotPoolService.close();

        stopHeartbeatServices();

        ExceptionUtils.tryRethrowException(resultingException);
    }

    private CompletableFuture<Void> stopJobExecution(final Exception cause) {
        validateRunsInMainThread();

        final CompletableFuture<Void> terminationFuture = stopScheduling();

        return FutureUtils.runAfterwardsAsync(
                terminationFuture,
                () -> {
                    try (MdcUtils.MdcCloseable ignored =
                            MdcUtils.withContext(
                                    MdcUtils.asContextData(executionPlan.getJobID()))) {
                        shuffleMaster.unregisterJob(executionPlan.getJobID());
                        disconnectTaskManagerResourceManagerConnections(cause);
                        stopJobMasterServices();
                    }
                },
                getMainThreadExecutor());
    }

    private void disconnectTaskManagerResourceManagerConnections(Exception cause) {
        // disconnect from all registered TaskExecutors
        final Set<ResourceID> taskManagerResourceIds =
                new HashSet<>(registeredTaskManagers.keySet());

        for (ResourceID taskManagerResourceId : taskManagerResourceIds) {
            disconnectTaskManager(taskManagerResourceId, cause);
        }

        shutdownResourceManagerConnection(cause);
    }

    private void stopHeartbeatServices() {
        taskManagerHeartbeatManager.stop();
        resourceManagerHeartbeatManager.stop();
    }

    private void startScheduling() {
        schedulerNG.startScheduling();
    }

    private CompletableFuture<Void> stopScheduling() {
        jobManagerJobMetricGroup.close();
        jobStatusListener.stop();

        return schedulerNG.closeAsync();
    }

    // ----------------------------------------------------------------------------------------------

    private void handleJobMasterError(final Throwable cause) {
        if (ExceptionUtils.isJvmFatalError(cause)) {
            log.error("Fatal error occurred on JobManager.", cause);
            // The fatal error handler implementation should make sure that this call is
            // non-blocking
            fatalErrorHandler.onFatalError(cause);
        } else {
            jobCompletionActions.jobMasterFailed(cause);
        }
    }

    private void jobStatusChanged(final JobStatus newJobStatus) {
        validateRunsInMainThread();
        if (newJobStatus.isGloballyTerminalState()) {
            CompletableFuture<Void> partitionPromoteFuture;
            if (newJobStatus == JobStatus.FINISHED) {
                Collection<ResultPartitionID> jobPartitions =
                        partitionTracker.getAllTrackedNonClusterPartitions().stream()
                                .map(d -> d.getShuffleDescriptor().getResultPartitionID())
                                .collect(Collectors.toList());
                partitionTracker.stopTrackingAndReleasePartitions(jobPartitions);
                Collection<ResultPartitionID> clusterPartitions =
                        partitionTracker.getAllTrackedClusterPartitions().stream()
                                .map(d -> d.getShuffleDescriptor().getResultPartitionID())
                                .collect(Collectors.toList());
                partitionPromoteFuture =
                        partitionTracker.stopTrackingAndPromotePartitions(clusterPartitions);
            } else {
                Collection<ResultPartitionID> allTracked =
                        partitionTracker.getAllTrackedPartitions().stream()
                                .map(d -> d.getShuffleDescriptor().getResultPartitionID())
                                .collect(Collectors.toList());
                partitionTracker.stopTrackingAndReleasePartitions(allTracked);
                partitionPromoteFuture = CompletableFuture.completedFuture(null);
            }

            final ExecutionGraphInfo executionGraphInfo = schedulerNG.requestJob();

            futureExecutor.execute(
                    () -> {
                        try {
                            partitionPromoteFuture.get();
                        } catch (Throwable e) {
                            // We do not want to fail the job in case of partition releasing and
                            // promoting fail. The TaskExecutors will release the partitions
                            // eventually when they find out the JobMaster is closed.
                            log.warn("Fail to release or promote partitions", e);
                        }
                        jobCompletionActions.jobReachedGloballyTerminalState(executionGraphInfo);
                    });
        }
    }

    private void notifyOfNewResourceManagerLeader(
            final String newResourceManagerAddress, final ResourceManagerId resourceManagerId) {
        resourceManagerAddress =
                createResourceManagerAddress(newResourceManagerAddress, resourceManagerId);

        reconnectToResourceManager(
                new FlinkException(
                        String.format(
                                "ResourceManager leader changed to new address %s",
                                resourceManagerAddress)));
    }

    @Nullable
    private ResourceManagerAddress createResourceManagerAddress(
            @Nullable String newResourceManagerAddress,
            @Nullable ResourceManagerId resourceManagerId) {
        if (newResourceManagerAddress != null) {
            // the contract is: address == null <=> id == null
            checkNotNull(resourceManagerId);
            return new ResourceManagerAddress(newResourceManagerAddress, resourceManagerId);
        } else {
            return null;
        }
    }

    private void reconnectToResourceManager(Exception cause) {
        closeResourceManagerConnection(cause);
        tryConnectToResourceManager();
    }

    private void tryConnectToResourceManager() {
        if (resourceManagerAddress != null) {
            connectToResourceManager();
        }
    }

    private void connectToResourceManager() {
        assert (resourceManagerAddress != null);
        assert (resourceManagerConnection == null);
        assert (establishedResourceManagerConnection == null);

        log.info("Connecting to ResourceManager {}", resourceManagerAddress);

        resourceManagerConnection =
                new ResourceManagerConnection(
                        log,
                        executionPlan.getJobID(),
                        resourceId,
                        getAddress(),
                        getFencingToken(),
                        resourceManagerAddress.getAddress(),
                        resourceManagerAddress.getResourceManagerId(),
                        futureExecutor);

        resourceManagerConnection.start();
    }

    private void establishResourceManagerConnection(final JobMasterRegistrationSuccess success) {
        final ResourceManagerId resourceManagerId = success.getResourceManagerId();

        // verify the response with current connection
        if (resourceManagerConnection != null
                && Objects.equals(
                        resourceManagerConnection.getTargetLeaderId(), resourceManagerId)) {

            log.info(
                    "JobManager successfully registered at ResourceManager, leader id: {}.",
                    resourceManagerId);

            final ResourceManagerGateway resourceManagerGateway =
                    resourceManagerConnection.getTargetGateway();

            final ResourceID resourceManagerResourceId = success.getResourceManagerResourceId();

            establishedResourceManagerConnection =
                    new EstablishedResourceManagerConnection(
                            resourceManagerGateway, resourceManagerResourceId);

            blocklistHandler.registerBlocklistListener(resourceManagerGateway);
            slotPoolService.connectToResourceManager(resourceManagerGateway);
            partitionTracker.connectToResourceManager(resourceManagerGateway);

            resourceManagerHeartbeatManager.monitorTarget(
                    resourceManagerResourceId,
                    new ResourceManagerHeartbeatReceiver(resourceManagerGateway));
        } else {
            log.debug(
                    "Ignoring resource manager connection to {} because it's duplicated or outdated.",
                    resourceManagerId);
        }
    }

    private void closeResourceManagerConnection(Exception cause) {
        if (establishedResourceManagerConnection != null) {
            dissolveResourceManagerConnection(establishedResourceManagerConnection, cause);
            establishedResourceManagerConnection = null;
        }

        if (resourceManagerConnection != null) {
            // stop a potentially ongoing registration process
            resourceManagerConnection.close();
            resourceManagerConnection = null;
        }
    }

    private void dissolveResourceManagerConnection(
            EstablishedResourceManagerConnection establishedResourceManagerConnection,
            Exception cause) {
        final ResourceID resourceManagerResourceID =
                establishedResourceManagerConnection.getResourceManagerResourceID();

        if (log.isDebugEnabled()) {
            log.debug(
                    "Close ResourceManager connection {}.",
                    resourceManagerResourceID.getStringWithMetadata(),
                    cause);
        } else {
            log.info(
                    "Close ResourceManager connection {}: {}",
                    resourceManagerResourceID.getStringWithMetadata(),
                    cause.getMessage());
        }

        resourceManagerHeartbeatManager.unmonitorTarget(resourceManagerResourceID);

        ResourceManagerGateway resourceManagerGateway =
                establishedResourceManagerConnection.getResourceManagerGateway();
        resourceManagerGateway.disconnectJobManager(
                executionPlan.getJobID(), schedulerNG.requestJobStatus(), cause);
        blocklistHandler.deregisterBlocklistListener(resourceManagerGateway);
        slotPoolService.disconnectResourceManager();
    }

    private String getNodeIdOfTaskManager(ResourceID taskManagerId) {
        checkState(registeredTaskManagers.containsKey(taskManagerId));
        return registeredTaskManagers.get(taskManagerId).getTaskManagerLocation().getNodeId();
    }

    // ----------------------------------------------------------------------------------------------
    // Service methods
    // ----------------------------------------------------------------------------------------------

    @Override
    public JobMasterGateway getGateway() {
        return getSelfGateway(JobMasterGateway.class);
    }

    // ----------------------------------------------------------------------------------------------
    // Utility classes
    // ----------------------------------------------------------------------------------------------

    private static final class TaskExecutorHeartbeatSender
            extends HeartbeatSender<AllocatedSlotReport> {
        private final TaskExecutorGateway taskExecutorGateway;

        private TaskExecutorHeartbeatSender(TaskExecutorGateway taskExecutorGateway) {
            this.taskExecutorGateway = taskExecutorGateway;
        }

        @Override
        public CompletableFuture<Void> requestHeartbeat(
                ResourceID resourceID, AllocatedSlotReport allocatedSlotReport) {
            return taskExecutorGateway.heartbeatFromJobManager(resourceID, allocatedSlotReport);
        }
    }

    private static final class ResourceManagerHeartbeatReceiver extends HeartbeatReceiver<Void> {
        private final ResourceManagerGateway resourceManagerGateway;

        private ResourceManagerHeartbeatReceiver(ResourceManagerGateway resourceManagerGateway) {
            this.resourceManagerGateway = resourceManagerGateway;
        }

        @Override
        public CompletableFuture<Void> receiveHeartbeat(ResourceID resourceID, Void payload) {
            return resourceManagerGateway.heartbeatFromJobManager(resourceID);
        }
    }

    private class ResourceManagerLeaderListener implements LeaderRetrievalListener {

        @Override
        public void notifyLeaderAddress(final String leaderAddress, final UUID leaderSessionID) {
            runAsync(
                    MdcUtils.wrapRunnable(
                            MdcUtils.asContextData(executionPlan.getJobID()),
                            () ->
                                    notifyOfNewResourceManagerLeader(
                                            leaderAddress,
                                            ResourceManagerId.fromUuidOrNull(leaderSessionID))));
        }

        @Override
        public void handleError(final Exception exception) {
            handleJobMasterError(
                    new Exception("Fatal error in the ResourceManager leader service", exception));
        }
    }

    // ----------------------------------------------------------------------------------------------

    private class ResourceManagerConnection
            extends RegisteredRpcConnection<
                    ResourceManagerId,
                    ResourceManagerGateway,
                    JobMasterRegistrationSuccess,
                    RegistrationResponse.Rejection> {
        private final JobID jobID;

        private final ResourceID jobManagerResourceID;

        private final String jobManagerRpcAddress;

        private final JobMasterId jobMasterId;

        ResourceManagerConnection(
                final Logger log,
                final JobID jobID,
                final ResourceID jobManagerResourceID,
                final String jobManagerRpcAddress,
                final JobMasterId jobMasterId,
                final String resourceManagerAddress,
                final ResourceManagerId resourceManagerId,
                final Executor executor) {
            super(log, resourceManagerAddress, resourceManagerId, executor);
            this.jobID = checkNotNull(jobID);
            this.jobManagerResourceID = checkNotNull(jobManagerResourceID);
            this.jobManagerRpcAddress = checkNotNull(jobManagerRpcAddress);
            this.jobMasterId = checkNotNull(jobMasterId);
        }

        @Override
        protected RetryingRegistration<ResourceManagerId, ResourceManagerGateway, JobMasterRegistrationSuccess, RegistrationResponse.Rejection> generateRegistration() {

            return new RetryingRegistration<
                    ResourceManagerId,
                    ResourceManagerGateway,
                    JobMasterRegistrationSuccess,
                    RegistrationResponse.Rejection>(
                    log,
                    getRpcService(),
                    "ResourceManager",
                    ResourceManagerGateway.class,
                    getTargetAddress(),
                    getTargetLeaderId(),
                    jobMasterConfiguration.getRetryingRegistrationConfiguration()) {

                @Override
                protected CompletableFuture<RegistrationResponse> invokeRegistration(
                        ResourceManagerGateway gateway,
                        ResourceManagerId fencingToken,
                        long timeoutMillis) {
                    Duration timeout = Duration.ofMillis(timeoutMillis);

                    return gateway.registerJobMaster(
                            jobMasterId,
                            jobManagerResourceID,
                            jobManagerRpcAddress,
                            jobID,
                            timeout);
                }
            };
        }

        @Override
        protected void onRegistrationSuccess(final JobMasterRegistrationSuccess success) {
            runAsync(
                    () -> {
                        // filter out outdated connections
                        //noinspection ObjectEquality
                        if (this == resourceManagerConnection) {
                            establishResourceManagerConnection(success);
                        }
                    });
        }

        @Override
        protected void onRegistrationRejection(RegistrationResponse.Rejection rejection) {
            handleJobMasterError(
                    new IllegalStateException(
                            "The ResourceManager should never reject a JobMaster registration."));
        }

        @Override
        protected void onRegistrationFailure(final Throwable failure) {
            handleJobMasterError(failure);
        }
    }

    // ----------------------------------------------------------------------------------------------

    private class JobManagerJobStatusListener implements JobStatusListener {

        private volatile boolean running = true;

        @Override
        public void jobStatusChanges(
                final JobID jobId, final JobStatus newJobStatus, final long timestamp) {

            if (running) {
                // run in rpc thread to avoid concurrency
                runAsync(() -> jobStatusChanged(newJobStatus));
            }
        }

        private void stop() {
            running = false;
        }
    }

    private class TaskManagerHeartbeatListener
            implements HeartbeatListener<
                    TaskExecutorToJobManagerHeartbeatPayload, AllocatedSlotReport> {

        @Override
        public void notifyHeartbeatTimeout(ResourceID resourceID) {
            final String message =
                    String.format(
                            "Heartbeat of TaskManager with id %s timed out.",
                            resourceID.getStringWithMetadata());

            log.info(message);
            handleTaskManagerConnectionLoss(resourceID, new TimeoutException(message));
        }

        private void handleTaskManagerConnectionLoss(ResourceID resourceID, Exception cause) {
            validateRunsInMainThread();
            disconnectTaskManager(resourceID, cause);
        }

        @Override
        public void notifyTargetUnreachable(ResourceID resourceID) {
            final String message =
                    String.format(
                            "TaskManager with id %s is no longer reachable.",
                            resourceID.getStringWithMetadata());

            log.info(message);
            handleTaskManagerConnectionLoss(resourceID, new JobMasterException(message));
        }

        @Override
        public void reportPayload(
                ResourceID resourceID, TaskExecutorToJobManagerHeartbeatPayload payload) {
            validateRunsInMainThread();
            executionDeploymentReconciler.reconcileExecutionDeployments(
                    resourceID,
                    payload.getExecutionDeploymentReport(),
                    executionDeploymentTracker.getExecutionsOn(resourceID));
            for (AccumulatorSnapshot snapshot :
                    payload.getAccumulatorReport().getAccumulatorSnapshots()) {
                schedulerNG.updateAccumulators(snapshot);
            }
        }

        @Override
        public AllocatedSlotReport retrievePayload(ResourceID resourceID) {
            validateRunsInMainThread();
            return slotPoolService.createAllocatedSlotReport(resourceID);
        }
    }

    private class ResourceManagerHeartbeatListener implements HeartbeatListener<Void, Void> {

        @Override
        public void notifyHeartbeatTimeout(final ResourceID resourceId) {
            try (MdcUtils.MdcCloseable ignored =
                    MdcUtils.withContext(MdcUtils.asContextData(executionPlan.getJobID()))) {
                final String message =
                        String.format(
                                "The heartbeat of ResourceManager with id %s timed out.",
                                resourceId.getStringWithMetadata());
                log.info(message);

                handleResourceManagerConnectionLoss(resourceId, new TimeoutException(message));
            }
        }

        private void handleResourceManagerConnectionLoss(ResourceID resourceId, Exception cause) {
            validateRunsInMainThread();
            if (establishedResourceManagerConnection != null
                    && establishedResourceManagerConnection
                            .getResourceManagerResourceID()
                            .equals(resourceId)) {
                reconnectToResourceManager(cause);
            }
        }

        @Override
        public void notifyTargetUnreachable(ResourceID resourceID) {
            try (MdcUtils.MdcCloseable ignored =
                    MdcUtils.withContext(MdcUtils.asContextData(executionPlan.getJobID()))) {
                final String message =
                        String.format(
                                "ResourceManager with id %s is no longer reachable.",
                                resourceID.getStringWithMetadata());
                log.info(message);

                handleResourceManagerConnectionLoss(resourceID, new JobMasterException(message));
            }
        }

        @Override
        public void reportPayload(ResourceID resourceID, Void payload) {
            // nothing to do since the payload is of type Void
        }

        @Override
        public Void retrievePayload(ResourceID resourceID) {
            return null;
        }
    }

    private class JobMasterBlocklistContext implements BlocklistContext {

        @Override
        public void blockResources(Collection<BlockedNode> blockedNodes) {
            Set<String> blockedNodeIds =
                    blockedNodes.stream().map(BlockedNode::getNodeId).collect(Collectors.toSet());

            Collection<ResourceID> blockedTaskMangers =
                    registeredTaskManagers.keySet().stream()
                            .filter(
                                    taskManagerId ->
                                            blockedNodeIds.contains(
                                                    getNodeIdOfTaskManager(taskManagerId)))
                            .collect(Collectors.toList());

            blockedTaskMangers.forEach(
                    taskManagerId -> {
                        Exception cause =
                                new FlinkRuntimeException(
                                        String.format(
                                                "TaskManager %s is blocked.",
                                                taskManagerId.getStringWithMetadata()));
                        slotPoolService.releaseFreeSlotsOnTaskManager(taskManagerId, cause);
                    });
        }

        @Override
        public void unblockResources(Collection<BlockedNode> unblockedNodes) {}
    }
}
