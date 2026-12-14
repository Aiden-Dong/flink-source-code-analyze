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

package org.apache.flink.runtime.executiongraph;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.accumulators.Accumulator;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.accumulators.AccumulatorSnapshot;
import org.apache.flink.runtime.checkpoint.CheckpointCoordinator;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.apache.flink.runtime.checkpoint.CheckpointStatsTracker;
import org.apache.flink.runtime.checkpoint.CheckpointsCleaner;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.MasterTriggerRestoreHook;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.failover.ResultPartitionAvailabilityChecker;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.query.KvStateLocationRegistry;
import org.apache.flink.runtime.rest.messages.JobPlanInfo;
import org.apache.flink.runtime.scheduler.InternalFailuresListener;
import org.apache.flink.runtime.scheduler.VertexParallelismStore;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.util.OptionalFailure;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/***************************************************************************
 *
 *  ExecutionGraph 是 Flink 作业运行时的核心数据结构，负责协调分布式数据流的执行。它是 JobGraph 的运行时表示。
 *
 *  <h2> 作用 </h2>
 *
 *  <p>并行化展开</p>
 *
 * • 将 JobGraph 中的 JobVertex（逻辑算子）展开为 ExecutionJobVertex（并行算子）
 * • 为每个并行度创建 ExecutionVertex（并行子任务）
 * • 例如：parallelism=4 的 map 算子 → 1 个 ExecutionJobVertex + 4 个 ExecutionVertex
 *
 * <p>执行尝试管理</p>
 *
 * • 每个 ExecutionVertex 可能有多次执行尝试（失败重试）
 * • 每次尝试创建一个 Execution 对象，用唯一的 ExecutionAttemptID 标识
 * • 跟踪当前执行状态（CREATED → SCHEDULED → DEPLOYING → RUNNING → FINISHED）
 *
 * <p>任务调度与部署</p>
 *
 * • 为 Execution 分配 TaskManager 资源（Slot）
 * • 生成 TaskDeploymentDescriptor 并发送到 TaskManager
 * • 启动实际的 Task 执行
 *
 * <p>状态管理与监控</p>
 *
 * • 跟踪作业整体状态（CREATED → RUNNING → FINISHED/FAILED/CANCELED）
 * • 监控每个任务的执行状态变化
 * • 记录状态转换时间戳
 *
 * <p>Checkpoint 协调</p>
 *
 * • 创建和管理 CheckpointCoordinator
 * • 触发分布式快照
 * • 协调所有任务的 checkpoint 完成
 * • 管理 checkpoint 存储和恢复
 *
 * <p>故障恢复</p>
 *
 * • 检测任务失败
 * • 决定重启策略（全局重启 vs 局部重启）
 * • 从 checkpoint 恢复状态
 * • 重新调度失败的任务
 *
 * <p>数据流连接</p>
 *
 * • 管理 IntermediateResult（中间数据集）
 * • 连接上下游任务的数据分区（ResultPartition）
 * • 处理数据 shuffle 和分发
 *
 * <p>累加器聚合</p>
 *
 * • 收集所有任务的累加器（Accumulator）结果
 * • 聚合用户自定义指标
 * • 提供作业统计信息
 *
 * -------------------------------------------------------------------------------------
 * ExecutionGraph (作业级别)
 *     │
 *     ├─ ExecutionJobVertex (算子级别)
 *     │       │
 *     │       ├─ ExecutionVertex (并行子任务级别)
 *     │       │       │
 *     │       │       └─ Execution (执行尝试级别)
 *     │       │               │
 *     │       │               ├─ 状态: CREATED/SCHEDULED/DEPLOYING/RUNNING/FINISHED
 *     │       │               ├─ Slot: LogicalSlot (分配的资源)
 *     │       │               ├─ TaskManagerLocation (部署位置)
 *     │       │               └─ ExecutionAttemptID (唯一标识)
 *     │       │
 *     │       └─ IntermediateResult (中间结果)
 *     │               │
 *     │               └─ IntermediateResultPartition (结果分区)
 *     │
 *     ├─ CheckpointCoordinator (Checkpoint 协调器)
 *     ├─ SchedulingTopology (调度拓扑)
 *     └─ 各种状态和监听器
 *--------------------------------------------------------------------------------------
 * JobGraph (逻辑)              ExecutionGraph (物理)
 * ┌──────────────┐            ┌────────────────────────────┐
 * │ JobVertex    │            │ ExecutionJobVertex         │
 * │  (Map)       │            │   (Map)                    │
 * │ parallelism=4│  ────────▶ │  ┌──────────────────────┐  │
 * └──────────────┘            │  │ ExecutionVertex[0]   │  │
 *                             │  │  - 状态: RUNNING      │  │
 *                             │  │  - Slot: TM-1        │  │
 *                             │  │  - Execution尝试: 1   │  │
 *                             │  └──────────────────────┘  │
 *                             │  ┌──────────────────────┐  │
 *                             │  │ ExecutionVertex[1]   │  │
 *                             │  │  - 状态: RUNNING      │  │
 *                             │  │  - Slot: TM-2        │  │
 *                             │  └──────────────────────┘  │
 *                             │  ... (2 more)              │
 *                             └────────────────────────────┘
 *--------------------------------------------------------------------------------------
 * ExecutionGraph 是协调数据流分布式执行的核心数据结构。它保存了每个并行任务、每个中间流以及它们之间通信的表示。
 *
 * <p>ExecutionGraph 由以下构造组成：
 *
 * <ul>
 *   <li>{@link ExecutionJobVertex} 表示 JobGraph 中的一个顶点（通常是一个操作， 如 "map" 或 "join"）在执行期间的表示。
 *       它保存了所有并行子任务的聚合状态。
 *       ExecutionJobVertex 在图中通过 {@link JobVertexID} 标识，该 ID 来自 JobGraph 中对应的 JobVertex。
 *
 *   <li>{@link ExecutionVertex} 表示一个并行子任务。
 *       对于每个 ExecutionJobVertex，ExecutionVertex 的数量与并行度相同。
 *       ExecutionVertex 通过 ExecutionJobVertex 和并行子任务的索引来标识。
 *
 *   <li>{@link Execution} 是执行 ExecutionVertex 的一次尝试。
 *      一个 ExecutionVertex 可能有多个 Execution，例如在发生故障时，或者当后续操作请求的数据不再可用而需要重新计算时。
 *      Execution 始终通过 {@link ExecutionAttemptID} 标识。
 *      JobManager 和 TaskManager 之间关于任务部署和任务状态更新的所有消息都使用 ExecutionAttemptID 来寻址消息接收者。
 * </ul>
 *
 */
public interface ExecutionGraph extends AccessExecutionGraph {

    void start(@Nonnull ComponentMainThreadExecutor jobMasterMainThreadExecutor);

    SchedulingTopology getSchedulingTopology();

    // 启用 checkpoint 机制
    void enableCheckpointing(CheckpointCoordinatorConfiguration chkConfig, List<MasterTriggerRestoreHook<?>> masterHooks,
            CheckpointIDCounter checkpointIDCounter, CompletedCheckpointStore checkpointStore,
            StateBackend checkpointStateBackend, CheckpointStorage checkpointStorage,
            CheckpointStatsTracker statsTracker, CheckpointsCleaner checkpointsCleaner, String changelogStorage);

    // 获取 checkpoint 协调器
    @Nullable
    CheckpointCoordinator getCheckpointCoordinator();

    KvStateLocationRegistry getKvStateLocationRegistry();

    void setPlan(JobPlanInfo.Plan plan);

    Configuration getJobConfiguration();

    Throwable getFailureCause();

    @Override
    Iterable<ExecutionJobVertex> getVerticesTopologically();

    // 获取所有执行顶点
    @Override
    Iterable<ExecutionVertex> getAllExecutionVertices();

    // 获取所有注册的执行尝试
    Map<ExecutionAttemptID, Execution> getRegisteredExecutions();

    // 聚合累加器结果
    Map<String, OptionalFailure<Accumulator<?, ?>>> aggregateUserAccumulators();

    @Override
    ExecutionJobVertex getJobVertex(JobVertexID id);

    @Override
    Map<JobVertexID, ExecutionJobVertex> getAllVertices();

    /**
     * Gets the number of restarts, including full restarts and fine grained restarts. If a recovery
     * is currently pending, this recovery is included in the count.
     *
     * @return The number of restarts so far
     */
    long getNumberOfRestarts();

    Map<IntermediateDataSetID, IntermediateResult> getAllIntermediateResults();

    /**
     * Gets the intermediate result partition by the given partition ID, or throw an exception if
     * the partition is not found.
     *
     * @param id of the intermediate result partition
     * @return intermediate result partition
     */
    IntermediateResultPartition getResultPartitionOrThrow(final IntermediateResultPartitionID id);

    /**
     * Updates the accumulators during the runtime of a job. Final accumulator results are
     * transferred through the UpdateTaskExecutionState message.
     *
     * @param accumulatorSnapshot The serialized flink and user-defined accumulators
     */
    void updateAccumulators(AccumulatorSnapshot accumulatorSnapshot);

    void setInternalTaskFailuresListener(InternalFailuresListener internalTaskFailuresListener);

    //  从 JobGraph 构建 ExecutionGraph
    void attachJobGraph(List<JobVertex> topologicallySorted, JobManagerJobMetricGroup jobManagerJobMetricGroup) throws JobException;

    // 初始化 ExecutionJobVertex，创建 ExecutionVertex
    default void initializeJobVertex(ExecutionJobVertex ejv, long createTimestamp)
            throws JobException {

        initializeJobVertex(ejv,
                createTimestamp,
                VertexInputInfoComputationUtils.computeVertexInputInfos(ejv, getAllIntermediateResults()::get)
        );
    }

    /**
     * 初始化 ExecutionJobVertex，创建 ExecutionVertex
     */
    void initializeJobVertex(ExecutionJobVertex ejv, long createTimestamp, Map<IntermediateDataSetID, JobVertexInputInfo> jobVertexInputInfos)
            throws JobException;

    // 转换到 RUNNING 状态
    void transitionToRunning();

    // 通用状态转换
    boolean transitionState(JobStatus current, JobStatus newState);

    // 更新单个任务的执行状态
    boolean updateState(TaskExecutionStateTransition state);

    // 取消作业
    void cancel();

    // 挂起作业（用于 HA 场景）
    void suspend(Throwable suspensionCause);

    // 标记作业失败
    void failJob(Throwable cause, long timestamp);

    /**
     * Returns the termination future of this {@link ExecutionGraph}. The termination future is
     * completed with the terminal {@link JobStatus} once the ExecutionGraph reaches this terminal
     * state and all {@link Execution} have been terminated.
     *
     * @return Termination future of this {@link ExecutionGraph}.
     */
    CompletableFuture<JobStatus> getTerminationFuture();

    @VisibleForTesting
    JobStatus waitUntilTerminal() throws InterruptedException;


    void incrementRestarts();

    void initFailureCause(Throwable t, long timestamp);


    void registerJobStatusListener(JobStatusListener listener);

    ResultPartitionAvailabilityChecker getResultPartitionAvailabilityChecker();

    int getNumFinishedVertices();

    @Nonnull
    ComponentMainThreadExecutor getJobMasterMainThreadExecutor();

    /**
     * Notify that some job vertices have been newly initialized, execution graph will try to update
     * scheduling topology.
     *
     * @param vertices The execution job vertices that are newly initialized.
     */
    void notifyNewlyInitializedJobVertices(List<ExecutionJobVertex> vertices);

    /**
     * Adds new job vertices to the execution graph based on the provided list of topologically
     * sorted job vertices.
     *
     * @param topologicallySortedNewlyJobVertices a list of job vertices that are to be added,
     *     defined in topological order.
     * @param jobManagerJobMetricGroup the metric group associated with the job manager for
     *     monitoring and metrics collection.
     * @param newVerticesParallelismStore a store that maintains parallelism information for the
     *     newly added job vertices.
     */
    void addNewJobVertices(List<JobVertex> topologicallySortedNewlyJobVertices,
            JobManagerJobMetricGroup jobManagerJobMetricGroup,
            VertexParallelismStore newVerticesParallelismStore)
            throws JobException;

    Optional<String> findVertexWithAttempt(final ExecutionAttemptID attemptId);

    Optional<AccessExecution> findExecution(final ExecutionAttemptID attemptId);
}
