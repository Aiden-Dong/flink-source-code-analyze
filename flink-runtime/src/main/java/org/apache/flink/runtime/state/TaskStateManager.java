/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.state;

import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointMetrics;
import org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptor;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.PrioritizedOperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.SubTaskInitializationMetrics;
import org.apache.flink.runtime.checkpoint.TaskStateSnapshot;
import org.apache.flink.runtime.checkpoint.channel.SequentialChannelStateReader;
import org.apache.flink.runtime.checkpoint.filemerging.FileMergingSnapshotManager;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.changelog.ChangelogStateHandle;
import org.apache.flink.runtime.state.changelog.StateChangelogStorage;
import org.apache.flink.runtime.state.changelog.StateChangelogStorageView;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.util.Optional;

/**
 *
 * Task 级别的状态管理器，承担两个核心职责：
 * 1. 恢复时      ：提供算子从 checkpoint/savepoint 恢复所需的状态数据
 * 2. checkpoint ：接收算子的状态快照，上报给 JobManager 并存储到本地
 *
 * 存在意义:
 * • 算子本身只关心"我的状态是什么"，不关心"状态从哪来、存到哪去"
 * • TaskStateManager 作为中间层，屏蔽了状态存储的细节（本地/远程、checkpoint/savepoint）
 * • 每个 Task 有一个 TaskStateManager 实例，管理该 Task 内所有算子的状态
 *
 * 在状态管理中的位置:
 * JobManager（CheckpointCoordinator）
 *     ↓ 下发恢复数据（JobManagerTaskRestore）
 * TaskStateManager（Task级别的状态管理器）
 *     ├─ 恢复时: 提供 PrioritizedOperatorSubtaskState 给每个算子
 *     └─ 快照时: 接收算子快照，上报给 JobManager + 存储到本地
 *          ↓
 * StateBackend（算子级别的状态后端）
 *     └─ KeyedStateBackend / OperatorStateBackend
 * --------------------------------------------------------------------------------
 * 架构层次：
 *     ┌────────────────────────────────────────┐
 *     │     JobManager / CheckpointCoordinator │ ← 远程状态元数据
 *     │              ↕ RPC                     │
 *     ├────────────────────────────────────────┤
 *     │         TaskStateManager               │ ← 我们在这里
 *     │       (Task级状态协调中心)               │
 *     │    ↙          ↓          ↘             │
 *     │ JobManager  Local    Channel           │
 *     │  Restore    State     State            │
 *     │           ↓                            │
 *     ├────────────────────────────────────────┤
 *     │     StreamOperator                     │
 *     │       ↓ 使用                            │
 *     │     StateBackend (实际存储状态)          │
 *     └────────────────────────────────────────┘
 */
public interface TaskStateManager extends CheckpointListener, AutoCloseable {

    // •上报任务初始化阶段的性能指标
    // • 用于监控任务启动和状态恢复的性能
    // 包含的指标:
    //  • Mailbox启动耗时
    //  • 状态初始化耗时（从checkpoint恢复状态）
    //  • InputGate恢复耗时（网络通道状态恢复）
    //  • 输出数据恢复耗时
    void reportInitializationMetrics(SubTaskInitializationMetrics subTaskInitializationMetrics);

    /**
     * • Checkpoint的核心方法：上报算子状态快照
     * • 双重上报：远程（JobManager）+ 本地（快速恢复）.
     *
     * 执行流程 :
     *
     * {@code
     *   // 内部实现（TaskStateManagerImpl）
     *   public void reportTaskStateSnapshots(...) {
     *       // 1. 上报给JobManager（RPC调用）
     *       checkpointResponder.acknowledgeCheckpoint(
     *           jobId,
     *           executionAttemptID,
     *           checkpointMetaData.getCheckpointId(),
     *           checkpointMetrics,
     *           acknowledgedState);  // 发送状态句柄（远程路径）
     *
     *       // 2. 存储到本地（异步）
     *       if (localState != null) {
     *           localStateStore.storeLocalState(checkpointMetaData.getCheckpointId(), localState);
     *       }
     *   }
     *
     *
     *   调用时机:
     *   java
     *   // SubtaskCheckpointCoordinator.finishAndReportAsync()
     *   taskStateManager.reportTaskStateSnapshots(
     *       checkpointMetaData,
     *       checkpointMetrics,
     *       acknowledgedState,
     *       localState);
     * }
     *
     * @param checkpointMetaData Checkpoint元数据（ID、时间戳等）.
     * @param checkpointMetrics Checkpoint性能指标.
     * @param acknowledgedState 上报给JobManager的状态.
     * @param localState 存储到本地的状态.
     */
    void reportTaskStateSnapshots(@Nonnull CheckpointMetaData checkpointMetaData, @Nonnull CheckpointMetrics checkpointMetrics,
            @Nullable TaskStateSnapshot acknowledgedState, @Nullable TaskStateSnapshot localState);

    /**
     * 方法作用:
     * • 上报**失败的checkpoint**的统计信息
     * • 不包含状态数据，只有性能指标
     */
    void reportIncompleteTaskStateSnapshots(CheckpointMetaData checkpointMetaData, CheckpointMetrics checkpointMetrics);

    // • 获取输入通道的rescale描述符
    // • 用于并行度变化时重新分配in-flight数据
    // Checkpoint时并行度=4，恢复时并行度=2
    // 需要将4个subtask的InputChannel数据重新分配给2个subtask
    InflightDataRescalingDescriptor getInputRescalingDescriptor();

    // • 获取输出通道的rescale描述符
    // • 用于并行度变化时重新分配输出buffer中的数据
    //
    // 使用场景: 同上，针对ResultPartition的in-flight数据
    InflightDataRescalingDescriptor getOutputRescalingDescriptor();


    // • 判断任务在部署时是否已经标记为FINISHED状态
    // • 用于恢复已完成的任务
    boolean isTaskDeployedAsFinished();

    // • 获取需要恢复的checkpoint ID
    // • 用于判断是全新启动还是从checkpoint恢复
    Optional<Long> getRestoreCheckpointId();

    /**
     * • 状态恢复的核心方法 ：获取指定算子的恢复状态
     * • 返回**带优先级**的状态集合（本地优先，远程降级）
     */
    @Nonnull
    PrioritizedOperatorSubtaskState prioritizedOperatorState(OperatorID operatorID);

    /**
     * • 获取**仅从JobManager恢复的**算子状态（不包含本地状态）
     * • 用于特定场景（如状态迁移、强制使用远程状态）
     */
    Optional<OperatorSubtaskState> getSubtaskJobManagerRestoredState(OperatorID operatorID);

    /**
     * • 创建本地恢复配置对象
     * • 包含本地状态存储目录、恢复模式等
     */
    @Nonnull
    LocalRecoveryConfig createLocalRecoveryConfig();

    // • 获取**通道状态读取器**
    // • 用于恢复InputChannel和ResultPartition中的in-flight数据
    SequentialChannelStateReader getSequentialChannelStateReader();

    // • 获取**状态变更日志存储**
    // • 用于Changelog State Backend（增量状态后端）
    @Nullable
    StateChangelogStorage<?> getStateChangelogStorage();

    /**
     * • 创建指定changelog句柄的**存储视图**
     * • 用于读取特定checkpoint的changelog数据
     */
    @Nullable
    StateChangelogStorageView<?> getStateChangelogStorageView(Configuration configuration, ChangelogStateHandle changelogStateHandle);

    @Nullable
    FileMergingSnapshotManager getFileMergingSnapshotManager();
}
