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
import org.apache.flink.api.common.Archiveable;
import org.apache.flink.api.common.JobID;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.core.io.InputSplitAssigner;
import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.apache.flink.runtime.execution.ExecutionState.FINISHED;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkState;

/**********************************************************************
 * ExecutionVertex 是 ExecutionGraph 中表示单个并行子任务的核心类
 * 是 JobVertex 的并行实例，代表一个实际要执行的任务  {@link Execution}。
 *
 *
 *  ExecutionVertex -> IntermediateResultPartition
 *
 * ExecutionGraph 三层结构：
 *
 * ExecutionJobVertex (Map 算子, parallelism=4)
 *     ↓ 包含
 *     ├─ ExecutionVertex[0] (Map 子任务 1/4)
 *     ├─ ExecutionVertex[1] (Map 子任务 2/4)
 *     ├─ ExecutionVertex[2] (Map 子任务 3/4)
 *     └─ ExecutionVertex[3] (Map 子任务 4/4)
 *          ↓ 每个 ExecutionVertex 可能有多次执行尝试
 *          ├─ Execution (attemptNumber=0) - 第一次尝试
 *          ├─ Execution (attemptNumber=1) - 失败后重试
 *          └─ Execution (attemptNumber=2) - 再次重试
 **********************************************************************/
public class ExecutionVertex implements AccessExecutionVertex, Archiveable<ArchivedExecutionVertex> {

    public static final long NUM_BYTES_UNKNOWN = -1;

    /// ///////// 执行体   ////////////////////////////
    private final ExecutionVertexID executionVertexId;     // ExecutionVertex 唯一标识
    final ExecutionJobVertex jobVertex;                    // // 所属的 ExecutionJobVertex
    private final int subTaskIndex;                        // // 子任务索引 (0-based)

    private final String taskNameWithSubtask;   // 任务名称（如 "Map (2/4)"）

    /// IntermediateResultPartitionID : (IntermediateDataSetID, partitionNumber)
    /// • 含义 : 分区的唯一标识
    /// • 示例 : IntermediateResultPartitionID("map-output-123", 0)
    ///       • "map-output-123"  : 数据集 ID
    ///       • 0                 : 分区编号（等于 subTaskIndex）
    ///
    /// IntermediateResultPartition ：这个 ExecutionVertex 产生的一个输出分区对象
    private final Map<IntermediateResultPartitionID, IntermediateResultPartition> resultPartitions;   //  输出管理-- 每个下游算子对应有一个


    final ExecutionHistory executionHistory;     // 历史执行记录
    Execution currentExecution;                  // 当前执行尝试（永不为 null）
    private int nextAttemptNumber;               // 下次尝试编码

    private final Duration timeout;             // RPC 超时时间


    final ArrayList<InputSplit> inputSplits;     // 输入分片（Source 任务）
    private long inputBytes;                     // 输入字节数

    /** This field holds the allocation id of the last successful assignment. */
    @Nullable private TaskManagerLocation lastAssignedLocation;

    @Nullable private AllocationID lastAssignedAllocationID;


    @VisibleForTesting
    public ExecutionVertex(
            ExecutionJobVertex jobVertex,
            int subTaskIndex,
            IntermediateResult[] producedDataSets,
            Duration timeout,
            long createTimestamp,
            int executionHistorySizeLimit,
            int initialAttemptCount) {

        /// ///
        this.jobVertex = jobVertex;
        this.subTaskIndex = subTaskIndex;
        this.executionVertexId = new ExecutionVertexID(jobVertex.getJobVertexId(), subTaskIndex);

        this.taskNameWithSubtask =
                String.format("%s (%d/%d)", jobVertex.getJobVertex().getName(), subTaskIndex + 1, jobVertex.getParallelism());

        // 设置生产结果数据集, 为每个输出边创建该 ExecutionVertex 对应的 分区生产数据集
        this.resultPartitions = new LinkedHashMap<>(producedDataSets.length, 1);

        for (IntermediateResult result : producedDataSets) {

            IntermediateResultPartition irp = new IntermediateResultPartition(result, this, subTaskIndex, getExecutionGraphAccessor().getEdgeManager());

            result.setPartition(subTaskIndex, irp);   // 将该分区 IntermediateResultPartition 回注册到 IntermediateResult

            resultPartitions.put(irp.getPartitionId(), irp);
        }

        this.executionHistory = new ExecutionHistory(executionHistorySizeLimit);

        this.nextAttemptNumber = initialAttemptCount;

        this.inputBytes = NUM_BYTES_UNKNOWN;

        this.timeout = timeout;
        this.inputSplits = new ArrayList<>();

        // 创建当前的执行实体
        this.currentExecution = createNewExecution(createTimestamp);

        getExecutionGraphAccessor().registerExecution(currentExecution);
    }

    // --------------------------------------------------------------------------------------------
    //  Properties
    // --------------------------------------------------------------------------------------------

    Execution createNewExecution(final long timestamp) {
        return new Execution(getExecutionGraphAccessor().getFutureExecutor(), this, nextAttemptNumber++, timestamp, timeout);
    }

    public ExecutionVertexInputInfo getExecutionVertexInputInfo(IntermediateDataSetID resultId) {
        return getExecutionGraphAccessor()
                .getJobVertexInputInfo(getJobvertexId(), resultId)
                .getExecutionVertexInputInfos()
                .get(subTaskIndex);
    }

    public void setInputBytes(long inputBytes) {
        this.inputBytes = inputBytes;
    }

    public long getInputBytes() {
        return inputBytes;
    }

    public Execution getPartitionProducer() {
        return currentExecution;
    }

    public JobID getJobId() {
        return this.jobVertex.getJobId();
    }

    public ExecutionJobVertex getJobVertex() {
        return jobVertex;
    }

    public JobVertexID getJobvertexId() {
        return this.jobVertex.getJobVertexId();
    }

    public String getTaskName() {
        return this.jobVertex.getJobVertex().getName();
    }

    /**
     * Creates a simple name representation in the style 'taskname (x/y)', where 'taskname' is the
     * name as returned by {@link #getTaskName()}, 'x' is the parallel subtask index as returned by
     * {@link #getParallelSubtaskIndex()}{@code + 1}, and 'y' is the total number of tasks, as
     * returned by {@link #getTotalNumberOfParallelSubtasks()}.
     *
     * @return A simple name representation in the form 'myTask (2/7)'
     */
    @Override
    public String getTaskNameWithSubtaskIndex() {
        return this.taskNameWithSubtask;
    }

    public int getTotalNumberOfParallelSubtasks() {
        return this.jobVertex.getParallelism();
    }

    public int getMaxParallelism() {
        return this.jobVertex.getMaxParallelism();
    }

    public ResourceProfile getResourceProfile() {
        return this.jobVertex.getResourceProfile();
    }

    @Override
    public int getParallelSubtaskIndex() {
        return this.subTaskIndex;
    }

    public ExecutionVertexID getID() {
        return executionVertexId;
    }

    public int getNumberOfInputs() {
        return getAllConsumedPartitionGroups().size();
    }

    public List<ConsumedPartitionGroup> getAllConsumedPartitionGroups() {
        return getExecutionGraphAccessor()
                .getEdgeManager()
                .getConsumedPartitionGroupsForVertex(executionVertexId);
    }

    public ConsumedPartitionGroup getConsumedPartitionGroup(int input) {
        final List<ConsumedPartitionGroup> allConsumedPartitions = getAllConsumedPartitionGroups();

        if (input < 0 || input >= allConsumedPartitions.size()) {
            throw new IllegalArgumentException(String.format("Input %d is out of range [0..%d)", input, allConsumedPartitions.size()));
        }

        return allConsumedPartitions.get(input);
    }

    public Optional<InputSplit> getNextInputSplit(String host, int attemptNumber) {
        final int subtaskIndex = getParallelSubtaskIndex();
        final InputSplit nextInputSplit = jobVertex.getSplitAssigner().getNextInputSplit(host, subtaskIndex);
        if (nextInputSplit != null) {
            inputSplits.add(nextInputSplit);
        }
        return Optional.ofNullable(nextInputSplit);
    }

    @Override
    public Execution getCurrentExecutionAttempt() {
        return currentExecution;
    }

    public Collection<Execution> getCurrentExecutions() {
        return Collections.singleton(currentExecution);
    }

    public Execution getCurrentExecution(int attemptNumber) {
        checkArgument(attemptNumber == currentExecution.getAttemptNumber());
        return currentExecution;
    }

    @Override
    public ExecutionState getExecutionState() {
        return getCurrentExecutionAttempt().getState();
    }

    @Override
    public long getStateTimestamp(ExecutionState state) {
        return getCurrentExecutionAttempt().getStateTimestamp(state);
    }

    @Override
    public Optional<ErrorInfo> getFailureInfo() {
        return getCurrentExecutionAttempt().getFailureInfo();
    }

    public CompletableFuture<TaskManagerLocation> getCurrentTaskManagerLocationFuture() {
        return getCurrentExecutionAttempt().getTaskManagerLocationFuture();
    }

    public LogicalSlot getCurrentAssignedResource() {
        return getCurrentExecutionAttempt().getAssignedResource();
    }

    @Override
    public TaskManagerLocation getCurrentAssignedResourceLocation() {
        return getCurrentExecutionAttempt().getAssignedResourceLocation();
    }

    @Override
    public ExecutionHistory getExecutionHistory() {
        return executionHistory;
    }

    void setLatestPriorSlotAllocation(
            TaskManagerLocation taskManagerLocation, AllocationID lastAssignedAllocationID) {
        this.lastAssignedLocation = Preconditions.checkNotNull(taskManagerLocation);
        this.lastAssignedAllocationID = Preconditions.checkNotNull(lastAssignedAllocationID);
    }

    /**
     * Gets the location that an execution of this vertex was assigned to.
     *
     * @return The last execution location, or null, if there is none, yet.
     */
    public Optional<TaskManagerLocation> findLastLocation() {
        return Optional.ofNullable(lastAssignedLocation);
    }

    public Optional<AllocationID> findLastAllocation() {
        return Optional.ofNullable(lastAssignedAllocationID);
    }

    public final InternalExecutionGraphAccessor getExecutionGraphAccessor() {
        return this.jobVertex.getGraph();
    }

    public Map<IntermediateResultPartitionID, IntermediateResultPartition> getProducedPartitions() {
        return resultPartitions;
    }

    CompletableFuture<?> getTerminationFuture() {
        return currentExecution.getTerminalStateFuture();
    }

    // --------------------------------------------------------------------------------------------
    //  Graph building
    // --------------------------------------------------------------------------------------------


    // 边关系
    public void addConsumedPartitionGroup(ConsumedPartitionGroup consumedPartitions) {

        getExecutionGraphAccessor()
                .getEdgeManager()
                .connectVertexWithConsumedPartitionGroup(executionVertexId, consumedPartitions);
    }

    /**
     * Gets the preferred location to execute the current task execution attempt, based on the state
     * that the execution attempt will resume.
     */
    public Optional<TaskManagerLocation> getPreferredLocationBasedOnState() {
        // only restore to same execution if it has state
        if (currentExecution.getTaskRestore() != null
                && currentExecution.getTaskRestore().getTaskStateSnapshot().hasState()) {
            return findLastLocation();
        }

        return Optional.empty();
    }

    // --------------------------------------------------------------------------------------------
    //   Actions
    // --------------------------------------------------------------------------------------------

    /** Archives the current Execution and creates a new Execution for this vertex. */
    public void resetForNewExecution() {
        resetForNewExecutionInternal(System.currentTimeMillis());
    }

    private void resetForNewExecutionInternal(final long timestamp) {
        final boolean isFinished = (getExecutionState() == FINISHED);

        resetExecutionsInternal();

        InputSplitAssigner assigner = jobVertex.getSplitAssigner();
        if (assigner != null) {
            assigner.returnInputSplit(inputSplits, getParallelSubtaskIndex());
            inputSplits.clear();
        }

        // if the execution was 'FINISHED' before, tell the ExecutionGraph that
        // we take one step back on the road to reaching global FINISHED
        if (isFinished) {
            getJobVertex().executionVertexUnFinished();
        }

        // reset the intermediate results
        for (IntermediateResultPartition resultPartition : resultPartitions.values()) {
            resultPartition.resetForNewExecution();
        }

        final Execution newExecution = createNewExecution(timestamp);
        currentExecution = newExecution;

        // register this execution to the execution graph, to receive call backs
        getExecutionGraphAccessor().registerExecution(newExecution);
    }

    void resetExecutionsInternal() {
        resetExecution(currentExecution);
    }

    void resetExecution(final Execution execution) {
        final ExecutionState oldState = execution.getState();

        checkState(oldState.isTerminal(),
                "Cannot reset an execution that is in non-terminal state " + oldState);

        if (oldState == FINISHED) {
            // pipelined partitions are released in Execution#cancel(), covering both job
            // failures and vertex resets
            // do not release pipelined partitions here to save RPC calls
            execution.handlePartitionCleanup(false, true);
            getExecutionGraphAccessor()
                    .getPartitionGroupReleaseStrategy()
                    .vertexUnfinished(executionVertexId);
        }

        executionHistory.add(execution.archive());
    }

    public void tryAssignResource(LogicalSlot slot) {
        if (!currentExecution.tryAssignResource(slot)) {
            throw new IllegalStateException("Could not assign resource " + slot + " to current execution " + currentExecution + '.');
        }
    }

    public void deploy() throws JobException {
        currentExecution.deploy();
    }

    @VisibleForTesting
    public void deployToSlot(LogicalSlot slot) throws JobException {
        if (currentExecution.tryAssignResource(slot)) {
            currentExecution.deploy();
        } else {
            throw new IllegalStateException("Could not assign resource " + slot + " to current execution " + currentExecution + '.');
        }
    }

    /**
     * Cancels this ExecutionVertex.
     *
     * @return A future that completes once the execution has reached its final state.
     */
    public CompletableFuture<?> cancel() {
        // to avoid any case of mixup in the presence of concurrent calls,
        // we copy a reference to the stack to make sure both calls go to the same Execution
        final Execution exec = currentExecution;
        exec.cancel();
        return exec.getReleaseFuture();
    }

    public CompletableFuture<?> suspend() {
        return currentExecution.suspend();
    }

    public void fail(Throwable t) {
        currentExecution.fail(t);
    }

    /**
     * This method marks the task as failed, but will make no attempt to remove task execution from
     * the task manager. It is intended for cases where the task is known not to be deployed yet.
     *
     * @param t The exception that caused the task to fail.
     */
    public void markFailed(Throwable t) {
        currentExecution.markFailed(t);
    }

    void cachePartitionInfo(PartitionInfo partitionInfo) {
        getCurrentExecutionAttempt().cachePartitionInfo(partitionInfo);
    }

    /**
     * Mark partition finished if needed.
     *
     * @return list of finished partitions.
     */
    @VisibleForTesting
    public List<IntermediateResultPartition> finishPartitionsIfNeeded() {
        List<IntermediateResultPartition> finishedPartitions = null;
        MarkPartitionFinishedStrategy markPartitionFinishedStrategy =
                getExecutionGraphAccessor().getMarkPartitionFinishedStrategy();
        for (IntermediateResultPartition partition : resultPartitions.values()) {
            if (markPartitionFinishedStrategy.needMarkPartitionFinished(
                    partition.getResultType())) {

                partition.markFinished();

                if (finishedPartitions == null) {
                    finishedPartitions = new LinkedList<>();
                }

                finishedPartitions.add(partition);
            }
        }

        if (finishedPartitions == null) {
            return Collections.emptyList();
        } else {
            return finishedPartitions;
        }
    }

    // --------------------------------------------------------------------------------------------
    //   Notifications from the Execution Attempt
    // --------------------------------------------------------------------------------------------

    void executionFinished(Execution execution) {
        getJobVertex().executionVertexFinished();
    }

    // --------------------------------------------------------------------------------------------
    //   Miscellaneous
    // --------------------------------------------------------------------------------------------

    void notifyPendingDeployment(Execution execution) {
        // only forward this notification if the execution is still the current execution
        // otherwise we have an outdated execution
        if (isCurrentExecution(execution)) {
            getExecutionGraphAccessor()
                    .getExecutionDeploymentListener()
                    .onStartedDeployment(
                            execution.getAttemptId(),
                            execution.getAssignedResourceLocation().getResourceID());
        }
    }

    void notifyCompletedDeployment(Execution execution) {
        // only forward this notification if the execution is still the current execution
        // otherwise we have an outdated execution
        if (isCurrentExecution(execution)) {
            getExecutionGraphAccessor()
                    .getExecutionDeploymentListener()
                    .onCompletedDeployment(execution.getAttemptId());
        }
    }

    /** Simply forward this notification. */
    void notifyStateTransition(
            Execution execution, ExecutionState previousState, ExecutionState newState) {
        // only forward this notification if the execution is still the current execution
        // otherwise we have an outdated execution
        if (isCurrentExecution(execution)) {
            getExecutionGraphAccessor().notifyExecutionChange(execution, previousState, newState);
        }
    }

    private boolean isCurrentExecution(Execution execution) {
        return currentExecution == execution;
    }

    @VisibleForTesting
    public CompletableFuture<Void> getTddCreationDuringDeployFuture() {
        return currentExecution.getTddCreationDuringDeployFuture();
    }

    // --------------------------------------------------------------------------------------------
    //  Utilities
    // --------------------------------------------------------------------------------------------

    @Override
    public String toString() {
        return getTaskNameWithSubtaskIndex();
    }

    @Override
    public ArchivedExecutionVertex archive() {
        return new ArchivedExecutionVertex(this);
    }
}
