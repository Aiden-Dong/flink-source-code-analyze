/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.concurrent.FutureUtils;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** Default implementation of {@link ExecutionDeployer}. */
public class DefaultExecutionDeployer implements ExecutionDeployer {

    private final Logger log;

    private final ExecutionSlotAllocator executionSlotAllocator;

    private final ExecutionOperations executionOperations;

    private final ExecutionVertexVersioner executionVertexVersioner;

    private final Duration partitionRegistrationTimeout;

    private final BiConsumer<ExecutionVertexID, AllocationID> allocationReservationFunc;

    private final ComponentMainThreadExecutor mainThreadExecutor;

    private DefaultExecutionDeployer(
            final Logger log,
            final ExecutionSlotAllocator executionSlotAllocator,
            final ExecutionOperations executionOperations,
            final ExecutionVertexVersioner executionVertexVersioner,
            final Duration partitionRegistrationTimeout,
            final BiConsumer<ExecutionVertexID, AllocationID> allocationReservationFunc,
            final ComponentMainThreadExecutor mainThreadExecutor) {

        this.log = checkNotNull(log);
        this.executionSlotAllocator = checkNotNull(executionSlotAllocator);
        this.executionOperations = checkNotNull(executionOperations);
        this.executionVertexVersioner = checkNotNull(executionVertexVersioner);
        this.partitionRegistrationTimeout = checkNotNull(partitionRegistrationTimeout);
        this.allocationReservationFunc = checkNotNull(allocationReservationFunc);
        this.mainThreadExecutor = checkNotNull(mainThreadExecutor);
    }

    @Override
    public void allocateSlotsAndDeploy(final List<Execution> executionsToDeploy, final Map<ExecutionVertexID, ExecutionVertexVersion> requiredVersionByVertex) {

        // TODO-1 : 状态检查
        validateExecutionStates(executionsToDeploy);

        // TODO-2:  将所有 Execution 的状态转换为 SCHEDULED, 表示这些 Execution 已经进入调度流程, 此时还没有分配 Slot，只是标记为"正在调度"
        transitionToScheduled(executionsToDeploy);

        // TODO-3 : 为所有 Execution 分配 Slot (核心!)
        //
        // allocateSlotsFor() 会:
        // 1. 提取所有 ExecutionAttemptID
        // 2. 调用 ExecutionSlotAllocator.allocateSlotsFor()
        //    └─> 如果是 SlotSharingExecutionSlotAllocator:
        //        ├─ 按 SlotSharingGroup 分组
        //        ├─ 为每个 Group 分配或复用 SharedSlot
        //        ├─ 从 SharedSlot 中分配 LogicalSlot
        //        └─> 返回 Map<ExecutionAttemptID, ExecutionSlotAssignment>
        final Map<ExecutionAttemptID, ExecutionSlotAssignment> executionSlotAssignmentMap = allocateSlotsFor(executionsToDeploy);

        // TODO-4 : 创建部署句柄 (Deployment Handle)
        final List<ExecutionDeploymentHandle> deploymentHandles = createDeploymentHandles(executionsToDeploy, requiredVersionByVertex, executionSlotAssignmentMap);

        // TODO-5 :  部署任务
        waitForAllSlotsAndDeploy(deploymentHandles);
    }

    private void validateExecutionStates(final Collection<Execution> executionsToDeploy) {
        executionsToDeploy.forEach(
                e ->
                        checkState(
                                e.getState() == ExecutionState.CREATED,
                                "Expected execution %s to be in CREATED state, was: %s",
                                e.getAttemptId(),
                                e.getState()));
    }

    private void transitionToScheduled(final List<Execution> executionsToDeploy) {
        executionsToDeploy.forEach(e -> e.transitionState(ExecutionState.SCHEDULED));
    }

    // 调用 Slot 分配器 为每个 Execution 分配一个LogicalSlot
    private Map<ExecutionAttemptID, ExecutionSlotAssignment> allocateSlotsFor(final List<Execution> executionsToDeploy) {

        final List<ExecutionAttemptID> executionAttemptIds = executionsToDeploy.stream()
                        .map(Execution::getAttemptId)
                        .collect(Collectors.toList());

        return executionSlotAllocator.allocateSlotsFor(executionAttemptIds);
    }

    private List<ExecutionDeploymentHandle> createDeploymentHandles(
            final List<Execution> executionsToDeploy,                                               // 要部署的 Execution 集合
            final Map<ExecutionVertexID, ExecutionVertexVersion> requiredVersionByVertex,           // 为每个 ExecutionVertex 分配的版本号
            final Map<ExecutionAttemptID, ExecutionSlotAssignment> executionSlotAssignmentMap) {     //  每个 Execution 的Slot 分配部署逻辑

        checkState(executionsToDeploy.size() == executionSlotAssignmentMap.size());

        final List<ExecutionDeploymentHandle> deploymentHandles = new ArrayList<>(executionsToDeploy.size());

        for (final Execution execution : executionsToDeploy) {
            final ExecutionSlotAssignment assignment = checkNotNull(executionSlotAssignmentMap.get(execution.getAttemptId()));

            final ExecutionVertexID executionVertexId = execution.getVertex().getID();

            final ExecutionDeploymentHandle deploymentHandle = new ExecutionDeploymentHandle(execution, assignment, requiredVersionByVertex.get(executionVertexId));

            deploymentHandles.add(deploymentHandle);
        }

        return deploymentHandles;
    }

    /**
     * 等待所有 Slot 分配完成并部署任务
     *
     * 这是任务部署的核心协调方法，分为两个阶段:
     * 阶段1: 分配资源并注册分区 (assignAllResourcesAndRegisterProducedPartitions)
     * 阶段2: 部署所有任务 (deployAll)
     *
     * @param deploymentHandles 部署句柄列表，包含每个任务的部署信息
     */
    private void waitForAllSlotsAndDeploy(final List<ExecutionDeploymentHandle> deploymentHandles) {

        FutureUtils.assertNoException(
                assignAllResourcesAndRegisterProducedPartitions(deploymentHandles)  // 资源绑定， 分区信息注册
                        .handle(deployAll(deploymentHandles))                       // 部署所有的 Execution
        );
    }

    /*******
     * 为所有任务分配资源并注册输出分区
     * 对每个 ExecutionDeploymentHandle 执行:
     *   1. 等待 Slot 分配完成
     *   2. 将 Slot 绑定到 Execution
     *   3. 向 ShuffleMaster 注册输出分区
     *
     * @return CompletableFuture<Void> 当所有操作完成时完成
     ********/
    private CompletableFuture<Void> assignAllResourcesAndRegisterProducedPartitions(final List<ExecutionDeploymentHandle> deploymentHandles) {

        // 创建 Future 列表,用于收集每个任务的处理结果
        final List<CompletableFuture<Void>> resultFutures = new ArrayList<>();

        // deploymentHandles 是遵循拓扑关系
        // 遍历每个 ExecutionDeploymentHandle
        for (ExecutionDeploymentHandle deploymentHandle : deploymentHandles) {

            final CompletableFuture<Void> resultFuture = deploymentHandle.getLogicalSlotFuture()  // 获取每个 Execution 对应的 LogicalSlot
                            // 当 Slot 可用时,调用 execution.tryAssignResource(logicalSlot) 将 Slot 绑定到 Execution,状态仍为 SCHEDULED
                            .handle(assignResource(deploymentHandle))
                            // 注册输出分区: 向 ShuffleMaster 注册该任务产生的 ResultPartition (用于 shuffle 数据交换)
                            .thenCompose(registerProducedPartitions(deploymentHandle))
                            // 异常处理
                            .handle(
                                    (ignore, throwable) -> {
                                        if (throwable != null) {
                                            handleTaskDeploymentFailure(deploymentHandle.getExecution(), throwable);
                                        }
                                        return null;
                                    });

            resultFutures.add(resultFuture);
        }

        return FutureUtils.waitForAll(resultFutures);
    }

    /**
     * 在资源分配完成后，部署所有任务
     * @return BiFunction，处理部署逻辑
     */
    private BiFunction<Void, Throwable, Void> deployAll(final List<ExecutionDeploymentHandle> deploymentHandles) {

        return (ignored, throwable) -> {

            // 检查之前
            propagateIfNonNull(throwable);

            // 遍历所有部署句柄，部署任务
            for (final ExecutionDeploymentHandle deploymentHandle : deploymentHandles) {

                // 获取当前 ExecutionDeployment 对应的 LogicalSlot 调用
                final CompletableFuture<LogicalSlot> slotAssigned = deploymentHandle.getLogicalSlotFuture();

                // 检查 LogicalSlot 已经分配完成
                checkState(slotAssigned.isDone());

                // 调用部署逻辑
                // deployOrHandleError() 处理实际的部署操作
                FutureUtils.assertNoException(slotAssigned.handle(deployOrHandleError(deploymentHandle)));
            }
            return null;
        };
    }

    private static void propagateIfNonNull(final Throwable throwable) {
        if (throwable != null) {
            throw new CompletionException(throwable);
        }
    }

    /**
     * 将 Slot 分配给 Execution, 闭包
     *
     * @return BiFunction，处理 Slot 分配的结果
     */
    private BiFunction<LogicalSlot, Throwable, LogicalSlot> assignResource(final ExecutionDeploymentHandle deploymentHandle) {

        return (logicalSlot, throwable) -> {

            final ExecutionVertexVersion requiredVertexVersion = deploymentHandle.getRequiredVertexVersion();
            final Execution execution = deploymentHandle.getExecution();

            // TODO-1 : Execution 状态检查是否正确

            if (execution.getState() != ExecutionState.SCHEDULED || executionVertexVersioner.isModified(requiredVertexVersion)) {

                if (throwable == null) {
                    // 如果 Slot 已经分配成功，但状态不对，释放 Slot
                    log.debug("Refusing to assign slot to execution {} because this deployment was superseded by another deployment", deploymentHandle.getExecutionAttemptId());

                    releaseSlotIfPresent(logicalSlot);
                }
                return null;
            }

            // TODO-2 : 检查 LogicalSlot 分配是否成功

            if (throwable != null) {
                throw new CompletionException(maybeWrapWithNoResourceAvailableException(throwable));
            }

            // TODO-3 : 核心 -- 将 Slot 绑定到 Execution
            // 1. 检查 Execution 状态
            // 2. 设置 execution.assignedResource = logicalSlot
            // 3. 设置 logicalSlot.payload = execution
            if (!execution.tryAssignResource(logicalSlot)) {
                throw new IllegalStateException("Could not assign resource " + logicalSlot + " to execution " + execution + '.');
            }

            // 步骤2: 预留 Slot 用于本地恢复
            allocationReservationFunc.accept(execution.getAttemptId().getExecutionVertexId(), logicalSlot.getAllocationId());

            return logicalSlot;
        };
    }

    private static void releaseSlotIfPresent(@Nullable final LogicalSlot logicalSlot) {
        if (logicalSlot != null) {
            logicalSlot.releaseSlot(null);
        }
    }

    private static Throwable maybeWrapWithNoResourceAvailableException(final Throwable failure) {
        final Throwable strippedThrowable = ExceptionUtils.stripCompletionException(failure);
        if (strippedThrowable instanceof TimeoutException) {
            return new NoResourceAvailableException(
                    "Could not allocate the required slot within slot request timeout. "
                            + "Please make sure that the cluster has enough resources.",
                    failure);
        } else {
            return failure;
        }
    }

    /**
     * 注册任务产生的输出分区
     * @return Function，处理分区注册
     */
    private Function<LogicalSlot, CompletableFuture<Void>> registerProducedPartitions(final ExecutionDeploymentHandle deploymentHandle) {

        return logicalSlot -> {

            if (logicalSlot != null) {

                // TODO : 将当前 Execution 的所有生产分区注册到 ShufffleManager
                final Execution execution = deploymentHandle.getExecution();

                // 调用 Execution 的分区注册方法
                final CompletableFuture<Void> partitionRegistrationFuture = execution.registerProducedPartitions(logicalSlot.getTaskManagerLocation());

                return FutureUtils.orTimeout(
                        partitionRegistrationFuture,
                        partitionRegistrationTimeout.toMillis(),
                        TimeUnit.MILLISECONDS,
                        mainThreadExecutor,
                        String.format("Registering produced partitions for execution %s timed out after %d ms.", execution.getAttemptId(), partitionRegistrationTimeout.toMillis()));
            } else {
                return FutureUtils.completedVoidFuture();
            }
        };
    }

    /***
     * 任务部署
     */
    private BiFunction<Object, Throwable, Void> deployOrHandleError(final ExecutionDeploymentHandle deploymentHandle) {

        return (ignored, throwable) -> {

            final ExecutionVertexVersion requiredVertexVersion = deploymentHandle.getRequiredVertexVersion();
            final Execution execution = deploymentHandle.getExecution();

            // TODO - 状态检查

            if (execution.getState() != ExecutionState.SCHEDULED || executionVertexVersioner.isModified(requiredVertexVersion)) {
                if (throwable == null) {
                    log.debug("Refusing to assign slot to execution {} because this deployment was superseded by another deployment", deploymentHandle.getExecutionAttemptId());
                }
                return null;
            }

            // TODO - 部署 Execution
            if (throwable == null) {
                deployTaskSafe(execution);
            } else {
                handleTaskDeploymentFailure(execution, throwable);
            }
            return null;
        };
    }

    /***
     * 任务部署
     * @param execution
     */
    private void deployTaskSafe(final Execution execution) {
        try {
            executionOperations.deploy(execution);
        } catch (Throwable e) {
            handleTaskDeploymentFailure(execution, e);
        }
    }

    private void handleTaskDeploymentFailure(final Execution execution, final Throwable error) {
        executionOperations.markFailed(execution, error);
    }

    // Execution 部署信息
    private static class ExecutionDeploymentHandle {

        private final Execution execution;                              // 要执行的 Execution
        private final ExecutionSlotAssignment executionSlotAssignment;  // Execution 部署信息
        private final ExecutionVertexVersion requiredVertexVersion;     // Execution 版本号

        ExecutionDeploymentHandle(
                final Execution execution,
                final ExecutionSlotAssignment executionSlotAssignment,
                final ExecutionVertexVersion requiredVertexVersion) {
            this.execution = checkNotNull(execution);
            this.executionSlotAssignment = checkNotNull(executionSlotAssignment);
            this.requiredVertexVersion = checkNotNull(requiredVertexVersion);
        }

        Execution getExecution() {
            return execution;
        }

        ExecutionAttemptID getExecutionAttemptId() {
            return execution.getAttemptId();
        }

        CompletableFuture<LogicalSlot> getLogicalSlotFuture() {
            return executionSlotAssignment.getLogicalSlotFuture();
        }

        ExecutionVertexVersion getRequiredVertexVersion() {
            return requiredVertexVersion;
        }
    }

    /** Factory to instantiate the {@link DefaultExecutionDeployer}. */
    public static class Factory implements ExecutionDeployer.Factory {

        @Override
        public DefaultExecutionDeployer createInstance(
                Logger log,
                ExecutionSlotAllocator executionSlotAllocator,
                ExecutionOperations executionOperations,
                ExecutionVertexVersioner executionVertexVersioner,
                Duration partitionRegistrationTimeout,
                BiConsumer<ExecutionVertexID, AllocationID> allocationReservationFunc,
                ComponentMainThreadExecutor mainThreadExecutor) {
            return new DefaultExecutionDeployer(
                    log,
                    executionSlotAllocator,
                    executionOperations,
                    executionVertexVersioner,
                    partitionRegistrationTimeout,
                    allocationReservationFunc,
                    mainThreadExecutor);
        }
    }
}
