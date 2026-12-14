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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.scheduler.SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Allocates {@link LogicalSlot}s from physical shared slots.
 *
 * <p>The allocator maintains a shared slot for each {@link ExecutionSlotSharingGroup}. It allocates
 * a physical slot for the shared slot and then allocates logical slots from it for scheduled tasks.
 * The physical slot is lazily allocated for a shared slot, upon any hosted subtask asking for the
 * shared slot. Each subsequent sharing subtask allocates a logical slot from the existing shared
 * slot. The shared/physical slot can be released only if all the requested logical slots are
 * released or canceled.
 */
class SlotSharingExecutionSlotAllocator implements ExecutionSlotAllocator {
    private static final Logger LOG = LoggerFactory.getLogger(SlotSharingExecutionSlotAllocator.class);

    private final PhysicalSlotProvider slotProvider;

    private final boolean slotWillBeOccupiedIndefinitely;

    private final SlotSharingStrategy slotSharingStrategy;

    private final Map<ExecutionSlotSharingGroup, SharedSlot> sharedSlots;

    private final SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory;

    private final PhysicalSlotRequestBulkChecker bulkChecker;

    private final Duration allocationTimeout;

    private final Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever;

    SlotSharingExecutionSlotAllocator(
            PhysicalSlotProvider slotProvider,
            boolean slotWillBeOccupiedIndefinitely,
            SlotSharingStrategy slotSharingStrategy,
            SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory,
            PhysicalSlotRequestBulkChecker bulkChecker,
            Duration allocationTimeout,
            Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever) {
        this.slotProvider = checkNotNull(slotProvider);
        this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
        this.slotSharingStrategy = checkNotNull(slotSharingStrategy);
        this.sharedSlotProfileRetrieverFactory = checkNotNull(sharedSlotProfileRetrieverFactory);
        this.bulkChecker = checkNotNull(bulkChecker);
        this.allocationTimeout = checkNotNull(allocationTimeout);
        this.resourceProfileRetriever = checkNotNull(resourceProfileRetriever);
        this.sharedSlots = new IdentityHashMap<>();

        this.slotProvider.disableBatchSlotRequestTimeoutCheck();
    }

    // Slot 分配策略实现
    @Override
    public Map<ExecutionAttemptID, ExecutionSlotAssignment> allocateSlotsFor(List<ExecutionAttemptID> executionAttemptIds) {

        // 记录 ExecutionVertexID -> ExecutionAttemptID
        final Map<ExecutionVertexID, ExecutionAttemptID> vertexIdToExecutionId = new HashMap<>();
        executionAttemptIds.forEach(
                executionId ->
                        vertexIdToExecutionId.put(executionId.getExecutionVertexId(), executionId)
        );

        checkState(vertexIdToExecutionId.size() == executionAttemptIds.size(),
                "SlotSharingExecutionSlotAllocator does not support one execution vertex to have multiple concurrent executions");

        // 获取 ExecutionVertex
        final List<ExecutionVertexID> vertexIds = executionAttemptIds.stream()
                        .map(ExecutionAttemptID::getExecutionVertexId)
                        .collect(Collectors.toList());

        // 为每个ExecutionVertex 分配一个 LogicalVertex
        return allocateSlotsForVertices(vertexIds).stream()
                .collect(
                        Collectors.toMap(
                                vertexAssignment -> vertexIdToExecutionId.get(vertexAssignment.getExecutionVertexId()),
                                vertexAssignment -> new ExecutionSlotAssignment(vertexIdToExecutionId.get(vertexAssignment.getExecutionVertexId()), vertexAssignment.getLogicalSlotFuture())
                        )
                );
    }

    /**
     * allocateSlotsForVertices 是 slot 分配的核心方法，负责为一批 ExecutionVertex 分配 LogicalSlot，同时保证同一 SlotSharingGroup 内的 vertex 共享同一个物理 slot
     *
     * • Flink 的 slot sharing 机制允许不同 JobVertex 的 subtask 共享同一个 TaskManager slot，提高资源利用率
     * • 一个物理 slot（PhysicalSlot）可以被多个 task 共享，每个 task 持有一个逻辑 slot（LogicalSlot）
     * • 这个方法实现了"先复用已有 SharedSlot，再按需申请新 PhysicalSlot"的两阶段分配策略
     *
     * 核心概念关系:
     * PhysicalSlot (TaskManager上的真实slot)
     *     └─ SharedSlot (对PhysicalSlot的共享封装)
     *         ├─ LogicalSlot (Task A 持有)
     *         ├─ LogicalSlot (Task B 持有)
     *         └─ LogicalSlot (Task C 持有)
     *
     * ExecutionSlotSharingGroup (哪些vertex共享一个slot)
     *     ├─ ExecutionVertexID (vertex A)
     *     ├─ ExecutionVertexID (vertex B)
     *     └─ ExecutionVertexID (vertex C)
     *
     * @param executionVertexIds Execution vertices to allocate slots for
     */
    private List<SlotExecutionVertexAssignment> allocateSlotsForVertices(List<ExecutionVertexID> executionVertexIds) {

        // 为本次批量分配创建一个 profile 检索器
        // 它知道这批 vertex 的位置偏好（preferred locations）
        // 用于后续生成 SlotProfile（描述对 slot 的位置/资源要求）
        // 传入全量 vertexIds 是为了计算整体的位置偏好（如 co-location 约束）
        SharedSlotProfileRetriever sharedSlotProfileRetriever = sharedSlotProfileRetrieverFactory.createFromBulk(new HashSet<>(executionVertexIds));

        // 通过 SlotSharingStrategy 将每个 vertexId 映射到对应的 ExecutionSlotSharingGroup
        Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup =
                executionVertexIds.stream().collect(Collectors.groupingBy(slotSharingStrategy::getExecutionSlotSharingGroup));


        Map<ExecutionSlotSharingGroup, SharedSlot> slots = new HashMap<>(executionsByGroup.size());   // 最终结果: group → SharedSlot 的映射

        Set<ExecutionSlotSharingGroup> groupsToAssign = new HashSet<>(executionsByGroup.keySet());    // 后续会逐步从中移除已分配的 group

        // TODO-1 : 优先复用已有的 SharedSlot, 从 sharedSlots 中读取已存在的共享Slot
        Map<ExecutionSlotSharingGroup, SharedSlot> assignedSlots = tryAssignExistingSharedSlots(groupsToAssign);

        // 将已分配的 group 从待分配集合中移除
        slots.putAll(assignedSlots);
        groupsToAssign.removeAll(assignedSlots.keySet());   // 移除已经分配好的 ExecutionSlotSharingGroup

        if (!groupsToAssign.isEmpty()) {   //  剩余未获取到共享组
            // 为每个 ExecutionSlotSharingGroup 分配 SharedSlot
            Map<ExecutionSlotSharingGroup, SharedSlot> allocatedSlots = allocateSharedSlots(groupsToAssign, sharedSlotProfileRetriever);

            slots.putAll(allocatedSlots);
            groupsToAssign.removeAll(allocatedSlots.keySet());
            Preconditions.checkState(groupsToAssign.isEmpty());
        }

        // 为每个 ExecutionVertexID 在对应的 SharedSlot 上分配一个LogicalSlot
        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments = allocateLogicalSlotsFromSharedSlots(slots, executionsByGroup);

        // 创建一个 SharingPhysicalSlotRequestBulk 对象，用于**追踪本次批量 Slot 申请的完成状态，并在超时时统一取消所有请求*
        SharingPhysicalSlotRequestBulk bulk = createBulk(slots, executionsByGroup);
        bulkChecker.schedulePendingRequestBulkTimeoutCheck(bulk, allocationTimeout);

        // 返回所有的 为每个 ExecutionVertex 分配的 LogicalSlot
        return executionVertexIds.stream().map(assignments::get).collect(Collectors.toList());
    }

    @Override
    public void cancel(ExecutionAttemptID executionAttemptId) {
        cancelLogicalSlotRequest(executionAttemptId.getExecutionVertexId(), null);
    }

    private void cancelLogicalSlotRequest(ExecutionVertexID executionVertexId, Throwable cause) {
        ExecutionSlotSharingGroup executionSlotSharingGroup =
                slotSharingStrategy.getExecutionSlotSharingGroup(executionVertexId);
        checkNotNull(
                executionSlotSharingGroup,
                "There is no ExecutionSlotSharingGroup for ExecutionVertexID " + executionVertexId);
        SharedSlot slot = sharedSlots.get(executionSlotSharingGroup);
        if (slot != null) {
            slot.cancelLogicalSlotRequest(executionVertexId, cause);
        } else {
            LOG.debug(
                    "There is no SharedSlot for ExecutionSlotSharingGroup of ExecutionVertexID {}",
                    executionVertexId);
        }
    }

    private static Map<ExecutionVertexID, SlotExecutionVertexAssignment> allocateLogicalSlotsFromSharedSlots(Map<ExecutionSlotSharingGroup, SharedSlot> slots,      // 每个ExecutionGroup 对应的Slot分配映射关系
                    Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup) {       // 每个ExecutionGroup 待分配的ExecutionVertexID集合关系

        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments = new HashMap<>();

        // 遍历所有待申请的 ExecutionSlotSharingGroup
        for (Map.Entry<ExecutionSlotSharingGroup, List<ExecutionVertexID>> entry : executionsByGroup.entrySet()) {

            ExecutionSlotSharingGroup group = entry.getKey();
            List<ExecutionVertexID> executionIds = entry.getValue();

            for (ExecutionVertexID executionId : executionIds) {   // 遍历每个待分配的 ExecutionVertex

                // 分配一直 SingleLogicalSlot 并返回
                CompletableFuture<LogicalSlot> logicalSlotFuture = slots.get(group).allocateLogicalSlot(executionId);
                SlotExecutionVertexAssignment assignment = new SlotExecutionVertexAssignment(executionId, logicalSlotFuture);
                assignments.put(executionId, assignment);
            }
        }

        return assignments;
    }

    private Map<ExecutionSlotSharingGroup, SharedSlot> tryAssignExistingSharedSlots(Set<ExecutionSlotSharingGroup> executionSlotSharingGroups) {
        Map<ExecutionSlotSharingGroup, SharedSlot> assignedSlots = new HashMap<>(executionSlotSharingGroups.size());

        for (ExecutionSlotSharingGroup group : executionSlotSharingGroups) {
            SharedSlot sharedSlot = sharedSlots.get(group);   // 如果已经存在这个 Slot 共享组， 则直接取出来
            if (sharedSlot != null) {
                assignedSlots.put(group, sharedSlot);
            }
        }
        return assignedSlots;
    }

    private Map<ExecutionSlotSharingGroup, SharedSlot> allocateSharedSlots(Set<ExecutionSlotSharingGroup> executionSlotSharingGroups,
            SharedSlotProfileRetriever sharedSlotProfileRetriever) {


        Map<ExecutionSlotSharingGroup, SharedSlot> allocatedSlots = new HashMap<>();

        List<PhysicalSlotRequest> slotRequests = new ArrayList<>();                          // 记录当前所有的Slot申请集合
        Map<SlotRequestId, ExecutionSlotSharingGroup> requestToGroup = new HashMap<>();      // slot -> ExecutionSlotSharingGroup 集合
        Map<SlotRequestId, ResourceProfile> requestToPhysicalResources = new HashMap<>();    // slot -> 资源配置集合

        for (ExecutionSlotSharingGroup group : executionSlotSharingGroups) {   // 遍历所有的待申请的 ExecutionSlotSharingGroup

            SlotRequestId physicalSlotRequestId = new SlotRequestId();

            // 获取当前的 ExecutionSlotSharingGroup 的资源配置 : 如果有指定  SlotSharingGroup级别的资源配置， 则使用，否则merge内部算子的资源需求
            ResourceProfile physicalSlotResourceProfile = getPhysicalSlotResourceProfile(group);

            // 它描述了申请物理 Slot 时的资源需求 和 位置偏好，传给 ResourceManager 用于 Slot 匹配
            SlotProfile slotProfile = sharedSlotProfileRetriever.getSlotProfile(group, physicalSlotResourceProfile);

            PhysicalSlotRequest request = new PhysicalSlotRequest(physicalSlotRequestId, slotProfile,
                            group.getLoading(),  slotWillBeOccupiedIndefinitely);

            slotRequests.add(request);
            requestToGroup.put(physicalSlotRequestId, group);
            requestToPhysicalResources.put(physicalSlotRequestId, physicalSlotResourceProfile);
        }

        // allocatePhysicalSlots 是 Slot 分配的**核心入口**，负责将一批 PhysicalSlotRequest 转化为实际的物理 Slot
        Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> allocateResult = slotProvider.allocatePhysicalSlots(slotRequests);

        allocateResult.forEach(
                // 遍历每一个 Slot 的异步请求
                (slotRequestId, resultCompletableFuture) -> {

                    // 获取要在Slot 执行的 ExecutionSlotSharingGroup
                    ExecutionSlotSharingGroup group = requestToGroup.get(slotRequestId);

                    // 获取物理Slot
                    CompletableFuture<PhysicalSlot> physicalSlotFuture = resultCompletableFuture.thenApply(PhysicalSlotRequest.Result::getPhysicalSlot);

                    SharedSlot slot = new SharedSlot(slotRequestId, requestToPhysicalResources.get(slotRequestId),
                                    group, physicalSlotFuture, slotWillBeOccupiedIndefinitely, this::releaseSharedSlot);

                    allocatedSlots.put(group, slot);
                    Preconditions.checkState(!sharedSlots.containsKey(group));
                    sharedSlots.put(group, slot);
                });

        return allocatedSlots;
    }

    private void releaseSharedSlot(ExecutionSlotSharingGroup executionSlotSharingGroup) {
        SharedSlot slot = sharedSlots.remove(executionSlotSharingGroup);
        Preconditions.checkNotNull(slot);
        Preconditions.checkState(
                slot.isEmpty(),
                "Trying to remove a shared slot with physical request id %s which has assigned logical slots",
                slot.getPhysicalSlotRequestId());
        slotProvider.cancelSlotRequest(
                slot.getPhysicalSlotRequestId(),
                new FlinkException(
                        "Slot is being returned from SlotSharingExecutionSlotAllocator."));
    }

    private ResourceProfile getPhysicalSlotResourceProfile(
            ExecutionSlotSharingGroup executionSlotSharingGroup) {
        if (!executionSlotSharingGroup.getResourceProfile().equals(ResourceProfile.UNKNOWN)) {
            //  如果当前啊 SlotSharingGroup指定了具体的资源配置
            return executionSlotSharingGroup.getResourceProfile();
        } else {   // 否则
            return executionSlotSharingGroup.getExecutionVertexIds().stream()
                    .reduce(
                            ResourceProfile.ZERO,
                            (r, e) -> r.merge(resourceProfileRetriever.apply(e)),
                            ResourceProfile::merge);
        }
    }

    private SharingPhysicalSlotRequestBulk createBulk(
            Map<ExecutionSlotSharingGroup, SharedSlot> slots,
            Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executions) {
        Map<ExecutionSlotSharingGroup, ResourceProfile> pendingRequests =
                executions.keySet().stream()
                        .collect(
                                Collectors.toMap(
                                        group -> group,
                                        group ->
                                                slots.get(group).getPhysicalSlotResourceProfile()));
        SharingPhysicalSlotRequestBulk bulk =
                new SharingPhysicalSlotRequestBulk(
                        executions, pendingRequests, this::cancelLogicalSlotRequest);
        registerPhysicalSlotRequestBulkCallbacks(slots, executions.keySet(), bulk);
        return bulk;
    }

    private static void registerPhysicalSlotRequestBulkCallbacks(
            Map<ExecutionSlotSharingGroup, SharedSlot> slots,
            Iterable<ExecutionSlotSharingGroup> executions,
            SharingPhysicalSlotRequestBulk bulk) {
        for (ExecutionSlotSharingGroup group : executions) {
            CompletableFuture<PhysicalSlot> slotContextFuture =
                    slots.get(group).getSlotContextFuture();
            slotContextFuture.thenAccept(
                    physicalSlot -> bulk.markFulfilled(group, physicalSlot.getAllocationId()));
            slotContextFuture.exceptionally(
                    t -> {
                        // clear the bulk to stop the fulfillability check
                        bulk.clearPendingRequests();
                        return null;
                    });
        }
    }

    /** The slot assignment for an {@link ExecutionVertex}. */
    private static class SlotExecutionVertexAssignment {

        private final ExecutionVertexID executionVertexId;

        private final CompletableFuture<LogicalSlot> logicalSlotFuture;

        SlotExecutionVertexAssignment(
                ExecutionVertexID executionVertexId,
                CompletableFuture<LogicalSlot> logicalSlotFuture) {
            this.executionVertexId = checkNotNull(executionVertexId);
            this.logicalSlotFuture = checkNotNull(logicalSlotFuture);
        }

        ExecutionVertexID getExecutionVertexId() {
            return executionVertexId;
        }

        CompletableFuture<LogicalSlot> getLogicalSlotFuture() {
            return logicalSlotFuture;
        }
    }
}
