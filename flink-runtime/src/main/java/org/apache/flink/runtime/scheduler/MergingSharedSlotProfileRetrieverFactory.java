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

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.Preconditions;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/** Factory for {@link MergingSharedSlotProfileRetriever}. */
class MergingSharedSlotProfileRetrieverFactory
        implements SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory {

    private final SyncPreferredLocationsRetriever preferredLocationsRetriever;

    private final Function<ExecutionVertexID, Optional<AllocationID>> priorAllocationIdRetriever;

    private final Supplier<Set<AllocationID>> reservedAllocationIdsRetriever;

    MergingSharedSlotProfileRetrieverFactory(
            SyncPreferredLocationsRetriever preferredLocationsRetriever,
            Function<ExecutionVertexID, Optional<AllocationID>> priorAllocationIdRetriever,
            Supplier<Set<AllocationID>> reservedAllocationIdsRetriever) {
        this.preferredLocationsRetriever = Preconditions.checkNotNull(preferredLocationsRetriever);
        this.priorAllocationIdRetriever = Preconditions.checkNotNull(priorAllocationIdRetriever);
        this.reservedAllocationIdsRetriever =
                Preconditions.checkNotNull(reservedAllocationIdsRetriever);
    }

    @Override
    public SharedSlotProfileRetriever createFromBulk(Set<ExecutionVertexID> bulk) {
        return new MergingSharedSlotProfileRetriever(reservedAllocationIdsRetriever.get(), bulk);
    }

    /**
     * Computes a merged {@link SlotProfile} of an execution slot sharing group within a bulk to
     * schedule.
     */
    private class MergingSharedSlotProfileRetriever implements SharedSlotProfileRetriever {
        /** All reserved {@link AllocationID}s of the job. */
        private final Set<AllocationID> reservedAllocationIds;

        /** All {@link ExecutionVertexID}s of the bulk. */
        private final Set<ExecutionVertexID> producersToIgnore;

        private MergingSharedSlotProfileRetriever(
                Set<AllocationID> reservedAllocationIds, Set<ExecutionVertexID> producersToIgnore) {
            this.reservedAllocationIds = Preconditions.checkNotNull(reservedAllocationIds);
            this.producersToIgnore = Preconditions.checkNotNull(producersToIgnore);
        }

        /**
         * 为一个 ExecutionSlotSharingGroup 构建一个 SlotProfile，
         * 它描述了申请物理 Slot 时的资源需求和位置偏好，传给 ResourceManager 用于 Slot 匹配。
         *
         * - 优先级1: 基于状态的位置（重启恢复场景）
         * - 优先级2: 基于输入的位置（减少网络传输）
         */
        @Override
        public SlotProfile getSlotProfile(ExecutionSlotSharingGroup executionSlotSharingGroup,
                ResourceProfile physicalSlotResourceProfile) {

            Collection<AllocationID> priorAllocations = new HashSet<>();
            Collection<TaskManagerLocation> preferredLocations = new ArrayList<>();

            /// 遍历group内所有ExecutionVertex
            for (ExecutionVertexID execution : executionSlotSharingGroup.getExecutionVertexIds()) {

                // ========== 收集历史AllocationID ==========
                priorAllocationIdRetriever.apply(execution).ifPresent(priorAllocations::add);

                // ========== 收集偏好位置 ==========
                // 偏好位置的来源（优先级从高到低）:
                //   1. 状态位置: 该vertex上次的状态存在哪个TM上（重启恢复）
                //   2. 输入位置: 上游producer所在的TM（减少网络传输）
                preferredLocations.addAll(preferredLocationsRetriever.getPreferredLocations(execution, producersToIgnore));
            }

            return SlotProfile.priorAllocation(
                    physicalSlotResourceProfile,
                    physicalSlotResourceProfile,
                    preferredLocations,
                    priorAllocations,
                    reservedAllocationIds);
        }
    }
}
