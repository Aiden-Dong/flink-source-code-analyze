/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/****
 * JobMaster 中 slot 管理体系中 最底层的存储组件
 * 负责维护所有已分配 slot 的 空闲/占用状态，提供 slot 的增删查和状态转换操作
 * */
public class DefaultAllocatedSlotPool implements AllocatedSlotPool {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultAllocatedSlotPool.class);

    private final Map<AllocationID, AllocatedSlot> registeredSlots;           // 所有已注册的slot（空闲+占用）
    private final FreeSlots freeSlots;                                        // 空闲slot的专用索引（内部类）

    private final Map<ResourceID, Set<AllocationID>> slotsPerTaskExecutor;   // TM → 该TM上所有slot的索引

    public DefaultAllocatedSlotPool() {
        this.registeredSlots = new HashMap<>();
        this.slotsPerTaskExecutor = new HashMap<>();
        this.freeSlots = new FreeSlots();
    }

    ////  添加 Slot , 来自 ResourceManager 的添加请求
    ///
    /// TM 向 JobMaster 提供 slot
    ///       ↓
    /// JobMaster.offerSlotsToJobManager()
    ///       ↓
    /// DeclarativeSlotPoolService.offerSlots()
    ///       ↓
    /// DefaultDeclarativeSlotPool.offerSlots() / registerSlots()
    ///       ↓ 对每个匹配成功的 slot
    /// slotPool.addSlots(acceptedSlots, currentTime)  ← 这里
    ///
    ///
    /// 触发条件: TM 收到 RM 的 slot 分配通知后，主动向 JobMaster 提供 slot。

    @Override
    public void addSlots(Collection<AllocatedSlot> slots, long currentTime) {
        for (AllocatedSlot slot : slots) {
            addSlot(slot, currentTime);
        }
    }

    // 注册每个 Slot
    private void addSlot(AllocatedSlot slot, long currentTime) {
        Preconditions.checkState(!registeredSlots.containsKey(slot.getAllocationId()), "The slot pool already contains a slot with id %s", slot.getAllocationId());

        // 向 registeredSlots + freeSlots 中维护Slot 信息
        addSlotInternal(slot, currentTime);

        slotsPerTaskExecutor
                .computeIfAbsent(slot.getTaskManagerId(), resourceID -> new HashSet<>())
                .add(slot.getAllocationId());
    }

    private void addSlotInternal(AllocatedSlot slot, long currentTime) {
        registeredSlots.put(slot.getAllocationId(), slot);
        freeSlots.addFreeSlot(slot.getAllocationId(), slot.getTaskManagerId(), currentTime);
    }

    ///    移除 slot
    ///
    /// TM 心跳超时 / TM 主动断开
    ///     ↓
    /// JobMaster → DeclarativeSlotPoolService.releaseTaskManager()
    ///     ↓
    /// internalReleaseTaskManager()
    ///     ↓
    /// DefaultDeclarativeSlotPool.releaseSlots(taskManagerId, cause)
    ///     ↓
    /// slotPool.removeSlots(owner)  ← 这里

    @Override
    public Optional<AllocatedSlot> removeSlot(AllocationID allocationId) {
        final AllocatedSlot removedSlot = removeSlotInternal(allocationId);

        if (removedSlot != null) {
            final ResourceID owner = removedSlot.getTaskManagerId();

            slotsPerTaskExecutor.computeIfPresent( owner,
                    (resourceID, allocationIds) -> {
                        allocationIds.remove(allocationId);

                        if (allocationIds.isEmpty()) {
                            return null;
                        }

                        return allocationIds;
                    });

            return Optional.of(removedSlot);
        } else {
            return Optional.empty();
        }
    }

    // 从 registeredSlots + FreeSlots 中移除
    @Nullable
    private AllocatedSlot removeSlotInternal(AllocationID allocationId) {
        final AllocatedSlot removedSlot = registeredSlots.remove(allocationId);
        if (removedSlot != null) {
            freeSlots.removeFreeSlot(allocationId, removedSlot.getTaskManagerId());
        }
        return removedSlot;
    }

    @Override
    public AllocatedSlotsAndReservationStatus removeSlots(ResourceID owner) {
        final Set<AllocationID> slotsOfTaskExecutor = slotsPerTaskExecutor.remove(owner);

        if (slotsOfTaskExecutor != null) {
            final Collection<AllocatedSlot> removedSlots = new ArrayList<>();
            final Map<AllocationID, ReservationStatus> removedSlotsReservationStatus = new HashMap<>();

            for (AllocationID allocationId : slotsOfTaskExecutor) {

                final ReservationStatus reservationStatus = containsFreeSlot(allocationId)
                                ? ReservationStatus.FREE
                                : ReservationStatus.RESERVED;

                final AllocatedSlot removedSlot = Preconditions.checkNotNull(removeSlotInternal(allocationId));

                removedSlots.add(removedSlot);
                removedSlotsReservationStatus.put(removedSlot.getAllocationId(), reservationStatus);
            }

            return new DefaultAllocatedSlotsAndReservationStatus(removedSlots, removedSlotsReservationStatus);

        } else {

            return new DefaultAllocatedSlotsAndReservationStatus(Collections.emptyList(), Collections.emptyMap());
        }
    }

    ///  态转换：空闲 → 占用
    ///
    /// 情况一 :
    ///
    /// 调度器为 Task 申请 slot
    ///       ↓
    /// PhysicalSlotProviderImpl.allocatePhysicalSlots()
    ///       ↓ 有空闲 slot 时
    /// DeclarativeSlotPoolBridge.allocateAvailableSlot()
    ///       ↓
    /// DefaultDeclarativeSlotPool.reserveFreeSlot()
    ///       ↓
    /// slotPool.reserveFreeSlot(allocationId)  ← 这里
    ///
    /// 情况二 :
    /// TM 提供新 slot → newSlotsAreAvailable()
    ///     ↓
    /// reserveAndFulfillMatchedFreeSlots()
    ///     ↓
    /// reserveFreeSlot(slot.getAllocationId(), pendingRequest)
    ///     ↓
    /// DefaultDeclarativeSlotPool.reserveFreeSlot()
    ///     ↓
    /// slotPool.reserveFreeSlot(allocationId)  ← 这里
    ///

    @Override
    public AllocatedSlot reserveFreeSlot(AllocationID allocationId) {
        LOG.debug("Reserve free slot with allocation id {}.", allocationId);
        AllocatedSlot slot = registeredSlots.get(allocationId);

        Preconditions.checkNotNull(slot, "The slot with id %s was not exists.", allocationId);

        // 从  freeSlots.removeFreeSlot 移除指定的Slot

        Preconditions.checkState(freeSlots.removeFreeSlot(allocationId, slot.getTaskManagerId()) != null, "The slot with id %s was not free.", allocationId);

        return registeredSlots.get(allocationId);
    }

    ///  状态转换：占用 → 空闲
    ///
    /// Task 完成 / Task 失败后释放 slot
    ///     ↓
    /// DeclarativeSlotPoolBridge.releaseSlot(slotRequestId, cause)
    ///     ↓ fulfilledRequests 中找到该 slot
    /// DefaultDeclarativeSlotPool.freeReservedSlot(allocationId, cause, currentTime)
    ///     ↓
    /// slotPool.freeReservedSlot(allocationId, currentTime)
    @Override
    public Optional<AllocatedSlot> freeReservedSlot(AllocationID allocationId, long currentTime) {
        final AllocatedSlot allocatedSlot = registeredSlots.get(allocationId);

        if (allocatedSlot != null && !freeSlots.contains(allocationId)) {
            freeSlots.addFreeSlot(allocationId, allocatedSlot.getTaskManagerId(), currentTime);
            return Optional.of(allocatedSlot);
        } else {
            return Optional.empty();
        }
    }

    //  判断指定的 TM 上是否存活 Slot
    @Override
    public boolean containsSlots(ResourceID owner) {
        return slotsPerTaskExecutor.containsKey(owner);
    }

    // 判断指定的 Slot 是否存在

    @Override
    public boolean containsSlot(AllocationID allocationId) {
        return registeredSlots.containsKey(allocationId);
    }

    // 判断指定的 Slot 是否处于空闲状态
    @Override
    public boolean containsFreeSlot(AllocationID allocationId) {
        return freeSlots.contains(allocationId);
    }


    @Override
    public Optional<SlotInfo> getSlotInformation(AllocationID allocationID) {
        return Optional.ofNullable(registeredSlots.get(allocationID));
    }

    // 获取空闲的 Slot 集合
    @Override
    public FreeSlotTracker getFreeSlotTracker() {
        return new DefaultFreeSlotTracker(
                freeSlots.getFreeSlotsSince().keySet(),
                registeredSlots::get,
                this::getFreeSlotInfo,
                this::getTaskExecutorUtilization);
    }

    @Override
    public Collection<? extends SlotInfo> getAllSlotsInformation() {
        return registeredSlots.values();
    }

    private double getTaskExecutorUtilization(ResourceID resourceId) {
        Set<AllocationID> slots = slotsPerTaskExecutor.get(resourceId);
        Preconditions.checkNotNull(slots, "There is no slots on %s", resourceId);

        return (double) (slots.size() - freeSlots.getFreeSlotsNumberOfTaskExecutor(resourceId))
                / slots.size();
    }

    private FreeSlotInfo getFreeSlotInfo(AllocationID allocationId) {
        final AllocatedSlot allocatedSlot = Preconditions.checkNotNull(registeredSlots.get(allocationId));

        final Long idleSince =
                Preconditions.checkNotNull(freeSlots.getFreeSlotsSince().get(allocationId));
        return DefaultFreeSlotInfo.create(allocatedSlot, idleSince);
    }

    private static final class FreeSlots {
        /** Map containing all free slots and since when they are free. */
        private final Map<AllocationID, Long> freeSlotsSince = new HashMap<>();

        /** Index containing a mapping between TaskExecutors and their free slots number. */
        private final Map<ResourceID, Integer> freeSlotsNumberPerTaskExecutor = new HashMap<>();

        public void addFreeSlot(
                AllocationID allocationId, ResourceID resourceId, long currentTime) {
            if (freeSlotsSince.put(allocationId, currentTime) == null) {
                freeSlotsNumberPerTaskExecutor.merge(resourceId, 1, Integer::sum);
            }
        }

        public Long removeFreeSlot(AllocationID allocationId, ResourceID resourceId) {
            Long freeSince = freeSlotsSince.remove(allocationId);
            if (freeSince != null) {
                freeSlotsNumberPerTaskExecutor.computeIfPresent(
                        resourceId,
                        (ignore, count) -> {
                            int newCount = count - 1;
                            return newCount == 0 ? null : newCount;
                        });
            }

            return freeSince;
        }

        public boolean contains(AllocationID allocationId) {
            return freeSlotsSince.containsKey(allocationId);
        }

        public int getFreeSlotsNumberOfTaskExecutor(ResourceID resourceId) {
            return freeSlotsNumberPerTaskExecutor.getOrDefault(resourceId, 0);
        }

        public Map<AllocationID, Long> getFreeSlotsSince() {
            return freeSlotsSince;
        }
    }

    private static final class DefaultFreeSlotInfo implements AllocatedSlotPool.FreeSlotInfo {

        private final SlotInfo slotInfo;

        private final long freeSince;

        private DefaultFreeSlotInfo(SlotInfo slotInfo, long freeSince) {
            this.slotInfo = slotInfo;
            this.freeSince = freeSince;
        }

        @Override
        public SlotInfo asSlotInfo() {
            return slotInfo;
        }

        @Override
        public long getFreeSince() {
            return freeSince;
        }

        private static DefaultFreeSlotInfo create(SlotInfo slotInfo, long idleSince) {
            return new DefaultFreeSlotInfo(Preconditions.checkNotNull(slotInfo), idleSince);
        }
    }

    private static final class DefaultAllocatedSlotsAndReservationStatus
            implements AllocatedSlotsAndReservationStatus {

        private final Collection<AllocatedSlot> slots;
        private final Map<AllocationID, ReservationStatus> reservationStatus;

        private DefaultAllocatedSlotsAndReservationStatus(
                Collection<AllocatedSlot> slots,
                Map<AllocationID, ReservationStatus> reservationStatus) {
            this.slots = slots;
            this.reservationStatus = reservationStatus;
        }

        @Override
        public boolean wasFree(AllocationID allocatedSlot) {
            return reservationStatus.get(allocatedSlot) == ReservationStatus.FREE;
        }

        @Override
        public Collection<AllocatedSlot> getAllocatedSlots() {
            return slots;
        }
    }

    private enum ReservationStatus {
        FREE,
        RESERVED
    }
}
