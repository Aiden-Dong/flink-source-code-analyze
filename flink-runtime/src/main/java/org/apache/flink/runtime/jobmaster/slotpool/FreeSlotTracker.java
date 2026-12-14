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

package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.jobmaster.SlotInfo;

import java.util.Collection;
import java.util.Set;

/**
 * 追踪当前 Job 持有的所有空闲物理 slot，为 SlotSelectionStrategy 提供候选 slot 的视图，并支持在批量分配时临时预留 slot 防止重复分配。
 * */
public interface FreeSlotTracker {

    // 获取当前所有可用的Slot
    Set<AllocationID> getAvailableSlots();

    // 获取指定 Slot 的具体信息
    SlotInfo getSlotInfo(AllocationID allocationId);

    // 获取所有空闲slot及其空闲时长信息
    Collection<AllocatedSlotPool.FreeSlotInfo> getFreeSlotsWithIdleSinceInformation();

    //  获取所有空闲slot的PhysicalSlot对象
    Collection<PhysicalSlot> getFreeSlotsInformation();

    // 获取该slot所在TM的资源利用率（
    double getTaskExecutorUtilization(SlotInfo slotInfo);

    // 预留一个slot（从空闲视图中移除）
    void reserveSlot(AllocationID allocationId);

    // 创建一个排除了被封锁slot的新FreeSlotTracker
    FreeSlotTracker createNewFreeSlotTrackerWithoutBlockedSlots(Set<AllocationID> blockedSlots);
}
