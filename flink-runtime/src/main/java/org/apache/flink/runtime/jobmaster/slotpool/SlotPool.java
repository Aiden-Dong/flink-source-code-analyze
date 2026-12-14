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
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.AllocatedSlotReport;
import org.apache.flink.runtime.jobmaster.JobMasterId;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Job级别的slot管理资源管理
 * */
public interface SlotPool extends AllocatedSlotActions, AutoCloseable {

    // ------------------------------------------------------------------------
    //  生命周期管理
    // ------------------------------------------------------------------------/

    // JobMaster启动时, 启动SlotPool
    void start(JobMasterId jobMasterId, String newJobManagerAddress) throws Exception;

    // Job结束调用
    void close();

    // ------------------------------------------------------------------------
    //  ResourceManager 连接管理
    // ------------------------------------------------------------------------

    //  连接后SlotPool才能向RM申请新slot
    void connectToResourceManager(ResourceManagerGateway resourceManagerGateway);

    // 断开与ResourceManager的连接
    void disconnectResourceManager();

    // ------------------------------------------------------------------------
    //  TaskManager 注册管理
    // ------------------------------------------------------------------------

    // 注册一个TaskManager到SlotPool, TM向JobMaster注册时调用
    boolean registerTaskManager(ResourceID resourceID);

    // 从SlotPool中移除一个TaskManager, TM心跳超时或TM主动断开连接时调用
    boolean releaseTaskManager(final ResourceID resourceId, final Exception cause);



    /**
     * 接收TM提供的slot
     * TM收到RM的slot分配通知后，主动向JM提供slot
     * accepted or rejected by returning the collection of accepted slot offers.
     */
    Collection<SlotOffer> offerSlots(TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway, Collection<SlotOffer> offers);

    // ------------------------------------------------------------------------
    //  Slot 分配方法
    // ------------------------------------------------------------------------

    // 获取当前空闲slot的追踪器（快照）
    FreeSlotTracker getFreeSlotTracker();

    // 获取所有已分配slot的信息（包括空闲和占用的）
    Collection<SlotInfo> getAllocatedSlotsInformation();

    // 将一个空闲slot正式分配给一个请求
    Optional<PhysicalSlot> allocateAvailableSlot(AllocationID allocationID, PhysicalSlotRequest physicalSlotRequest);

    // 向RM申请一个全新的slot（当前没有空闲slot时使用）
    CompletableFuture<PhysicalSlot> requestNewAllocatedSlot(PhysicalSlotRequest physicalSlotRequest, @Nullable Duration timeout);

    // 批处理专用的slot申请
    CompletableFuture<PhysicalSlot> requestNewAllocatedBatchSlot(PhysicalSlotRequest physicalSlotRequest);

    // ------------------------------------------------------------------------
    //  其他
    // ------------------------------------------------------------------------

    /**
     * Disables batch slot request timeout check. Invoked when someone else wants to take over the
     * timeout check responsibility.
     */
    void disableBatchSlotRequestTimeoutCheck();

    // 生成指定TM上已分配slot的报告
    AllocatedSlotReport createAllocatedSlotReport(ResourceID taskManagerId);

    /**
     * Sets whether the underlying job is currently restarting or not.
     *
     * @param isJobRestarting whether the job is restarting or not
     */
    void setIsJobRestarting(boolean isJobRestarting);
}
