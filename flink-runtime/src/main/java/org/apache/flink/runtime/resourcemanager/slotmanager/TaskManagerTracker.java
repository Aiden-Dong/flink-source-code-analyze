/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.util.ResourceCounter;

import java.util.Collection;
import java.util.Map;

/**
 * TaskManagerTracker 负责跟踪和管理 TaskManager 的资源和 Slot 状态：
 * 1. 管理已注册的 TaskManager
 * 2. 管理待申请的 PendingTaskManager
 * 3. 跟踪 Slot 的分配状态
 * 4. 管理不需要的 TaskManager (UnwantedTM)
 * 5. 提供资源统计信息
 *
 * {@link org.apache.flink.runtime.resourcemanager.slotmanager.FineGrainedTaskManagerTracker}
 * */
interface TaskManagerTracker
        extends TaskManagerResourceInfoProvider, ClusterResourceStatisticsProvider {

    /// ////////////////////                 TaskManager 生命周期管理               /////////////////

    /**
     * 注册新的 TaskManager, 调用场景 : TaskExecutor 成功注册到 ResourceManager 时
     */
    void addTaskManager(TaskExecutorConnection taskExecutorConnection, ResourceProfile totalResourceProfile, ResourceProfile defaultSlotResourceProfile);

    /**
     * 注销 TaskManager
     * instanceId：要移除的 TaskManager 实例 ID
     */
    void removeTaskManager(InstanceID instanceId);

    /// //////////////////////       PendingTaskManager 管理         ///////////////

    /**
     * 添加待申请的 TaskManager
     */
    void addPendingTaskManager(PendingTaskManager pendingTaskManager);

    /**
     * 移除 PendingTaskManager, 调用时机 : PendingTM 对应的 TaskManager 注册成功, PendingTM 申请失败, 取消资源申请
     * pendingTaskManagerId：待移除的 PendingTM ID
     */
    Map<JobID, ResourceCounter> removePendingTaskManager(PendingTaskManagerId pendingTaskManagerId);

    /// ///////////////////       Unwanted TaskManager 管理             /////////////////

    // 标记 TaskManager 为不需要的
    void addUnWantedTaskManager(InstanceID instanceId);

    //    获取所有标记为不需要的 TaskManager
    Map<InstanceID, WorkerResourceSpec> getUnWantedTaskManager();



    /**
     * Returns all task managers that have at least 1 allocation for the given job.
     *
     * @param jobId the job for which the task executors must have a slot
     * @return task managers with at least 1 slot for the job
     */
    Collection<TaskManagerInfo> getTaskManagersWithAllocatedSlotsForJob(JobID jobId);

    /// /////////////////////   Slot 状态管理  //////////////////

    /**
     * 通知 Slot 状态变化. 调用场景：Slot 分配成功， Slot 释放， Slot 状态报告更新
     */
    void notifySlotStatus(AllocationID allocationId, JobID jobId, InstanceID instanceId,
            ResourceProfile resourceProfile, SlotState slotState);

    /**
     * 替换所有的预分配记录
     * • 当新的 TaskManager 注册时，根据预分配记录自动分配 Slot
     * • 避免资源分配冲突
     * @param pendingSlotAllocations new pending slot allocations be recorded
     */
    void replaceAllPendingAllocations(Map<PendingTaskManagerId, Map<JobID, ResourceCounter>> pendingSlotAllocations);

    /**
     * 清除指定 Job 的所有预分配记录
     * // jobId：要清除预分配的 Job
     */
    void clearPendingAllocationsOfJob(JobID jobId);

    /** Removes all state from the tracker. */
    void clear();
}
