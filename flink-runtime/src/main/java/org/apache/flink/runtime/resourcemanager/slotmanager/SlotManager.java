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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.blocklist.BlockedTaskManagerChecker;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.rest.messages.taskmanager.SlotInfo;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.SlotReport;

import java.util.Collection;
import java.util.concurrent.Executor;

/****************************************************************************
 *
 *  {@link FineGrainedSlotManager}
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                    SlotManager 核心职责                              │
 * ├─────────────────────────────────────────────────────────────────────┤
 * │                                                                     │
 * │  1. 资源需求管理                                                      │
 * │     ├─ 接收 JobMaster 的 ResourceRequirements                        │
 * │     ├─ 跟踪每个 Job 需要多少资源                                       │
 * │     └─ 计算资源缺口 (需求 - 已有)                                      │
 * │                                                                     │
 * │  2. TaskManager 管理                                                 │
 * │     ├─ 注册 TaskExecutor                                             │
 * │     ├─ 接收 SlotReport (Slot 状态报告)                                │
 * │     ├─ 跟踪所有 TaskManager 的 Slot 信息                              │
 * │     └─ 释放空闲 TaskManager                                          │
 * │                                                                     │
 * │  3. Slot 分配                                                       │
 * │     ├─ 匹配资源需求与可用 Slot                                        │
 * │     ├─ 调用 JobMaster.offerSlots()                                  │
 * │     └─ 记录 Slot 分配状态                                            │
 * │                                                                     │
 * │  4. 资源申请                                                         │
 * │     ├─ 计算需要多少新 TaskManager                                     │
 * │     ├─ 调用 ResourceAllocator.allocateResource()                    │
 * │     └─ 跟踪 Pending TaskManager                                     │
 * │                                                                     │
 * │  5. 资源回收                                                         │
 * │     ├─ 检测空闲 TaskManager (超时机制)                                │
 * │     ├─ 释放不需要的 TaskManager                                      │
 * │     └─ 通知 ResourceAllocator 释放资源                               │
 * │                                                                     │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 *
 *
 */
public interface SlotManager extends AutoCloseable {

    //////////////     资源查询方法      ////////////////////////

    int getNumberRegisteredSlots();                           // 获取已注册的 Slot 总数
    int getNumberRegisteredSlotsOf(InstanceID instanceId);    // 获取指定 TaskManager 的 Slot 总数

    int getNumberFreeSlots();                                 // 获取空闲 Slot 总数
    int getNumberFreeSlotsOf(InstanceID instanceId);          // 获取指定 TaskManager 的空闲 Slot 数

    ResourceProfile getRegisteredResource();                          // 获取已注册的总资源
    ResourceProfile getRegisteredResourceOf(InstanceID instanceID);   // 获取指定 TaskManager 的总资源

    ResourceProfile getFreeResource();                                    // 获取空闲资源总量
    ResourceProfile getFreeResourceOf(InstanceID instanceID);             // 获取指定 TaskManager 的空闲资源

    Collection<SlotInfo> getAllocatedSlotsOf(InstanceID instanceID);      // 获取指定 TaskManager 上已分配的 Slot 信息

    /**
     * 启动 SlotManager
     *
     * @param newResourceManagerId 用于与 TaskManager 通信的 RM ID
     * @param newMainThreadExecutor 主线程执行器，确保线程安全
     * @param newResourceAllocator 资源分配器，用于申请/释放 TaskManager
     * @param resourceEventListener 资源事件监听器，通知资源不足等事件
     * @param newBlockedTaskManagerChecker 黑名单检查器，判断 TM 是否被屏蔽
     */
    void start(ResourceManagerId newResourceManagerId, Executor newMainThreadExecutor,
            ResourceAllocator newResourceAllocator, ResourceEventListener resourceEventListener, BlockedTaskManagerChecker newBlockedTaskManagerChecker);

    /**
     * 作用： 暂停 SlotManager，清空内部状态
     * 调用时机：
     * • ResourceManager 失去 Leader 身份
     * • ResourceManager 关闭
     **/
    void suspend();


    //////////////////  资源需求管理方法    ////////////////////

    /**
     * 处理 Job 的资源需求声明
     * 通过 JobMaster 发起的需要多少个 Slot, 每个 Slot 需要的资源规格等信息
     */
    void processResourceRequirements(ResourceRequirements resourceRequirements);

    /**
     * 清除 Job 的资源需求, 调用场景 : Job 完成 (FINISHED), Job 取消 (CANCELED), Job 失败 (FAILED)
     *
     * • 从 ResourceTracker 移除该 Job 的需求
     * • 清理为该 Job 预留的 PendingTaskManager
     * • 触发资源协调，可能释放多余的 TaskManager
     */
    void clearResourceRequirements(JobID jobId);

    ////////////////       TaskManager 管理方法      ////////////////

    /**
     * 注册新的 TaskManager. 发生时机 : 新TaskManager 上线
     *
     * @param taskExecutorConnection TaskExecutor 的连接信息 (InstanceID, ResourceID, Gateway)
     * @param initialSlotReport 初始 Slot 状态报告
     * @param totalResourceProfile TaskManager 的总资源
     * @param defaultSlotResourceProfile 默认 Slot 资源
     */
    RegistrationResult registerTaskManager(TaskExecutorConnection taskExecutorConnection, SlotReport initialSlotReport,
            ResourceProfile totalResourceProfile, ResourceProfile defaultSlotResourceProfile);

    /**
     * 作用： 注销 TaskManager, 发生时机 : TaskManager 主动断开连接, TaskManager 心跳超时, TaskManager 异常下线
     *
     * • 从 TaskManagerTracker 移除
     * • 释放所有分配的 Slot
     * • 通知相关 Job 资源丢失
     * • 触发资源需求检查 (可能申请新 TM)
     */
    boolean unregisterTaskManager(InstanceID instanceId, Exception cause);

    /**
     * 报告 TaskManager 的 Slot 状态, 触发场景 : TaskManager 注册时 (初始报告), Slot 状态变化时 (分配/释放), 定期心跳报告
     * • 更新 Slot 分配状态
     * • 触发资源需求检查
     */
    boolean reportSlotStatus(InstanceID instanceId, SlotReport slotReport);

    /**
     * 释放指定的 Slot, 调用场景 : Task 执行完成, Task 失败, Job 取消
     *
     * • 标记 Slot 为空闲
     * • 更新资源统计
     * • 触发资源需求检查 (该 Slot 可用于其他 Job)
     */
    void freeSlot(SlotID slotId, AllocationID allocationId);

    // 设置是否通知无法满足的资源需求
    void setFailUnfulfillableRequest(boolean failUnfulfillableRequest);

    /**
     * 手动触发资源需求检查
     */
    void triggerResourceRequirementsCheck();

    enum RegistrationResult {
        SUCCESS, // task manager has not been registered before and is registered successfully
        IGNORED, // task manager has been registered before and is ignored
        REJECTED, // task manager is rejected and should be disconnected
    }
}
