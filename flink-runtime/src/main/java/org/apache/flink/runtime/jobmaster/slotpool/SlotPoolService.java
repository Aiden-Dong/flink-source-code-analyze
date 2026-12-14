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
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.AllocatedSlotReport;
import org.apache.flink.runtime.jobmaster.JobMaster;
import org.apache.flink.runtime.jobmaster.JobMasterId;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Optional;

/**
 ***************************************************************
 * SlotPoolService 是 JobMaster 管理 Slot 池的核心服务
 * 主要负责:
 *     1. 接收 ResourceManager 分配的 Slot (offer)
 *     2. 为 ExecutionVertex 分配 Slot (allocate)
 *     3. 声明资源需求给 ResourceManager
 *     4. 管理 Slot 的生命周期
 *     5. 跟踪 TaskManager 的连接状态
 ****************************************************************/
public interface SlotPoolService extends AutoCloseable {

    /**
     *  尝试将 SlotPoolService 转换为指定类型 (SlotPool).
     */
    default <T> Optional<T> castInto(Class<T> clazz) {

        if (clazz.isAssignableFrom(this.getClass())) {
            return Optional.of(clazz.cast(this));
        } else {
            return Optional.empty();
        }
    }

    /**
     * 启动 SlotPoolService.
     * 调用时机: JobMaster 启动时
     * @param jobMasterId JobMaster 的 ID (用于标识自己)
     * @param address JobMaster 的地址 (用于 ResourceManager 回调)
     * @throws Exception if the service cannot be started
     */
    void start(JobMasterId jobMasterId, String address) throws Exception;

    /**
     * 关闭 SlotPoolService，释放所有资源.
     **/
    void close();

    /**
     * 连接到 ResourceManager
     * 调用时机: JobMaster 成功注册到 ResourceManager 后
     * 示例流程:
     *   JobMaster.establishResourceManagerConnection(success)
     *       └─> slotPoolService.connectToResourceManager(rmGateway)
     *           │
     *           ├─> 保存 ResourceManagerGateway
     *           ├─> 设置资源需求声明回调
     *           │   callback = (requirements) ->
     *           │       rmGateway.declareRequiredResources(
     *           │           jobMasterId,
     *           │           requirements,
     *           │           timeout)
     *           │
     *           └─> 立即声明当前的资源需求
     *               declareResourceRequirements(currentRequirements)
     *                   └─> RPC 调用 ResourceManager
     * @param resourceManagerGateway ResourceManager 的 RPC 接口.
     */
    void connectToResourceManager(ResourceManagerGateway resourceManagerGateway);

    /**
     * 断开与 ResourceManager 的连接
     *
     * 调用时机:
     *   - ResourceManager 故障或 Leader 切换
     *   - JobMaster 关闭
     *
     * 示例流程:
     *   JobMaster.disconnectResourceManager(rmId, cause)
     *       └─> slotPoolService.disconnectResourceManager()
     *           │
     *           ├─> 清除 ResourceManagerGateway
     *           ├─> 停止资源需求声明
     *           └─> 但保留已分配的 Slot (不释放)
     *    // 等待重新连接到新的 ResourceManager
     */
    void disconnectResourceManager();

    /**
     * 接收 ResourceManager 分配的 Slot
     *
     * 调用时机: ResourceManager 通过 JobMaster RPC 调用
     *
     * // 完整流程:
     * ResourceManager 端:
     *     SlotManager.allocateSlotsAccordingTo()
     *         └─> slotStatusSyncer.allocateSlot()
     *             └─> TaskExecutor.requestSlot()
     *                 └─> JobMaster.offerSlots()  ← RPC 调用
     *
     * JobMaster 端:
     *     JobMaster.offerSlots(tmLocation, tmGateway, offers)
     *         └─> slotPoolService.offerSlots(tmLocation, tmGateway, offers)
     *             │
     *             ├─> 遍历每个 SlotOffer
     *             │   SlotOffer {
     *             │       allocationId: xxx,
     *             │       slotIndex: 0,
     *             │       resourceProfile: 1核2G
     *             │   }
     *             │
     *             ├─> 检查是否需要这个 Slot
     *             │   ├─> 是否有待处理的 Slot 请求?
     *             │   ├─> 资源是否匹配?
     *             │   └─> TaskManager 是否正常?
     *             │
     *             ├─> 接受 Slot
     *             │   ├─> 添加到内部 Slot 池
     *             │   ├─> 匹配待处理的 Slot 请求
     *             │   └─> 返回到 accepted 列表
     *             │
     *             └─> 拒绝 Slot
     *                 └─> 不加入 accepted 列表
     *                     ResourceManager 会释放这个 Slot
     *
     * @param taskManagerLocation TaskManager 的位置信息
     * @param taskManagerGateway TaskManager 的 RPC 接口
     * @param offers Slot 分配列表
     * @return 接受的 Slot 列表 (未返回的表示拒绝)
     */
    Collection<SlotOffer> offerSlots(TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway, Collection<SlotOffer> offers);

    /**
     * 通知某个 Slot 分配失败
     *
     * 调用时机:
     * - TaskManager 下线
     * - Slot 分配超时
     * - TaskExecutor 拒绝 Slot 请求
     *
     * 调用场景1: TaskManager 下线
     * 调用场景2: Slot 超时
     *
     * @param taskManagerId TaskManager ID (可能为 null)
     * @param allocationId Slot 分配 ID
     * @param cause 失败原因
     * @return 如果 TaskManager 没有其他 Slot，返回其 ID
     */
    Optional<ResourceID> failAllocation(@Nullable ResourceID taskManagerId, AllocationID allocationId, Exception cause);

    /**
     * 注册 TaskManager 到 SlotPool
     * 调用时机: TaskManager 连接到 JobMaster 时
     * 示例流程:
     *     TaskManager 启动
     *       └─> 向 ResourceManager 注册
     *           └─> ResourceManager 记录 TaskManager 信息
     *               └─> (稍后) SlotManager 分配 Slot 给 JobMaster
     *                   └─> JobMaster.offerSlots()
     *                       └─> slotPoolService.registerTaskManager(tmId)
     *                           │
     *                           ├─> 检查是否已注册
     *                           │   如果已注册，返回 false
     *                           │
     *                           └─> 添加到已注册列表 return true
     *
     * // 用途:
     * // - 跟踪哪些 TaskManager 与这个 Job 有关联
     * // - 用于故障检测和资源清理
     *
     * @param taskManagerId TaskManager 的资源 ID
     * @return true 表示是新注册的，false 表示已经注册过
     */
    boolean registerTaskManager(ResourceID taskManagerId);

    /**
     * 从 SlotPool 释放 TaskManager
     * 调用时机:
     *   - TaskManager 下线
     *   - TaskManager 主动断开连接
     *
     * @param taskManagerId TaskManager ID
     * @param cause 释放原因
     * @return true 表示确实释放了，false 表示该 TM 未注册
     */
    boolean releaseTaskManager(ResourceID taskManagerId, Exception cause);

    /**
     * 释放指定 TaskManager 上的所有空闲 Slot
     * 调用时机:
     *   - TaskManager 将要关闭
     *   - 需要回收资源
     *
     * @param taskManagerId TaskManager ID
     * @param cause 释放原因
     */
    void releaseFreeSlotsOnTaskManager(ResourceID taskManagerId, Exception cause);


    /**
     * 创建指定 TaskManager 的 Slot 分配报告
     * 调用时机: 监控、诊断、Web UI 展示
     *
     * @param taskManagerId TaskManager ID
     * @return Slot 分配报告
     */
    AllocatedSlotReport createAllocatedSlotReport(ResourceID taskManagerId);

    /**
     * 通知 SlotPool 资源不足
     * 调用时机: ResourceManager 无法满足资源需求时
     *
     * @param acquiredResources 已经获得的资源
     */
    default void notifyNotEnoughResourcesAvailable(Collection<ResourceRequirement> acquiredResources) {}
}
