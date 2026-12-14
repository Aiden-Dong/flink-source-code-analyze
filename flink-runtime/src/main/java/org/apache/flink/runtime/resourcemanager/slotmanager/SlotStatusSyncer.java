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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.taskexecutor.SlotReport;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * SlotStatusSyncer 负责**同步 ResourceManager 和 TaskExecutor 之间的 Slot 状态**，是 Slot 分配/释放的实际执行者。
 */
public interface SlotStatusSyncer {

    /**
     * 作用：初始化 syncer，注入依赖组件 : TaskManagerTracker,  ResourceTracker
     */
    void initialize(TaskManagerTracker taskManagerTracker, ResourceTracker resourceTracker,
            ResourceManagerId resourceManagerId, Executor mainThreadExecutor);

    /** Close this syncer, clear all the state. */
    void close();

    /**
     * 向指定 TaskManager 请求分配一个 Slot
     * 调用时机：SlotManager 决定从某个 TM 分配 Slot 时
     *
     * 关键点：
     * • **乐观更新**：先假设会成功，更新状态为 PENDING
     * • **异步确认**：等待 TaskExecutor 的响应后才确认 ALLOCATED
     * • **失败回滚**：如果失败，撤销之前的乐观更新
     */
    CompletableFuture<Void> allocateSlot(InstanceID instanceId, JobID jobId, String targetAddress, ResourceProfile resourceProfile);

    /**
     * 释放指定的 Slot.
     *
     * 调用时机：
     *   • Job 完成/失败需要释放资源
     *   • Slot 需要重新分配给其他 Job
     *   • TaskManager 即将被释放
     *
     * 关键点：
     *   • 主动释放          ：由 ResourceManager 主动发起（不是 TM 报告）
     *   • 同步两个 Tracker  ：确保 ResourceTracker 和 TaskManagerTracker 状态一致
     *   • 取消 PENDING     ：如果 Slot 还在分配中，直接取消
     */
    void freeSlot(AllocationID allocationId);

    /**
     * 接收 TaskExecutor 的心跳报告，同步 Slot 状态.
     * 返回值： true 表示状态一致，可以应用之前的分配；false 表示有不一致，需要协调
     * 调用时机：TaskExecutor 定期发送心跳时
     */
    boolean reportSlotStatus(InstanceID instanceId, SlotReport slotReport);

    /**
     * 通知 TaskExecutor 释放指定 Job 的所有不活跃 Slot
     */
    void freeInactiveSlots(JobID jobId);
}
