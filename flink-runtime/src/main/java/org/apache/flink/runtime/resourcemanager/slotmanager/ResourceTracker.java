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
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.slots.ResourceRequirements;

import java.util.Collection;
import java.util.Map;

/**
 * ResourceTracker: 资源跟踪器
 *
 * 核心职责:  跟踪每个 Job 的资源需求和已分配资源，计算资源缺口
 * 关键作用:
 *   1. 记录 Job 的资源需求 (Requirement)
 *   2. 记录 Job 已获得的资源 (Acquired)
 *   3. 计算资源缺口 (Missing = Requirement - Acquired)
 * 数学模型:
 *   需求 (Requirement) - 已有 (Acquired) = 缺口 (Missing)
 * */
public interface ResourceTracker {

    /**
     * 通知/更新 Job 的资源需求。
     * 调用时机  : Job 启动时声明初始需求, Job 动态调整并行度, Job 重启后重新声明需求, Job 完成后清空需求 (传入空集合)
     * // 需要多少个Slot 以及每个Slot 的资源规格
     */
    void notifyResourceRequirements(JobID jobId, Collection<ResourceRequirement> resourceRequirements);

    /**
     * 通知 Job 获得了一个资源 (Slot)
     * 调用场景：Slot 分配给 Job 成功后; Slot 状态报告显示已分配给 Job
     */
    void notifyAcquiredResource(JobID jobId, ResourceProfile resourceProfile);

    /**
     * 作用： 通知 Job 失去了一个资源 (Slot)
     * 调用场景： Slot 被释放; TaskManager 下线导致 Slot 丢失; Task 执行完成释放 Slot
     */
    void notifyLostResource(JobID jobId, ResourceProfile resourceProfile);

    /**
     * 获取所有 Job 的资源缺口,
     * 调用场景 :
     *      • checkResourceRequirements() 中计算需要分配多少资源
     *      • 决定是否需要申请新的 TaskManager
     */
    Map<JobID, Collection<ResourceRequirement>> getMissingResources();

    /**
     * 获取 Job 已获得的资源
     * 调用场景：
     *      • 通知 Job 资源不足时，告知当前已有的资源
     *      • 监控和统计
     */
    Collection<ResourceRequirement> getAcquiredResources(JobID jobId);

    /**
     * 检查 Job 的资源需求是否为空.
     * 使用场景：
     *  • 避免重复处理空需求
     *  • 判断 Job 是否完成
     */
    boolean isRequirementEmpty(JobID jobId);

    /** Removes all state from the tracker. */
    void clear();
}
