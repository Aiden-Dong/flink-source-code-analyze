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

import org.apache.flink.runtime.jobmaster.SlotRequestId;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * 为调度器提供 物理slot 的申请和取消能力，是 Scheduler 和 SlotPool 之间的桥梁
 *
 * • 调度器（Scheduler）需要为每个 Task 申请资源，但不应该直接操作 SlotPool 的内部细节
 * • PhysicalSlotProvider 作为抽象层，屏蔽了 slot 选择策略、SlotPool 管理等复杂逻辑
 * • 调度器只需要提交请求、等待结果、必要时取消，不关心底层如何分配
 */
public interface PhysicalSlotProvider {

    /**
     * 批量提交物理slot申请.
     *
     * 内部逻辑（PhysicalSlotProviderImpl）:
     *   1. 先尝试从已有的空闲slot中分配（tryAllocateFromAvailable）
     *       - 使用SlotSelectionStrategy选择最优slot（考虑本地性、资源匹配）
     *   2. 如果没有空闲slot，向ResourceManager申请新slot（requestNewSlot）
     *       - 新slot申请是异步的，Future在slot到达时完成
     *
     * @param physicalSlotRequests 一批 PhysicalSlotRequest（每个描述一个slot需求）
     * @return Map<请求ID, 异步结果Future>
     */
    Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> allocatePhysicalSlots(Collection<PhysicalSlotRequest> physicalSlotRequests);

    /**
     * 取消一个slot申请 {@link SlotRequestId}.
     * @param slotRequestId 要取消的请求ID
     * @param cause 取消原因（用于日志和通知）
     */
    void cancelSlotRequest(SlotRequestId slotRequestId, Throwable cause);

    /**
     * 禁用批处理slot请求的超时检查
     */
    void disableBatchSlotRequestTimeoutCheck();
}
