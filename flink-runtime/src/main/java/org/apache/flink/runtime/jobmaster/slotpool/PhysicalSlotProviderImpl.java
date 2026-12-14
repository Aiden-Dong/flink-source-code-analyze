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

import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.jobmaster.SlotRequestId;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The provider serves physical slot requests. */
public class PhysicalSlotProviderImpl implements PhysicalSlotProvider {

    private static final Logger LOG = LoggerFactory.getLogger(PhysicalSlotProviderImpl.class);

    private final SlotSelectionStrategy slotSelectionStrategy;   // 选择最优的可用slot
    private final SlotPool slotPool;                             // slot池，管理当前Job持有的所有物理slot

    public PhysicalSlotProviderImpl(SlotSelectionStrategy slotSelectionStrategy, SlotPool slotPool) {

        this.slotSelectionStrategy = checkNotNull(slotSelectionStrategy);
        this.slotPool = checkNotNull(slotPool);
    }

    @Override
    public void disableBatchSlotRequestTimeoutCheck() {
        slotPool.disableBatchSlotRequestTimeoutCheck();
    }

    // 批量提交物理slot申请
    @Override
    public Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> allocatePhysicalSlots(Collection<PhysicalSlotRequest> physicalSlotRequests) {

        logRequestInfo(physicalSlotRequests);

        // TODO-1 : 整理 PhysicalSlot 请求信息
        Map<SlotRequestId, PhysicalSlotRequest> physicalSlotRequestsById = physicalSlotRequests.stream()
                        .collect(Collectors.toMap(PhysicalSlotRequest::getSlotRequestId, Function.identity()));

        // TODO-2 : 尝试从已有的空闲 slot 进行分配
        Map<SlotRequestId, Optional<PhysicalSlot>> availablePhysicalSlots = tryAllocateFromAvailable(physicalSlotRequestsById.values());

        return availablePhysicalSlots.entrySet().stream().collect(
                        Collectors.toMap(Map.Entry::getKey,
                                entry -> {
                                    Optional<PhysicalSlot> availablePhysicalSlot = entry.getValue();
                                    SlotRequestId slotRequestId = entry.getKey();

                                    PhysicalSlotRequest physicalSlotRequest = physicalSlotRequestsById.get(slotRequestId);
                                    SlotProfile slotProfile = physicalSlotRequest.getSlotProfile();

                                    CompletableFuture<PhysicalSlot> slotFuture = availablePhysicalSlot.map(CompletableFuture::completedFuture)  // 如果已经从空闲SLOT池中成功分配就直接返回
                                                    .orElseGet(() -> requestNewSlot(physicalSlotRequest));                                      // 否则申请新的SLot

                                    return slotFuture.thenApply(physicalSlot -> new PhysicalSlotRequest.Result(slotRequestId, physicalSlot));
                                }));
    }

    private void logRequestInfo(Collection<PhysicalSlotRequest> physicalSlotRequests) {
        if (LOG.isDebugEnabled()) {
            for (PhysicalSlotRequest physicalSlotRequest : physicalSlotRequests) {
                LOG.debug(
                        "Received slot request [{}] with resource requirements: {}",
                        physicalSlotRequest.getSlotRequestId(),
                        physicalSlotRequest.getSlotProfile());
            }
        }
    }

    private Map<SlotRequestId, Optional<PhysicalSlot>> tryAllocateFromAvailable(Collection<PhysicalSlotRequest> slotRequests) {

        // 获取当前空闲的Slot
        FreeSlotTracker freeSlotTracker = slotPool.getFreeSlotTracker();

        Map<SlotRequestId, Optional<PhysicalSlot>> allocateResult = new HashMap<>();

        for (PhysicalSlotRequest request : slotRequests) {

            // 利用挑选策略选择一个 Slot 来执行难
            Optional<SlotSelectionStrategy.SlotInfoAndLocality> slot = slotSelectionStrategy.selectBestSlotForProfile(freeSlotTracker, request.getSlotProfile());

            allocateResult.put(
                    request.getSlotRequestId(),
                    slot.flatMap(slotInfoAndLocality -> {
                                freeSlotTracker.reserveSlot(slotInfoAndLocality.getSlotInfo().getAllocationId());   // 预留当前的Slot， 不在后续挑选使用
                                // 分配一个 Slot 给请求方
                                return slotPool.allocateAvailableSlot(slotInfoAndLocality.getSlotInfo().getAllocationId(), request);
                            }));
        }
        return allocateResult;
    }

    private CompletableFuture<PhysicalSlot> requestNewSlot(PhysicalSlotRequest physicalSlotRequest) {

        if (physicalSlotRequest.willSlotBeOccupiedIndefinitely()) {
            return slotPool.requestNewAllocatedSlot(physicalSlotRequest, null);
        } else {
            return slotPool.requestNewAllocatedBatchSlot(physicalSlotRequest);
        }
    }

    @Override
    public void cancelSlotRequest(SlotRequestId slotRequestId, Throwable cause) {
        slotPool.releaseSlot(slotRequestId, cause);
    }
}
