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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.slots.DefaultRequirementMatcher;
import org.apache.flink.runtime.slots.RequirementMatcher;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * 声明式 slot 池的核心实现，负责管理物理 slot 的完整生命周期，并通过声明式资源需求机制与 ResourceManager 交互
 *
 * 存在意义:
 * • 这是整个 slot 管理体系中最底层的核心组件，真正持有物理 slot
 * • 实现了"声明式资源管理"：不主动申请具体 slot，而是声明"我需要多少资源"，由 RM 来满足
 * • 维护两个关键计数器：totalResourceRequirements（需要多少）和 fulfilledResourceRequirements（已有多少），两者的差值就是需要向 RM 申请的量
 * • 管理 slot 的接受、预留、释放、归还全流程
 */
public class DefaultDeclarativeSlotPool implements DeclarativeSlotPool {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    private final JobID jobId;                       // 记录当前的 Job 标识

    protected final AllocatedSlotPool slotPool;      // 底层slot存储，维护所有已分配slot的空闲/占用状态

    private ResourceCounter totalResourceRequirements;       // 当前 Job 总的资源需求清单
    private ResourceCounter fulfilledResourceRequirements;   // 当前 Job 可满足的资源需求清单

    // 记录每个 slot 匹配的是哪个 ResourceProfile 需求
    // key = AllocationID（slot 的唯一标识）
    // value = ResourceProfile（该 slot 当初匹配的资源需求规格）
    // 用途:
    //   1. slot 释放时，知道应该减少 fulfilledResourceRequirements 中哪个 profile 的计数
    //   2. 空闲超时回收时，判断该 slot 对应的是哪种资源需求（是否是多余的）
    //   3. reserveFreeSlot 时，检测实际使用的 profile 是否与匹配时的 profile 一致
    private final Map<AllocationID, ResourceProfile> slotToRequirementProfileMappings;

    // 新 slot 可用时的回调监听器
    // 默认是 NoOp（空实现），启动后由 DeclarativeSlotPoolBridge 注册真实实现
    // 触发时机:
    //   1. offerSlots 接受新 slot 后
    //   2. freeReservedSlot 将占用 slot 归还空闲池后
    // 回调后 DeclarativeSlotPoolBridge 会尝试匹配 pending 请求
    private NewSlotsListener newSlotsListener = NoOpNewSlotsListener.INSTANCE;    // 新slot可用时的回调（DeclarativeSlotPoolBridge注册，用于匹配pending请求）


    private final Consumer<? super Collection<ResourceRequirement>> notifyNewResourceRequirements;   // 资源需求变化时的回调函数（向RM声明新的资源需求）


    // ↑ 资源请求稳定时的回调监听器（用于 deferSlotAllocation 模式）
    // 默认是 NoOp，deferSlotAllocation=true 时由 DeclarativeSlotPoolBridge 注册
    // 触发时机: slotRequestMaxInterval 窗口期结束，资源需求不再变化时
    // 用途: 通知 DeclarativeSlotPoolBridge 可以开始做全局最优的 slot 匹配了
    private ResourceRequestStableListener resourceRequestStableListener = NoOpResourceRequestStableListener.INSTANCE;

    // ↑ 资源需求匹配器，判断一个 slot 是否能满足某个未满足的需求
    // 核心逻辑: 对每个需求 profile，如果 total[profile] > fulfilled[profile] 且该 slot 的资源规格能满足该 profile，则匹配成功
    private final RequirementMatcher requirementMatcher = new DefaultRequirementMatcher();

    @Nonnull private final ComponentMainThreadExecutor componentMainThreadExecutor;

    private final Duration idleSlotTimeout;         // 空闲 slot 的超时时间, 超过这个时间还没被使用的空闲 slot 会被归还给 TM

    @Nonnull private final Duration slotRequestMaxInterval;    // 资源需求声明的合并窗口时间, 在这个时间窗口内，多次资源需求变化只发送一次 RPC 给 RM

    @Nullable private ScheduledFuture<?> slotRequestFuture;
    private boolean resourceRequestStable;
    private final Duration rpcTimeout;                           // RPC 调用的超时时间

    public DefaultDeclarativeSlotPool(
            JobID jobId,
            AllocatedSlotPool slotPool,
            Consumer<? super Collection<ResourceRequirement>> notifyNewResourceRequirements,
            Duration idleSlotTimeout,
            Duration rpcTimeout,
            Duration slotRequestMaxInterval,
            ComponentMainThreadExecutor componentMainThreadExecutor) {

        this.jobId = jobId;
        this.slotPool = slotPool;
        this.notifyNewResourceRequirements = notifyNewResourceRequirements;
        this.idleSlotTimeout = idleSlotTimeout;
        this.rpcTimeout = rpcTimeout;
        this.componentMainThreadExecutor = Preconditions.checkNotNull(componentMainThreadExecutor);
        this.slotRequestMaxInterval = Preconditions.checkNotNull(slotRequestMaxInterval);
        this.resourceRequestStable = true;
        this.totalResourceRequirements = ResourceCounter.empty();
        this.fulfilledResourceRequirements = ResourceCounter.empty();
        this.slotToRequirementProfileMappings = new HashMap<>();
    }

    @Override
    public boolean isResourceRequestStable() {
        return resourceRequestStable;
    }


    /**
     * *****************************************
     * 资源需求管理
     *******************************************
     * */

    // 增加资源需求，触发向 RM 声明更多资源
    @Override
    public void increaseResourceRequirementsBy(ResourceCounter increment) {
        if (increment.isEmpty()) {
            return;
        }

        totalResourceRequirements = totalResourceRequirements.add(increment);

        doDeclareResourceRequirements(false);
    }

    // 减少资源需求，告知 RM 不再需要这么多资源
    @Override
    public void decreaseResourceRequirementsBy(ResourceCounter decrement) {
        if (decrement.isEmpty()) {
            return;
        }
        totalResourceRequirements = totalResourceRequirements.subtract(decrement);

        // 重新发起资源请求
        doDeclareResourceRequirements(false);
    }

    private void doDeclareResourceRequirements(boolean internalAdjust) {
        if (slotRequestMaxInterval.toMillis() <= 0L) {       //  直接请求
            declareResourceRequirements();
        } else {                // 异步调度请求
            cancelSlotRequestFutureTaskIfNeeded();

            if (!internalAdjust) {
                resourceRequestStable = false;
            }

            slotRequestFuture = componentMainThreadExecutor.schedule(
                () -> {
                    declareResourceRequirements();
                    if (!internalAdjust) {
                        resourceRequestStable = true;
                        resourceRequestStableListener.notifyResourceRequestStable();
                    }
                },
                slotRequestMaxInterval.toMillis(),
                TimeUnit.MILLISECONDS
            );
        }
    }

    private void cancelSlotRequestFutureTaskIfNeeded() {
        if (slotRequestFuture != null && !slotRequestFuture.isDone() && !slotRequestFuture.isCancelled()) {
            slotRequestFuture.cancel(true);
        }
    }

    @Override
    public void setResourceRequirements(ResourceCounter resourceRequirements) {
        totalResourceRequirements = resourceRequirements;

        declareResourceRequirements();
    }

    private void declareResourceRequirements() {
        // 当资源清单不一致时， 告知 ResouceManager 去处理

        final Collection<ResourceRequirement> resourceRequirements = getResourceRequirements();

        log.debug("Declare new resource requirements for job {}.{}\trequired resources: {}{}\tacquired resources: {}",
                jobId, System.lineSeparator(), resourceRequirements, System.lineSeparator(), fulfilledResourceRequirements);

        notifyNewResourceRequirements.accept(resourceRequirements);
    }

    @Override
    public Collection<ResourceRequirement> getResourceRequirements() {
        final Collection<ResourceRequirement> currentResourceRequirements = new ArrayList<>();

        // 获取总的资源数量
        for (Map.Entry<ResourceProfile, Integer> resourceRequirement : totalResourceRequirements.getResourcesWithCount()) {

            currentResourceRequirements.add(ResourceRequirement.create(resourceRequirement.getKey(), resourceRequirement.getValue()));
        }

        return currentResourceRequirements;
    }


    /***
     *
     * Slot 生命周期管理
     */

    // 接受 TM 提供的 slot，只接受满足当前资源需求的 slot
    @Override
    public Collection<SlotOffer> offerSlots(Collection<? extends SlotOffer> offers, TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway, long currentTime) {

        log.debug("Received {} slot offers from TaskExecutor {}.", offers, taskManagerLocation);

        return internalOfferSlots(
                offers, taskManagerLocation, taskManagerGateway, currentTime, this::matchWithOutstandingRequirement);
    }

    // TM.offerSlots() → JobMaster.offerSlotsToJobManager()
    //       ↓
    // DeclarativeSlotPoolService.offerSlots()
    //       ↓ 检查 TM 是否已注册
    // DefaultDeclarativeSlotPool.offerSlots()
    //       ↓
    // internalOfferSlots(offers, ..., matchWithOutstandingRequirement)
    //       ↓
    // for each offer:
    //       ├─ 已存在 → 直接接受（幂等）
    //       └─ 不存在 → matchOfferWithOutstandingRequirements()
    //                     ├─ 匹配成功 → fulfilledRequirements+1, 创建AllocatedSlot, 记录映射
    //                     └─ 匹配失败 → 拒绝
    //       ↓
    // slotPool.addSlots(acceptedSlots)  → 加入 DefaultAllocatedSlotPool（空闲状态）
    //       ↓
    // newSlotsListener.notifyNewSlotsAreAvailable()
    //       ↓
    // DeclarativeSlotPoolBridge.newSlotsAreAvailable()
    //       ↓
    // 匹配 pendingRequests → 完成 Future → 调度器部署 Task
    private Collection<SlotOffer> internalOfferSlots(Collection<? extends SlotOffer> offers,
            TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway,
            long currentTime, Function<ResourceProfile, Optional<ResourceProfile>> matchingCondition) {

        final Collection<SlotOffer> acceptedSlotOffers = new ArrayList<>();
        final Collection<AllocatedSlot> acceptedSlots = new ArrayList<>();

        for (SlotOffer offer : offers) {  // 遍历每个 offer，决定接受还是拒绝

            if (slotPool.containsSlot(offer.getAllocationId())) {   // 已经接受过这个 Slot
                // 直接接受，不重复加入 acceptedSlots（避免重复 addSlots）
                acceptedSlotOffers.add(offer);
            } else {
                // 尝试将该 offer 与未满足的资源需求匹配
                Optional<AllocatedSlot> acceptedSlot = matchOfferWithOutstandingRequirements(offer, taskManagerLocation, taskManagerGateway, matchingCondition);

                if (acceptedSlot.isPresent()) {
                    // 匹配成功，加入两个列表
                    acceptedSlotOffers.add(offer);
                    acceptedSlots.add(acceptedSlot.get());
                } else {
                    // 匹配失败啊， 拒绝slot
                    log.debug("Could not match offer {} to any outstanding requirement.", offer.getAllocationId());
                }
            }
        }

        slotPool.addSlots(acceptedSlots, currentTime);     // 将接受的 slot 加入底层存储

        if (!acceptedSlots.isEmpty()) {
            log.debug("Acquired new resources; new total acquired resources: {}", fulfilledResourceRequirements);

            // 通知新的 slot 到达
            newSlotsListener.notifyNewSlotsAreAvailable(acceptedSlots);
        }

        return acceptedSlotOffers;
    }

    // 注册 slot（Job 重启恢复时使用），接受所有 slot，不管是否有对应需求
    @Override
    public Collection<SlotOffer> registerSlots(Collection<? extends SlotOffer> slots, TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway, long currentTime) {
        // This method exists to allow slots to be re-offered by recovered TMs while the job is in a
        // restarting state (where it usually hasn't set any requirements).
        // For this to work with the book-keeping of this class these slots are "matched" against
        // the ResourceProfile.ANY, which in practice isn't used.
        // If such a slot is then later reserved the mapping is updated accordingly.
        // While this approach does have the downside of somewhat hiding this special case, it
        // does allow the slot timeouts or releases to work as if the case didn't exist at all.

        log.debug("Register slots {} from TaskManager {}.", slots, taskManagerLocation);
        internalOfferSlots(
                slots,
                taskManagerLocation,
                taskManagerGateway,
                currentTime,
                this::matchWithOutstandingRequirementOrWildcard);

        return new ArrayList<>(slots);
    }

    private Optional<ResourceProfile> matchWithOutstandingRequirementOrWildcard(ResourceProfile resourceProfile) {

        final Optional<ResourceProfile> match = matchWithOutstandingRequirement(resourceProfile);

        if (match.isPresent()) {
            return match;
        } else {
            // use ANY as wildcard as there is no practical purpose for a slot with 0 resources
            return Optional.of(ResourceProfile.ANY);
        }
    }

    private Optional<AllocatedSlot> matchOfferWithOutstandingRequirements(
            SlotOffer slotOffer,
            TaskManagerLocation taskManagerLocation,
            TaskManagerGateway taskManagerGateway,
            Function<ResourceProfile, Optional<ResourceProfile>> matchingCondition) {

        // 用 matchingCondition 检查该 slot 是否满足某个未满足的需求
        final Optional<ResourceProfile> match = matchingCondition.apply(slotOffer.getResourceProfile());

        if (match.isPresent()) {  // 标识已经成功匹配到资源

            final ResourceProfile matchedRequirement = match.get();  // 获取上层匹配的请求资源

            log.debug("Matched slot offer {} to requirement {}.", slotOffer.getAllocationId(), matchedRequirement);

            // 已绑定资源计数 + 1
            increaseAvailableResources(ResourceCounter.withResource(matchedRequirement, 1));

            // 构建 PhysicalSlot 实体
            final AllocatedSlot allocatedSlot = createAllocatedSlot(slotOffer, taskManagerLocation, taskManagerGateway);

            // 绑定资源请求关系
            slotToRequirementProfileMappings.put(allocatedSlot.getAllocationId(), matchedRequirement);

            return Optional.of(allocatedSlot);
        }
        return Optional.empty();
    }

    private Optional<ResourceProfile> matchWithOutstandingRequirement(ResourceProfile resourceProfile) {

        return requirementMatcher.match(
                resourceProfile,
                totalResourceRequirements,
                fulfilledResourceRequirements::getResourceCount);
    }

    @VisibleForTesting
    ResourceCounter calculateUnfulfilledResources() {
        return totalResourceRequirements.subtract(fulfilledResourceRequirements);
    }

    private AllocatedSlot createAllocatedSlot(SlotOffer slotOffer, TaskManagerLocation taskManagerLocation, TaskManagerGateway taskManagerGateway) {
        return new AllocatedSlot(
                slotOffer.getAllocationId(),
                taskManagerLocation,
                slotOffer.getSlotIndex(),
                slotOffer.getResourceProfile(),
                taskManagerGateway);
    }

    private void increaseAvailableResources(ResourceCounter acceptedResources) {
        fulfilledResourceRequirements = fulfilledResourceRequirements.add(acceptedResources);
    }

    @Nonnull
    private ResourceProfile getMatchingResourceProfile(AllocationID allocationId) {
        return Preconditions.checkNotNull(
                slotToRequirementProfileMappings.get(allocationId),
                "No matching resource profile found for %s",
                allocationId);
    }

    /**
     * **************************************************
     *                Slot 状态转换                      *
     * **************************************************
     */

    // 从 SlotPool 池里面分配一个空闲的 Slot 出来
    // allocationId 已获取到的 PhysicalSlot
    // requiredSlotProfile 对应请求的资源清单
    @Override
    public PhysicalSlot reserveFreeSlot(AllocationID allocationId, ResourceProfile requiredSlotProfile) {

        // TODO - 1 : 获取 allocationId 对应的 AllocatedSlot
        final AllocatedSlot allocatedSlot = slotPool.reserveFreeSlot(allocationId);

        // 检查当前资源申请
        Preconditions.checkState(allocatedSlot.getResourceProfile().isMatching(requiredSlotProfile),
                "Slot {} cannot fulfill the given requirement. SlotProfile={} Requirement={}", allocationId, allocatedSlot.getResourceProfile(), requiredSlotProfile);

        // TODO-2 : 拿到该 PhysicalSlot 对应的历史请求清单
        ResourceProfile previouslyMatchedResourceProfile = Preconditions.checkNotNull(slotToRequirementProfileMappings.get(allocationId));

        // 调整资源映射关系
        if (!previouslyMatchedResourceProfile.equals(requiredSlotProfile)) {  // 如果当前匹配关系与注册时预匹配的资源请求不一致

            // 更新 slotToRequirementProfileMappings 对应的 slot 请求映射关系
            // 更新  fulfilledResourceRequirements 新的需求满足关系
            updateSlotToRequirementProfileMapping(allocationId, requiredSlotProfile);

            if (previouslyMatchedResourceProfile == ResourceProfile.ANY) {   // 如果之前申请关系是Any模式，就是可以运行任意资源上，所以无需修正资源规格
                log.debug("Re-matched slot offer {} to requirement {}.", allocationId, requiredSlotProfile);
            } else {
                // adjust the requirements accordingly to ensure we still request enough slots to
                // be able to fulfill the total requirements
                // If the previous profile was ANY, then the slot was accepted without
                // being matched against a resource requirement; thus no update is needed.

                log.debug("Adjusting requirements because a slot was reserved for a different requirement than initially assumed. Slot={} assumedRequirement={} actualRequirement={}",
                        allocationId, previouslyMatchedResourceProfile, requiredSlotProfile);

                // 否则需要修正资源规格
                adjustRequirements(previouslyMatchedResourceProfile, requiredSlotProfile);
            }
        }

        return allocatedSlot;
    }
    // 将占用 slot 归还空闲池（占用 → 空闲），Task 完成后调用
    @Override
    public ResourceCounter freeReservedSlot(AllocationID allocationId, @Nullable Throwable cause, long currentTime) {
        log.debug("Free reserved slot {}.", allocationId);

        final Optional<AllocatedSlot> freedSlot = slotPool.freeReservedSlot(allocationId, currentTime);

        Optional<ResourceCounter> previouslyFulfilledRequirement = freedSlot.map(Collections::singleton).map(this::getFulfilledRequirements);

        freedSlot.ifPresent(
                allocatedSlot -> {
                    releasePayload(Collections.singleton(allocatedSlot), cause);
                    newSlotsListener.notifyNewSlotsAreAvailable(
                            Collections.singletonList(allocatedSlot));
                });

        return previouslyFulfilledRequirement.orElseGet(ResourceCounter::empty);
    }

    private void updateSlotToRequirementProfileMapping(AllocationID allocationId, ResourceProfile matchedResourceProfile) {

        // 获取旧的资源配置关系
        final ResourceProfile oldResourceProfile = Preconditions.checkNotNull(
                        slotToRequirementProfileMappings.put(allocationId, matchedResourceProfile),   // 设置为新的映射关系
                        "Expected slot profile matching to be non-empty.");

        // 改为新的申请类型
        fulfilledResourceRequirements = fulfilledResourceRequirements.add(matchedResourceProfile, 1);

        // 释放旧的申请类型
        fulfilledResourceRequirements = fulfilledResourceRequirements.subtract(oldResourceProfile, 1);
    }

    private void adjustRequirements(ResourceProfile oldResourceProfile, ResourceProfile newResourceProfile) {

        // 因为新资源已经
        totalResourceRequirements = totalResourceRequirements.subtract(ResourceCounter.withResource(newResourceProfile, 1));   // 释放一个新类型的Slot
        totalResourceRequirements = totalResourceRequirements.add(ResourceCounter.withResource(oldResourceProfile, 1));        // 重新申请一个老类型的slot

        doDeclareResourceRequirements(true);
    }

    @Override
    public void registerNewSlotsListener(NewSlotsListener newSlotsListener) {
        Preconditions.checkState(this.newSlotsListener == NoOpNewSlotsListener.INSTANCE, "DefaultDeclarativeSlotPool only supports a single slot listener.");
        this.newSlotsListener = newSlotsListener;
    }

    @Override
    public void registerResourceRequestStableListener(ResourceRequestStableListener listener) {
        Preconditions.checkState(
                this.resourceRequestStableListener == NoOpResourceRequestStableListener.INSTANCE,
                "DefaultDeclarativeSlotPool only supports a stable resource request listener.");
        this.resourceRequestStableListener = Preconditions.checkNotNull(listener);
    }

    /**
     * **************************************************
     *                Slot 释放                      *
     * **************************************************
     */

    // 释放某个 TM 上的所有 slot（TM 断开时调用）
    @Override
    public ResourceCounter releaseSlots(ResourceID owner, Exception cause) {
        final AllocatedSlotPool.AllocatedSlotsAndReservationStatus removedSlots =
                slotPool.removeSlots(owner);

        final Collection<AllocatedSlot> slotsToFree = new ArrayList<>();
        for (AllocatedSlot removedSlot : removedSlots.getAllocatedSlots()) {
            if (!removedSlots.wasFree(removedSlot.getAllocationId())) {
                slotsToFree.add(removedSlot);
            }
        }

        return freeAndReleaseSlots(slotsToFree, removedSlots.getAllocatedSlots(), cause);
    }

    // 释放单个 slot（slot 失败时调用）
    @Override
    public ResourceCounter releaseSlot(AllocationID allocationId, Exception cause) {
        final boolean wasSlotFree = slotPool.containsFreeSlot(allocationId);
        final Optional<AllocatedSlot> removedSlot = slotPool.removeSlot(allocationId);

        if (removedSlot.isPresent()) {
            final AllocatedSlot slot = removedSlot.get();

            final Collection<AllocatedSlot> slotAsCollection = Collections.singleton(slot);
            return freeAndReleaseSlots(
                    wasSlotFree ? Collections.emptySet() : slotAsCollection,
                    slotAsCollection,
                    cause);
        } else {
            return ResourceCounter.empty();
        }
    }

    private ResourceCounter freeAndReleaseSlots(
            Collection<AllocatedSlot> currentlyReservedSlots,
            Collection<AllocatedSlot> slots,
            Exception cause) {

        ResourceCounter previouslyFulfilledRequirements =
                getFulfilledRequirements(currentlyReservedSlots);

        releasePayload(currentlyReservedSlots, cause);
        releaseSlots(slots, cause);

        return previouslyFulfilledRequirements;
    }

    private void releasePayload(Iterable<? extends AllocatedSlot> allocatedSlots, Throwable cause) {
        for (AllocatedSlot allocatedSlot : allocatedSlots) {
            allocatedSlot.releasePayload(cause);
        }
    }


    // 释放空闲的 Slot

    @Override
    public void releaseIdleSlots(long currentTimeMillis) {

        final Collection<AllocatedSlotPool.FreeSlotInfo> freeSlotsInformation = slotPool.getFreeSlotTracker().getFreeSlotsWithIdleSinceInformation();

        ResourceCounter excessResources = fulfilledResourceRequirements.subtract(totalResourceRequirements);

        final Iterator<AllocatedSlotPool.FreeSlotInfo> freeSlotIterator = freeSlotsInformation.iterator();

        final Collection<AllocatedSlot> slotsToReturnToOwner = new ArrayList<>();

        while (!excessResources.isEmpty() && freeSlotIterator.hasNext()) {

            final AllocatedSlotPool.FreeSlotInfo idleSlot = freeSlotIterator.next();

            if (currentTimeMillis >= idleSlot.getFreeSince() + idleSlotTimeout.toMillis()) {

                // 从匹配的资源中取出来
                final ResourceProfile matchingProfile = getMatchingResourceProfile(idleSlot.getAllocationId());

                // 如果可下线的资源清单中
                if (excessResources.containsResource(matchingProfile)) {
                    excessResources = excessResources.subtract(matchingProfile, 1);
                    final Optional<AllocatedSlot> removedSlot = slotPool.removeSlot(idleSlot.getAllocationId());

                    final AllocatedSlot allocatedSlot =
                            removedSlot.orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    String.format(
                                                            "Could not find slot for allocation id %s.",
                                                            idleSlot.getAllocationId())));
                    slotsToReturnToOwner.add(allocatedSlot);
                }
            }
        }

        releaseSlots(slotsToReturnToOwner, new FlinkException("Returning idle slots to their owners."));

        log.debug(
                "Idle slots have been returned; new total acquired resources: {}",
                fulfilledResourceRequirements);
    }

    private void releaseSlots(Iterable<AllocatedSlot> slotsToReturnToOwner, Throwable cause) {
        for (AllocatedSlot slotToReturn : slotsToReturnToOwner) {
            Preconditions.checkState(!slotToReturn.isUsed(), "Free slot must not be used.");

            if (log.isDebugEnabled()) {
                log.info("Releasing slot [{}].", slotToReturn.getAllocationId(), cause);
            } else {
                log.info("Releasing slot [{}].", slotToReturn.getAllocationId());
            }

            final ResourceProfile matchingResourceProfile =
                    getMatchingResourceProfile(slotToReturn.getAllocationId());
            fulfilledResourceRequirements =
                    fulfilledResourceRequirements.subtract(matchingResourceProfile, 1);
            slotToRequirementProfileMappings.remove(slotToReturn.getAllocationId());

            final CompletableFuture<Acknowledge> freeSlotFuture =
                    slotToReturn
                            .getTaskManagerGateway()
                            .freeSlot(slotToReturn.getAllocationId(), cause, rpcTimeout);

            freeSlotFuture.whenComplete(
                    (Acknowledge ignored, Throwable throwable) -> {
                        if (throwable != null) {
                            // The slot status will be synced to task manager in next heartbeat.
                            log.debug(
                                    "Releasing slot [{}] of registered TaskExecutor {} failed. Discarding slot.",
                                    slotToReturn.getAllocationId(),
                                    slotToReturn.getTaskManagerId(),
                                    throwable);
                        }
                    });
        }
    }

    @Override
    public FreeSlotTracker getFreeSlotTracker() {
        return slotPool.getFreeSlotTracker();
    }

    @Override
    public Collection<? extends SlotInfo> getAllSlotsInformation() {
        return slotPool.getAllSlotsInformation();
    }

    @Override
    public boolean containsFreeSlot(AllocationID allocationId) {
        return slotPool.containsFreeSlot(allocationId);
    }

    @Override
    public boolean containsSlots(ResourceID owner) {
        return slotPool.containsSlots(owner);
    }

    private ResourceCounter getFulfilledRequirements(
            Iterable<? extends AllocatedSlot> allocatedSlots) {
        ResourceCounter resourceDecrement = ResourceCounter.empty();

        for (AllocatedSlot allocatedSlot : allocatedSlots) {
            final ResourceProfile matchingResourceProfile =
                    getMatchingResourceProfile(allocatedSlot.getAllocationId());
            resourceDecrement = resourceDecrement.add(matchingResourceProfile, 1);
        }

        return resourceDecrement;
    }

    @VisibleForTesting
    ResourceCounter getFulfilledResourceRequirements() {
        return fulfilledResourceRequirements;
    }

    @VisibleForTesting
    void tryWaitSlotRequestIsDone() {
        if (Objects.nonNull(slotRequestFuture)) {
            try {
                slotRequestFuture.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
