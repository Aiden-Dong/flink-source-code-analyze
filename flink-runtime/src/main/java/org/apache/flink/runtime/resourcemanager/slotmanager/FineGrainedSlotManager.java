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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.runtime.blocklist.BlockedTaskManagerChecker;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.SlotManagerMetricGroup;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.rest.messages.taskmanager.SlotInfo;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.SlotReport;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.concurrent.ScheduledExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;


/***************************************************************************
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │                      FineGrainedSlotManager 架构                             │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 *                             ┌────────────────────────┐
 *                             │  FineGrainedSlotManager│
 *                             └──────────┬─────────────┘
 *                                        │
 *                 ┌──────────────────────┼──────────────────────┐
 *                 │                      │                      │
 *                 ▼                      ▼                      ▼
 *     ┌───────────────────┐  ┌───────────────────┐    ┌──────────────────┐
 *     │ ResourceTracker   │  │TaskManagerTracker │    │SlotStatusSyncer  │
 *     │                   │  │                   │    │                  │
 *     │ 跟踪资源需求        │  │ 跟踪 TM 状态       │    │ 同步 Slot 状态    │
 *     │ 和已分配资源        │  │ 和 Slot 信息       │    │ 到 JobMaster     │
 *     └───────────────────┘  └───────────────────┘    └──────────────────┘
 *                 │                      │                      │
 *                 └──────────────────────┼──────────────────────┘
 *                                        │
 *                                        ▼
 *                         ┌──────────────────────────┐
 *                         │ResourceAllocationStrategy│
 *                         │                          │
 *                         │    决定如何分配 Slot       │
 *                         │    和启动新 TM            │
 *                         └──────────────────────────┘
 * ----------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │                      资源状态转换图                                           │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 *                     ┌──────────────────┐
 *                     │  资源需求到达      │
 *                     │  (JobMaster)     │
 *                     └────────┬─────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │  记录到           │
 *                     │  ResourceTracker │
 *                     └────────┬─────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │  计算资源缺口      │
 *                     │   (Missing)      │
 *                     └────────┬─────────┘
 *                              │
 *                 ┌────────────┴────────────┐
 *                 │                         │
 *                 ▼                         ▼
 *     ┌──────────────────┐      ┌──────────────────┐
 *     │ 有可用 Slot       │      │ 无可用 Slot       │
 *     │ (已注册 TM)       │      │ (需要新 TM)       │
 *     └────────┬─────────┘      └────────┬─────────┘
 *              │                         │
 *              │                         ▼
 *              │              ┌──────────────────┐
 *              │              │ 创建 Pending TM   │
 *              │              │ 申请资源          │
 *              │              └────────┬─────────┘
 *              │                       │
 *              │                       ▼
 *              │              ┌──────────────────┐
 *              │              │ 等待 TM 注册      │
 *              │              └────────┬─────────┘
 *              │                       │
 *              │                       ▼
 *              │              ┌──────────────────┐
 *              │              │ TM 注册成功       │
 *              │              │ 匹配 Pending TM   │
 *              │              └────────┬─────────┘
 *              │                       │
 *              └───────────────────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │ Offer Slots      │
 *                     │ 给 JobMaster     │
 *                     └────────┬─────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │ JobMaster        │
 *                     │ 接受 Slot        │
 *                     └────────┬─────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │ 更新已分配资源     │
 *                     │ (Acquired)       │
 *                     └────────┬─────────┘
 *                              │
 *                              ▼
 *                     ┌──────────────────┐
 *                     │ 需求满足          │
 *                     │ (Complete)       │
 *                     └──────────────────┘
 * -------------------------------------------------------------------------
 * ┌───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 * │                                                           完整工作流程时序图                                                         │
 * └───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 *
 * JobMaster                      SlotManager                     ResourceTracker                TaskManagerTracker     ResourceAllocator
 *     │                               │                                  │                               │                     │
 *     │                               │                                  │                               │                     │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段1: 接收资源需求                                                                                                         │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                  │                                │                    │
 *     │ processResourceRequirements() │                                  │                                │                    │
 *     │──────────────────────────────>│                                  │                                │                    │
 *     │ {job-1: 10个1核2G}             │                                  │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │ notifyResourceRequirements()     │                                │                    │
 *     │                               │─────────────────────────────────>│                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │                                  │ 记录需求:                       │                    │
 *     │                               │                                  │ job-1 需要 10个1核2G            │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │ checkResourceRequirements        │                                │                    │
 *     │                               │ WithDelay()(延迟 1 秒)            │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段2: 计算资源缺口                                                                                                                     │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                  │                                │                    │
 *     │                               │ checkResourceRequirements()      │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │ getMissingResources()            │                                │                    │
 *     │                               │─────────────────────────────────>│                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │                                  │ 计算缺口:                       │                    │
 *     │                               │                                  │ 需要: 10个1核2G                 │                    │
 *     │                               │                                  │ 已有: 0                         │                    │
 *     │                               │                                  │ 缺口: 10个1核2G                 │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │ 返回: {job-1: [10个1核2G]}        │                                │                    │
 *     │                               │<─────────────────────────────────│                                │                    │
 *     │                               │                                  │                                │                    │
 *     │                               │                                  │                                │                    │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段3: 资源分配决策                                                                                                             │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                         │                           │                  │
 *     │                               │ resourceAllocationStrategy              │                           │                  │
 *     │                               │      .tryFulfillRequirements()          │                           │                  │
 *     │                               │                                         │ 查询可用 TM                │                  │
 *     │                               │                                         │──────────────────────────>│                  │
 *     │                               │                                         │                           │                  │
 *     │                               │                                         │ 返回: 无可用 TM             │                  │
 *     │                               │                                         │<───────────────────────── │                  │
 *     │                               │                                         │                           │                  │
 *     │                               │ 返回 ResourceAllocationResult:           │                           │                  │
 *     │                               │ {                                       │                           │                  │
 *     │                               │   allocationsOnRegisteredResources: {}  │                           │                  │
 *     │                               │   pendingTaskManagersToAllocate: [      │                           │                  │
 *     │                               │     PendingTM{profile: 4核8G, slots: 5} │                           │                  │
 *     │                               │     PendingTM{profile: 4核8G, slots: 5} │                           │                  │
 *     │                               │   ]                                     │                           │                  │
 *     │                               │   allocationsOnPendingResources: {      │                           │                  │
 *     │                               │     pending-tm-1: {job-1: 5个1核2G}      │                           │                  │
 *     │                               │     pending-tm-2: {job-1: 5个1核2G}      │                           │                  │
 *     │                               │   }                                     │                           │                  │
 *     │                               │ }                                       │                           │                  │
 *     │                               │                                         │                           │                  │
 *     │                               │                                         │                           │                  │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段4: 申请新 TaskManager                                                                                                      │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                     │                                │                  │
 *     │                               │ allocateTaskManagersAccordingTo()   │                                │                  │
 *     │                               │                                     │                                │                  │
 *     │                               │                                     │ 记录 Pending TM                 │                  │
 *     │                               │                                     │────────────────────────────────>│                 │
 *     │                               │                                     │                                │                  │
 *     │                               │                                     │                                │ 记录:             │
 *     │                               │                                     │                                │ pending-tm-1      │
 *     │                               │                                     │                                │ pending-tm-2      │
 *     │                               │                                     │                                │                   │
 *     │                               │ allocateResource(TaskExecutorProcessSpec)                            │                   │
 *     │                               │──────────────────────────────────────────────────────────>           │                   │
 *     │                               │                                     │                                │                   │
 *     │                               │                                     │                                │                   │ 向 YARN 申请
 *     │                               │                                     │                                │                   │ 2 个 Container
 *     │                               │                                     │                                │                   │
 *     │                               │                                     │                                │                   │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段5: TaskManager 注册                                                                                                       │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                     │                              │                   │
 *     │                               │ registerTaskManager()               │                              │                   │
 *     │                               │<───────────────────────────────────────────────────────────────────│                   │
 *     │                               │ (TaskExecutor-1)                    │                              │                   │
 *     │                               │                                     │                              │                   │
 *     │                               │                                     │ 添加 TM                       │                   │
 *     │                               │                                     │─────────────────────────────>│                   │
 *     │                               │                                     │                              │                   │
 *     │                               │                                     │                              │ 记录:              │
 *     │                               │                                     │                              │ tm-1: 5 Slots     │
 *     │                               │                                     │                              │                   │
 *     │                               │ 匹配 Pending TM                      │                              │                   │
 *     │                               │                                     │─────────────────────────────>│                   │
 *     │                               │                                     │                              │                   │
 *     │                               │                                     │ 找到: pending-tm-1            │                   │
 *     │                               │                                     │<─────────────────────────────│                   │
 *     │                               │                                     │                              │                   │
 *     │                               │ allocateSlotsForRegisteredPendingTaskManager()                     │                   │
 *     │                               │                                     │                              │                   │
 *     │                               │                                     │ 将 Pending 分配转为实际分配     │                   │
 *     │                               │                                     │                              │                   │
 *     │                               │                                     │                              │                   │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │ 阶段6: Offer Slots 给 JobMaster                                                                                           │
 *     │ ═════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════│
 *     │                               │                                     │                             │                    │
 *     │                               │ slotStatusSyncer.offerSlots()       │                             │
 *     │                               │                                     │                             │                    │
 *     │ offerSlots()                  │                                     │                             │                    │
 *     │<──────────────────────────────│                                     │                             │                    │
 *     │ [5个Slot]                     │                                     │                              │                    │
 *     │                               │                                     │                             │                    │
 *     │ acceptSlot()                  │                                     │                             │                    │
 *     │──────────────────────────────>│                                     │                             │                    │
 *     │                               │                                     │                             │                    │
 *     │                               │                                     │ notifyAcquiredResource()    │                    │
 *     │                               │                                     │<────────────────────────────│                    │
 *     │                               │                                     │                             │                    │
 *     │                               │                                     │ 更新已分配:                   │                    │
 *     │                               │                                     │ job-1: 5个1核2G              │                    │
 *     │                               │                                     │                             │                    │
 *     │                               │                                     │                             │                    │
 *     │                               │ (重复阶段5-6，TaskExecutor-2 注册)    │                             │
 *     │                               │                                     │                             │                    │
 *     │                               │                                     │ 最终状态:                    │                    │
 *     │                               │                                     │ job-1 已获得 10个1核2G       │
 *     │                               │                                     │ 需求已满足                   │                    │
 *     │                               │                                     │                            │                    │
 ***************************************************************************/
public class FineGrainedSlotManager implements SlotManager {
    private static final Logger LOG = LoggerFactory.getLogger(FineGrainedSlotManager.class);

    /// /////////////   核心组件  ///////////////////////


    // TaskManager 跟踪器
    //   * 跟踪内容:
    //     * - 已注册的 TaskManager: Map<InstanceID, TaskManagerInfo>
    //     * - Pending TaskManager: Map<PendingTaskManagerId, PendingTaskManager>
    //     * - 每个 TaskManager 的 Slot 状态
    private final TaskManagerTracker taskManagerTracker;

    // 资源跟踪器
    //   * 跟踪内容:
    //     * - 每个 Job 需要多少资源 (ResourceRequirements)
    //     * - 每个 Job 已获得多少资源 (Acquired Resources)
    //     * - 计算缺口: getMissingResources()
    private final ResourceTracker resourceTracker;

    // 资源分配器
    //    * 策略类型:
    //     * - DefaultResourceAllocationStrategy (默认)
    //     * - 根据资源需求计算如何分配 Slot
    //     * - 决定需要启动多少新 TaskManager
    private final ResourceAllocationStrategy resourceAllocationStrategy;

    // Slot 状态同步器
    //  职责:
    //   - 将可用 Slot offer 给 JobMaster
    //   - 同步 Slot 状态变化
    private final SlotStatusSyncer slotStatusSyncer;


    /** Callbacks for resource (de-)allocations. */
    @Nullable private ResourceAllocator resourceAllocator;     // TaskManager 资源分配器


    /// //////////        参数配置          /////////////


    private final Duration taskManagerTimeout;            // TaskManager 空闲超时时间
    private final Duration requirementsCheckDelay;        // 资源需求检查超时
    private final Duration declareNeededResourceDelay;    // 资源声明延迟


    /// ////////////     运行时状态        ////////////
    private final Map<JobID, String> jobMasterTargetAddresses = new HashMap<>();
    private final Set<JobID> unfulfillableJobs = new HashSet<>();       // 无法满足的Job集合


    /** Scheduled executor for timeouts. */
    private final ScheduledExecutor scheduledExecutor;

    private final SlotManagerMetricGroup slotManagerMetricGroup;

    private final CPUResource maxTotalCpu;
    private final MemorySize maxTotalMem;

    private boolean sendNotEnoughResourceNotifications = true;

    /** ResourceManager's id. */
    @Nullable private ResourceManagerId resourceManagerId;

    /** Executor for future callbacks which have to be "synchronized". */
    @Nullable private Executor mainThreadExecutor;

    /** Callbacks for resource not enough. */
    @Nullable private ResourceEventListener resourceEventListener;

    @Nullable private ScheduledFuture<?> clusterReconciliationCheck;

    @Nullable private CompletableFuture<Void> requirementsCheckFuture;

    @Nullable private CompletableFuture<Void> declareNeededResourceFuture;

    /** Blocked task manager checker. */
    @Nullable private BlockedTaskManagerChecker blockedTaskManagerChecker;

    /** True iff the component has been started. */
    private boolean started;

    public FineGrainedSlotManager(ScheduledExecutor scheduledExecutor, SlotManagerConfiguration slotManagerConfiguration,
            SlotManagerMetricGroup slotManagerMetricGroup, ResourceTracker resourceTracker,
            TaskManagerTracker taskManagerTracker, SlotStatusSyncer slotStatusSyncer,
            ResourceAllocationStrategy resourceAllocationStrategy) {

        this.scheduledExecutor = Preconditions.checkNotNull(scheduledExecutor);

        Preconditions.checkNotNull(slotManagerConfiguration);
        this.taskManagerTimeout = slotManagerConfiguration.getTaskManagerTimeout();

        this.requirementsCheckDelay = Preconditions.checkNotNull(slotManagerConfiguration.getRequirementCheckDelay());

        this.declareNeededResourceDelay = Preconditions.checkNotNull(slotManagerConfiguration.getDeclareNeededResourceDelay());

        this.slotManagerMetricGroup = Preconditions.checkNotNull(slotManagerMetricGroup);

        this.resourceTracker = Preconditions.checkNotNull(resourceTracker);
        this.taskManagerTracker = Preconditions.checkNotNull(taskManagerTracker);
        this.slotStatusSyncer = Preconditions.checkNotNull(slotStatusSyncer);
        this.resourceAllocationStrategy = Preconditions.checkNotNull(resourceAllocationStrategy);

        this.maxTotalCpu = Preconditions.checkNotNull(slotManagerConfiguration.getMaxTotalCpu());
        this.maxTotalMem = Preconditions.checkNotNull(slotManagerConfiguration.getMaxTotalMem());

        resourceManagerId = null;
        resourceAllocator = null;
        resourceEventListener = null;
        mainThreadExecutor = null;
        clusterReconciliationCheck = null;
        requirementsCheckFuture = null;

        started = false;
    }

    @Override
    public void setFailUnfulfillableRequest(boolean failUnfulfillableRequest) {
        checkInit();
        // this sets up a grace period, e.g., when the cluster was started, to give task executors
        // time to connect
        sendNotEnoughResourceNotifications = failUnfulfillableRequest;

        if (failUnfulfillableRequest && !unfulfillableJobs.isEmpty()) {
            for (JobID jobId : unfulfillableJobs) {
                resourceEventListener.notEnoughResourceAvailable(jobId, resourceTracker.getAcquiredResources(jobId));
            }
        }
    }

    @Override
    public void triggerResourceRequirementsCheck() {
        checkResourceRequirementsWithDelay();
    }

    // ---------------------------------------------------------------------------------------------
    // Component lifecycle methods
    // ---------------------------------------------------------------------------------------------

    /**
     * Starts the slot manager with the given leader id and resource manager actions.
     *
     * @param newResourceManagerId to use for communication with the task managers
     * @param newMainThreadExecutor to use to run code in the ResourceManager's main thread
     * @param newResourceAllocator to use for resource (de-)allocations
     * @param newBlockedTaskManagerChecker to query whether a task manager is blocked
     */
    @Override
    public void start(ResourceManagerId newResourceManagerId, Executor newMainThreadExecutor, ResourceAllocator newResourceAllocator,
                      ResourceEventListener newResourceEventListener, BlockedTaskManagerChecker newBlockedTaskManagerChecker) {

        LOG.info("Starting the slot manager.");

        resourceManagerId = Preconditions.checkNotNull(newResourceManagerId);
        mainThreadExecutor = Preconditions.checkNotNull(newMainThreadExecutor);
        resourceAllocator = Preconditions.checkNotNull(newResourceAllocator);
        resourceEventListener = Preconditions.checkNotNull(newResourceEventListener);

        slotStatusSyncer.initialize(taskManagerTracker, resourceTracker, resourceManagerId, mainThreadExecutor);
        blockedTaskManagerChecker = Preconditions.checkNotNull(newBlockedTaskManagerChecker);

        started = true;

        if (resourceAllocator.isSupported()) {
            clusterReconciliationCheck = scheduledExecutor.scheduleWithFixedDelay(
                            () -> mainThreadExecutor.execute(this::checkClusterReconciliation),
                            0L,
                            taskManagerTimeout.toMillis(),
                            TimeUnit.MILLISECONDS);
        }

        registerSlotManagerMetrics();
    }

    private void registerSlotManagerMetrics() {
        slotManagerMetricGroup.gauge(MetricNames.TASK_SLOTS_AVAILABLE, () -> (long) getNumberFreeSlots());

        slotManagerMetricGroup.gauge(MetricNames.TASK_SLOTS_TOTAL, () -> (long) getNumberRegisteredSlots());
    }

    /** Suspends the component. This clears the internal state of the slot manager. */
    @Override
    public void suspend() {

        if (!started) {
            return;
        }

        LOG.info("Suspending the slot manager.");

        slotManagerMetricGroup.close();

        // stop the timeout checks for the TaskManagers
        if (clusterReconciliationCheck != null) {
            clusterReconciliationCheck.cancel(false);
            clusterReconciliationCheck = null;
        }

        slotStatusSyncer.close();
        taskManagerTracker.clear();
        resourceTracker.clear();

        unfulfillableJobs.clear();
        resourceManagerId = null;
        resourceAllocator = null;
        resourceEventListener = null;

        started = false;
    }

    /**
     * Closes the slot manager.
     *
     * @throws Exception if the close operation fails
     */
    @Override
    public void close() throws Exception {
        LOG.info("Closing the slot manager.");

        suspend();
    }

    // ---------------------------------------------------------------------------------------------
    // Public API
    // ---------------------------------------------------------------------------------------------

    @Override
    public void clearResourceRequirements(JobID jobId) {
        maybeReclaimInactiveSlots(jobId);

        jobMasterTargetAddresses.remove(jobId);
        resourceTracker.notifyResourceRequirements(jobId, Collections.emptyList());

        if (resourceAllocator.isSupported()) {
            taskManagerTracker.clearPendingAllocationsOfJob(jobId);
            checkResourcesNeedReconcile();
            declareNeededResourcesWithDelay();
        }
    }

    private void maybeReclaimInactiveSlots(JobID jobId) {
        // We don't notify the task manager tracker and resource tracker about the freeing of these
        // slots early, and rely on task managers to report the slots becoming available later to
        // keep the states consistent.
        if (!resourceTracker.getAcquiredResources(jobId).isEmpty()) {
            slotStatusSyncer.freeInactiveSlots(jobId);
        }
    }

    /**
     * 处理来自 JobMaster 的资源需求声明
     *
     * 这是 SlotManager 接收资源需求的入口方法，当 JobMaster 通过 SlotPool 调用 ResourceManager.declareResourceRequirements() 时会触发此方法
     *
     * @param resourceRequirements 资源需求对象，包含:
     *        - JobID: 哪个作业的需求
     *        - Collection<ResourceRequirement>: 具体需要多少资源
     *        - TargetAddress: JobMaster 的地址 (用于后续 offer slots)
     */
    @Override
    public void processResourceRequirements(ResourceRequirements resourceRequirements) {

        // 步骤1: 检查 SlotManager 是否已初始化
        // 确保 SlotManager 已经通过 start() 方法启动
        // 如果未启动会抛出异常
        checkInit();

        // 步骤2: 处理重复的空需求 (优化)
        if (resourceRequirements.getResourceRequirements().isEmpty()
                && resourceTracker.isRequirementEmpty(resourceRequirements.getJobId())) {
            return;
        }

        if (resourceRequirements.getResourceRequirements().isEmpty()) {

            // 步骤3: 处理清空资源需求的情况
            // 如果需求列表为空，表示 Job 不再需要资源
            // 这通常发生在: Job 完成 (FINISHED), Job 取消 (CANCELED), Job 失败 (FAILED)
            LOG.info("Clearing resource requirements of job {}", resourceRequirements.getJobId());

            // 移除 JobMaster 地址映射
            jobMasterTargetAddresses.remove(resourceRequirements.getJobId());

            // 清理待分配的资源
            if (resourceAllocator.isSupported()) {
                taskManagerTracker.clearPendingAllocationsOfJob(resourceRequirements.getJobId());
            }
        } else {
            // 步骤4: 处理新的或更新的资源需求

            // 需求列表不为空，表示 Job 需要资源. 这通常发生在: Job 刚提交, Job 重启, Job 动态调整并行度 (Adaptive Scheduler)
            LOG.info("Received resource requirements from job {}: {}", resourceRequirements.getJobId(), resourceRequirements.getResourceRequirements());

            // 记录 JobMaster 地址
            jobMasterTargetAddresses.put(resourceRequirements.getJobId(), resourceRequirements.getTargetAddress());
        }

        // TODO-1 : 通知 ResourceTracker 更新资源需求信息
        resourceTracker.notifyResourceRequirements(resourceRequirements.getJobId(), resourceRequirements.getResourceRequirements());

        // 步骤6: 触发资源需求检查 (延迟执行)
        // 这是核心方法！会触发实际的资源分配逻辑
        //
        // 为什么要延迟?
        // 1. 批处理优化: 短时间内可能有多个 Job 声明需求，延迟后一次性处理
        // 2. 避免频繁触发: 减少不必要的资源分配计算
        // 3. 给系统缓冲时间: 等待 TaskExecutor 注册等事件
        //
        // 延迟时间由配置决定: slotmanager.resource-requirements-check-delay (默认 1s)
        //
        // 延迟后会调用 checkResourceRequirements() 方法，该方法会:
        // 1. 计算所有 Job 的资源缺口
        // 2. 调用资源分配策略决定如何分配
        // 3. 在已有 TaskExecutor 上分配 Slot
        // 4. 申请新的 TaskExecutor (如果需要)
        // 5. 通知无法满足的 Job
        checkResourceRequirementsWithDelay();
    }

    // 新的 TaskManager 上线, 回调告知 SlotManger 分配 Slot
    @Override
    public RegistrationResult registerTaskManager(final TaskExecutorConnection taskExecutorConnection,      // TaskManager 的通信信息
            SlotReport initialSlotReport,
            ResourceProfile totalResourceProfile,                           // 总的资源配额
            ResourceProfile defaultSlotResourceProfile) {                   // 每个 Slot 的资源配额

        checkInit();

        LOG.info("Registering task executor {} under {} at the slot manager.", taskExecutorConnection.getResourceID(), taskExecutorConnection.getInstanceID());

        // we identify task managers by their instance id
        if (taskManagerTracker.getRegisteredTaskManager(taskExecutorConnection.getInstanceID()).isPresent()) {    // 判断该 TM 是否已经注册

            LOG.debug("Task executor {} was already registered.", taskExecutorConnection.getResourceID());
            reportSlotStatus(taskExecutorConnection.getInstanceID(), initialSlotReport);
            return RegistrationResult.IGNORED;

        } else {

            // 基于该注册的TaskManager 去TaskManagerTracker 里面匹配一个最合适的 PenddingTaskManage
            Optional<PendingTaskManager> matchedPendingTaskManagerOptional = initialSlotReport.hasAllocatedSlot()
                            ? Optional.empty()
                            : findMatchingPendingTaskManager(totalResourceProfile, defaultSlotResourceProfile);

            // 拒绝注册该 TaskMaanager
            if (!matchedPendingTaskManagerOptional.isPresent() && isMaxTotalResourceExceededAfterAdding(totalResourceProfile)) {

                LOG.info("Can not register task manager {}. The max total resource limitation <{}, {}> is reached.", taskExecutorConnection.getResourceID(),
                        maxTotalCpu, maxTotalMem.toHumanReadableString());

                return RegistrationResult.REJECTED;
            }

            // 将该TaskManger 加入到 taskManagerTracker.taskManagerRegistrations
            taskManagerTracker.addTaskManager(taskExecutorConnection, totalResourceProfile, defaultSlotResourceProfile);

            if (initialSlotReport.hasAllocatedSlot()) {    // 故障恢复
                slotStatusSyncer.reportSlotStatus(taskExecutorConnection.getInstanceID(), initialSlotReport);
            }

            if (matchedPendingTaskManagerOptional.isPresent()) {  // 找到一个匹配到的Pending TaskManager

                PendingTaskManager pendingTaskManager = matchedPendingTaskManagerOptional.get();  // 取出来Pendding 状态的TaskManager

                // 在这个新的 TaskManager 上运行
                allocateSlotsForRegisteredPendingTaskManager(pendingTaskManager, taskExecutorConnection.getInstanceID());

                // 移除pending 状态的TaskManager
                taskManagerTracker.removePendingTaskManager(pendingTaskManager.getPendingTaskManagerId());

                return RegistrationResult.SUCCESS;
            }

            // 否则的话，新的TaskManager 到达， 重新校验ResourceTracker 拉取Job来执行
            checkResourceRequirementsWithDelay();

            return RegistrationResult.SUCCESS;
        }
    }

    // 延迟校验资源并发起资源请求调用
    private void declareNeededResourcesWithDelay() {
        Preconditions.checkState(resourceAllocator.isSupported());

        if (declareNeededResourceDelay.toMillis() <= 0) {
            declareNeededResources();
        } else {
            if (declareNeededResourceFuture == null || declareNeededResourceFuture.isDone()) {
                declareNeededResourceFuture = new CompletableFuture<>();
                scheduledExecutor.schedule(
                        () ->
                                mainThreadExecutor.execute(
                                        () -> {
                                            declareNeededResources();
                                            Preconditions.checkNotNull(declareNeededResourceFuture)
                                                    .complete(null);
                                        }),
                        declareNeededResourceDelay.toMillis(),
                        TimeUnit.MILLISECONDS);
            }
        }
    }


    private void declareNeededResources() {

        // 步骤1: 获取不需要的 TaskManager (准备释放的)
        // 场景:
        // - 空闲超时的 TaskManager
        // - 资源需求减少后多余的 TaskManager
        // - 故障或不健康的 TaskManager
        Map<InstanceID, WorkerResourceSpec> unWantedTaskManagers = taskManagerTracker.getUnWantedTaskManager();

        // 步骤2: 按规格分组不需要的 TaskManager
        Map<WorkerResourceSpec, Set<InstanceID>> unWantedTaskManagerBySpec = unWantedTaskManagers.entrySet().stream()
                        .collect(Collectors.groupingBy(Map.Entry::getValue, Collectors.mapping(Map.Entry::getKey, Collectors.toSet())));

        // 步骤3: 收集已注册的 TaskManager (排除不需要的).
        Stream<WorkerResourceSpec> registeredTaskManagerStream = taskManagerTracker.getRegisteredTaskManagers().stream()
                        .filter(t -> !unWantedTaskManagers.containsKey(t.getInstanceId()))
                        .map(t -> WorkerResourceSpec.fromTotalResourceProfile(t.getTotalResource(), t.getDefaultNumSlots()));

        // 步骤4: 收集待申请的 TaskManager.
        Stream<WorkerResourceSpec> pendingTaskManagerStream = taskManagerTracker.getPendingTaskManagers().stream()
                        .map(t -> WorkerResourceSpec.fromTotalResourceProfile(t.getTotalResourceProfile(), t.getNumSlots()));

        // 步骤5: 合并已注册和待申请的 TM，统计每种规格的数量
        Map<WorkerResourceSpec, Integer> requiredWorkers = Stream.concat(registeredTaskManagerStream, pendingTaskManagerStream)
                        // 合并两个流: 已注册的 + 待申请的
                        .collect(
                                Collectors.groupingBy(Function.identity(), Collectors.summingInt(e -> 1))
                        );

        Set<WorkerResourceSpec> workerResourceSpecs = new HashSet<>(requiredWorkers.keySet());        // 汇总总共需要的规格类型
        workerResourceSpecs.addAll(unWantedTaskManagerBySpec.keySet());                                // 添加不需要的 Worker 的规格

        List<ResourceDeclaration> resourceDeclarations = new ArrayList<>();

        // 遍历每种规格
        workerResourceSpecs.forEach(
                spec -> resourceDeclarations.add(
                                new ResourceDeclaration(
                                        spec,
                                        requiredWorkers.getOrDefault(spec, 0),
                                        unWantedTaskManagerBySpec.getOrDefault(spec, Collections.emptySet())
                                )
                        )
        );
        // 通过RPC去通信申请、释放TM资源
        resourceAllocator.declareResourceNeeded(resourceDeclarations);
    }

    private void allocateSlotsForRegisteredPendingTaskManager(
            PendingTaskManager pendingTaskManager, InstanceID instanceId) {


        Map<JobID, Map<InstanceID, ResourceCounter>> allocations = pendingTaskManager.getPendingSlotAllocationRecords().entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        (e) -> Collections.singletonMap(instanceId, e.getValue())
                                )
                        );

        // 在该 TM 上分配要在PenddingTaskManager运行的Job集合
        allocateSlotsAccordingTo(allocations);
    }

    private Optional<PendingTaskManager> findMatchingPendingTaskManager(ResourceProfile totalResourceProfile, ResourceProfile defaultSlotResourceProfile) {

        Collection<PendingTaskManager> matchedPendingTaskManagers = taskManagerTracker.getPendingTaskManagersByTotalAndDefaultSlotResourceProfile(
                        totalResourceProfile, defaultSlotResourceProfile);

        Optional<PendingTaskManager> matchedPendingTaskManagerIdsWithAllocatedSlots =
                matchedPendingTaskManagers.stream()
                        .filter(
                                (pendingTaskManager) ->
                                        !pendingTaskManager.getPendingSlotAllocationRecords().isEmpty())
                        .findAny();

        if (matchedPendingTaskManagerIdsWithAllocatedSlots.isPresent()) {
            return matchedPendingTaskManagerIdsWithAllocatedSlots;
        } else {
            return matchedPendingTaskManagers.stream().findAny();
        }
    }

    @Override
    public boolean unregisterTaskManager(InstanceID instanceId, Exception cause) {
        checkInit();

        LOG.info("Unregistering task executor {} from the slot manager.", instanceId);

        if (taskManagerTracker.getRegisteredTaskManager(instanceId).isPresent()) {
            Set<AllocationID> allocatedSlots =
                    new HashSet<>(
                            taskManagerTracker
                                    .getRegisteredTaskManager(instanceId)
                                    .get()
                                    .getAllocatedSlots()
                                    .keySet());
            for (AllocationID allocationId : allocatedSlots) {
                slotStatusSyncer.freeSlot(allocationId);
            }
            taskManagerTracker.removeTaskManager(instanceId);
            if (!allocatedSlots.isEmpty()) {
                checkResourceRequirementsWithDelay();
            }

            return true;
        } else {
            LOG.debug(
                    "There is no task executor registered with instance ID {}. Ignoring this message.",
                    instanceId);

            return false;
        }
    }

    /**
     * Reports the current slot allocations for a task manager identified by the given instance id.
     *
     * @param instanceId identifying the task manager for which to report the slot status
     * @param slotReport containing the status for all of its slots
     * @return true if the slot status has been updated successfully, otherwise false
     */
    @Override
    public boolean reportSlotStatus(InstanceID instanceId, SlotReport slotReport) {
        checkInit();

        LOG.debug("Received slot report from instance {}: {}.", instanceId, slotReport);

        if (taskManagerTracker.getRegisteredTaskManager(instanceId).isPresent()) {
            if (!slotStatusSyncer.reportSlotStatus(instanceId, slotReport)) {
                checkResourceRequirementsWithDelay();
            }
            return true;
        } else {
            LOG.debug(
                    "Received slot report for unknown task manager with instance id {}. Ignoring this report.",
                    instanceId);

            return false;
        }
    }

    /**
     * Free the given slot from the given allocation. If the slot is still allocated by the given
     * allocation id, then the slot will be freed.
     *
     * @param slotId identifying the slot to free, will be ignored
     * @param allocationId with which the slot is presumably allocated
     */
    @Override
    public void freeSlot(SlotID slotId, AllocationID allocationId) {
        checkInit();
        LOG.debug("Freeing slot {}.", allocationId);

        if (taskManagerTracker.getAllocatedOrPendingSlot(allocationId).isPresent()) {
            slotStatusSyncer.freeSlot(allocationId);
            checkResourceRequirementsWithDelay();
        } else {
            LOG.debug(
                    "Trying to free a slot {} which has not been allocated. Ignoring this message.",
                    allocationId);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Requirement matching
    // ---------------------------------------------------------------------------------------------

    /**
     * 这是一个关键的优化方法，通过延迟批处理来避免频繁触发资源分配, 延迟触发资源需求检查
     * 为什么需要延迟 :
     * - 避免频繁计算: 短时间内可能有多个事件触发，延迟后批量处理
     * - 减少资源抖动: 给系统一个稳定期，避免过度反应
     * - 提高效率: 一次性处理多个 Job 的需求，而不是逐个处理
     */
    private void checkResourceRequirementsWithDelay() {
        // 情况1: 延迟时间为 0，立即执行
        if (requirementsCheckDelay.toMillis() <= 0) {
            checkResourceRequirements();              // 执行实际的资源需求检查
        } else {
            // 情况2: 有延迟，使用定时器延迟执行
            if (requirementsCheckFuture == null || requirementsCheckFuture.isDone()) {   // 步骤1: 检查是否已经有待执行的检查任务
                // 步骤2: 创建新的 Future 来跟踪这次检查
                requirementsCheckFuture = new CompletableFuture<>();
                // 步骤3: 使用定时器调度延迟执行
                scheduledExecutor.schedule(
                        () -> mainThreadExecutor.execute(
                                        () -> {
                                            checkResourceRequirements();      // 执行实际的资源需求检查
                                            Preconditions.checkNotNull(requirementsCheckFuture).complete(null);
                                        }
                        ),
                        requirementsCheckDelay.toMillis(),
                        TimeUnit.MILLISECONDS);
            }
        }
    }

    /**
     * 检查资源需求并执行资源分配, 这是 SlotManager 资源分配的核心方法！
     * 主要流程:
     * 1. 计算所有 Job 的资源缺口
     * 2. 调用资源分配策略决定如何分配
     * 3. 在已注册的 TaskManager 上分配 Slot
     * 4. 申请新的 TaskManager (如果需要)
     * 5. 通知无法满足的 Job
     */
    private void checkResourceRequirements() {
        // 检查 SlotManager 是否已经启动
        if (!started) {
            return;
        }

        // 步骤2: 获取所有 Job 的资源缺口
        // 返回示例:
        // {
        //   Job-1: [ResourceRequirement{profile: 1核2G, count: 5}],
        //   Job-2: [ResourceRequirement{profile: 2核4G, count: 3}]
        // }
        //
        // 计算逻辑: 需求 - 已分配 = 缺口
        // Job-1: 需要 10 个 1核2G, 已有 5 个 → 缺 5 个
        // Job-2: 需要 3 个 2核4G, 已有 0 个 → 缺 3 个
        Map<JobID, Collection<ResourceRequirement>> missingResources = resourceTracker.getMissingResources();

        // 处理没有资源缺口的情况
        if (missingResources.isEmpty()) {    // 所有资源已经满足， 没有存在资源缺口

            // 如果支持动态资源分配 (YARN/K8s 模式)
            // 并且还有待申请的 TaskManager
            if (resourceAllocator.isSupported()  && !taskManagerTracker.getPendingTaskManagers().isEmpty()) {

                // 清空待分配记录, 因为没有缺口了，不需要这些 PendingTaskManager
                taskManagerTracker.replaceAllPendingAllocations(Collections.emptyMap());
                checkResourcesNeedReconcile();      // 检查是否需要协调资源
                declareNeededResourcesWithDelay();  // 可能需要释放多余的TaskManager
            }
            return;
        }

        logMissingAndAvailableResource(missingResources);   // 记录缺失资源和当前可用资源的日志

        // 步骤5: 转换数据结构 (Map 的 Value 从不可变转为可变)
        missingResources = missingResources.entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, e -> new ArrayList<>(e.getValue())));


        // 步骤6: 调用资源分配策略 (核心!)
        // 资源分配策略会决定:
        // 1. 在哪些已注册的 TaskManager 上分配 Slot
        // 2. 需要申请多少个新的 TaskManager
        // 3. 哪些 Job 无法满足

        // 返回 ResourceAllocationResult {
        //   allocationsOnRegisteredResources:  在已有 TM 上的分配
        //   allocationsOnPendingResources:     在待申请 TM 上的预分配
        //   pendingTaskManagersToAllocate:     需要申请的 TM 列表
        //   unfulfillableJobs:                 无法满足的 Job
        // }
        final ResourceAllocationResult result = resourceAllocationStrategy.tryFulfillRequirements(missingResources, taskManagerTracker, this::isBlockedTaskManager);

        // 步骤7: 在已注册的 TaskManager 上分配 Slot - allocationsOnRegisteredResources
        // 执行过程:
        // 1. 遍历每个 Job 的分配
        // 2. 对每个 TaskManager 的每个 Slot 调用 slotStatusSyncer.allocateSlot()
        // 3. slotStatusSyncer 会:
        //    a. RPC 调用 TaskExecutor.requestSlot()
        //    b. RPC 调用 JobMaster.offerSlots()
        allocateSlotsAccordingTo(result.getAllocationsOnRegisteredResources());

        // 步骤8: 在TaskManagerTracker 上声明要申请的 TaskManager 集合
        final Set<PendingTaskManagerId> failAllocations;

        if (resourceAllocator.isSupported()) {
            // 如果支持动态资源分配 (YARN/K8s 模式)

            // 8.1 申请新的 TaskManager
            // 在 TaskManagerTracker 注册这几个 PendingTaskManager
            // 4. 返回申请失败的 PendingTaskManager ID 集合
            failAllocations = allocateTaskManagersAccordingTo(result.getPendingTaskManagersToAllocate());

            // // 8.2 记录待分配的 Slot 信息
            final Map<PendingTaskManagerId, Map<JobID, ResourceCounter>> pendingResourceAllocationResult = new HashMap<>(result.getAllocationsOnPendingResources());

            // 移除申请失败的 PendingTaskManager
            pendingResourceAllocationResult.keySet().removeAll(failAllocations);

            // 记录到 TaskManagerTracker
            // 当新的 TaskManager 注册时，应该如何自动分配 Slot 给各个 Job
            taskManagerTracker.replaceAllPendingAllocations(pendingResourceAllocationResult);
        } else {
            // 如果不支持动态资源分配 (Standalone 模式)
            // 所有 PendingTaskManager 都标记为失败
            failAllocations = result.getPendingTaskManagersToAllocate().stream()
                            .map(PendingTaskManager::getPendingTaskManagerId)
                            .collect(Collectors.toSet());
        }

        // 步骤9: 收集无法满足的 Job
        unfulfillableJobs.clear();      // 清除之前的记录
        unfulfillableJobs.addAll(result.getUnfulfillableJobs());     // // 添加资源分配策略标记的无法满足的 Job

        // 添加因为 TM 申请失败而无法满足的 Job
        for (PendingTaskManagerId pendingTaskManagerId : failAllocations) {
            unfulfillableJobs.addAll(result.getAllocationsOnPendingResources().get(pendingTaskManagerId).keySet());
        }
        // 步骤10: 通知无法满足的 Job
        if (sendNotEnoughResourceNotifications) {
            for (JobID jobId : unfulfillableJobs) {
                try (MdcUtils.MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {
                    LOG.warn("Could not fulfill resource requirements of job {}.", jobId);
                    resourceEventListener.notEnoughResourceAvailable(jobId, resourceTracker.getAcquiredResources(jobId));
                }
            }
        }

        // 步骤11: 资源协调和声明 (如果支持动态资源分配)
        if (resourceAllocator.isSupported()) {
            //// 检查是否需要协调资源
            // 可能需要:
            // 1. 释放多余的 TaskManager
            // 2. 取消不需要的 PendingTaskManager
            checkResourcesNeedReconcile();
            // 延迟声明资源需求
            // 向 ResourceManager 声明当前的资源需求， 新的TM 上线后通过  registerTaskManager 告知 SlotManager
            // 用于 YARN/K8s 的资源管理
            declareNeededResourcesWithDelay();
        }
    }

    private void logMissingAndAvailableResource(
            Map<JobID, Collection<ResourceRequirement>> missingResources) {
        final StringJoiner lines = new StringJoiner(System.lineSeparator());
        lines.add("Matching resource requirements against available resources.");
        lines.add("Missing resources:");
        missingResources.forEach(
                (jobId, resources) -> {
                    lines.add("\t Job " + jobId);
                    resources.forEach(resource -> lines.add(String.format("\t\t%s", resource)));
                });
        lines.add("Current resources:");
        if (taskManagerTracker.getRegisteredTaskManagers().isEmpty()) {
            lines.add("\t(none)");
        } else {
            for (TaskManagerInfo taskManager : taskManagerTracker.getRegisteredTaskManagers()) {
                final ResourceID resourceId =
                        taskManager.getTaskExecutorConnection().getResourceID();
                lines.add("\tTaskManager " + resourceId);
                lines.add("\t\tAvailable: " + taskManager.getAvailableResource());
                lines.add("\t\tTotal:     " + taskManager.getTotalResource());
            }
        }
        LOG.info(lines.toString());
    }

    /**
     * 根据分配结果在已注册的 TaskManager 上分配 Slot
     * 这个方法负责将资源分配策略的决策转化为实际的 Slot 分配操作
     *
     * @param result 分配结果，结构为:
     *        Map<JobID, Map<InstanceID, ResourceCounter>>
     *        JobID → TaskManager → 资源类型和数量
     *
     * 示例输入:
     * {
     *   Job-1: {
     *     TM-1: {1核2G: 4, 2核4G: 1},  // 在 TM-1 上分配 4 个 1核2G 和 1 个 2核4G
     *     TM-2: {1核2G: 2}             // 在 TM-2 上分配 2 个 1核2G
     *   },
     *   Job-2: {
     *     TM-2: {2核4G: 3}             // 在 TM-2 上分配 3 个 2核4G
     *   }
     * }
     */
    private void allocateSlotsAccordingTo(Map<JobID, Map<InstanceID, ResourceCounter>> result) {
        // 步骤1: 创建 Future 列表，用于跟踪所有异步分配操作
        // 每个 Slot 分配都是异步的 RPC 调用
        // 需要收集所有 Future 来等待全部完成
        final List<CompletableFuture<Void>> allocationFutures = new ArrayList<>();

        for (Map.Entry<JobID, Map<InstanceID, ResourceCounter>> jobEntry : result.entrySet()) {   // 第一层循环: 遍历每个 Job
            final JobID jobID = jobEntry.getKey();

            for (Map.Entry<InstanceID, ResourceCounter> tmEntry : jobEntry.getValue().entrySet()) {   // 遍历该 Job 在每个 TaskManager 上的分配
                final InstanceID instanceID = tmEntry.getKey();

                for (Map.Entry<ResourceProfile, Integer> slotEntry : tmEntry.getValue().getResourcesWithCount()) {  //  遍历每种资源类型及其数量

                    for (int i = 0; i < slotEntry.getValue(); ++i) {     // 分配指定数量的 Slot

                        // 1. 通知 TaskManagerTracker 该 TaskManger 上分配一个Slot去运行
                        // 2. 通知 ResourceTracker 该 Job 获的一个资源
                        // 3. 通过 TaskMangerGateWay 向 TaskManager 发起 RPC 请求， 启动一个Slot连接到 JobMaster 上等待分配 Task

                        allocationFutures.add(
                                slotStatusSyncer.allocateSlot(
                                        instanceID,                                  // 在哪个 TM 上分配
                                        jobID,                                       // 分配给哪个 Job
                                        jobMasterTargetAddresses.get(jobID),         // JobMaster 的地址
                                        slotEntry.getKey())                          // Slot 的资源配置
                        );
                    }
                }
            }
        }

        // 等待所有的分配操作完成， 并处理失败情况
        FutureUtils.combineAll(allocationFutures)
                .whenCompleteAsync((s, t) -> {
                            if (t != null) {
                                // If there is allocation failure, we need to trigger it again.
                                checkResourceRequirementsWithDelay();
                            }
                        },
                        mainThreadExecutor);
    }

    /**
     * 为待申请的 TM 集合申请资源
     */
    private Set<PendingTaskManagerId> allocateTaskManagersAccordingTo(List<PendingTaskManager> pendingTaskManagers) {
        Preconditions.checkState(resourceAllocator.isSupported());
        final Set<PendingTaskManagerId> failedAllocations = new HashSet<>();

        // 遍历所有的待申请的 TaskManager
        for (PendingTaskManager pendingTaskManager : pendingTaskManagers) {

            if (!allocateResource(pendingTaskManager)) {
                failedAllocations.add(pendingTaskManager.getPendingTaskManagerId());
            }
        }
        return failedAllocations;
    }

    // ---------------------------------------------------------------------------------------------
    // Legacy APIs
    // ---------------------------------------------------------------------------------------------

    @Override
    public int getNumberRegisteredSlots() {
        return taskManagerTracker.getNumberRegisteredSlots();
    }

    @Override
    public int getNumberRegisteredSlotsOf(InstanceID instanceId) {
        return taskManagerTracker.getNumberRegisteredSlotsOf(instanceId);
    }

    @Override
    public int getNumberFreeSlots() {
        return taskManagerTracker.getNumberFreeSlots();
    }

    @Override
    public int getNumberFreeSlotsOf(InstanceID instanceId) {
        return taskManagerTracker.getNumberFreeSlotsOf(instanceId);
    }

    @Override
    public ResourceProfile getRegisteredResource() {
        return taskManagerTracker.getRegisteredResource();
    }

    @Override
    public ResourceProfile getRegisteredResourceOf(InstanceID instanceID) {
        return taskManagerTracker.getRegisteredResourceOf(instanceID);
    }

    @Override
    public ResourceProfile getFreeResource() {
        return taskManagerTracker.getFreeResource();
    }

    @Override
    public ResourceProfile getFreeResourceOf(InstanceID instanceID) {
        return taskManagerTracker.getFreeResourceOf(instanceID);
    }

    @Override
    public Collection<SlotInfo> getAllocatedSlotsOf(InstanceID instanceID) {
        return taskManagerTracker
                .getRegisteredTaskManager(instanceID)
                .map(TaskManagerInfo::getAllocatedSlots)
                .map(Map::values)
                .orElse(Collections.emptyList())
                .stream()
                .map(slot -> new SlotInfo(slot.getJobId(), slot.getResourceProfile()))
                .collect(Collectors.toList());
    }

    // ---------------------------------------------------------------------------------------------
    // Internal periodic check methods
    // ---------------------------------------------------------------------------------------------

    private void checkClusterReconciliation() {
        if (checkResourcesNeedReconcile()) {
            // only declare on needed.
            declareNeededResourcesWithDelay();
        }
    }

    private boolean checkResourcesNeedReconcile() {
        ResourceReconcileResult reconcileResult = resourceAllocationStrategy.tryReconcileClusterResources(taskManagerTracker);

        reconcileResult.getPendingTaskManagersToRelease().stream()
                .map(PendingTaskManager::getPendingTaskManagerId)
                .forEach(taskManagerTracker::removePendingTaskManager);

        for (TaskManagerInfo taskManagerToRelease : reconcileResult.getTaskManagersToRelease()) {
            releaseIdleTaskExecutorIfPossible(taskManagerToRelease);
        }

        reconcileResult.getPendingTaskManagersToAllocate().forEach(this::allocateResource);

        return reconcileResult.needReconcile();
    }

    private void releaseIdleTaskExecutorIfPossible(TaskManagerInfo taskManagerInfo) {
        final long idleSince = taskManagerInfo.getIdleSince();
        taskManagerInfo
                .getTaskExecutorConnection()
                .getTaskExecutorGateway()
                .canBeReleased()
                .thenAcceptAsync(
                        canBeReleased -> {
                            boolean stillIdle = idleSince == taskManagerInfo.getIdleSince();
                            if (stillIdle && canBeReleased) {
                                releaseIdleTaskExecutor(taskManagerInfo.getInstanceId());
                                declareNeededResourcesWithDelay();
                            }
                        },
                        mainThreadExecutor);
    }

    private void releaseIdleTaskExecutor(InstanceID taskManagerToRelease) {
        Preconditions.checkState(resourceAllocator.isSupported());
        taskManagerTracker.addUnWantedTaskManager(taskManagerToRelease);
    }

    // 在 TaskManagerTracker 上注册要申请的TaskManager
    private boolean allocateResource(PendingTaskManager pendingTaskManager) {
        Preconditions.checkState(resourceAllocator.isSupported());

        if (isMaxTotalResourceExceededAfterAdding(pendingTaskManager.getTotalResourceProfile())) {

            LOG.info("Could not allocate {}. Max total resource limitation <{}, {}> is reached.", pendingTaskManager,
                    maxTotalCpu, maxTotalMem.toHumanReadableString());

            return false;
        }

        // 添加待申请的 TaskManager 到跟踪器
        // 这个方法在 ResourceManager 决定申请新的 TaskManager 时被调用, 它会记录这个待申请的 TM 的信息，以便后续匹配和分配
        taskManagerTracker.addPendingTaskManager(pendingTaskManager);
        return true;
    }

    @VisibleForTesting
    public long getTaskManagerIdleSince(InstanceID instanceId) {
        return taskManagerTracker
                .getRegisteredTaskManager(instanceId)
                .map(TaskManagerInfo::getIdleSince)
                .orElse(0L);
    }

    // ---------------------------------------------------------------------------------------------
    // Internal utility methods
    // ---------------------------------------------------------------------------------------------

    private void checkInit() {
        Preconditions.checkState(started, "The slot manager has not been started.");
        Preconditions.checkNotNull(resourceManagerId);
        Preconditions.checkNotNull(mainThreadExecutor);
        Preconditions.checkNotNull(resourceAllocator);
        Preconditions.checkNotNull(resourceEventListener);
    }

    private boolean isMaxTotalResourceExceededAfterAdding(ResourceProfile newResource) {
        final ResourceProfile totalResourceAfterAdding =
                newResource
                        .merge(taskManagerTracker.getRegisteredResource())
                        .merge(taskManagerTracker.getPendingResource());
        return totalResourceAfterAdding.getCpuCores().compareTo(maxTotalCpu) > 0
                || totalResourceAfterAdding.getTotalMemory().compareTo(maxTotalMem) > 0;
    }

    private boolean isBlockedTaskManager(ResourceID resourceID) {
        Preconditions.checkNotNull(blockedTaskManagerChecker);
        return blockedTaskManagerChecker.isBlockedTaskManager(resourceID);
    }
}
