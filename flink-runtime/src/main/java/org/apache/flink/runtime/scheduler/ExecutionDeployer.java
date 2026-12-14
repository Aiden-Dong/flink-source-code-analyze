/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import org.slf4j.Logger;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/******
 *
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │                          JobMaster (调度端)                                  │
 * ├─────────────────────────────────────────────────────────────────────────────┤
 * │                                                                             │
 * │  ┌────────────────────────────────────────────────────────────────────┐     │
 * │  │                      DefaultScheduler                              │     │
 * │  │  ┌──────────────────────────────────────────────────────────────┐  │     │
 * │  │  │  - ExecutionGraph                                            │  │     │
 * │  │  │  - SchedulingStrategy (决定调度哪些 ExecutionVertex)           │  │     │
 * │  │  │  - allocateSlotsAndDeploy(vertices)                          │  │     │
 * │  │  └──────────────────────────────────────────────────────────────┘  │     │
 * │  └────────────────────────────┬───────────────────────────────────────┘     │
 * │                               │                                             │
 * │                               ▼                                             │
 * │  ┌────────────────────────────────────────────────────────────────────┐     │
 * │  │                    ExecutionDeployer                               │     │
 * │  │  ┌──────────────────────────────────────────────────────────────┐  │     │
 * │  │  │  - 协调 Slot 分配和任务部署                                     │  │     │
 * │  │  │  - 状态转换: CREATED → SCHEDULED                              │  │     │
 * │  │  │  - 等待 Slot 分配完成                                          │  │     │
 * │  │  │  - 调用 Execution.deploy()                                    │  │    │
 * │  │  └──────────────────────────────────────────────────────────────┘  │    │
 * │  └────────────────┬───────────────────────────────────┬───────────────┘    │
 * │                   │                                   │                    │
 * │                   ▼                                   ▼                    │
 * │  ┌────────────────────────────────┐   ┌─────────────────────────────┐      │
 * │  │  ExecutionSlotAllocator        │   │  ExecutionOperations        │      │
 * │  │  (Slot 分配策略接口)             │   │  (任务部署操作接口)            │     │
 * │  └────────────────┬───────────────┘   └─────────────────────────────┘      │
 * │                   │                                                        │
 * │         ┌─────────┴─────────────────────┐                                  │
 * │         ▼                               ▼                                  │
 * │  ┌──────────────┐         ┌──────────────────────────────┐                 │
 * │  │ Simple       │         │ SlotSharing                  │                 │
 * │  │ Allocator    │         │ ExecutionSlotAllocator       │                 │
 * │  │              │         │  ┌────────────────────────┐  │                 │
 * │  │ (不共享)      │         │  │ - SlotSharingStrategy  │  │                 │
 * │  │              │         │  │ - SharedSlot 管理       │  │                 │
 * │  │              │         │  │ - LogicalSlot 分配      │  │                 │
 * │  │              │         │  └────────────────────────┘  │                 │
 * │  └──────────────┘         └──────────────┬───────────────┘                 │
 * │                                          │                                 │
 * │                                          ▼                                 │
 * │  ┌────────────────────────────────────────────────────────────────────┐    │
 * │  │                    PhysicalSlotProvider                            │    │
 * │  │                    (物理 Slot 提供者接口)                            │    │
 * │  └────────────────────────────────┬───────────────────────────────────┘    │
 * │                                   │                                        │
 * │                                   ▼                                        │
 * │  ┌────────────────────────────────────────────────────────────────────┐    │
 * │  │              DeclarativeSlotPoolBridge (SlotPool)                  │    │
 * │  │  ┌──────────────────────────────────────────────────────────────┐  │    │
 * │  │  │  - pendingRequests (待处理的 Slot 请求)                        │  │    │
 * │  │  │  - fulfilledRequests (已满足的 Slot 请求)                      │  │    │
 * │  │  │  - allocatePhysicalSlots()                                   │  │    │
 * │  │  │  - tryFulfillRequests() (匹配已有 Slot)                       │  │    │
 * │  │  └──────────────────────────────────────────────────────────────┘  │    │
 * │  └────────────────────────────────┬───────────────────────────────────┘    │
 * │                                    │                                       │
 * │                                    ▼                                       │
 * │  ┌────────────────────────────────────────────────────────────────────┐    │
 * │  │                    DeclarativeSlotPool                             │    │
 * │  │  ┌──────────────────────────────────────────────────────────────┐  │    │
 * │  │  │  - availableSlots (可用 Slot 集合)                            │  │    │
 * │  │  │  - declareResourceRequirements() (声明资源需求)                │  │    │
 * │  │  │  - offerSlots() (接收 TaskManager 提供的 Slot)                 │  │   │
 * │  │  └──────────────────────────────────────────────────────────────┘  │    │
 * │  └────────────────────────────────┬───────────────────────────────────┘    │
 * │                                   │                                        │
 * └───────────────────────────────────┼────────────────────────────────────────┘
 *                                     │ RPC
 *                                     ▼
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │                         ResourceManager (资源管理端)                          │
 * ├─────────────────────────────────────────────────────────────────────────────┤
 * │  ┌────────────────────────────────────────────────────────────────────┐     │
 * │  │  - 接收 JobMaster 的资源需求                                         │     │
 * │  │  - 向 TaskManager 请求 Slot                                         │     │
 * │  │  - 将 Slot 分配给 JobMaster                                         │     │
 * │  └────────────────────────────────────────────────────────────────────┘     │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *                                      │ RPC
 *                                      ▼
 * ┌─────────────────────────────────────────────────────────────────────────────┐
 * │                         TaskManager (执行端)                                 │
 * ├─────────────────────────────────────────────────────────────────────────────┤
 * │  ┌────────────────────────────────────────────────────────────────────┐     │
 * │  │  TaskExecutor                                                      │     │
 * │  │  ┌──────────────────────────────────────────────────────────────┐  │     │
 * │  │  │  - offerSlots() (向 ResourceManager 提供 Slot)                │  │     │
 * │  │  │  - submitTask() (接收任务部署请求)                              │  │     │
 * │  │  │  - Task 线程执行                                              │  │     │
 * │  │  └──────────────────────────────────────────────────────────────┘  │     │
 * │  └────────────────────────────────────────────────────────────────────┘     │
 * └─────────────────────────────────────────────────────────────────────────────┘
 *
 * */
public interface ExecutionDeployer {

    /**
     *
     * {@link  DefaultExecutionDeployer#allocateSlotsAndDeploy}
     *
     * 分配槽位并部署执行.
     *
     * @param executionsToDeploy 要部署的执行
     * @param requiredVersionByVertex 执行顶点所需的版本。如果实际版本不匹配, 执行的部署将被拒绝.
     */
    void allocateSlotsAndDeploy(final List<Execution> executionsToDeploy, final Map<ExecutionVertexID, ExecutionVertexVersion> requiredVersionByVertex);

    /** Factory to instantiate the {@link ExecutionDeployer}. */
    interface Factory {

        /**
         * Instantiate an {@link ExecutionDeployer} with the given params. Note that the version of
         * an execution vertex will be recorded before scheduling executions for it. The version may
         * change if a global failure happens, or if the job is canceled, or if the execution vertex
         * is restarted when all its current execution are FAILED/CANCELED. Once the version is
         * changed, the previously triggered execution deployment will be skipped.
         *
         * @param log the logger
         * @param executionSlotAllocator the allocator to allocate slots
         * @param executionOperations the operations of executions
         * @param executionVertexVersioner the versioner which records the versions of execution
         *     vertices.
         * @param partitionRegistrationTimeout timeout of partition registration
         * @param allocationReservationFunc function to reserve allocations for local recovery
         * @param mainThreadExecutor the main thread executor
         * @return an instantiated {@link ExecutionDeployer}
         */
        ExecutionDeployer createInstance(
                final Logger log,
                final ExecutionSlotAllocator executionSlotAllocator,
                final ExecutionOperations executionOperations,
                final ExecutionVertexVersioner executionVertexVersioner,
                final Duration partitionRegistrationTimeout,
                final BiConsumer<ExecutionVertexID, AllocationID> allocationReservationFunc,
                final ComponentMainThreadExecutor mainThreadExecutor);
    }
}
