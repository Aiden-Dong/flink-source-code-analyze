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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.jobmanager.scheduler.Locality;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import javax.annotation.Nullable;

import java.util.concurrent.CompletableFuture;

/**
 * A logical slot represents a resource on a TaskManager into which a single task can be deployed.
 */
public interface LogicalSlot {

    Payload TERMINATED_PAYLOAD = new Payload() {

                private final CompletableFuture<?> completedTerminationFuture = CompletableFuture.completedFuture(null);

                @Override
                public void fail(Throwable cause) {
                }

                @Override
                public CompletableFuture<?> getTerminalStateFuture() {
                    return completedTerminationFuture;
                }
            };

    // 获取该slot所在的TaskManager的位置信息
    TaskManagerLocation getTaskManagerLocation();

    // 获取与该TaskManager通信的RPC网关
    TaskManagerGateway getTaskManagerGateway();

    // 获取该slot的数据本地性级别
    Locality getLocality();

    // 判断slot是否存活
    boolean isAlive();

    // 尝试将一个Payload（Task）分配到该slot
    boolean tryAssignPayload(Payload payload);

    // 获取当前分配的Payload
    @Nullable
    Payload getPayload();

    // 释放该slot
    default CompletableFuture<?> releaseSlot() {
        return releaseSlot(null);
    }

    // 释放该slot，并可以指定释放原因
    CompletableFuture<?> releaseSlot(@Nullable Throwable cause);

    // AllocationID: 标识一次物理slot分配（TM向RM申请资源的ID）
    AllocationID getAllocationId();

    // 获取该slot请求的唯一ID,  每个LogicalSlot有唯一的SlotRequestId
    SlotRequestId getSlotRequestId();

    // Payload 就是 Execution（一次 Task 的执行尝试）
    interface Payload {
        void fail(Throwable cause);
        CompletableFuture<?> getTerminalStateFuture();
    }
}
