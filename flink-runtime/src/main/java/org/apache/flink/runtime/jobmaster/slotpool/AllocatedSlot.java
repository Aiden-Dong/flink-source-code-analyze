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

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import java.util.concurrent.atomic.AtomicReference;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * 代表 JobMaster 从 TaskExecutor 分配到的一个**物理 slot**，是 JobMaster 侧对 TM 上真实资源槽的抽象
 */
class AllocatedSlot implements PhysicalSlot {


    private final AllocationID allocationId;                   // slot 的全局唯一标识符

    private final ResourceProfile resourceProfile;                // 当前 Slot 的资源清单

    private final TaskManagerLocation taskManagerLocation;        // 当前Slot所在的TaskManager
    private final TaskManagerGateway taskManagerGateway;          // 当前 Task 的RPC交互句柄

    private final int physicalSlotNumber;                           //该 slot 在 TM 上的物理编号

    private final AtomicReference<Payload> payloadReference;       // 该 slot 当前承载的 Payload（即 SingleLogicalSlot）

    // ------------------------------------------------------------------------

    public AllocatedSlot(
            AllocationID allocationId,
            TaskManagerLocation location,
            int physicalSlotNumber,
            ResourceProfile resourceProfile,
            TaskManagerGateway taskManagerGateway) {
        this.allocationId = checkNotNull(allocationId);
        this.taskManagerLocation = checkNotNull(location);
        this.physicalSlotNumber = physicalSlotNumber;
        this.resourceProfile = checkNotNull(resourceProfile);
        this.taskManagerGateway = checkNotNull(taskManagerGateway);

        payloadReference = new AtomicReference<>(null);
    }

    // ------------------------------------------------------------------------

    /** Gets the Slot's unique ID defined by its TaskManager. */
    public SlotID getSlotId() {
        return new SlotID(getTaskManagerId(), physicalSlotNumber);
    }

    @Override
    public AllocationID getAllocationId() {
        return allocationId;
    }

    /**
     * Gets the ID of the TaskManager on which this slot was allocated.
     *
     * <p>This is equivalent to {@link #getTaskManagerLocation()}.{@link #getTaskManagerId()}.
     *
     * @return This slot's TaskManager's ID.
     */
    public ResourceID getTaskManagerId() {
        return getTaskManagerLocation().getResourceID();
    }

    @Override
    public ResourceProfile getResourceProfile() {
        return resourceProfile;
    }

    @Override
    public boolean willBeOccupiedIndefinitely() {
        return isUsed() && payloadReference.get().willOccupySlotIndefinitely();
    }

    @Override
    public TaskManagerLocation getTaskManagerLocation() {
        return taskManagerLocation;
    }

    @Override
    public TaskManagerGateway getTaskManagerGateway() {
        return taskManagerGateway;
    }

    @Override
    public int getPhysicalSlotNumber() {
        return physicalSlotNumber;
    }

    /**
     * Returns true if this slot is being used (e.g. a logical slot is allocated from this slot).
     *
     * @return true if a logical slot is allocated from this slot, otherwise false
     */
    public boolean isUsed() {
        return payloadReference.get() != null;
    }

    @Override
    public boolean tryAssignPayload(Payload payload) {
        return payloadReference.compareAndSet(null, payload);
    }

    /**
     * Triggers the release of the assigned payload. If the payload could be released, then it is
     * removed from the slot.
     *
     * @param cause of the release operation
     */
    public void releasePayload(Throwable cause) {
        final Payload payload = payloadReference.get();

        if (payload != null) {
            payload.release(cause);
            payloadReference.set(null);
        }
    }

    // ------------------------------------------------------------------------

    /** This always returns a reference hash code. */
    @Override
    public final int hashCode() {
        return super.hashCode();
    }

    /** This always checks based on reference equality. */
    @Override
    public final boolean equals(Object obj) {
        return this == obj;
    }

    @Override
    public String toString() {
        return "AllocatedSlot "
                + allocationId
                + " @ "
                + taskManagerLocation
                + " - "
                + physicalSlotNumber;
    }
}
