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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.topology.Vertex;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;

/**
 * ## Step 1: initParalleledExecutionSlotSharingGroupsMap
 *
 * 找出最大并行度，创建对应数量的 ExecutionSlotSharingGroup（slot池）
 *
 * 各JobVertex并行度:
 *   Source  → 2
 *   Map     → 4  ← max
 *   Filter  → 2
 *   Sink    → 2
 *
 * 创建 4 个空 slot:
 * ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐
 * │ slot0  │ │ slot1  │ │ slot2  │ │ slot3  │
 * │        │ │        │ │        │ │        │
 * └────────┘ └────────┘ └────────┘ └────────┘
 *
 * roundRobinIndex = 0  (全局轮询指针，初始为0)
 *
 *
 * ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 *
 *
 * ## Step 2: 分配 Source（并行度=2，非最大并行度）
 *
 * isMaxParallelism(2, 4slots) = false
 * → 从 roundRobinIndex=0 开始轮询
 *
 * 分配 Source[0] → slot0,  index: 0→1
 * 分配 Source[1] → slot1,  index: 1→2
 *
 * ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐
 * │ slot0  │ │ slot1  │ │ slot2  │ │ slot3  │
 * │Source0 │ │Source1 │ │        │ │        │
 * └────────┘ └────────┘ └────────┘ └────────┘
 *
 * 分配结束后 index=2，保存 roundRobinIndex=2
 *
 *
 * ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 *
 *
 * ## Step 3: 分配 Map（并行度=4，等于最大并行度）
 *
 * isMaxParallelism(4, 4slots) = true
 * → 强制从 index=0 开始（忽略roundRobinIndex）
 *
 * 分配 Map[0] → slot0,  index: 0→1
 * 分配 Map[1] → slot1,  index: 1→2
 * 分配 Map[2] → slot2,  index: 2→3
 * 分配 Map[3] → slot3,  index: 3→0
 *
 * ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐
 * │ slot0  │ │ slot1  │ │ slot2  │ │ slot3  │
 * │Source0 │ │Source1 │ │        │ │        │
 * │ Map0   │ │ Map1   │ │ Map2   │ │ Map3   │
 * └────────┘ └────────┘ └────────┘ └────────┘
 *
 * 最大并行度不更新 roundRobinIndex，保持 roundRobinIndex=2
 *
 *
 * ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 *
 *
 * ## Step 4: 分配 Filter（并行度=2，非最大并行度）
 *
 * isMaxParallelism(2, 4slots) = false
 * → 从 roundRobinIndex=2 继续（接力！）
 *
 * 分配 Filter[0] → slot2,  index: 2→3
 * 分配 Filter[1] → slot3,  index: 3→0
 *
 * ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐
 * │ slot0  │ │ slot1  │ │ slot2  │ │ slot3  │
 * │Source0 │ │Source1 │ │        │ │        │
 * │ Map0   │ │ Map1   │ │ Map2   │ │ Map3   │
 * │        │ │        │ │Filter0 │ │Filter1 │
 * └────────┘ └────────┘ └────────┘ └────────┘
 *
 * 保存 roundRobinIndex=0
 *
 *
 * ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 *
 *
 * ## Step 5: 分配 Sink（并行度=2，非最大并行度）
 *
 * isMaxParallelism(2, 4slots) = false
 * → 从 roundRobinIndex=0 继续（接力！）
 *
 * 分配 Sink[0] → slot0,  index: 0→1
 * 分配 Sink[1] → slot1,  index: 1→2
 *
 * ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐
 * │ slot0  │ │ slot1  │ │ slot2  │ │ slot3  │
 * │Source0 │ │Source1 │ │        │ │        │
 * │ Map0   │ │ Map1   │ │ Map2   │ │ Map3   │
 * │        │ │        │ │Filter0 │ │Filter1 │
 * │ Sink0  │ │ Sink1  │ │        │ │        │
 * └────────┘ └────────┘ └────────┘ └────────┘
 *
 * 保存 roundRobinIndex=2
 *
 *
 * ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 *
 *
 * ## 最终结果
 *
 * ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
 * │    slot0     │ │    slot1     │ │    slot2     │ │    slot3     │
 * │              │ │              │ │              │ │              │
 * │  Source[0]   │ │  Source[1]   │ │              │ │              │
 * │   Map[0]     │ │   Map[1]     │ │   Map[2]     │ │   Map[3]     │
 * │              │ │              │ │  Filter[0]   │ │  Filter[1]   │
 * │   Sink[0]    │ │   Sink[1]    │ │              │ │              │
 * │              │ │              │ │              │ │              │
 * │  task数=3    │ │  task数=3    │ │  task数=2    │ │  task数=2    │
 * └──────────────┘ └──────────────┘ └──────────────┘ └──────────────┘
 */
class TaskBalancedPreferredSlotSharingStrategy extends AbstractSlotSharingStrategy {

    public static final Logger LOG =
            LoggerFactory.getLogger(TaskBalancedPreferredSlotSharingStrategy.class);

    TaskBalancedPreferredSlotSharingStrategy(
            final SchedulingTopology topology,
            final Set<SlotSharingGroup> slotSharingGroups,
            final Set<CoLocationGroup> coLocationGroups) {
        super(topology, slotSharingGroups, coLocationGroups);
    }

    @Override
    protected Map<ExecutionVertexID, ExecutionSlotSharingGroup> computeExecutionSlotSharingGroups(
            SchedulingTopology schedulingTopology) {
        return new TaskBalancedExecutionSlotSharingGroupBuilder(
                        getExecutionVertices(schedulingTopology, Vertex::getId),
                        this.logicalSlotSharingGroups,
                        this.coLocationGroups)
                .build();
    }

    static class Factory implements SlotSharingStrategy.Factory {

        public TaskBalancedPreferredSlotSharingStrategy create(
                final SchedulingTopology topology,
                final Set<SlotSharingGroup> slotSharingGroups,
                final Set<CoLocationGroup> coLocationGroups) {

            return new TaskBalancedPreferredSlotSharingStrategy(
                    topology, slotSharingGroups, coLocationGroups);
        }
    }
}
