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

package org.apache.flink.runtime.scheduler.adapter;

import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingPipelinedRegion;
import org.apache.flink.runtime.scheduler.strategy.SchedulingResultPartition;
import org.apache.flink.util.Preconditions;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Default implementation of {@link SchedulingPipelinedRegion}. */
public class DefaultSchedulingPipelinedRegion implements SchedulingPipelinedRegion {

    ////////////     拓扑结构     //////////////

    private final Map<ExecutionVertexID, DefaultExecutionVertex> executionVertices;                          // 当前Region DefaultExecutionVertex 集合
    private final Function<IntermediateResultPartitionID, DefaultResultPartition> resultPartitionRetriever;   // 所有 DefaultExecutionVertex 的结果集合

    private Set<ConsumedPartitionGroup> nonPipelinedConsumedPartitionGroups;             // 当前 PipelinedRegion 消费的所有"non-pipelined" 上游分区组

    private Set<ConsumedPartitionGroup> releaseBySchedulerConsumedPartitionGroups;


    public DefaultSchedulingPipelinedRegion(
            Set<DefaultExecutionVertex> defaultExecutionVertices,
            Function<IntermediateResultPartitionID, DefaultResultPartition> resultPartitionRetriever) {

        Preconditions.checkNotNull(defaultExecutionVertices);

        this.executionVertices = new HashMap<>();
        for (DefaultExecutionVertex executionVertex : defaultExecutionVertices) {
            this.executionVertices.put(executionVertex.getId(), executionVertex);
        }

        this.resultPartitionRetriever = checkNotNull(resultPartitionRetriever);
    }

    @Override
    public Iterable<DefaultExecutionVertex> getVertices() {
        return Collections.unmodifiableCollection(executionVertices.values());
    }

    @Override
    public DefaultExecutionVertex getVertex(final ExecutionVertexID vertexId) {
        final DefaultExecutionVertex executionVertex = executionVertices.get(vertexId);
        if (executionVertex == null) {
            throw new IllegalArgumentException(
                    String.format("Execution vertex %s not found in pipelined region", vertexId));
        }
        return executionVertex;
    }

    private void initializeConsumedPartitionGroups() {

        final Set<ConsumedPartitionGroup> nonPipelinedConsumedPartitionGroupSet = new HashSet<>();
        final Set<ConsumedPartitionGroup> releaseBySchedulerConsumedPartitionGroupSet = new HashSet<>();

        // 遍历当前 Region 下面的所有 ExecutionVertex
        for (DefaultExecutionVertex executionVertex : executionVertices.values()) {

            // 获取当前 ExecutionVertex 所有的上游消费分区组
            for (ConsumedPartitionGroup consumedPartitionGroup : executionVertex.getConsumedPartitionGroups()) {

                // 获取第一个消费分组
                SchedulingResultPartition consumedPartition = resultPartitionRetriever.apply(consumedPartitionGroup.getFirst());

                if (!consumedPartition.getResultType().mustBePipelinedConsumed()) {
                    nonPipelinedConsumedPartitionGroupSet.add(consumedPartitionGroup);
                }

                if (consumedPartition.getResultType().isReleaseByScheduler()) {
                    releaseBySchedulerConsumedPartitionGroupSet.add(consumedPartitionGroup);
                }
            }
        }

        this.nonPipelinedConsumedPartitionGroups = Collections.unmodifiableSet(nonPipelinedConsumedPartitionGroupSet);
        this.releaseBySchedulerConsumedPartitionGroups = Collections.unmodifiableSet(releaseBySchedulerConsumedPartitionGroupSet);
    }

    @Override
    public Iterable<ConsumedPartitionGroup> getAllNonPipelinedConsumedPartitionGroups() {
        if (nonPipelinedConsumedPartitionGroups == null) {
            initializeConsumedPartitionGroups();
        }
        return nonPipelinedConsumedPartitionGroups;
    }

    @Override
    public Iterable<ConsumedPartitionGroup> getAllReleaseBySchedulerConsumedPartitionGroups() {
        if (releaseBySchedulerConsumedPartitionGroups == null) {
            initializeConsumedPartitionGroups();
        }
        return releaseBySchedulerConsumedPartitionGroups;
    }

    @Override
    public boolean contains(final ExecutionVertexID vertexId) {
        return executionVertices.containsKey(vertexId);
    }
}
