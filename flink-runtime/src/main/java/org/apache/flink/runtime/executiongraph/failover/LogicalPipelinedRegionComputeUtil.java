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
 * limitations under the License
 */

package org.apache.flink.runtime.executiongraph.failover;

import org.apache.flink.runtime.jobgraph.topology.LogicalPipelinedRegion;
import org.apache.flink.runtime.jobgraph.topology.LogicalResult;
import org.apache.flink.runtime.jobgraph.topology.LogicalVertex;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.runtime.executiongraph.VertexGroupComputeUtil.uniqueVertexGroups;

/** Utils for computing {@link LogicalPipelinedRegion}s. */
public final class LogicalPipelinedRegionComputeUtil {

    public static Set<Set<LogicalVertex>> computePipelinedRegions(
            final Iterable<? extends LogicalVertex> topologicallySortedVertices) {   // 拓扑排序后的所有 LogicalVertex（JobVertex）

        final Map<LogicalVertex, Set<LogicalVertex>> vertexToRegion = PipelinedRegionComputeUtil.buildRawRegions(
                        topologicallySortedVertices,
                        LogicalPipelinedRegionComputeUtil::getMustBePipelinedConsumedResults
                );

        // Region去重
        return uniqueVertexGroups(vertexToRegion);
    }

    // 给定一个 vertex，返回它消费的所有 MUST_BE_PIPELINED 类型的 Result
    private static Iterable<LogicalResult> getMustBePipelinedConsumedResults(LogicalVertex vertex) {
        List<LogicalResult> mustBePipelinedConsumedResults = new ArrayList<>();
        for (LogicalResult consumedResult : vertex.getConsumedResults()) {
            // 遍历该 vertex 消费的所有上游 Result（即所有输入边对应的数据集）

            if (consumedResult.getResultType().mustBePipelinedConsumed()) {   // PIPELINE | PIPELINED_BOUNDED
                mustBePipelinedConsumedResults.add(consumedResult);
            }
        }
        // 这决定了哪些 vertex 需要被合并到同一个 Region
        return mustBePipelinedConsumedResults;
    }

    private LogicalPipelinedRegionComputeUtil() {}
}
