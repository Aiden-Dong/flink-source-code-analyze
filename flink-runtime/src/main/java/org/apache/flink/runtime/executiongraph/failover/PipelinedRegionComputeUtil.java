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

package org.apache.flink.runtime.executiongraph.failover;

import org.apache.flink.runtime.executiongraph.VertexGroupComputeUtil;
import org.apache.flink.runtime.topology.Result;
import org.apache.flink.runtime.topology.Vertex;

import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Common utils for computing pipelined regions. */
public final class PipelinedRegionComputeUtil {

    static <V extends Vertex<?, ?, V, R>, R extends Result<?, ?, V, R>>
            Map<V, Set<V>> buildRawRegions(
                    final Iterable<? extends V> topologicallySortedVertices,
                    final Function<V, Iterable<R>> getMustBePipelinedConsumedResults) {

        final Map<V, Set<V>> vertexToRegion = new IdentityHashMap<>();

        for (V vertex : topologicallySortedVertices) {   // 拓扑遍历当前的 Vertex

            Set<V> currentRegion = new HashSet<>();       // 每个 vertex 初始时自己是一个独立的 Region
            currentRegion.add(vertex);

            vertexToRegion.put(vertex, currentRegion);   // 设置Region 的映射关系

            // Each vertex connected through not mustBePipelined consumingConstraint is considered
            // as a
            // single region.
            for (R consumedResult : getMustBePipelinedConsumedResults.apply(vertex)) {   // 获取当前Region的所有消费上游
                final V producerVertex = consumedResult.getProducer();   // 获取上游的 Vertex

                final Set<V> producerRegion = vertexToRegion.get(producerVertex);   // 拿到上游

                if (producerRegion == null) {
                    throw new IllegalStateException("Producer task " + producerVertex.getId() + " failover region is null"
                                    + " while calculating failover region for the consumer task " + vertex.getId()
                                    + ". This should be a failover region building bug.");
                }

                // check if it is the same as the producer region, if so skip the merge
                // this check can significantly reduce compute complexity in All-to-All
                // PIPELINED edge case
                if (currentRegion != producerRegion) {

                    // 将当前 vertex 的 Region 和上游 vertex 的 Region 合并
                    // 合并后 currentRegion 指向合并后的大 Region
                    // vertexToRegion 中所有相关 vertex 的映射都更新为新的大 Region
                    currentRegion =
                            VertexGroupComputeUtil.mergeVertexGroups(currentRegion, producerRegion, vertexToRegion);
                }
            }
        }

        return vertexToRegion;
    }

    private PipelinedRegionComputeUtil() {}
}
