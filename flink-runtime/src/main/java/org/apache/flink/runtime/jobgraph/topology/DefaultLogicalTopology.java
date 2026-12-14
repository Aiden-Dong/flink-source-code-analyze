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

package org.apache.flink.runtime.jobgraph.topology;

import org.apache.flink.runtime.executiongraph.failover.LogicalPipelinedRegionComputeUtil;
import org.apache.flink.runtime.jobgraph.IntermediateDataSet;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Default implementation of {@link LogicalTopology}. It is an adapter of {@link JobGraph}. */
public class DefaultLogicalTopology implements LogicalTopology {

    private final List<DefaultLogicalVertex> verticesSorted;

    private final Map<JobVertexID, DefaultLogicalVertex> idToVertexMap;      // 基于

    private final Map<IntermediateDataSetID, DefaultLogicalResult> idToResultMap;

    private DefaultLogicalTopology(final List<JobVertex> jobVertices) {
        checkNotNull(jobVertices);

        //
        this.verticesSorted = new ArrayList<>(jobVertices.size());
        this.idToVertexMap = new HashMap<>();   // JobVertexID → DefaultLogicalVertex 的快速查找索引
        this.idToResultMap = new HashMap<>();   // IntermediateDataSetID → DefaultLogicalResult 的快速查找索引

        // 核心构建逻辑
        buildVerticesAndResults(jobVertices);
    }

    public static DefaultLogicalTopology fromJobGraph(final JobGraph jobGraph) {
        checkNotNull(jobGraph);

        return fromTopologicallySortedJobVertices(
                jobGraph.getVerticesSortedTopologicallyFromSources());
    }

    public static DefaultLogicalTopology fromTopologicallySortedJobVertices(
            final List<JobVertex> jobVertices) {
        return new DefaultLogicalTopology(jobVertices);
    }

    private void buildVerticesAndResults(final Iterable<JobVertex> topologicallySortedJobVertices) {
        // 定义两个"懒加载"的查找函数，作为依赖注入传给 Vertex 和 Result

        final Function<JobVertexID, DefaultLogicalVertex> vertexRetriever = this::getVertex;            // 通过 ID 查找 DefaultLogicalVertex 的函数引用
        final Function<IntermediateDataSetID, DefaultLogicalResult> resultRetriever = this::getResult;  // 通过 ID 查找 DefaultLogicalResult 的函数引用

        for (JobVertex jobVertex : topologicallySortedJobVertices) {    // 按照拓扑关系遍历 JobVertex

            // 包装 JobVertex 为 DefaultLogicalVertex
            // 传入 resultRetriever，让 vertex 可以懒加载查找关联的 result
            // DefaultLogicalVertex 内部:
            //   - getConsumedResults(): 通过 jobVertex.getInputs() → JobEdge → IntermediateDataSet.getId() → resultRetriever 查找
            //   - getProducedResults(): 通过 jobVertex.getProducedDataSets() → resultRetriever 查找
            final DefaultLogicalVertex logicalVertex = new DefaultLogicalVertex(jobVertex, resultRetriever);


            // 保持拓扑顺序
            this.verticesSorted.add(logicalVertex);

            // 注册到 ID 索引，供 vertexRetriever 查找
            this.idToVertexMap.put(logicalVertex.getId(), logicalVertex);

            for (IntermediateDataSet intermediateDataSet : jobVertex.getProducedDataSets()) {  // 遍历该 vertex 产生的所有中间数据集

                // ↑ 包装 IntermediateDataSet 为 DefaultLogicalResult
                // 传入 vertexRetriever，让 result 可以懒加载查找它的生产者 vertex
                // DefaultLogicalResult 内部:
                //   - getProducer(): 通过 intermediateDataSet.getProducer().getID() → vertexRetriever 查找
                final DefaultLogicalResult logicalResult = new DefaultLogicalResult(intermediateDataSet, vertexRetriever);
                idToResultMap.put(logicalResult.getId(), logicalResult);
            }
        }
    }

    @Override
    public Iterable<DefaultLogicalVertex> getVertices() {
        return verticesSorted;
    }

    public DefaultLogicalVertex getVertex(final JobVertexID vertexId) {
        return Optional.ofNullable(idToVertexMap.get(vertexId))
                .orElseThrow(
                        () -> new IllegalArgumentException("can not find vertex: " + vertexId));
    }

    private DefaultLogicalResult getResult(final IntermediateDataSetID resultId) {
        return Optional.ofNullable(idToResultMap.get(resultId))
                .orElseThrow(
                        () -> new IllegalArgumentException("can not find result: " + resultId));
    }

    @Override
    public Iterable<DefaultLogicalPipelinedRegion> getAllPipelinedRegions() {

        // 将 JobGraph 中的所有 LogicalVertex（JobVertex）划分为若干个 Pipelined Region
        // 每个 Region 内的所有顶点通过 PIPELINED 连接，必须同时运行
        final Set<Set<LogicalVertex>> regionsRaw = LogicalPipelinedRegionComputeUtil.computePipelinedRegions(verticesSorted);

        final Set<DefaultLogicalPipelinedRegion> regions = new HashSet<>();
        for (Set<LogicalVertex> regionVertices : regionsRaw) {
            regions.add(new DefaultLogicalPipelinedRegion(regionVertices));
        }
        return regions;
    }
}
