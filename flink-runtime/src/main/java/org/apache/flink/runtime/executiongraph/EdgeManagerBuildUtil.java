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

package org.apache.flink.runtime.executiongraph;

import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ConsumerVertexGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.executiongraph.IndexRangeUtil.mergeIndexRanges;
import static org.apache.flink.util.Preconditions.checkState;

/** Utilities for building {@link EdgeManager}. */
public class EdgeManagerBuildUtil {

    /**
     * 建立下游 ExecutionJobVertex 与上游 IntermediateResult 之间的消费关系，即构建 ExecutionGraph 中的边（Edge）
     * Calculate the connections between {@link ExecutionJobVertex} and {@link IntermediateResult} *
     * based on the {@link DistributionPattern}.
     *
     * @param vertex the downstream consumer {@link ExecutionJobVertex}
     * @param intermediateResult the upstream consumed {@link IntermediateResult}
     */
    static void connectVertexToResult(ExecutionJobVertex vertex,                // 下游消费者 JobVertex
                                      IntermediateResult intermediateResult) {  // 上游被消费的中间结果集

        // 获取分发模式 : POINTWISE - ALL_TO_ALL
        final DistributionPattern distributionPattern = intermediateResult.getConsumingDistributionPattern();

        // 获取预计算好的输入信息
        //  - 包含每个 subtask 应消费哪些 partition 和 subpartition 的范围
        //  - 只有 POINTWISE 模式才会用到（ALL_TO_ALL 不需要，因为全连接）
        final JobVertexInputInfo jobVertexInputInfo =
                vertex.getGraph().getJobVertexInputInfo(vertex.getJobVertexId(), intermediateResult.getId());

        switch (distributionPattern) {
            case POINTWISE:   //  点对点模式
                connectPointwise(vertex, intermediateResult, jobVertexInputInfo);
                break;
            case ALL_TO_ALL:
                connectAllToAll(vertex, intermediateResult);
                break;
            default:
                throw new IllegalArgumentException("Unrecognized distribution pattern.");
        }
    }

    /**
     * Given parallelisms of two job vertices, compute the max number of edges connected to a target
     * execution vertex from the source execution vertices. Note that edge is considered undirected
     * here. It can be an edge connected from an upstream job vertex to a downstream job vertex, or
     * in a reversed way.
     *
     * @param targetParallelism parallelism of the target job vertex.
     * @param sourceParallelism parallelism of the source job vertex.
     * @param distributionPattern the {@link DistributionPattern} of the connecting edge.
     */
    public static int computeMaxEdgesToTargetExecutionVertex(
            int targetParallelism, int sourceParallelism, DistributionPattern distributionPattern) {
        switch (distributionPattern) {
            case POINTWISE:
                return (sourceParallelism + targetParallelism - 1) / targetParallelism;
            case ALL_TO_ALL:
                return sourceParallelism;
            default:
                throw new IllegalArgumentException("Unrecognized distribution pattern.");
        }
    }


    private static void connectAllToAll(ExecutionJobVertex jobVertex, IntermediateResult result) {
        connectInternal(
                Arrays.asList(jobVertex.getTaskVertices()),
                Arrays.asList(result.getPartitions()),
                result.getResultType(),
                jobVertex.getGraph().getEdgeManager());
    }

    // 在 POINTWISE 分发模式下，建立上游 IntermediateResult（分区集合）和下游 ExecutionJobVertex（Task集合）之间的连接关系
    // 写入 EdgeManager
    private static void connectPointwise(ExecutionJobVertex jobVertex,   // 消费者
            IntermediateResult result,                                   // 上游数据集
            JobVertexInputInfo jobVertexInputInfo) {                     // 上游数据集对应的数据分区模式

        //  key  : 上游分区的索引范围（如 [0,1] 表示第0和第1个分区）
        // value : 消费这批分区的下游subtask索引列表
        Map<IndexRange, List<Integer>> consumersByPartition = new LinkedHashMap<>();

        // 遍历每个下游 subtask 的输入信息
        for (ExecutionVertexInputInfo executionVertexInputInfo : jobVertexInputInfo.getExecutionVertexInputInfos()) {

            // 当前下游 subtask 的索引
            int consumerIndex = executionVertexInputInfo.getSubtaskIndex();

            // mergeIndexRanges() 将相邻/重叠的范围合并为一个连续范围
            // 例如: {[0,0], [1,1]} → [0,1]
            List<IndexRange> ranges = mergeIndexRanges(executionVertexInputInfo.getConsumedSubpartitionGroups().keySet());

            // POINTWISE 模式下，每个 subtask 消费的 partition 必须是连续的一段
            checkState(ranges.size() == 1);

            // 以 partition范围 为 key，将当前 subtask 加入对应的消费者列表
            // 核心逻辑: 消费同一批 partition 的多个 subtask 会被归到同一组
            //
            // 举例（上游4个分区，下游2个subtask）:
            //   partition[0,1] → [0]
            //   partition[2,3] → [1]
            //
            // 举例（上游2个分区，下游4个subtask，rescale场景）:
            //  partition[0,0] → [0,1]
            //  partition[1,1] → [2,3]
            consumersByPartition.compute(
                    ranges.get(0),
                    (ignore, consumers) -> {
                        if (consumers == null) {
                            consumers = new ArrayList<>();
                        }
                        consumers.add(consumerIndex);
                        return consumers;
                    });
        }

        consumersByPartition.forEach(
                (range, subtasks) -> {

                    // 拿到当前所有的子任务
                    List<ExecutionVertex> taskVertices = new ArrayList<>();
                    for (int index : subtasks) {
                        taskVertices.add(jobVertex.getTaskVertices()[index]);
                    }

                    // 拿到当前所有的分区
                    List<IntermediateResultPartition> partitions = new ArrayList<>();
                    for (int i = range.getStartIndex(); i <= range.getEndIndex(); ++i) {
                        partitions.add(result.getPartitions()[i]);
                    }

                    connectInternal(taskVertices, partitions, result.getResultType(), jobVertex.getGraph().getEdgeManager());
                });
    }

    private static void connectInternal(
            List<ExecutionVertex> taskVertices,               // 需要链接的子任务
            List<IntermediateResultPartition> partitions,     // 上游依赖的分区信息（All-to-All）
            ResultPartitionType resultPartitionType,          //  数据分区的行为特征
            EdgeManager edgeManager) {       // 边管理器


        checkState(!taskVertices.isEmpty());
        checkState(!partitions.isEmpty());

        // 分区消费组
        ConsumedPartitionGroup consumedPartitionGroup = createAndRegisterConsumedPartitionGroupToEdgeManager(
                        taskVertices.size(), partitions, resultPartitionType, edgeManager);


        for (ExecutionVertex ev : taskVertices) {
            //  将当前的ExecutionVertex 添加边的链接关系
            ev.addConsumedPartitionGroup(consumedPartitionGroup);
        }

        // 获取该消费分区组的所有消费 ExecutionVertex
        List<ExecutionVertexID> consumerVertices = taskVertices.stream().map(ExecutionVertex::getID).collect(Collectors.toList());


        // 构建消费组
        ConsumerVertexGroup consumerVertexGroup = ConsumerVertexGroup.fromMultipleVertices(consumerVertices, resultPartitionType);

        // 为每个消费分区链接消费组
        for (IntermediateResultPartition partition : partitions) {
            partition.addConsumers(consumerVertexGroup);
        }

        consumedPartitionGroup.setConsumerVertexGroup(consumerVertexGroup);     // 消费分区组关联消费组
        consumerVertexGroup.setConsumedPartitionGroup(consumedPartitionGroup);  // 消费组关联消费分区组
    }

    private static ConsumedPartitionGroup createAndRegisterConsumedPartitionGroupToEdgeManager(
                            int numConsumers,                                  // 消费者的数量
                            List<IntermediateResultPartition> partitions,      // 消费分区集合
                            ResultPartitionType resultPartitionType,           // 分区特征
                            EdgeManager edgeManager) {                         // 分区消费边管理器

        // 获取分区ID
        List<IntermediateResultPartitionID> partitionIds =
                partitions.stream()
                        .map(IntermediateResultPartition::getPartitionId)
                        .collect(Collectors.toList());


        // 将 partitions 构建消费分区组
        ConsumedPartitionGroup consumedPartitionGroup = ConsumedPartitionGroup.fromMultiplePartitions(
                        numConsumers, partitionIds, resultPartitionType);

        finishAllDataProducedPartitions(partitions, consumedPartitionGroup);

        edgeManager.registerConsumedPartitionGroup(consumedPartitionGroup);
        return consumedPartitionGroup;
    }

    private static void finishAllDataProducedPartitions(
            List<IntermediateResultPartition> partitions,
            ConsumedPartitionGroup consumedPartitionGroup) {
        for (IntermediateResultPartition partition : partitions) {
            // this is for dynamic graph as consumedPartitionGroup has not been created when the
            // partition becomes finished.
            if (partition.hasDataAllProduced()) {
                consumedPartitionGroup.partitionFinished();
            }
        }
    }
}
