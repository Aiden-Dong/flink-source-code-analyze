/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.executiongraph;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobEdge;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** Util to compute {@link JobVertexInputInfo}s for execution job vertex. */
public class VertexInputInfoComputationUtils {

    public static Map<IntermediateDataSetID, JobVertexInputInfo> computeVertexInputInfos(
            ExecutionJobVertex ejv,
            Function<IntermediateDataSetID, IntermediateResult> intermediateResultRetriever)
            throws JobException {

        checkState(ejv.isParallelismDecided());

        final List<IntermediateResultInfo> intermediateResultInfos = new ArrayList<>();

        // 获取当前 JobVertex 输入边
        for (JobEdge edge : ejv.getJobVertex().getInputs()) {

            // 拿到上游结果集
            IntermediateResult ires = intermediateResultRetriever.apply(edge.getSourceId());

            if (ires == null) {
                throw new JobException("Cannot connect this job graph to the previous graph. No previous intermediate result found for ID " + edge.getSourceId());
            }

            intermediateResultInfos.add(new IntermediateResultWrapper(ires));
        }

        return computeVertexInputInfos(ejv.getParallelism(), intermediateResultInfos, ejv.getGraph().isDynamic());
    }

    public static Map<IntermediateDataSetID, JobVertexInputInfo> computeVertexInputInfos(
            int parallelism,                                   // 当前 ExecutionJobVertex 并行度
            List<? extends IntermediateResultInfo> inputs,     // 当前 ExecutionJobVertex 所有上游输入源
            boolean isDynamicGraph) {                          // 是否是动态图

        checkArgument(parallelism > 0);

        final Map<IntermediateDataSetID, JobVertexInputInfo> jobVertexInputInfos = new LinkedHashMap<>();

        for (IntermediateResultInfo input : inputs) {      // 遍历所有上游输入源

            int sourceParallelism = input.getNumPartitions();

            if (input.isPointwise()) {       // 当前输入是一对一的情况

                jobVertexInputInfos.putIfAbsent(
                        input.getResultId(),
                        computeVertexInputInfoForPointwise(sourceParallelism, parallelism, input::getNumSubpartitions, isDynamicGraph)
                );

            } else {                         // 当前输入是一对多的情况

                jobVertexInputInfos.putIfAbsent(
                        input.getResultId(),
                        computeVertexInputInfoForAllToAll(sourceParallelism, parallelism, input::getNumSubpartitions, isDynamicGraph, input.isBroadcast(), input.isSingleSubpartitionContainsAllData())
                );
            }
        }

        return jobVertexInputInfos;
    }

    /**
     * 作用: 为 POINTWISE（点对点）分发模式的边，计算每个下游 subtask 应该消费哪些上游 partition 和 subpartition 的范围。
     *
     * 存在意义:
     * • Flink 的 ExecutionGraph 需要知道每个 subtask 的输入来源（消费哪些 partition 的哪些 subpartition）
     * • POINTWISE 模式（对应 forward()、rescale()）不是全连接，而是局部连接
     * • 上下游并行度可能不同（如上游4个、下游2个，或上游2个、下游4个），需要算法均匀分配
     * • 这个方法就是解决"如何均匀分配"的核心算法
     */
    public static JobVertexInputInfo computeVertexInputInfoForPointwise(
            int sourceCount,             // 上游并行度（partition数量）
            int targetCount,             // 下游并行度（subtask数量）
            Function<Integer, Integer> numOfSubpartitionsRetriever,   // 获取某个partition的subpartition数量
            boolean isDynamicGraph) {

        final List<ExecutionVertexInputInfo> executionVertexInputInfos = new ArrayList<>();

        // 情况Ⅰ: 上游 >= 下游 (一对一或者多对一的情况)
        if (sourceCount >= targetCount) {
            // partition: [0]  [1]  [2]  [3]  [4]
            //             ↓    ↓    ↓    ↓    ↓
            // subtask[0]: [0]
            // subtask[1]:      [1]  [2]
            // subtask[2]:                [3]  [4]
            for (int index = 0; index < targetCount; index++) {   // 按照下游分区遍历

                int start = index * sourceCount / targetCount;
                int end = (index + 1) * sourceCount / targetCount;

                // 计算分区范围 : 下游一个分区可能包含多个上游分区
                IndexRange partitionRange = new IndexRange(start, end - 1);

                // 计算子分区范围 IndexRange(0, 0)
                IndexRange subpartitionRange = computeConsumedSubpartitionRange(
                                index,
                                1,                     // numConsumers=1，每个partition只有1个消费者
                                () -> numOfSubpartitionsRetriever.apply(start),
                                isDynamicGraph,
                                false,
                                false);

                executionVertexInputInfos.add(new ExecutionVertexInputInfo(index, partitionRange, subpartitionRange));
            }
        }
        // ========== 情况2: 上游 < 下游（一对多） ==========
        else {
            // partition:  [0]  [1]  [2]  [3]
            //              ↓    ↓    ↓    ↓
            // subtask[0]: [0]
            // subtask[1]: [0]
            // subtask[2]:      [1]
            // subtask[3]:           [2]
            // subtask[4]:                [3]
            for (int partitionNum = 0; partitionNum < sourceCount; partitionNum++) {    // 遍历上游

                // 向上整除法
                int start = (partitionNum * targetCount + sourceCount - 1) / sourceCount;
                int end = ((partitionNum + 1) * targetCount + sourceCount - 1) / sourceCount;

                // 记录当前分区需要多少个消费者
                int numConsumers = end - start;

                // 上游并行度: 只有一个分区
                IndexRange partitionRange = new IndexRange(partitionNum, partitionNum);

                // Variable used in lambda expression should be final or effectively final
                final int finalPartitionNum = partitionNum;
                for (int i = start; i < end; i++) {
                    // IndexRange(i%numConsumers, i%numConsumers)
                    IndexRange subpartitionRange = computeConsumedSubpartitionRange(
                                    i,  // 从  (start, end) 消费者
                                    numConsumers,    // 多个subtask共享这个partition
                                    () -> numOfSubpartitionsRetriever.apply(finalPartitionNum),
                                    isDynamicGraph,
                                    false,
                                    false);
                    executionVertexInputInfos.add(new ExecutionVertexInputInfo(i, partitionRange, subpartitionRange));
                }
            }
        }
        return new JobVertexInputInfo(executionVertexInputInfos);
    }

    /**
     * Compute the {@link JobVertexInputInfo} for a {@link DistributionPattern#ALL_TO_ALL} edge.
     * This computation algorithm will evenly distribute subpartitions to downstream subtasks
     * according to the number of subpartitions. Different downstream subtasks consume roughly the
     * same number of subpartitions.
     *
     * @param sourceCount the parallelism of upstream
     * @param targetCount the parallelism of downstream
     * @param numOfSubpartitionsRetriever a retriever to get the number of subpartitions
     * @param isDynamicGraph whether is dynamic graph
     * @param isBroadcast whether the edge is broadcast
     * @param isSingleSubpartitionContainsAllData whether single subpartition contains all data
     * @return the computed {@link JobVertexInputInfo}
     */
    public static JobVertexInputInfo computeVertexInputInfoForAllToAll(
            int sourceCount,
            int targetCount,
            Function<Integer, Integer> numOfSubpartitionsRetriever,
            boolean isDynamicGraph,
            boolean isBroadcast,
            boolean isSingleSubpartitionContainsAllData) {
        final List<ExecutionVertexInputInfo> executionVertexInputInfos = new ArrayList<>();

        // 下游每个 subTask 都需要读取上游所有分区的数据
        IndexRange partitionRange = new IndexRange(0, sourceCount - 1);

        for (int i = 0; i < targetCount; ++i) {   // 遍历任务并行

            // IndexRange(i, i)  -- 读取第 i 个分区
            IndexRange subpartitionRange = computeConsumedSubpartitionRange(
                            i,
                            targetCount,
                            () -> numOfSubpartitionsRetriever.apply(0),
                            isDynamicGraph,
                            isBroadcast,
                            isSingleSubpartitionContainsAllData);


            executionVertexInputInfos.add(new ExecutionVertexInputInfo(i, partitionRange, subpartitionRange));
        }
        return new JobVertexInputInfo(executionVertexInputInfos);
    }

    /**
     * Compute the consumed subpartition range for a subtask. This computation algorithm will evenly
     * distribute subpartitions to downstream subtasks according to the number of subpartitions.
     * Different downstream subtasks consume roughly the same number of subpartitions.
     *
     * @param consumerSubtaskIndex the subtask index
     * @param numConsumers the total number of consumers
     * @param numOfSubpartitionsSupplier a supplier to get the number of subpartitions
     * @param isDynamicGraph whether is dynamic graph
     * @param isBroadcast whether the edge is broadcast
     * @param isSingleSubpartitionContainsAllData whether single subpartition contains all data
     * @return the computed subpartition range
     */
    @VisibleForTesting
    static IndexRange computeConsumedSubpartitionRange(
            int consumerSubtaskIndex,           // 消费者分区索引
            int numConsumers,                   // 有多少消费者
            Supplier<Integer> numOfSubpartitionsSupplier,
            boolean isDynamicGraph,              // 是否是动态图
            boolean isBroadcast,                 // 是否是广播
            boolean isSingleSubpartitionContainsAllData) {


        int consumerIndex = consumerSubtaskIndex % numConsumers;

        if (!isDynamicGraph) {
            return new IndexRange(consumerIndex, consumerIndex);
        } else {
            int numSubpartitions = numOfSubpartitionsSupplier.get();
            if (isBroadcast) {
                if (isSingleSubpartitionContainsAllData) {
                    // early decided broadcast results have only one subpartition, and be consumed
                    // multiple times.
                    checkArgument(numSubpartitions == 1);
                    return new IndexRange(0, 0);
                } else {
                    return new IndexRange(0, numSubpartitions - 1);
                }
            } else {
                checkArgument(consumerIndex < numConsumers);
                checkArgument(numConsumers <= numSubpartitions);

                int start = consumerIndex * numSubpartitions / numConsumers;
                int nextStart = (consumerIndex + 1) * numSubpartitions / numConsumers;

                return new IndexRange(start, nextStart - 1);
            }
        }
    }

    private static class IntermediateResultWrapper implements IntermediateResultInfo {
        private final IntermediateResult intermediateResult;

        IntermediateResultWrapper(IntermediateResult intermediateResult) {
            this.intermediateResult = checkNotNull(intermediateResult);
        }

        @Override
        public IntermediateDataSetID getResultId() {
            return intermediateResult.getId();
        }

        @Override
        public boolean isBroadcast() {
            return intermediateResult.isBroadcast();
        }

        @Override
        public boolean isSingleSubpartitionContainsAllData() {
            return intermediateResult.isSingleSubpartitionContainsAllData();
        }

        @Override
        public boolean isPointwise() {
            return intermediateResult.getConsumingDistributionPattern()
                    == DistributionPattern.POINTWISE;
        }

        @Override
        public int getNumPartitions() {
            return intermediateResult.getNumberOfAssignedPartitions();
        }

        @Override
        public int getNumSubpartitions(int partitionIndex) {
            // Note that this method should only be called for dynamic graph.This method is used to
            // compute which sub-partitions a consumer vertex should consume, however, for
            // non-dynamic graph it is not needed, and the number of sub-partitions is not decided
            // at this stage, due to the execution edge are not created.
            checkState(
                    intermediateResult.getProducer().getGraph().isDynamic(),
                    "This method should only be called for dynamic graph.");
            return intermediateResult.getPartitions()[partitionIndex].getNumberOfSubpartitions();
        }
    }

    /** Private default constructor to avoid being instantiated. */
    private VertexInputInfoComputationUtils() {}
}
