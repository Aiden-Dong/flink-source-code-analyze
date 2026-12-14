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

package org.apache.flink.runtime.scheduler.adapter;

import org.apache.flink.runtime.executiongraph.DefaultExecutionGraph;
import org.apache.flink.runtime.executiongraph.EdgeManager;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.IntermediateResultPartition;
import org.apache.flink.runtime.executiongraph.failover.SchedulingPipelinedRegionComputeUtil;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.IntermediateDataSet;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.topology.DefaultLogicalPipelinedRegion;
import org.apache.flink.runtime.jobgraph.topology.DefaultLogicalTopology;
import org.apache.flink.runtime.jobgraph.topology.LogicalEdge;
import org.apache.flink.runtime.jobgraph.topology.LogicalVertex;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationConstraint;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.scheduler.SchedulingTopologyListener;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ConsumerVertexGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.ResultPartitionState;
import org.apache.flink.runtime.scheduler.strategy.SchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.util.IterableUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/************************************************
 * DefaultExecutionTopology 是 SchedulingTopology 接口的默认实现，它是 ExecutionGraph 的轻量级适配器，专门为调度器提供拓扑视图。
 *
 * 把 ExecutionGraph 转换成调度器能理解的拓扑结构，并计算出 Pipelined Region（调度的最小单元）
 *
 * ┌──────────────────────────────────────────────────────────────────┐
 * │           DefaultExecutionTopology 的三大功能                      │
 * ├──────────────────────────────────────────────────────────────────┤
 * │                                                                  │
 * │  功能1: 数据转换 (Adapter)                                         │
 * │  ────────────────────────────────────────────────────────────────│
 * │  ExecutionVertex          →  DefaultExecutionVertex              │
 * │  IntermediateResultPartition  →  DefaultResultPartition          │
 * │  (无对应概念)              →  DefaultSchedulingPipelinedRegion     │
 * │                                                                  │
 * │  功能2: Region 计算 (最核心！)                                      │
 * │  ────────────────────────────────────────────────────────────────│
 * │  分析边的类型 (Pipelined vs Blocking)                              │
 * │  将整个作业图划分为多个 Pipelined Region                             │
 * │  每个 Region 内的任务必须同时调度、同时重启                            │
 * │                                                                  │
 * │  功能3: 查询服务 (Query)                                           │
 * │  ────────────────────────────────────────────────────────────────│
 * │  getVertex(id)              - 查询顶点                            │
 * │  getResultPartition(id)     - 查询分区                            │
 * │  getAllPipelinedRegions()   - 获取所有 Region                     │
 * │  getPipelinedRegionOfVertex(id) - 查询顶点所属 Region              │
 * │                                                                  │
 * └──────────────────────────────────────────────────────────────────┘
 *
 * ------------------------------------------------------------------------------
 *
 * 作用 : 将整个作业图划分为多个 Pipelined Region
 *
 * Pipelined Region : 一组通过 Pipelined 边连接的 ExecutionVertex 集合，它们必须同时调度、同时重启。
 *
 * 示例：
 *     Source ──pipelined──> Map ──pipelined──> Filter
 *     └────────────── Region 1 ──────────────────┘
 *                                     │
 *                                  blocking
 *                                     │
 *                                     ▼
 *                     Reduce ──pipelined──> Sink
 *                     └────── Region 2 ──────┘
 *
 * Region 1 和 Region 2 之间是 blocking 边，可以分开调度
 * Region 内部是 pipelined 边，必须一起调度
 *
 * ┌─────────────────────────────────────────────────────────────┐
 * │  Region 调度的关键特性                                        │
 * ├─────────────────────────────────────────────────────────────┤
 * │                                                             │
 * │  1. 串行执行                                                 │
 * │     Region 之间通过 BLOCKING 边连接，必须按顺序执行              │
 * │                                                             │
 * │  2. 事件驱动                                                 │
 * │     上游 Task FINISHED → 触发检查 → 调度下游 Region            │
 * │                                                             │
 * │  3. 全部完成才触发                                            │
 * │     Region 的所有 Task 都 FINISHED，下游才能启动                │
 * │                                                             │
 * │  4. 资源复用                                                 │
 * │     Region 1 释放的 Slot 可以被 Region 2 复用                 │
 * │                                                             │
 * │  5. 故障隔离                                                 │
 * │     Region 2 失败不需要重启 Region 1（数据在磁盘）              │
 * │                                                             │
 * └─────────────────────────────────────────────────────────────┘
 * */
public class DefaultExecutionTopology implements SchedulingTopology {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultExecutionTopology.class);

    /// ///////////////////// ExecutionVertex 级别的上下游拓扑关系  ////////////////////////////////////////

    private final Map<ExecutionVertexID, DefaultExecutionVertex> executionVerticesById;              // 顶点索引（按 ID 快速查找）
    private final List<DefaultExecutionVertex> executionVerticesList;                                // 顶点列表（拓扑排序，用于遍历）

    private final Map<IntermediateResultPartitionID, DefaultResultPartition> resultPartitionsById;   // 分区级中间数据上下游信息集合

    /// ////////////////////  ExecutionJobVertex 级别的调度 Region 关系维护   ////////////////////////////

    private Map<JobVertexID, DefaultLogicalPipelinedRegion> logicalPipelinedRegionsByJobVertexId;  // 统计 JobVertexID -> Region 集合关系

    /// ////////////////////////// 建立 ExecutionVertex 级别的 Region 关系维护  /////////////////////////

    private final Map<ExecutionVertexID, DefaultSchedulingPipelinedRegion> pipelinedRegionsByVertex; // Region 索引（顶点 → Region 映射）
    private final List<DefaultSchedulingPipelinedRegion> pipelinedRegions;                           // 所有 Region 列表

    private final EdgeManager edgeManager;
    private final Supplier<List<ExecutionVertexID>> sortedExecutionVertexIds;                      // 按照拓扑排序汇总 ExecutionVertex


    /** Listeners that will be notified whenever the scheduling topology is updated. */
    private final List<SchedulingTopologyListener> schedulingTopologyListeners = new ArrayList<>();

    private DefaultExecutionTopology(
            Supplier<List<ExecutionVertexID>> sortedExecutionVertexIds,        // 获取 ExecutionGraph 中所有的 ExecutionVertex
            EdgeManager edgeManager,                                           // EdgeManager
            Map<JobVertexID, DefaultLogicalPipelinedRegion> logicalPipelinedRegionsByJobVertexId) {

        this.sortedExecutionVertexIds = checkNotNull(sortedExecutionVertexIds);

        this.edgeManager = checkNotNull(edgeManager);

        this.logicalPipelinedRegionsByJobVertexId = checkNotNull(logicalPipelinedRegionsByJobVertexId);

        this.executionVerticesById = new HashMap<>();
        this.executionVerticesList = new ArrayList<>();
        this.resultPartitionsById = new HashMap<>();
        this.pipelinedRegionsByVertex = new HashMap<>();
        this.pipelinedRegions = new ArrayList<>();
    }

    @Override
    public Iterable<DefaultExecutionVertex> getVertices() {
        return Collections.unmodifiableList(executionVerticesList);
    }

    @Override
    public DefaultExecutionVertex getVertex(final ExecutionVertexID executionVertexId) {
        final DefaultExecutionVertex executionVertex = executionVerticesById.get(executionVertexId);
        if (executionVertex == null) {
            throw new IllegalArgumentException("can not find vertex: " + executionVertexId);
        }
        return executionVertex;
    }

    @Override
    public DefaultResultPartition getResultPartition(final IntermediateResultPartitionID intermediateResultPartitionId) {

        final DefaultResultPartition resultPartition = resultPartitionsById.get(intermediateResultPartitionId);

        if (resultPartition == null) {
            throw new IllegalArgumentException("can not find partition: " + intermediateResultPartitionId);
        }

        return resultPartition;
    }

    @Override
    public void registerSchedulingTopologyListener(SchedulingTopologyListener listener) {
        checkNotNull(listener);
        schedulingTopologyListeners.add(listener);
    }

    @Override
    public Iterable<DefaultSchedulingPipelinedRegion> getAllPipelinedRegions() {
        checkNotNull(pipelinedRegions);

        return Collections.unmodifiableCollection(pipelinedRegions);
    }

    @Override
    public DefaultSchedulingPipelinedRegion getPipelinedRegionOfVertex(
            final ExecutionVertexID vertexId) {
        checkNotNull(pipelinedRegionsByVertex);

        final DefaultSchedulingPipelinedRegion pipelinedRegion =
                pipelinedRegionsByVertex.get(vertexId);
        if (pipelinedRegion == null) {
            throw new IllegalArgumentException("Unknown execution vertex " + vertexId);
        }
        return pipelinedRegion;
    }

    public EdgeManager getEdgeManager() {
        return edgeManager;
    }

    // 计算所有的 Region
    // 并且是建立所有 JobVertexID -> Region 的映射关系
    public static Map<JobVertexID, DefaultLogicalPipelinedRegion> computeLogicalPipelinedRegionsByJobVertexId(
            final List<JobVertex> topologicallySortedJobVertices) {   // 拓扑排序的 JobVertex

        // 计算所有的 Region
        Iterable<DefaultLogicalPipelinedRegion> logicalPipelinedRegions = DefaultLogicalTopology.fromTopologicallySortedJobVertices(topologicallySortedJobVertices)   // Step1: 构建 LogicalTopology（JobGraph 的轻量适配器）
                        .getAllPipelinedRegions();   // Step2: 计算所有 PipelinedRegion

        // Step3: 构建 JobVertexID → Region 的反向索引 Map
        Map<JobVertexID, DefaultLogicalPipelinedRegion> logicalPipelinedRegionsByJobVertexId = new HashMap<>();

        for (DefaultLogicalPipelinedRegion logicalPipelinedRegion : logicalPipelinedRegions) {
            for (LogicalVertex vertex : logicalPipelinedRegion.getVertices()) {
                logicalPipelinedRegionsByJobVertexId.put(vertex.getId(), logicalPipelinedRegion);
            }
        }


        return logicalPipelinedRegionsByJobVertexId;
    }

    public void notifyExecutionGraphUpdatedWithNewJobVertices(List<JobVertex> topologicallySortedJobVertices) {

        this.logicalPipelinedRegionsByJobVertexId = DefaultExecutionTopology.computeLogicalPipelinedRegionsByJobVertexId(
                        topologicallySortedJobVertices);
    }

    public void notifyExecutionGraphUpdatedWithInitializedJobVertices(
            final DefaultExecutionGraph executionGraph,
            final List<ExecutionJobVertex> newlyInitializedJobVertices) {

        checkNotNull(executionGraph, "execution graph can not be null");

        // 收集新的 JobVertex 集合
        final Set<JobVertexID> newJobVertexIds = newlyInitializedJobVertices.stream()
                        .map(ExecutionJobVertex::getJobVertexId)
                        .collect(Collectors.toSet());

        // 合法性校验
        newlyInitializedJobVertices.stream()
                .map(ExecutionJobVertex::getJobVertex)
                .flatMap(v -> v.getInputs().stream())
                .map(JobEdge::getSource)
                .filter(r -> r.getResultType().mustBePipelinedConsumed())
                .map(IntermediateDataSet::getProducer)
                .map(JobVertex::getID)
                .forEach(id -> checkState(newJobVertexIds.contains(id)));

        // 展开为 ExecutionVertex 粒度
        final Iterable<ExecutionVertex> newExecutionVertices = newlyInitializedJobVertices.stream()
                        .flatMap(jobVertex -> Stream.of(jobVertex.getTaskVertices()))
                        .collect(Collectors.toList());

        // 生成调度层的 ExecutionVertex 和 ResultPartition
        generateNewExecutionVerticesAndResultPartitions(newExecutionVertices);

        // 计算新的 PipelinedRegion
        generateNewPipelinedRegions(newExecutionVertices);

        // 校验 CoLocation 约束
        ensureCoLocatedVerticesInSameRegion(pipelinedRegions, executionGraph);

        // 通知监听器
        notifySchedulingTopologyUpdated(newExecutionVertices);
    }

    private void notifySchedulingTopologyUpdated(Iterable<ExecutionVertex> newExecutionVertices) {
        List<ExecutionVertexID> newVertexIds =
                IterableUtils.toStream(newExecutionVertices)
                        .map(ExecutionVertex::getID)
                        .collect(Collectors.toList());
        for (SchedulingTopologyListener listener : schedulingTopologyListeners) {
            listener.notifySchedulingTopologyUpdated(this, newVertexIds);
        }
    }

    //  将 ExecutionGraph（执行图）转换为 SchedulingTopology（调度拓扑），为调度器提供一个专用的视图
    public static DefaultExecutionTopology fromExecutionGraph(DefaultExecutionGraph executionGraph) {

        checkNotNull(executionGraph, "execution graph can not be null");

        // 复用 EdgeManager
        EdgeManager edgeManager = executionGraph.getEdgeManager();

        // 构建 DefaultExecutionTopology, 计算并维护 Region关系
        DefaultExecutionTopology schedulingTopology =
                new DefaultExecutionTopology(
                        // 获取当前 ExecutionGraph 中所有的 ExecutionVertex
                        () -> IterableUtils.toStream(executionGraph.getAllExecutionVertices())
                                        .map(ExecutionVertex::getID)
                                        .collect(Collectors.toList()),
                        edgeManager,

                        // 计算 LogicalPipelinedRegion（逻辑流水线区域）
                        // 返回 JobVertexID -> Region的映射关系
                        computeLogicalPipelinedRegionsByJobVertexId(
                                IterableUtils.toStream(executionGraph.getVerticesTopologically())
                                        .map(ExecutionJobVertex::getJobVertex)
                                        .collect(Collectors.toList()))
                );

        schedulingTopology.notifyExecutionGraphUpdatedWithInitializedJobVertices(
                executionGraph,
                IterableUtils.toStream(executionGraph.getVerticesTopologically())
                        .filter(ExecutionJobVertex::isInitialized)
                        .collect(Collectors.toList()));

        return schedulingTopology;
    }

    private void generateNewExecutionVerticesAndResultPartitions(Iterable<ExecutionVertex> newExecutionVertices) {

        for (ExecutionVertex vertex : newExecutionVertices) {  // 遍历所有的 ExecutionVertex

            // 将当前 ExecutionVertex 生产分区数据集 ----> DefaultResultPartition
            List<DefaultResultPartition> producedPartitions = generateProducedSchedulingResultPartition(
                            vertex.getProducedPartitions(),      // 当前 ExecutionVertex 的生产边 IntermediateResultPartition
                            edgeManager::getConsumerVertexGroupsForPartition);   // 获取所有的消费组

            producedPartitions.forEach(partition -> resultPartitionsById.put(partition.getId(), partition));

            DefaultExecutionVertex schedulingVertex = generateSchedulingExecutionVertex(vertex,       // ExecutionVertex
                            producedPartitions,                                                       // 当前 ExecutionVertex 对应的生产分区
                            edgeManager.getConsumedPartitionGroupsForVertex(vertex.getID()),          // 当前 ExecutionVertex 对应的上游消费分区组
                            resultPartitionsById::get);                                               // 当前 ExecutionVertex 对应的所有下游消费


            executionVerticesById.put(schedulingVertex.getId(), schedulingVertex);
        }

        executionVerticesList.clear();
        for (ExecutionVertexID vertexID : sortedExecutionVertexIds.get()) {
            executionVerticesList.add(executionVerticesById.get(vertexID));
        }
    }

    private static List<DefaultResultPartition> generateProducedSchedulingResultPartition(
            Map<IntermediateResultPartitionID, IntermediateResultPartition> producedIntermediatePartitions,
            Function<IntermediateResultPartitionID, List<ConsumerVertexGroup>> partitionConsumerVertexGroupsRetriever) {

        List<DefaultResultPartition> producedSchedulingPartitions = new ArrayList<>(producedIntermediatePartitions.size());

        producedIntermediatePartitions.values()   // 遍历当前 ExecutionVertex 的所有生产分区
                .forEach(
                        irp ->
                                producedSchedulingPartitions.add(
                                        new DefaultResultPartition(
                                                irp.getPartitionId(),
                                                irp.getIntermediateResult().getId(),
                                                irp.getResultType(),
                                                () -> irp.hasDataAllProduced() ? ResultPartitionState.ALL_DATA_PRODUCED : ResultPartitionState.CREATED,
                                                () -> partitionConsumerVertexGroupsRetriever.apply(irp.getPartitionId()),
                                                irp::getConsumedPartitionGroups)));

        return producedSchedulingPartitions;
    }

    private static DefaultExecutionVertex generateSchedulingExecutionVertex(
            ExecutionVertex vertex,
            List<DefaultResultPartition> producedPartitions,
            List<ConsumedPartitionGroup> consumedPartitionGroups,
            Function<IntermediateResultPartitionID, DefaultResultPartition>
                    resultPartitionRetriever) {

        DefaultExecutionVertex schedulingVertex =
                new DefaultExecutionVertex(
                        vertex.getID(),
                        producedPartitions,
                        vertex::getExecutionState,
                        consumedPartitionGroups,
                        resultPartitionRetriever);

        producedPartitions.forEach(partition -> partition.setProducer(schedulingVertex));

        return schedulingVertex;
    }

    // Region 划分算法
    private void generateNewPipelinedRegions(Iterable<ExecutionVertex> newExecutionVertices) {

        // 获取所有的 DefaultExecutionVertex
        final Iterable<DefaultExecutionVertex> newSchedulingExecutionVertices = IterableUtils.toStream(newExecutionVertices)
                        .map(ExecutionVertex::getID)
                        .map(executionVerticesById::get)
                        .collect(Collectors.toList());

        // 收集  Region -> [DefaultExecutionVertex] 的映射集合

        Map<DefaultLogicalPipelinedRegion, List<DefaultExecutionVertex>> sortedExecutionVerticesInPipelinedRegion = new IdentityHashMap<>();

        for (DefaultExecutionVertex schedulingVertex : newSchedulingExecutionVertices) {
            sortedExecutionVerticesInPipelinedRegion
                    .computeIfAbsent(logicalPipelinedRegionsByJobVertexId.get(schedulingVertex.getId().getJobVertexId()),
                            ignore -> new ArrayList<>())
                    .add(schedulingVertex);
        }

        long buildRegionsStartTime = System.nanoTime();

        Set<Set<SchedulingExecutionVertex>> rawPipelinedRegions = Collections.newSetFromMap(new IdentityHashMap<>());

        // 遍历每个 Region
        for (Map.Entry<DefaultLogicalPipelinedRegion, List<DefaultExecutionVertex>> entry : sortedExecutionVerticesInPipelinedRegion.entrySet()) {

            DefaultLogicalPipelinedRegion logicalPipelinedRegion = entry.getKey();        // Region 信息
            List<DefaultExecutionVertex> schedulingExecutionVertices = entry.getValue();  // Region 下面的 DefaultExecutionVertex 集合

            if (containsIntraRegionAllToAllEdge(logicalPipelinedRegion)) {
                // ========== 情况A: LogicalRegion内部包含All-to-All边 ==========
                // 两种子情况:
                // 1. Pipelined All-to-All边: 所有顶点通过pipelined连接，必须在同一Region
                // 2. Blocking All-to-All边（intra-region）: 为防止死锁（FLINK-17330），  也必须将整个LogicalRegion放入同一个SchedulingRegion
                //
                // 死锁场景（FLINK-17330）:
                //   A[0] → B[0]
                //   A[0] → B[1]  (all-to-all blocking)
                //   A[1] → B[0]
                //   A[1] → B[1]
                //   如果A[0]和B[0]在不同Region，调度器可能先调度B[0]等待A[0]
                //   同时A[0]等待slot，造成死锁
                rawPipelinedRegions.add(new HashSet<>(schedulingExecutionVertices));
            } else {
                // Pointwise边（Forward/Rescale）: 上游顶点i只连接到下游的部分顶点
                // 可以用O(N)算法精确计算哪些顶点需要在同一Region
                rawPipelinedRegions.addAll(SchedulingPipelinedRegionComputeUtil.computePipelinedRegions(
                                schedulingExecutionVertices,
                                executionVerticesById::get,
                                resultPartitionsById::get));
                // 通过pipelined边连接的顶点合并到同一Region
                // 再通过Tarjan算法处理环形依赖（迭代场景）
            }
        }

        // 将rawPipelinedRegions转换为DefaultSchedulingPipelinedRegion对象
        for (Set<? extends SchedulingExecutionVertex> rawPipelinedRegion : rawPipelinedRegions) {

            final DefaultSchedulingPipelinedRegion pipelinedRegion = new DefaultSchedulingPipelinedRegion(
                            (Set<DefaultExecutionVertex>) rawPipelinedRegion, resultPartitionsById::get);

            pipelinedRegions.add(pipelinedRegion);

            for (SchedulingExecutionVertex executionVertex : rawPipelinedRegion) {
                pipelinedRegionsByVertex.put(executionVertex.getId(), pipelinedRegion);
            }
        }

        long buildRegionsDuration = (System.nanoTime() - buildRegionsStartTime) / 1_000_000;

        LOG.info(
                "Built {} new pipelined regions in {} ms, total {} pipelined regions currently.",
                rawPipelinedRegions.size(),
                buildRegionsDuration,
                pipelinedRegions.size());
    }

    /**
     * Check if the {@link DefaultLogicalPipelinedRegion} contains intra-region all-to-all edges or
     * not.
     */
    private static boolean containsIntraRegionAllToAllEdge(
            DefaultLogicalPipelinedRegion logicalPipelinedRegion) {
        for (LogicalVertex vertex : logicalPipelinedRegion.getVertices()) {
            for (LogicalEdge inputEdge : vertex.getInputs()) {
                if (inputEdge.getDistributionPattern() == DistributionPattern.ALL_TO_ALL
                        && logicalPipelinedRegion.contains(inputEdge.getProducerVertexId())) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Co-location constraints are only used for iteration head and tail. A paired head and tail
     * needs to be in the same pipelined region so that they can be restarted together.
     */
    private static void ensureCoLocatedVerticesInSameRegion(
            List<DefaultSchedulingPipelinedRegion> pipelinedRegions,
            ExecutionGraph executionGraph) {

        final Map<CoLocationConstraint, DefaultSchedulingPipelinedRegion> constraintToRegion =
                new HashMap<>();
        for (DefaultSchedulingPipelinedRegion region : pipelinedRegions) {
            for (DefaultExecutionVertex vertex : region.getVertices()) {
                final CoLocationConstraint constraint =
                        getCoLocationConstraint(vertex.getId(), executionGraph);
                if (constraint != null) {
                    final DefaultSchedulingPipelinedRegion regionOfConstraint =
                            constraintToRegion.get(constraint);
                    checkState(
                            regionOfConstraint == null || regionOfConstraint == region,
                            "co-located tasks must be in the same pipelined region");
                    constraintToRegion.putIfAbsent(constraint, region);
                }
            }
        }
    }

    private static CoLocationConstraint getCoLocationConstraint(
            ExecutionVertexID executionVertexId, ExecutionGraph executionGraph) {

        CoLocationGroup coLocationGroup =
                Objects.requireNonNull(
                                executionGraph.getJobVertex(executionVertexId.getJobVertexId()))
                        .getCoLocationGroup();
        return coLocationGroup == null
                ? null
                : coLocationGroup.getLocationConstraint(executionVertexId.getSubtaskIndex());
    }
}
