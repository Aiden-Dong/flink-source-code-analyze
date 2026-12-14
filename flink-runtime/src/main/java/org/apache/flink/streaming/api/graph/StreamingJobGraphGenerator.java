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

package org.apache.flink.streaming.api.graph;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.attribute.Attribute;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.InputOutputFormatVertex;
import org.apache.flink.runtime.jobgraph.IntermediateDataSet;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobType;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.forwardgroup.ForwardGroup;
import org.apache.flink.runtime.jobgraph.forwardgroup.ForwardGroupComputeUtil;
import org.apache.flink.runtime.jobgraph.forwardgroup.JobVertexForwardGroup;
import org.apache.flink.runtime.jobgraph.tasks.TaskInvokable;
import org.apache.flink.runtime.jobgraph.topology.DefaultLogicalPipelinedRegion;
import org.apache.flink.runtime.jobgraph.topology.DefaultLogicalTopology;
import org.apache.flink.runtime.jobgraph.topology.LogicalVertex;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroupImpl;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.util.TaskConfig;
import org.apache.flink.runtime.util.Hardware;
import org.apache.flink.runtime.util.config.memory.ManagedMemoryUtils;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.graph.util.ChainedOperatorHashInfo;
import org.apache.flink.streaming.api.graph.util.ChainedSourceInfo;
import org.apache.flink.streaming.api.graph.util.JobVertexBuildContext;
import org.apache.flink.streaming.api.graph.util.OperatorChainInfo;
import org.apache.flink.streaming.api.graph.util.OperatorInfo;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.InputSelectable;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.legacy.YieldingOperatorFactory;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.runtime.partitioner.CustomPartitionerWrapper;
import org.apache.flink.streaming.runtime.partitioner.ForwardForConsecutiveHashPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardForUnspecifiedPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.RescalePartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.tasks.StreamIterationHead;
import org.apache.flink.streaming.runtime.tasks.StreamIterationTail;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.IterableUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.concurrent.FutureUtils;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** The StreamingJobGraphGenerator converts a {@link StreamGraph} into a {@link JobGraph}. */
@Internal
public class StreamingJobGraphGenerator {

    private static final Logger LOG = LoggerFactory.getLogger(StreamingJobGraphGenerator.class);

    // ------------------------------------------------------------------------

    @VisibleForTesting
    public static JobGraph createJobGraph(StreamGraph streamGraph) {
        return new StreamingJobGraphGenerator(
                        Thread.currentThread().getContextClassLoader(),
                        streamGraph,
                        streamGraph.getJobID(),
                        Runnable::run)
                .createJobGraph();
    }

    public static JobGraph createJobGraph(ClassLoader userClassLoader, StreamGraph streamGraph, @Nullable JobID jobID) {

        // TODO Currently, we construct a new thread pool for the compilation of each job. In the
        // future, we may refactor the job submission framework and make it reusable across jobs.

        final ExecutorService serializationExecutor = Executors.newFixedThreadPool(
                        Math.max(1, Math.min(Hardware.getNumberCPUCores(), streamGraph.getExecutionConfig().getParallelism())),
                        new ExecutorThreadFactory("flink-operator-serialization-io")
        );

        try {
            return new StreamingJobGraphGenerator(userClassLoader, streamGraph, jobID, serializationExecutor).createJobGraph();
        } finally {
            serializationExecutor.shutdown();
        }
    }

    // ------------------------------------------------------------------------

    private final ClassLoader userClassloader;
    private final StreamGraph streamGraph;

    private final JobGraph jobGraph;

    private final StreamGraphHasher defaultStreamGraphHasher;
    private final List<StreamGraphHasher> legacyStreamGraphHashers;

    private final Executor serializationExecutor;

    // We save all the context needed to create the JobVertex in this structure.
    private final JobVertexBuildContext jobVertexBuildContext;

    private StreamingJobGraphGenerator(
            ClassLoader userClassloader,
            StreamGraph streamGraph,
            @Nullable JobID jobID,
            Executor serializationExecutor) {
        this.userClassloader = userClassloader;
        this.streamGraph = streamGraph;
        this.defaultStreamGraphHasher = new StreamGraphHasherV2();
        this.legacyStreamGraphHashers = Arrays.asList(new StreamGraphUserHashHasher());
        this.serializationExecutor = Preconditions.checkNotNull(serializationExecutor);

        jobGraph = createAndInitializeJobGraph(streamGraph, jobID);

        // 根据"拓扑结构 + 算子属性"生成一个确定性的 hash，作为 JobVertexID。
        // 只要拓扑不变，hash 就不变，重启后算子与其 state 能精确对应。
        // 用户指定了 uid（即 uid("my-operator")）：直接对 uid 做 murmur3 hash，并检测与已有 hash 是否冲突（uid 不唯一会抛异常）。
        // 没指定 uid：用 generateDeterministicHash() 混入三部分——① 当前已生成 hash 的数量（作为局部 id，而不是 node.id）、② 可链接的下游、③ 所有输入节点的 hash（hash[j] * 37 ^ otherHash[j]）。
        // key 是 StreamNodeID, value 是 算子对应的一致性hash值
        final Map<Integer, byte[]> hashes = defaultStreamGraphHasher.traverseStreamGraphAndGenerateHashes(streamGraph);

        // Generate legacy version hashes for backwards compatibility
        final List<Map<Integer, byte[]>> legacyHashes = new ArrayList<>(legacyStreamGraphHashers.size());

        for (StreamGraphHasher hasher : legacyStreamGraphHashers) {
            legacyHashes.add(hasher.traverseStreamGraphAndGenerateHashes(streamGraph));
        }

        // 贯穿全程的构建上下文
        this.jobVertexBuildContext = new JobVertexBuildContext(jobGraph, streamGraph, new AtomicBoolean(false),
                        hashes, legacyHashes, new SlotSharingGroup());
    }

    private JobGraph createJobGraph() {
        preValidate(streamGraph, userClassloader);     //  预校验

        // 构建算子链, 创建 JobVertex
        setChaining();       // 设置 JobVertex（核心）

        if (jobGraph.isDynamic()) {       // 动态图
            setVertexParallelismsForDynamicGraphIfNecessary();
        }

        // 获取所有算子的跨Chain 输出
        // <算子ID, <算子输出边, 该算子输出边对应的NonChainedOutput>>
        final Map<Integer, Map<StreamEdge, NonChainedOutput>> opIntermediateOutputs = new HashMap<>();
        setAllOperatorNonChainedOutputsConfigs(opIntermediateOutputs, jobVertexBuildContext);   // 获取所有算子的Chain输出，记录到 opIntermediateOutputs 中

        // 为每个 JobVertex（operator chain的头部）配置其跨chain的输出列表
        // 并在 JobGraph 层面建立上下游 JobVertex 之间的物理连接（JobEdge）
        setAllVertexNonChainedOutputsConfigs(opIntermediateOutputs);

        // 将跨JobVertex的物理连接边（StreamEdge）记录到下游JobVertex的StreamConfig中，
        // 让运行时的Task知道自己有哪些网络输入
        setPhysicalEdges(jobVertexBuildContext);          // 写入各个物理边

        // 为每个 JobVertex 标记是否支持**投机执行（Speculative Execution）
        // 投机执行是什么：当某个 Task 运行缓慢（慢节点），Flink 会在另一个 TaskManager 上启动同一个 Task 的第二个副本同时运行，谁先完成用谁的结果，另一个被取消。
        //               这是批处理场景下解决数据倾斜/慢节点问题的机制。
        // 哪些算子不支持投机执行 :
        //  通过 PhysicalTransformation.setSupportsConcurrentExecutionAttempts(false) 标记，典型场景：
        //    • **Sink 算子**（写外部系统）：两个副本同时写会导致数据重复
        //    • **有状态的外部交互算子**：如调用外部 API 且有副作用
        markSupportingConcurrentExecutionAttempts(jobVertexBuildContext);

        validateHybridShuffleExecuteInBatchMode(jobVertexBuildContext);

        // 5. 设置 Slot 共享和 Co-location
        setSlotSharingAndCoLocation(jobVertexBuildContext);

        // 设置托管内存
        setManagedMemoryFraction(jobVertexBuildContext);

        addVertexIndexPrefixInVertexName(jobVertexBuildContext, new AtomicInteger(0));

        setVertexDescription(jobVertexBuildContext);

        // 序列化所有的算子配置.
        serializeOperatorCoordinatorsAndStreamConfig(serializationExecutor, jobVertexBuildContext);

        return jobGraph;
    }

    public static void serializeOperatorCoordinatorsAndStreamConfig(
            Executor serializationExecutor, JobVertexBuildContext jobVertexBuildContext) {
        try {
            FutureUtils.combineAll(
                            jobVertexBuildContext.getChainInfosInOrder().values().stream() // 获取所有的 ChainInfo
                                    .flatMap(
                                            chainInfo -> serializationOperatorConfigs(chainInfo, serializationExecutor)
                                    )
                                    .collect(Collectors.toList()))
                    .get();

            waitForSerializationFuturesAndUpdateJobVertices(jobVertexBuildContext);
        } catch (Exception e) {
            throw new FlinkRuntimeException("Error in serialization.", e);
        }
    }

    private static Stream<CompletableFuture<StreamConfig>> serializationOperatorConfigs(OperatorChainInfo chainInfo, Executor serializationExecutor) {

        return chainInfo.getOperatorInfos().values().stream()    // 获取当前
                .map(
                        // 遍历每个 OperatorInfo
                        operatorInfo -> operatorInfo.getVertexConfig().triggerSerializationAndReturnFuture(serializationExecutor)
                );
    }

    /**
     * Creates an instance of {@link OperatorID} based on the provided operator unique identifier
     * (UID).
     *
     * @param operatorUid the unique identifier of the operator, used to generate the hash
     * @return a new {@link OperatorID} instance generated from the specified operator UID
     */
    public static OperatorID generateOperatorID(String operatorUid) {
        return new OperatorID(StreamGraphHasherV2.generateUserSpecifiedHash(operatorUid));
    }

    private static void waitForSerializationFuturesAndUpdateJobVertices(
            JobVertexBuildContext jobVertexBuildContext)
            throws ExecutionException, InterruptedException {
        for (Map.Entry<
                        JobVertexID,
                        List<CompletableFuture<SerializedValue<OperatorCoordinator.Provider>>>>
                futuresPerJobVertex :
                        jobVertexBuildContext
                                .getCoordinatorSerializationFuturesPerJobVertex()
                                .entrySet()) {
            final JobVertexID jobVertexId = futuresPerJobVertex.getKey();
            final JobVertex jobVertex =
                    jobVertexBuildContext.getJobGraph().findVertexByID(jobVertexId);

            Preconditions.checkState(
                    jobVertex != null,
                    "OperatorCoordinator providers were registered for JobVertexID '%s' but no corresponding JobVertex can be found.",
                    jobVertexId);
            FutureUtils.combineAll(futuresPerJobVertex.getValue())
                    .get()
                    .forEach(jobVertex::addOperatorCoordinator);
        }
    }

    public static void addVertexIndexPrefixInVertexName(
            JobVertexBuildContext jobVertexBuildContext, AtomicInteger vertexIndexId) {
        if (!jobVertexBuildContext.getStreamGraph().isVertexNameIncludeIndexPrefix()) {
            return;
        }
        Set<JobVertexID> jobVertexIds =
                jobVertexBuildContext.getJobVerticesInOrder().values().stream()
                        .map(JobVertex::getID)
                        .collect(Collectors.toSet());
        // JobVertexBuildContext only contains incrementally generated jobVertex instances. The
        // setName method needs to set the names based on the topological order of all jobVertices,
        // so it relies on the job graph to compute a difference set.
        jobVertexBuildContext
                .getJobGraph()
                .getVerticesSortedTopologicallyFromSources()
                .forEach(
                        vertex -> {
                            if (jobVertexIds.contains(vertex.getID())) {
                                vertex.setName(
                                        String.format(
                                                "[vertex-%d]%s",
                                                vertexIndexId.getAndIncrement(), vertex.getName()));
                            }
                        });
    }

    public static void setVertexDescription(JobVertexBuildContext jobVertexBuildContext) {
        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();
        final StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        for (Map.Entry<Integer, JobVertex> headOpAndJobVertex : jobVertices.entrySet()) {
            Integer headOpId = headOpAndJobVertex.getKey();
            JobVertex vertex = headOpAndJobVertex.getValue();
            StringBuilder builder = new StringBuilder();
            switch (streamGraph.getVertexDescriptionMode()) {
                case CASCADING:
                    buildCascadingDescription(builder, headOpId, headOpId, jobVertexBuildContext);
                    break;
                case TREE:
                    buildTreeDescription(builder, headOpId, headOpId, "", true, jobVertexBuildContext);
                    break;
                default:
                    throw new IllegalArgumentException(String.format("Description mode %s not supported", streamGraph.getVertexDescriptionMode()));
            }
            vertex.setOperatorPrettyName(builder.toString());
        }
    }

    private static void buildCascadingDescription(
            StringBuilder builder,
            int headOpId,
            int currentOpId,
            JobVertexBuildContext jobVertexBuildContext) {
        StreamNode node = jobVertexBuildContext.getStreamGraph().getStreamNode(currentOpId);
        builder.append(getDescriptionWithChainedSourcesInfo(node, jobVertexBuildContext));

        LinkedList<Integer> chainedOutput =
                getChainedOutputNodes(headOpId, node, jobVertexBuildContext);
        if (chainedOutput.isEmpty()) {
            return;
        }
        builder.append(" -> ");

        boolean multiOutput = chainedOutput.size() > 1;
        if (multiOutput) {
            builder.append("(");
        }
        while (true) {
            Integer outputId = chainedOutput.pollFirst();
            buildCascadingDescription(builder, headOpId, outputId, jobVertexBuildContext);
            if (chainedOutput.isEmpty()) {
                break;
            }
            builder.append(" , ");
        }
        if (multiOutput) {
            builder.append(")");
        }
    }

    private static LinkedList<Integer> getChainedOutputNodes(
            int headOpId, StreamNode node, JobVertexBuildContext jobVertexBuildContext) {
        LinkedList<Integer> chainedOutput = new LinkedList<>();
        Map<Integer, Map<Integer, StreamConfig>> chainedConfigs =
                jobVertexBuildContext.getChainedConfigs();
        if (chainedConfigs.containsKey(headOpId)) {
            for (StreamEdge edge : node.getOutEdges()) {
                int targetId = edge.getTargetId();
                if (chainedConfigs.get(headOpId).containsKey(targetId)) {
                    chainedOutput.add(targetId);
                }
            }
        }
        return chainedOutput;
    }

    private static void buildTreeDescription(
            StringBuilder builder,
            int headOpId,
            int currentOpId,
            String prefix,
            boolean isLast,
            JobVertexBuildContext jobVertexBuildContext) {
        // Replace the '-' in prefix of current node with ' ', keep ':'
        // HeadNode
        // :- Node1
        // :  :- Child1
        // :  +- Child2
        // +- Node2
        //    :- Child3
        //    +- Child4
        String currentNodePrefix = "";
        String childPrefix = "";
        if (currentOpId != headOpId) {
            if (isLast) {
                currentNodePrefix = prefix + "+- ";
                childPrefix = prefix + "   ";
            } else {
                currentNodePrefix = prefix + ":- ";
                childPrefix = prefix + ":  ";
            }
        }

        StreamNode node = jobVertexBuildContext.getStreamGraph().getStreamNode(currentOpId);
        builder.append(currentNodePrefix);
        builder.append(getDescriptionWithChainedSourcesInfo(node, jobVertexBuildContext));
        builder.append("\n");

        LinkedList<Integer> chainedOutput =
                getChainedOutputNodes(headOpId, node, jobVertexBuildContext);
        while (!chainedOutput.isEmpty()) {
            Integer outputId = chainedOutput.pollFirst();
            buildTreeDescription(
                    builder,
                    headOpId,
                    outputId,
                    childPrefix,
                    chainedOutput.isEmpty(),
                    jobVertexBuildContext);
        }
    }

    private static String getDescriptionWithChainedSourcesInfo(
            StreamNode node, JobVertexBuildContext jobVertexBuildContext) {

        List<StreamNode> chainedSources;
        final Map<Integer, Map<Integer, StreamConfig>> chainedConfigs =
                jobVertexBuildContext.getChainedConfigs();
        final StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();

        if (!chainedConfigs.containsKey(node.getId())) {
            // node is not head operator of a vertex
            chainedSources = Collections.emptyList();
        } else {
            chainedSources =
                    node.getInEdges().stream()
                            .map(StreamEdge::getSourceId)
                            .filter(
                                    id ->
                                            streamGraph.getSourceIDs().contains(id)
                                                    && chainedConfigs
                                                            .get(node.getId())
                                                            .containsKey(id))
                            .map(streamGraph::getStreamNode)
                            .collect(Collectors.toList());
        }
        return chainedSources.isEmpty()
                ? node.getOperatorDescription()
                : String.format(
                        "%s [%s]",
                        node.getOperatorDescription(),
                        chainedSources.stream()
                                .map(StreamNode::getOperatorDescription)
                                .collect(Collectors.joining(", ")));
    }

    @SuppressWarnings("deprecation")
    public static void preValidate(StreamGraph streamGraph, ClassLoader userClassloader) {
        CheckpointConfig checkpointConfig = streamGraph.getCheckpointConfig();

        if (checkpointConfig.isCheckpointingEnabled()) {
            // temporarily forbid checkpointing for iterative jobs
            if (streamGraph.isIterative()
                    && checkpointConfig.isUnalignedCheckpointsEnabled()
                    && !checkpointConfig.isForceUnalignedCheckpoints()) {
                throw new UnsupportedOperationException(
                        "Unaligned Checkpoints are currently not supported for iterative jobs, "
                                + "as rescaling would require alignment (in addition to the reduced checkpointing guarantees)."
                                + "\nThe user can force Unaligned Checkpoints by using 'execution.checkpointing.unaligned.forced'");
            }
            if (checkpointConfig.isUnalignedCheckpointsEnabled()
                    && !checkpointConfig.isForceUnalignedCheckpoints()
                    && streamGraph.getStreamNodes().stream()
                            .anyMatch(StreamingJobGraphGenerator::hasCustomPartitioner)) {
                throw new UnsupportedOperationException(
                        "Unaligned checkpoints are currently not supported for custom partitioners, "
                                + "as rescaling is not guaranteed to work correctly."
                                + "\nThe user can force Unaligned Checkpoints by using 'execution.checkpointing.unaligned.forced'");
            }

            for (StreamNode node : streamGraph.getStreamNodes()) {
                StreamOperatorFactory operatorFactory = node.getOperatorFactory();
                if (operatorFactory != null) {
                    Class<?> operatorClass =
                            operatorFactory.getStreamOperatorClass(userClassloader);
                    if (InputSelectable.class.isAssignableFrom(operatorClass)) {

                        throw new UnsupportedOperationException(
                                "Checkpointing is currently not supported for operators that implement InputSelectable:"
                                        + operatorClass.getName());
                    }
                }
            }
        }
    }

    private static boolean hasCustomPartitioner(StreamNode node) {
        return node.getOutEdges().stream()
                .anyMatch(edge -> edge.getPartitioner() instanceof CustomPartitionerWrapper);
    }

    // JobEdge 告诉调度器"谁连接谁、怎么分发"，StreamEdge 告诉运行时"怎么处理数据、有哪些细节配置"。 两者信息不重叠，
    // setPhysicalEdges 的价值在于把 StreamEdge 的运行时细节信息传递给 Task，这些信息在 JobEdge 中根本不存在。
    public static void setPhysicalEdges(JobVertexBuildContext jobVertexBuildContext) {

        // 构建 targetNodeId → [inEdges] 的映射
        Map<Integer, List<StreamEdge>> physicalInEdgesInOrder = new HashMap<Integer, List<StreamEdge>>();

        // 遍历所有物理边（跨JobVertex的StreamEdge）
        for (StreamEdge edge : jobVertexBuildContext.getPhysicalEdgesInOrder()) {
            int target = edge.getTargetId();      //  每个跨Chain输出边的下游节点

            // 同一个下游节点可能有多条输入边
            // TwoInputOperator有两条输入边（来自两个上游JobVertex）
            List<StreamEdge> inEdges = physicalInEdgesInOrder.computeIfAbsent(target, k -> new ArrayList<>());

            inEdges.add(edge);                  // 将边加入对应下游节点的输入边列表
        }

        // 将输入边列表写入下游节点的StreamConfig
        for (Map.Entry<Integer, List<StreamEdge>> inEdges : physicalInEdgesInOrder.entrySet()) {

            int vertex = inEdges.getKey();     //  目标节点
            List<StreamEdge> edgeList = inEdges.getValue();    // // 该节点的所有输入边

            // 当前节点对应的输入边信息记录在对应的 JobVertex 头结点的StreamConfig 中
            jobVertexBuildContext
                    .getChainInfo(vertex)
                    .getOperatorInfo(vertex)
                    .getVertexConfig()
                    .setInPhysicalEdges(edgeList);
        }
    }

    private Map<Integer, OperatorChainInfo> buildChainedInputsAndGetHeadInputs() {
        // OperatorChainInfo 记录所有 Header 算子 (Source/多关联场景下Source的下游算子)
        final Map<Integer, OperatorChainInfo> chainEntryPoints = new HashMap<>();

        for (Integer sourceNodeId : streamGraph.getSourceIDs()) {
            final StreamNode sourceNode = streamGraph.getStreamNode(sourceNodeId);

            if (isChainableSource(sourceNode, streamGraph)) {   //source -> union 的场景里
                // 构建 ChainedSourceInfo 并作为 sourceNode 下游算子的输入
                createSourceChainInfo(sourceNode, chainEntryPoints, jobVertexBuildContext);
            } else {
                chainEntryPoints.put(sourceNodeId, new OperatorChainInfo(sourceNodeId));
            }
        }

        return chainEntryPoints;
    }

    /**
     * Sets up task chains from the source {@link StreamNode} instances.
     *
     * <p>This will recursively create all {@link JobVertex} instances.
     */
    private void setChaining() {

        // 从 Source 开始构建 Operator Chain
        // 我们将作为另一个算子输入运行的源(链式输入) 与需要作为Main(头部)算子运行的源分离开来。
        final Map<Integer, OperatorChainInfo> chainEntryPoints = buildChainedInputsAndGetHeadInputs();

        final Collection<OperatorChainInfo> initialEntryPoints =
                chainEntryPoints.entrySet().stream()
                        .sorted(Comparator.comparing(Map.Entry::getKey))  // 按照算子 ID 进行排序
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toList());

        //createChain() 递归构建链
        for (OperatorChainInfo info : initialEntryPoints) {

            // 从 Main Operator 开始构建  Chain
            createChain(
                    info.getStartNodeId(),     // 从 Main Operator 对应的 StreamNode ID 开始处理
                    1,                         // operators 算子需要从索引 1 开始, 0 是给 ChainedSourceInfo 用的
                    info,                      // OperatorChainInfo
                    chainEntryPoints,          // chain 集合
                    true,                      // 递归创建 Chain
                    serializationExecutor,     // 线程池
                    jobVertexBuildContext,     // JobGraph 构建上下文
                    null);
        }
    }

    // 收集的是当前 chain 内所有节点的 nonChainableOutputs，即这个 chain 向外部其他 chain 发出的所有 StreamEdge
    public static List<StreamEdge> createChain(
            final Integer currentNodeId,                                     // 当前处理的节点 ID
            final int chainIndex,                                            // 在 Chain 中的位置
            final OperatorChainInfo chainInfo,                               // Chain 元数据
            final Map<Integer, OperatorChainInfo> chainEntryPoints,          // Chain 入口点映射
            final boolean canCreateNewChain,                                 // 是否可创建新 Chain
            final Executor serializationExecutor,                            // 序列化线程
            final JobVertexBuildContext jobVertexBuildContext,
            final @Nullable Consumer<Integer> visitedStreamNodeConsumer) {

        // 获取 Main Operator
        Integer startNodeId = chainInfo.getStartNodeId();

        // 检查这个链是否已经创建过 JobVertex 如果已创建，直接返回空列表，避免重复创建
        if (!jobVertexBuildContext.getJobVerticesInOrder().containsKey(startNodeId)) {

            StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();          // 获取 StreamGraph

            // 用于自适应图生成，记录访问过的节点
            if (visitedStreamNodeConsumer != null) {
                visitedStreamNodeConsumer.accept(currentNodeId);
            }

            // 2. 创建 Chain（可能包含多个算子）

            List<StreamEdge> transitiveOutEdges = new ArrayList<StreamEdge>();            // 存储所有传递性的输出边
            List<StreamEdge> chainableOutputs = new ArrayList<StreamEdge>();              // 可以跟CurrentNode同Chain的下游边集合
            List<StreamEdge> nonChainableOutputs = new ArrayList<StreamEdge>();           // 不能跟CurrentNode同Chain的下游边集合

            StreamNode currentNode = streamGraph.getStreamNode(currentNodeId);  // 获取当前节点

            Attribute currentNodeAttribute = currentNode.getAttribute();                     // 获取节点属性
            boolean isNoOutputUntilEndOfInput = currentNode.isOutputOnlyAfterEndOfStream()   // 检查节点是否需要等到输入结束才输出, 例如：排序算子需要收集所有数据后才能输出
                            || currentNodeAttribute.isNoOutputUntilEndOfInput();

            if (isNoOutputUntilEndOfInput) {
                currentNodeAttribute.setNoOutputUntilEndOfInput(true);
            }

            // 遍历当前节点的所有输出边，分类为可链接和不可链接
            for (StreamEdge outEdge : currentNode.getOutEdges()) {
                if (isChainable(outEdge, streamGraph)) {   // 下游必须只有一个输入， 且上下游并行度一致， 分区模式为Forward
                    chainableOutputs.add(outEdge);          // 可链接
                } else {
                    nonChainableOutputs.add(outEdge);       // 不可以成链
                }
            }

            // 递归处理所有可链接的输出边
            for (StreamEdge chainable : chainableOutputs) {

                StreamNode targetNode = streamGraph.getStreamNode(chainable.getTargetId());   // 可成chain的下游节点
                Attribute targetNodeAttribute = targetNode.getAttribute();

                // 如果当前节点需要等到输入结束才输出，传播这个属性到下游
                if (isNoOutputUntilEndOfInput) {
                    if (targetNodeAttribute != null) {
                        targetNodeAttribute.setNoOutputUntilEndOfInput(true);
                    }
                }

                // 递归调用 createChain 处理下游节点
                // 关键：chainIndex + 1，表示下游节点在链中的位置加1
                // 关键：使用同一个 chainInfo，表示在同一个链中
                transitiveOutEdges.addAll(
                        createChain(
                                chainable.getTargetId(), chainIndex + 1, chainInfo,
                                chainEntryPoints, canCreateNewChain, serializationExecutor,
                                jobVertexBuildContext, visitedStreamNodeConsumer
                        )
                );

                // 如果下游节点需要等到输入结束才输出，反向传播到当前节点
                if (targetNodeAttribute != null && targetNodeAttribute.isNoOutputUntilEndOfInput()) {
                    currentNodeAttribute.setNoOutputUntilEndOfInput(true);
                }
            }

            // 处理所有不可链接的输出边
            for (StreamEdge nonChainable : nonChainableOutputs) {

                // 不可链接的边直接加入传递性输出边
                transitiveOutEdges.add(nonChainable);

                // 如果允许创建新链，为下游节点创建新的链
                if (canCreateNewChain) {
                    createChain(              // 为下游构建链
                            nonChainable.getTargetId(),
                            1,             // 新链从位置1开始（0留给 chained source inputs）

                            // 获取或者是创建一个新的Chain
                            chainEntryPoints.computeIfAbsent(nonChainable.getTargetId(), (k) -> chainInfo.newChain(nonChainable.getTargetId())),

                            chainEntryPoints,
                            canCreateNewChain,
                            serializationExecutor,
                            jobVertexBuildContext,
                            visitedStreamNodeConsumer);
                }
            }

            // 第695-701行：为当前节点创建链式名称, 例如："Source -> Map -> Filter"
            chainInfo.addChainedName(currentNodeId,
                    createChainedName(
                            currentNodeId,
                            chainableOutputs,
                            Optional.ofNullable(chainEntryPoints.get(currentNodeId)),
                            chainInfo.getChainedNames(),
                            jobVertexBuildContext));

            // 设置链的最小资源需求
            chainInfo.addChainedMinResources(currentNodeId,
                    createChainedMinResources(currentNodeId, chainableOutputs, chainInfo, jobVertexBuildContext));

            // 设置链的首选资源需求
            chainInfo.addChainedPreferredResources(currentNodeId,
                    createChainedPreferredResources(currentNodeId, chainableOutputs, chainInfo, jobVertexBuildContext));

            // TODO-1 : 将当前节点添加到链中，返回 OperatorID
            OperatorID currentOperatorId = chainInfo.addNodeToChain(
                    currentNodeId,
                    streamGraph.getStreamNode(currentNodeId).getOperatorName(),
                    jobVertexBuildContext
            );

            //  如果节点有输入格式（InputFormat），添加到容器
            if (currentNode.getInputFormat() != null) {
                chainInfo.getOrCreateFormatContainer()
                        .addInputFormat(currentOperatorId, currentNode.getInputFormat());
            }

            // 如果节点有输出格式（OutputFormat），添加到容器
            if (currentNode.getOutputFormat() != null) {
                chainInfo.getOrCreateFormatContainer()
                        .addOutputFormat(currentOperatorId, currentNode.getOutputFormat());
            }

            // TODO-2 : 在chainInfo 添加当前节点对应的 OperatorInfo
            OperatorInfo operatorInfo = chainInfo.createAndGetOperatorInfo(currentNodeId, currentOperatorId);

            // TODO-3 : 创建 设置 operatorInfo.streamConfig
            StreamConfig config;

            if (currentNodeId.equals(startNodeId)) {
                //TODO : 如果是链的起始节点, 需要创建JobVertex, 因为是递归返回，所以当前ChainInfo 已经有完整的算子链

                // 获取或创建 JobVertex, 上面的递归调用已经返回， 该ChainInfo 已经有完整的链信息
                JobVertex jobVertex = jobVertexBuildContext.getJobVertex(startNodeId);

                if (jobVertex == null) {
                    // 基于当前完整的算子链构建 JobVertex
                    jobVertex = createJobVertex(chainInfo, serializationExecutor, jobVertexBuildContext);
                }

                // 使用 JobVertex 的配置创建 StreamConfig
                config = new StreamConfig(jobVertex.getConfiguration());

            } else {
                config = new StreamConfig(new Configuration());
            }

            // 尝试转换分区器（用于动态图）
            tryConvertPartitionerForDynamicGraph(chainableOutputs, nonChainableOutputs, jobVertexBuildContext);

            config.setAttribute(currentNodeAttribute);                                            // 设置节点属性
            config.setWatermarkDeclarations(streamGraph.getSerializedWatermarkDeclarations());    // 设置 Watermark 声明

            // 设置算子配置 : StreamNode -> StreamConfig
            setOperatorConfig(currentNodeId, config, chainInfo, jobVertexBuildContext);

            // 设置该算子的输出下游
            setOperatorChainedOutputsConfig(config, chainableOutputs, jobVertexBuildContext);

            // we cache the non-chainable outputs here, and set the non-chained config later
            operatorInfo.addNonChainableOutputs(nonChainableOutputs);

            // 如果是链的起始节点，设置链的起始配置
            if (currentNodeId.equals(startNodeId)) {
                chainInfo.setTransitiveOutEdges(transitiveOutEdges);             // 设置传递性输出边
                jobVertexBuildContext.addChainInfo(startNodeId, chainInfo);      // 将链信息添加到构建上下文

                config.setChainStart();  // 标记为链的起始
                config.setChainIndex(chainIndex);   // 设置链索引
                config.setOperatorName(streamGraph.getStreamNode(currentNodeId).getOperatorName()); // 设置算子名称
                config.setTransitiveChainedTaskConfigs(jobVertexBuildContext.getChainedConfigs().get(startNodeId));   // 设置传递性链式任务配置

            } else {                                         // 如果不是起始节点（链中的其他节点）
                config.setChainIndex(chainIndex);            // 设置链索引
                StreamNode node = streamGraph.getStreamNode(currentNodeId);   // 获取节点并设置算子名称
                config.setOperatorName(node.getOperatorName());
                // 将配置添加到链式配置映射中
                jobVertexBuildContext.getOrCreateChainedConfig(startNodeId).put(currentNodeId, config);
            }

            config.setOperatorID(currentOperatorId);    // 设置算子 ID

            if (chainableOutputs.isEmpty()) {           // 如果没有可链接的输出，标记为链的结束
                config.setChainEnd();
            }
            return transitiveOutEdges;

        } else {
            return new ArrayList<>();
        }
    }

    /**
     * This method is used to reset or set job vertices' parallelism for dynamic graph:
     *
     * <p>1. Reset parallelism for job vertices whose parallelism is not configured.
     *
     * <p>2. Set parallelism and maxParallelism for job vertices in forward group, to ensure the
     * parallelism and maxParallelism of vertices in the same forward group to be the same; set the
     * parallelism at early stage if possible, to avoid invalid partition reuse.
     */
    private void setVertexParallelismsForDynamicGraphIfNecessary() {
        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();
        // Note that the jobVertices are reverse topological order
        final List<JobVertex> topologicalOrderVertices =
                IterableUtils.toStream(jobVertices.values()).collect(Collectors.toList());
        Collections.reverse(topologicalOrderVertices);

        // reset parallelism for job vertices whose parallelism is not configured
        jobVertices.forEach(
                (startNodeId, jobVertex) -> {
                    final OperatorChainInfo chainInfo =
                            jobVertexBuildContext.getChainInfo(startNodeId);
                    if (!jobVertex.isParallelismConfigured()
                            && streamGraph.isAutoParallelismEnabled()) {
                        jobVertex.setParallelism(ExecutionConfig.PARALLELISM_DEFAULT);
                        chainInfo
                                .getAllChainedNodes()
                                .forEach(
                                        n ->
                                                n.setParallelism(
                                                        ExecutionConfig.PARALLELISM_DEFAULT,
                                                        false));
                    }
                });

        final Map<JobVertex, Set<JobVertex>> forwardProducersByJobVertex = new HashMap<>();
        jobVertices.forEach(
                (startNodeId, jobVertex) -> {
                    Set<JobVertex> forwardConsumers =
                            jobVertexBuildContext
                                    .getChainInfo(startNodeId)
                                    .getTransitiveOutEdges()
                                    .stream()
                                    .filter(
                                            edge ->
                                                    edge.getPartitioner()
                                                            instanceof ForwardPartitioner)
                                    .map(StreamEdge::getTargetId)
                                    .map(jobVertices::get)
                                    .collect(Collectors.toSet());

                    for (JobVertex forwardConsumer : forwardConsumers) {
                        forwardProducersByJobVertex.compute(
                                forwardConsumer,
                                (ignored, producers) -> {
                                    if (producers == null) {
                                        producers = new HashSet<>();
                                    }
                                    producers.add(jobVertex);
                                    return producers;
                                });
                    }
                });

        // compute forward groups
        final Map<JobVertexID, JobVertexForwardGroup> forwardGroupsByJobVertexId =
                ForwardGroupComputeUtil.computeForwardGroups(
                        topologicalOrderVertices,
                        jobVertex ->
                                forwardProducersByJobVertex.getOrDefault(
                                        jobVertex, Collections.emptySet()));

        jobVertices.forEach(
                (startNodeId, jobVertex) -> {
                    ForwardGroup forwardGroup = forwardGroupsByJobVertexId.get(jobVertex.getID());
                    // set parallelism for vertices in forward group
                    if (forwardGroup != null && forwardGroup.isParallelismDecided()) {
                        jobVertex.setParallelism(forwardGroup.getParallelism());
                        jobVertex.setParallelismConfigured(true);
                        jobVertexBuildContext
                                .getChainInfo(startNodeId)
                                .getAllChainedNodes()
                                .forEach(
                                        streamNode ->
                                                streamNode.setParallelism(
                                                        forwardGroup.getParallelism(), true));
                    }

                    // set max parallelism for vertices in forward group
                    if (forwardGroup != null && forwardGroup.isMaxParallelismDecided()) {
                        jobVertex.setMaxParallelism(forwardGroup.getMaxParallelism());
                        jobVertexBuildContext
                                .getChainInfo(startNodeId)
                                .getAllChainedNodes()
                                .forEach(
                                        streamNode ->
                                                streamNode.setMaxParallelism(
                                                        forwardGroup.getMaxParallelism()));
                    }
                });
    }

    // 建空 JobGraph，搬运配置/快照设置
    public static JobGraph createAndInitializeJobGraph(
            StreamGraph streamGraph, @Nullable JobID jobId) {

        JobGraph jobGraph = new JobGraph(jobId, streamGraph.getJobName());
        jobGraph.setJobType(streamGraph.getJobType());
        jobGraph.setDynamic(streamGraph.isDynamic());

        jobGraph.enableApproximateLocalRecovery(
                streamGraph.getCheckpointConfig().isApproximateLocalRecoveryEnabled());

        jobGraph.setSnapshotSettings(streamGraph.getCheckpointingSettings());
        jobGraph.setSavepointRestoreSettings(streamGraph.getSavepointRestoreSettings());
        for (Map.Entry<String, DistributedCache.DistributedCacheEntry> entry :
                streamGraph.getUserArtifacts().entrySet()) {
            jobGraph.addUserArtifact(entry.getKey(), entry.getValue());
        }

        streamGraph.getUserJarBlobKeys().forEach(jobGraph::addUserJarBlobKey);
        jobGraph.setClasspaths(streamGraph.getClasspath());

        ExecutionConfig executionConfig = streamGraph.getExecutionConfig();
        if (executionConfig == null) {
            jobGraph.setSerializedExecutionConfig(streamGraph.getSerializedExecutionConfig());
        } else {
            try {
                jobGraph.setExecutionConfig(streamGraph.getExecutionConfig());
            } catch (IOException e) {
                throw new IllegalConfigurationException(
                        "Could not serialize the ExecutionConfig."
                                + "This indicates that non-serializable types (like custom serializers) were registered");
            }
        }

        jobGraph.setJobConfiguration(streamGraph.getJobConfiguration());

        if (!streamGraph.getJobStatusHooks().isEmpty()) {
            jobGraph.setJobStatusHooks(streamGraph.getJobStatusHooks());
        }

        return jobGraph;
    }

    public static void createSourceChainInfo(StreamNode sourceNode, Map<Integer, OperatorChainInfo> chainEntryPoints,
            JobVertexBuildContext jobVertexBuildContext) {

        //
        Integer sourceNodeId = sourceNode.getId();   // source 节点
        StreamEdge sourceOutEdge = sourceNode.getOutEdges().get(0); // source 输出边

        // 获取或创建下游算子的 OperatorChainInfo : Source不是chain的entry point，下游算子才是
        final OperatorChainInfo chainInfo = chainEntryPoints.computeIfAbsent(
                        sourceOutEdge.getTargetId(),
                        (k) -> new OperatorChainInfo(sourceOutEdge.getTargetId())
        );

        // TODO : 构建 SourceChainInfo, 并添加到 chainInfo 中

        // Source Operator
        final OperatorID opId = new OperatorID(jobVertexBuildContext.getHash(sourceNodeId));                   // 根据Source节点的hash值创建OperatorID
        final OperatorInfo operatorInfo = chainInfo.createAndGetOperatorInfo(sourceNodeId, opId);              // 在ChainInfo中创建并注册Source的OperatorInfo

        final StreamConfig.SourceInputConfig inputConfig = new StreamConfig.SourceInputConfig(sourceOutEdge);  // Source 的输出边作为 MainOperator 的 SourceInput

        // SourceNode 的 StreamConfig
        final StreamConfig operatorConfig = new StreamConfig(new Configuration());

        // 将 SourceNodeId 对应的 StreamNode 转化为 StreamConfig 并设置到 operatorInfo
        setOperatorConfig(sourceNodeId, operatorConfig, chainInfo, jobVertexBuildContext);

        // 设置Chain内部的输出配置
        // Collections.emptyList() 表示Source没有chain内的输出 : ChainedSource的输出不是普通的chain输出, 它的输出通过StreamTaskSourceInput直接连接到下游算子的Input
        setOperatorChainedOutputsConfig(operatorConfig, Collections.emptyList(), jobVertexBuildContext);

        // ChainedSource没有不可chain的输出（它的输出就是chain到下游）
        operatorInfo.addNonChainableOutputs(Collections.emptyList());

        operatorConfig.setChainIndex(0);     // 设置Chain索引为0, ChainedSource总是在chain的最前面
        operatorConfig.setOperatorID(opId);  // 设置OperatorID
        operatorConfig.setOperatorName(sourceNode.getOperatorName());   // 设置算子名称

        // 获取 Source OperatorFactory
        final SourceOperatorFactory<?> sourceOpFact = (SourceOperatorFactory<?>) Preconditions.checkNotNull(sourceNode.getOperatorFactory());

        // 获取SourceCoordinator Provider
        final OperatorCoordinator.Provider coord = sourceOpFact.getCoordinatorProvider(sourceNode.getOperatorName(), opId);

        // 将Source注册为ChainedSource
        chainInfo.addChainedSource(sourceNode, new ChainedSourceInfo(operatorConfig, inputConfig));

        // 将SourceCoordinator.Provider添加到ChainInfo
        chainInfo.addCoordinatorProvider(coord);
    }

    private static void checkAndReplaceReusableHybridPartitionType(
            NonChainedOutput reusableOutput) {
        if (reusableOutput.getPartitionType() == ResultPartitionType.HYBRID_SELECTIVE) {
            // for can be reused hybrid output, it can be optimized to always use full
            // spilling strategy to significantly reduce shuffle data writing cost.
            reusableOutput.setPartitionType(ResultPartitionType.HYBRID_FULL);
            LOG.info(
                    "{} result partition has been replaced by {} result partition to support partition reuse,"
                            + " which will reduce shuffle data writing cost.",
                    reusableOutput.getPartitionType().name(),
                    ResultPartitionType.HYBRID_FULL.name());
        }
    }

    public static String createChainedName(
            Integer vertexID,
            List<StreamEdge> chainedOutputs,
            Optional<OperatorChainInfo> operatorChainInfo,
            Map<Integer, String> chainedNames,
            JobVertexBuildContext jobVertexBuildContext) {
        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        List<ChainedSourceInfo> chainedSourceInfos =
                operatorChainInfo
                        .map(
                                chainInfo ->
                                        getChainedSourcesByVertexId(
                                                vertexID, chainInfo, streamGraph))
                        .orElse(Collections.emptyList());
        final String operatorName =
                nameWithChainedSourcesInfo(
                        streamGraph.getStreamNode(vertexID).getOperatorName(), chainedSourceInfos);
        if (chainedOutputs.size() > 1) {
            List<String> outputChainedNames = new ArrayList<>();
            for (StreamEdge chainable : chainedOutputs) {
                outputChainedNames.add(chainedNames.get(chainable.getTargetId()));
            }
            return operatorName + " -> (" + StringUtils.join(outputChainedNames, ", ") + ")";
        } else if (chainedOutputs.size() == 1) {
            return operatorName + " -> " + chainedNames.get(chainedOutputs.get(0).getTargetId());
        } else {
            return operatorName;
        }
    }

    private static List<ChainedSourceInfo> getChainedSourcesByVertexId(
            Integer vertexId, OperatorChainInfo chainInfo, StreamGraph streamGraph) {
        return streamGraph.getStreamNode(vertexId).getInEdges().stream()
                .map(inEdge -> chainInfo.getChainedSources().get(inEdge.getSourceId()))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    public static ResourceSpec createChainedMinResources(
            Integer vertexID,
            List<StreamEdge> chainedOutputs,
            OperatorChainInfo operatorChainInfo,
            JobVertexBuildContext jobVertexBuildContext) {
        ResourceSpec minResources =
                jobVertexBuildContext.getStreamGraph().getStreamNode(vertexID).getMinResources();
        for (StreamEdge chainable : chainedOutputs) {
            minResources =
                    minResources.merge(
                            operatorChainInfo.getChainedMinResources(chainable.getTargetId()));
        }
        return minResources;
    }

    public static ResourceSpec createChainedPreferredResources(
            Integer vertexID,
            List<StreamEdge> chainedOutputs,
            OperatorChainInfo operatorChainInfo,
            JobVertexBuildContext jobVertexBuildContext) {
        ResourceSpec preferredResources =
                jobVertexBuildContext
                        .getStreamGraph()
                        .getStreamNode(vertexID)
                        .getPreferredResources();
        for (StreamEdge chainable : chainedOutputs) {
            preferredResources =
                    preferredResources.merge(
                            operatorChainInfo.getChainedPreferredResources(
                                    chainable.getTargetId()));
        }
        return preferredResources;
    }

    public static JobVertex createJobVertex(
            OperatorChainInfo chainInfo,
            Executor serializationExecutor,
            JobVertexBuildContext jobVertexBuildContext) {

        // 获取起点
        Integer streamNodeId = chainInfo.getStartNodeId();

        JobVertex jobVertex;
        // Main Operator 对应的 StreamNode
        StreamNode streamNode = jobVertexBuildContext.getStreamGraph().getStreamNode(streamNodeId);

        // 生成ID
        byte[] hash = jobVertexBuildContext.getHash(streamNodeId);

        if (hash == null) {
            throw new IllegalStateException("Cannot find node hash. Did you generate them before calling this method?");
        }

        // 根据一致性Hash 构建  JobVertexID
        JobVertexID jobVertexId = new JobVertexID(hash);

        // 收集算子 ID
        List<ChainedOperatorHashInfo> chainedOperators = chainInfo.getChainedOperatorHashes(streamNodeId);
        List<OperatorIDPair> operatorIDPairs = new ArrayList<>();

        if (chainedOperators != null) {
            for (ChainedOperatorHashInfo chainedOperator : chainedOperators) {

                OperatorID userDefinedOperatorID = chainedOperator.getUserDefinedOperatorId() == null  ? null
                                : new OperatorID(chainedOperator.getUserDefinedOperatorId());

                operatorIDPairs.add(OperatorIDPair.of(
                                new OperatorID(chainedOperator.getGeneratedOperatorId()),
                                userDefinedOperatorID,
                                chainedOperator.getStreamNode().getOperatorName(),
                                chainedOperator.getStreamNode().getTransformationUID()));
            }
        }

        // 创建 JobVertex
        if (chainInfo.hasFormatContainer()) {
            jobVertex = new InputOutputFormatVertex(chainInfo.getChainedName(streamNodeId), jobVertexId, operatorIDPairs);
            chainInfo.getOrCreateFormatContainer().write(new TaskConfig(jobVertex.getConfiguration()));
        } else {
            jobVertex = new JobVertex(chainInfo.getChainedName(streamNodeId), jobVertexId, operatorIDPairs);
        }

        if (streamNode.getConsumeClusterDatasetId() != null) {  // 设置缓存中间数据集
            jobVertex.addIntermediateDataSetIdToConsume(streamNode.getConsumeClusterDatasetId());
        }

        final List<CompletableFuture<SerializedValue<OperatorCoordinator.Provider>>> serializationFutures = new ArrayList<>();

        for (OperatorCoordinator.Provider coordinatorProvider : chainInfo.getCoordinatorProviders()) {
            serializationFutures.add(
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return new SerializedValue<>(coordinatorProvider);
                                } catch (IOException e) {
                                    throw new FlinkRuntimeException(String.format("Coordinator Provider for node %s is not serializable.", chainInfo.getChainedName(streamNodeId)), e);
                                }
                            },
                            serializationExecutor
                    )
            );
        }

        if (!serializationFutures.isEmpty()) {
            jobVertexBuildContext.putCoordinatorSerializationFutures(jobVertexId, serializationFutures);
        }

        // 设置资源
        jobVertex.setResources(chainInfo.getChainedMinResources(streamNodeId), chainInfo.getChainedPreferredResources(streamNodeId));

        jobVertex.setInvokableClass(streamNode.getJobVertexClass());       // 设置 TaskInvokable
        int parallelism = streamNode.getParallelism();                     // 设置并行度

        if (parallelism > 0) {
            jobVertex.setParallelism(parallelism);
        } else {
            parallelism = jobVertex.getParallelism();
        }
        jobVertex.setMaxParallelism(streamNode.getMaxParallelism());

        if (LOG.isDebugEnabled()) {
            LOG.debug("Parallelism set: {} for {}", parallelism, streamNodeId);
        }

        // 添加到 JobGraph
        jobVertexBuildContext.addJobVertex(streamNodeId, jobVertex);
        jobVertexBuildContext.getJobGraph().addVertex(jobVertex);

        jobVertex.setParallelismConfigured(chainInfo.getAllChainedNodes().stream().anyMatch(StreamNode::isParallelismConfigured));

        return jobVertex;
    }

    /****
     * 将StreamNode（Client端的配置）转换为StreamConfig（TaskManager端的运行时配置），完成从"编译期元数据"到"运行期配置"的转换。
     * ┌──────────────────────────────────────────────────────┐
     * │ 输入：StreamNode（编译期元数据）                        │
     * │   - 算子工厂                                          │
     * │   - 输入边（从哪里来）                                  │
     * │   - 输出类型                                          │
     * │   - 状态配置                                          │
     * │   - 并行度等                                          │
     * └─────────────────┬────────────────────────────────────┘
     *                   ↓
     *         ┌──────────────────┐
     *         │ setOperatorConfig│
     *         │    转换过程       │
     *         └─────────┬────────┘
     *                   ↓
     * ┌──────────────────────────────────────────────────────┐
     * │ 输出：StreamConfig（运行期配置）                        │
     * │   - InputConfig数组（网络/ChainedSource）              │
     * │   - OperatorFactory（创建operator）                   │
     * │   - StateBackend（状态存储）                           │
     * │   - CheckpointStorage（checkpoint位置）               │
     * │   - 序列化器（类型转换）                                │
     * │   - 等所有运行时需要的配置                              │
     * └──────────────────────────────────────────────────────┘
     * ------------------------------------------------------------
     * 调用场景1：配置ChainedSource
     * java
     * // 在 createSourceChainInfo 中
     * setOperatorConfig(
     *     sourceNodeId,           // Source2 的 ID = 4
     *     operatorConfig,         // Source2 的新 StreamConfig
     *     chainInfo,              // Union 的 OperatorChainInfo
     *     jobVertexBuildContext
     * );
     *
     *
     * 调用场景2：配置普通算子
     * java
     * // 在 createChain 中
     * setOperatorConfig(
     *     unionNodeId,            // Union 的 ID = 5
     *     unionConfig,            // Union 的 StreamConfig
     *     chainInfo,              // Union 的 OperatorChainInfo
     *     jobVertexBuildContext
     * );
     */
    public static void setOperatorConfig(Integer vertexId,         // 算子节点ID
            StreamConfig config,                                   // vertexId 对应的 StreamConfig
            OperatorChainInfo chainInfo,                           // 当前 Chain 信息
            JobVertexBuildContext jobVertexBuildContext) {         // 构建 上下文

        // TODO-1 : 准备阶段

        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();        // StreamGraph 说哈跟你瞎问
        OperatorInfo operatorInfo = chainInfo.getOperatorInfo(vertexId);         // 从 ChainInfo 获取 vertexId 对应的 OperatorInfo

        //   - 场景1（配置Source2）：chainedSources 可能为空或不包含 Source2
        //     因为 Source2 自己不会是自己的 ChainedSource
        //   - 场景2（配置Union）：chainedSources = {4 -> ChainedSourceInfo(Source2)}
        Map<Integer, ChainedSourceInfo> chainedSources = chainInfo.getChainedSources();  // 获取ChainedSource映射（检查输入是否是ChainedSource）
        StreamNode vertex = streamGraph.getStreamNode(vertexId);         // 获取该算子的信息

        config.setVertexID(vertexId);

        // TODO-2 : 输入配置阶段

        // 获取算子的所有输入
        // 场景1（Source2）：inEdges = []（Source 没有输入）
        // 场景2（Union）  ：inEdges = [Source1 → Union, Source2 → Union]
        final List<StreamEdge> inEdges = vertex.getInEdges();

        // 获取每个输入端口的类型序列化器数组
        final TypeSerializer<?>[] inputSerializers = vertex.getTypeSerializersIn();

        // 创建InputConfig数组， 用来处理该 Chain 的输入 【NetworkInputConfig, SourceInputConfig】
        final StreamConfig.InputConfig[] inputConfigs = new StreamConfig.InputConfig[inputSerializers.length];

        int inputGateCount = 0;

        for (final StreamEdge inEdge : inEdges) {

            // 根据输入边的源节点ID查找是否是ChainedSource
            final ChainedSourceInfo chainedSource = chainedSources.get(inEdge.getSourceId());

            // 将 typeNumber 转换为输入数组索引
            final int inputIndex = inEdge.getTypeNumber() == 0 ? 0 // single input operator
                            : inEdge.getTypeNumber() - 1; // in case of 2 or more inputs

            // 验证索引有效性
            Preconditions.checkState(inputIndex < inputSerializers.length, "Could not find valid input serializers when creating job graph for edge: %s", inEdge);

            if (chainedSource != null) {    // 这是ChainedSource 输入
                // chained source is the input
                if (inputConfigs[inputIndex] != null) {
                    throw new IllegalStateException("Trying to union a chained source with another input.");
                }

                inputConfigs[inputIndex] = chainedSource.getInputConfig();   // 使用 ChainedSourceInfo 中的 SourceInputConfig

                jobVertexBuildContext
                        .getOrCreateChainedConfig(vertexId)   // 获取该Chain内部的操作算子
                        .put(inEdge.getSourceId(), chainedSource.getOperatorConfig());


            } else {                         // 设置网络输入
                // network input. null if we move to a new input, non-null if this is a further edge
                // that is union-ed into the same input
                if (inputConfigs[inputIndex] == null) {
                    // 获取输入要求，默认 PASS_THROUGH
                    StreamConfig.InputRequirement inputRequirement = vertex.getInputRequirements()
                                    .getOrDefault(inputIndex, StreamConfig.InputRequirement.PASS_THROUGH);

                    // 创建 NetworkInputConfig
                    inputConfigs[inputIndex] =
                            new StreamConfig.NetworkInputConfig(
                                    inputSerializers[inputIndex],
                                    inputGateCount++,
                                    inputRequirement);
                }
            }
        }

        // 将 InputConfig 数组设置给  StreamConfig

        if (vertex.getConsumeClusterDatasetId() != null) {
            config.setNumberOfNetworkInputs(1);
            inputConfigs[0] = new StreamConfig.NetworkInputConfig(inputSerializers[0], 0);
        }
        config.setInputs(inputConfigs);

        // 设置当前算子的序列化输出类型
        config.setTypeSerializerOut(vertex.getTypeSerializerOut());

        // 设置当前算子的执行工厂类
        config.setStreamOperatorFactory(vertex.getOperatorFactory());

        final CheckpointConfig checkpointCfg = streamGraph.getCheckpointConfig();

        // 设置 StateBackend（HashMapStateBackend 或 RocksDBStateBackend）
        config.setSerializedStateBackend(streamGraph.getCheckpointingSettings().getDefaultStateBackend(),
                Boolean.TRUE.equals(streamGraph
                                .getCheckpointingSettings()
                                .isStateBackendUseManagedMemory()
                                .getAsBoolean()));

        // 设置 CheckpointStorage（JobManager 或 FileSystem）
        config.setSerializedCheckpointStorage(streamGraph.getCheckpointingSettings().getDefaultCheckpointStorage());
        config.setGraphContainingLoops(streamGraph.isIterative());                 // 是否包含迭代循环
        config.setTimerServiceProvider(streamGraph.getTimerServiceProvider());     // Timer 服务提供者

        // 任务完成后是否继续 checkpoints
        config.getConfiguration()
                .set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, streamGraph.isEnableCheckpointsAfterTasksFinish());

        // 设置 StatePartitioner（keyed state 的分区逻辑）
        for (int i = 0; i < vertex.getStatePartitioners().length; i++) {
            config.setStatePartitioner(i, vertex.getStatePartitioners()[i]);
        }

        // 设置 StateKey 序列化器
        config.setStateKeySerializer(vertex.getStateKeySerializer());

        // 设置自定义指标变量
        config.setAdditionalMetricVariables(vertex.getAdditionalMetricVariables());

        Class<? extends TaskInvokable> vertexClass = vertex.getJobVertexClass();

        if (vertexClass.equals(StreamIterationHead.class)
                || vertexClass.equals(StreamIterationTail.class)) {
            config.setIterationId(streamGraph.getBrokerID(vertexId));
            config.setIterationWaitTime(streamGraph.getLoopTimeout(vertexId));
        }

        // 将填充好的 config 保存到 OperatorInfo
        operatorInfo.setVertexConfig(config);
    }

    public static void setOperatorChainedOutputsConfig(
            StreamConfig config,
            List<StreamEdge> chainableOutputs,
            JobVertexBuildContext jobVertexBuildContext) {
        // iterate edges, find sideOutput edges create and save serializers for each outputTag type
        for (StreamEdge edge : chainableOutputs) {
            if (edge.getOutputTag() != null) {   // 测流
                config.setTypeSerializerSideOut(
                        edge.getOutputTag(),
                        edge.getOutputTag()
                                .getTypeInfo()
                                .createSerializer(
                                        jobVertexBuildContext
                                                .getStreamGraph()
                                                .getExecutionConfig()
                                                .getSerializerConfig()));
            }
        }
        config.setChainedOutputs(chainableOutputs);
    }

    private static void setOperatorNonChainedOutputsConfig(
            JobVertexID jobVertexId,                                    // 这个算子所属的 JobVertex ID
            Integer streamNodeId,                                       // 当前算子的 StreamNode ID
            StreamConfig config,                                        // 当前算子自己的 StreamConfig
            List<StreamEdge> nonChainableOutputs,                       // 该算子所有"跨顶点"的输出边
            Map<StreamEdge, NonChainedOutput> outputsConsumedByEdge,    // 复用登记表
            JobVertexBuildContext jobVertexBuildContext) {
        // iterate edges, find sideOutput edges create and save serializers for each outputTag type
        for (StreamEdge edge : nonChainableOutputs) {
            if (edge.getOutputTag() != null) {
                config.setTypeSerializerSideOut(
                        edge.getOutputTag(),
                        edge.getOutputTag()
                                .getTypeInfo()
                                .createSerializer(jobVertexBuildContext.getStreamGraph().getExecutionConfig().getSerializerConfig())
                );
            }
        }

        // 作用      : 为一个算子的所有跨chain输出边 (nonChainableOutputs) 创建 NonChainedOutput 对象
        // 核心优化是 ：当多条输出边满足条件时，复用同一个 NonChainedOutput（即同一个 ResultPartition），避免重复写出数据。
        List<NonChainedOutput> deduplicatedOutputs = mayReuseNonChainedOutputs(
                        jobVertexId,
                        streamNodeId,
                        nonChainableOutputs,
                        outputsConsumedByEdge,
                        jobVertexBuildContext);

        config.setNumberOfOutputs(deduplicatedOutputs.size());
        config.setOperatorNonChainedOutputs(deduplicatedOutputs);   //  设置非 Chain 的输出
    }

    private void setVertexNonChainedOutputsConfig(
            Integer startNodeId,
            StreamConfig config,                     // chain头部的StreamConfig
            List<StreamEdge> transitiveOutEdges,     // 整个chain的所有对外输出边
            final Map<Integer, Map<StreamEdge, NonChainedOutput>> opIntermediateOutputs) {

        // 用LinkedHashSet保证顺序且去重（同一个output可能被多条边引用）
        LinkedHashSet<NonChainedOutput> transitiveOutputs = new LinkedHashSet<>();

        for (StreamEdge edge : transitiveOutEdges) {
            // // 从 opIntermediateOutputs 中查找这条边对应的 NonChainedOutput
            NonChainedOutput output = opIntermediateOutputs.get(edge.getSourceId()).get(edge);  // 可能是chain 内部的任意以一个 operator 不一定是头部

            // 收集所有的对外输出
            transitiveOutputs.add(output);

            // 建立 JobVertex 之间的物理连接（JobEdge）
            connect(
                    startNodeId,         // 上游JobVertex的标识（chain头部）
                    edge,                // 连接边
                    output,              // NonChainedOutput（含dataSetId、partitionType等）
                    jobVertexBuildContext.getJobVerticesInOrder(),
                    jobVertexBuildContext
            ).increaseNumJobEdgesToCreate();
        }

        config.setVertexNonChainedOutputs(new ArrayList<>(transitiveOutputs));
    }

    // 遍历所有 chain → 每条 chain 里遍历每个算子 → 对每个算子的 non-chainable 输出边生成输出描述并写进该算子的 StreamConfig。
    public static void setAllOperatorNonChainedOutputsConfigs(final Map<Integer, Map<StreamEdge, NonChainedOutput>> opIntermediateOutputs,
            JobVertexBuildContext jobVertexBuildContext) {

        // set non chainable output config
        jobVertexBuildContext
                .getChainInfosInOrder()   // 遍历所有的 ChainInfo
                .forEach(
                        (startNodeId, chainInfo) -> {

                            // 拿到 该 Chain 对应的 JobVertex
                            JobVertexID jobVertexId = jobVertexBuildContext.getJobVertex(startNodeId).getID();

                            setOperatorNonChainedOutputsConfigs(
                                    opIntermediateOutputs,
                                    jobVertexBuildContext,
                                    chainInfo,
                                    jobVertexId);
                        });
    }

    private static void setOperatorNonChainedOutputsConfigs(
            Map<Integer, Map<StreamEdge, NonChainedOutput>> opIntermediateOutputs,
            JobVertexBuildContext jobVertexBuildContext,
            OperatorChainInfo chainInfo,
            JobVertexID jobVertexId) {

        chainInfo
                .getOperatorInfos()   // 遍历该chain 中的所有算子
                .forEach(
                        (streamNodeId, operatorInfo) -> {
                            Map<StreamEdge, NonChainedOutput> outputsConsumedByEdge =
                                    opIntermediateOutputs.computeIfAbsent(streamNodeId, ignored -> new HashMap<>());

                            setOperatorNonChainedOutputsConfig(
                                    jobVertexId,
                                    streamNodeId,
                                    operatorInfo.getVertexConfig(),
                                    operatorInfo.getNonChainableOutputs(),
                                    outputsConsumedByEdge,
                                    jobVertexBuildContext);
                        });
    }

    private void setAllVertexNonChainedOutputsConfigs(final Map<Integer, Map<StreamEdge, NonChainedOutput>> opIntermediateOutputs) {

        jobVertexBuildContext
                .getJobVerticesInOrder()        // 获取所有JobVertex（按拓扑顺序）
                .keySet()                       // 取出所有startNodeId（chain头部的streamNodeId）
                .forEach(
                        startNodeId ->   // 遍历所有 Chain 的 起始节点ID
                                setVertexNonChainedOutputsConfig(
                                        startNodeId,
                                        jobVertexBuildContext.getChainInfo(startNodeId).getOperatorInfo(startNodeId).getVertexConfig(), // 获取该JobVertex对应的StreamConfig（即chain头部的config）
                                        jobVertexBuildContext.getChainInfo(startNodeId).getTransitiveOutEdges(),                        // 获取该chain的所有对外输出边（transitive out edges）, 即整个chain中所有跨chain的输出边集合
                                        opIntermediateOutputs));
    }

    private static List<NonChainedOutput> mayReuseNonChainedOutputs(
            JobVertexID jobVertexId,                                  // 当前算子所在的JobVertex ID
            int streamNodeId,                                         // // 当前算子的StreamNode ID
            List<StreamEdge> consumerEdges,                           // 当前算子的所有跨chain输出边
            Map<StreamEdge, NonChainedOutput> outputsConsumedByEdge,  // 收集 : edge → NonChainedOutput 的映射（输出）
            JobVertexBuildContext jobVertexBuildContext) {

        if (consumerEdges.isEmpty()) {
            return new ArrayList<>();
        }

        List<NonChainedOutput> outputs = new ArrayList<>(consumerEdges.size());

        for (StreamEdge consumerEdge : consumerEdges) {   // 跨chain 输出边

            checkState(streamNodeId == consumerEdge.getSourceId(), "stream node id must be the same.");

            // 根据 edge 的 exchangeMode 决定分区类型:
            //   PIPELINED → PIPELINED_BOUNDED（流模式，边产生边消费）
            //   BATCH     → BLOCKING（批模式，全部产生后消费）
            //   HYBRID_FULL → HYBRID_FULL（混合模式，可重复消费）
            //   HYBRID_SELECTIVE → HYBRID_SELECTIVE（混合模式，不可重复消费）
            //   UNDEFINED → 由框架根据全局配置决定
            ResultPartitionType partitionType = getResultPartitionType(consumerEdge, jobVertexBuildContext);

            // 每条边默认有唯一的 dataSetId
            IntermediateDataSetID dataSetId = new IntermediateDataSetID(jobVertexId, consumerEdge.getEdgeId().hashCode());

            //判断是否是持久化数据集:
            //   条件1: partitionType 是 BLOCKING 或 BLOCKING_PERSISTENT
            //   条件2: edge 上指定了 intermediateDatasetIdToProduce（用户显式指定）
            //   场景: 批处理中缓存中间结果，供多次复用
            boolean isPersistentDataSet = isPersistentIntermediateDataset(partitionType, consumerEdge);


            if (isPersistentDataSet) {
                partitionType = ResultPartitionType.BLOCKING_PERSISTENT;         // 数据不会在消费后立即释放，可以被多次读取
                dataSetId = consumerEdge.getIntermediateDatasetIdToProduce();    // 保证多次运行时 dataSetId 一致，才能找到缓存的数据
            }

            // 处理 Hybrid 分区的特殊优化
            if (partitionType.isHybridResultPartition()) {
                jobVertexBuildContext.setHasHybridResultPartition(true);

                if (consumerEdge.getPartitioner().isBroadcast() && partitionType == ResultPartitionType.HYBRID_SELECTIVE) {

                    LOG.info("{} result partition has been replaced by {} result partition to support broadcast optimization, which will reduce shuffle data writing cost.", partitionType.name(), ResultPartitionType.HYBRID_FULL.name());
                    partitionType = ResultPartitionType.HYBRID_FULL;
                }
            }

            createOrReuseOutput(outputs,
                    outputsConsumedByEdge,
                    consumerEdge,
                    isPersistentDataSet,
                    dataSetId,
                    partitionType,
                    jobVertexBuildContext.getStreamGraph()
            );

        }
        return outputs;
    }

    private static void createOrReuseOutput(
            List<NonChainedOutput> outputs,                            // 结果列表（去重后）
            Map<StreamEdge, NonChainedOutput> outputsConsumedByEdge,   // edge → output 映射
            StreamEdge consumerEdge,                                   // 当前处理的边
            boolean isPersistentDataSet,
            IntermediateDataSetID dataSetId,
            ResultPartitionType partitionType,
            StreamGraph streamGraph) {

        // 获取下游并行度, 复用条件之一：并行度必须相同
        int consumerParallelism = streamGraph.getStreamNode(consumerEdge.getTargetId()).getParallelism();
        int consumerMaxParallelism = streamGraph.getStreamNode(consumerEdge.getTargetId()).getMaxParallelism();

        NonChainedOutput reusableOutput = null;

        // 判断该分区类型是否支持复用
        if (isPartitionTypeCanBeReuse(partitionType)) {
            // ↑ 只有可重复消费的分区才能复用:
            //   - isReconsumable(): BLOCKING, BLOCKING_PERSISTENT, HYBRID_FULL
            //   - isHybridResultPartition(): HYBRID_FULL, HYBRID_SELECTIVE
            // PIPELINED 不支持复用（数据消费后即释放）

            for (NonChainedOutput outputCandidate : outputsConsumedByEdge.values()) {
                if (allHybridOrSameReconsumablePartitionType(outputCandidate.getPartitionType(), partitionType)
                        // ↑ 条件1: 分区类型兼容
                        //   - 两者都是 Hybrid 分区（HYBRID_FULL 和 HYBRID_SELECTIVE 可互相复用）
                        //   - 或者两者是相同的可重复消费分区类型（如都是 BLOCKING）
                        && consumerParallelism == outputCandidate.getConsumerParallelism()
                        // ↑ 条件2: 下游并行度相同
                        // 不同并行度意味着数据分布不同，不能复用
                        && consumerMaxParallelism == outputCandidate.getConsumerMaxParallelism()
                        // ↑ 条件3: 下游最大并行度相同
                        // 影响 KeyGroup 分配，必须一致
                        && Objects.equals(outputCandidate.getPersistentDataSetId(), consumerEdge.getIntermediateDatasetIdToProduce())
                        // ↑ 条件4: 持久化 DataSet ID 相同
                        && Objects.equals(outputCandidate.getOutputTag(), consumerEdge.getOutputTag())
                        // ↑ 条件5: OutputTag 相同
                        // Side output 不能与主流复用
                        && Objects.equals(consumerEdge.getPartitioner(), outputCandidate.getPartitioner())) {
                        // ↑ 条件6: 分区器相同
                        // 不同分区策略（如 Hash vs Rebalance）不能复用

                    reusableOutput = outputCandidate;
                    outputsConsumedByEdge.put(consumerEdge, reusableOutput);
                    checkAndReplaceReusableHybridPartitionType(reusableOutput);
                    break;
                }
            }
        }
        if (reusableOutput == null) {
            // 无法复用：创建新的 NonChainedOutput
            NonChainedOutput output = new NonChainedOutput(
                            consumerEdge.supportsUnalignedCheckpoints(),     // 是否支持非对齐checkpoint
                            consumerEdge.getSourceId(),                      // 源算子 ID
                            consumerParallelism,                             // 下游并行度
                            consumerMaxParallelism,                          // 下游最大并行度
                            consumerEdge.getBufferTimeout(),                 // buffer 超时时间
                            isPersistentDataSet,                             // 是否持久化
                            dataSetId,                                       // IntermediateDataSet ID
                            consumerEdge.getOutputTag(),                     // OutputTag（side output）
                            consumerEdge.getPartitioner(),                   // 分区器
                            partitionType);                                  // 分区类型

            outputs.add(output);
            outputsConsumedByEdge.put(consumerEdge, output);
        }
    }

    private static boolean isPartitionTypeCanBeReuse(ResultPartitionType partitionType) {
        // for non-hybrid partition, partition reuse only works when its re-consumable.
        // for hybrid selective partition, it still has the opportunity to be converted to
        // hybrid full partition to support partition reuse.
        return partitionType.isReconsumable() || partitionType.isHybridResultPartition();
    }

    private static boolean allHybridOrSameReconsumablePartitionType(
            ResultPartitionType partitionType1, ResultPartitionType partitionType2) {
        return (partitionType1.isReconsumable() && partitionType1 == partitionType2)
                || (partitionType1.isHybridResultPartition()
                        && partitionType2.isHybridResultPartition());
    }

    public static void tryConvertPartitionerForDynamicGraph(
            List<StreamEdge> chainableOutputs,
            List<StreamEdge> nonChainableOutputs,
            JobVertexBuildContext jobVertexBuildContext) {
        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        for (StreamEdge edge : chainableOutputs) {
            StreamPartitioner<?> partitioner = edge.getPartitioner();
            if (partitioner instanceof ForwardForConsecutiveHashPartitioner
                    || partitioner instanceof ForwardForUnspecifiedPartitioner) {
                checkState(
                        streamGraph.isDynamic(),
                        String.format(
                                "%s should only be used in dynamic graph.",
                                partitioner.getClass().getSimpleName()));
                edge.setPartitioner(new ForwardPartitioner<>());
            }
        }
        for (StreamEdge edge : nonChainableOutputs) {
            StreamPartitioner<?> partitioner = edge.getPartitioner();
            if (partitioner instanceof ForwardForConsecutiveHashPartitioner) {
                checkState(
                        streamGraph.isDynamic(),
                        "ForwardForConsecutiveHashPartitioner should only be used in dynamic graph.");
                edge.setPartitioner(
                        ((ForwardForConsecutiveHashPartitioner<?>) partitioner)
                                .getHashPartitioner());
            } else if (partitioner instanceof ForwardForUnspecifiedPartitioner) {
                checkState(
                        streamGraph.isDynamic(),
                        "ForwardForUnspecifiedPartitioner should only be used in dynamic graph.");
                edge.setPartitioner(new RescalePartitioner<>());
            }
        }
    }

    // 建立JobEdge
    public static IntermediateDataSet connect(
            Integer headOfChain,                         // 上游JobVertex的startNodeId
            StreamEdge edge,                             // StreamGraph中的边
            NonChainedOutput output,                     // 包含分区类型、dataSetId等
            Map<Integer, JobVertex> jobVertices,
            JobVertexBuildContext jobVertexBuildContext) {

        // 记录物理边（用于后续setPhysicalEdges）
        jobVertexBuildContext.addPhysicalEdgesInOrder(edge);

        // 下游JobVertex的startNodeId
        Integer downStreamVertexID = edge.getTargetId();

        JobVertex headVertex = jobVertices.get(headOfChain);              // 上游的 JobVertex
        JobVertex downStreamVertex = jobVertices.get(downStreamVertexID); // 下游的 JobVertex

        StreamConfig downStreamConfig = new StreamConfig(downStreamVertex.getConfiguration());  //  下游 JobVertex 配置
        downStreamConfig.setNumberOfNetworkInputs(downStreamConfig.getNumberOfNetworkInputs() + 1);   // 下游JobVertex的网络输入数+1（用于运行时创建InputGate）

        StreamPartitioner<?> partitioner = output.getPartitioner();            // 当前数据流分区器
        ResultPartitionType resultPartitionType = output.getPartitionType();   // 分区类型

        checkBufferTimeout(resultPartitionType, edge);


        // TODO : 构建 JobEdge

        JobEdge jobEdge;

        // 构建 JobEdge 并插入到
        if (partitioner.isPointwise()) {

            // ForwardPartitioner / RescalePartitioner → POINTWISE（一对一或局部连接）
            jobEdge = downStreamVertex.connectNewDataSetAsInput(
                            headVertex,                       // 上游节点
                            DistributionPattern.POINTWISE,    // 数据传输类型
                            resultPartitionType,              // 分区类型
                            output.getDataSetId(),            // 上游结果数据集 ID
                            partitioner.isBroadcast(),        // 是不是广播分区
                            partitioner.getClass().equals(ForwardPartitioner.class),  // 是否是Forward
                            edge.getTypeNumber(),             // 边类型 （输入的第几条边）
                            edge.areInterInputsKeysCorrelated(),
                            edge.isIntraInputKeyCorrelated()
            );

        } else {

            // KeyGroupPartitioner / ShufflePartitioner 等 → ALL_TO_ALL（全连接）
            jobEdge = downStreamVertex.connectNewDataSetAsInput(
                            headVertex,
                            DistributionPattern.ALL_TO_ALL,
                            resultPartitionType,
                            output.getDataSetId(),
                            partitioner.isBroadcast(),
                            partitioner.getClass().equals(ForwardPartitioner.class),
                            edge.getTypeNumber(),
                            edge.areInterInputsKeysCorrelated(),
                            edge.isIntraInputKeyCorrelated());
        }

        // set strategy name so that web interface can show it.
        jobEdge.setShipStrategyName(partitioner.toString());
        jobEdge.setDownstreamSubtaskStateMapper(partitioner.getDownstreamSubtaskStateMapper());
        jobEdge.setUpstreamSubtaskStateMapper(partitioner.getUpstreamSubtaskStateMapper());

        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "CONNECTED: {} - {} -> {}",
                    partitioner.getClass().getSimpleName(),
                    headOfChain,
                    downStreamVertexID);
        }

        return jobEdge.getSource();
    }

    private static boolean isPersistentIntermediateDataset(
            ResultPartitionType resultPartitionType, StreamEdge edge) {
        return resultPartitionType.isBlockingOrBlockingPersistentResultPartition()
                && edge.getIntermediateDatasetIdToProduce() != null;
    }

    private static void checkBufferTimeout(ResultPartitionType type, StreamEdge edge) {
        long bufferTimeout = edge.getBufferTimeout();
        if (!type.canBePipelinedConsumed()
                && bufferTimeout != ExecutionOptions.DISABLED_NETWORK_BUFFER_TIMEOUT) {
            throw new UnsupportedOperationException(
                    "only canBePipelinedConsumed partition support buffer timeout "
                            + bufferTimeout
                            + " for src operator in edge "
                            + edge
                            + ". \nPlease either disable buffer timeout (via -1) or use the canBePipelinedConsumed partition.");
        }
    }

    private static ResultPartitionType getResultPartitionType(
            StreamEdge edge, JobVertexBuildContext jobVertexBuildContext) {
        switch (edge.getExchangeMode()) {
            case PIPELINED:
                return ResultPartitionType.PIPELINED_BOUNDED;
            case BATCH:
                return ResultPartitionType.BLOCKING;
            case HYBRID_FULL:
                return ResultPartitionType.HYBRID_FULL;
            case HYBRID_SELECTIVE:
                return ResultPartitionType.HYBRID_SELECTIVE;
            case UNDEFINED:
                return determineUndefinedResultPartitionType(edge, jobVertexBuildContext);
            default:
                throw new UnsupportedOperationException(
                        "Data exchange mode " + edge.getExchangeMode() + " is not supported yet.");
        }
    }

    public static ResultPartitionType determineUndefinedResultPartitionType(
            StreamEdge edge, JobVertexBuildContext jobVertexBuildContext) {
        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        Attribute sourceNodeAttribute =
                streamGraph.getStreamNode(edge.getSourceId()).getAttribute();
        if (sourceNodeAttribute.isNoOutputUntilEndOfInput()) {
            edge.setBufferTimeout(ExecutionOptions.DISABLED_NETWORK_BUFFER_TIMEOUT);
            return ResultPartitionType.BLOCKING;
        }

        StreamPartitioner<?> partitioner = edge.getPartitioner();
        switch (streamGraph.getGlobalStreamExchangeMode()) {
            case ALL_EDGES_BLOCKING:
                return ResultPartitionType.BLOCKING;
            case FORWARD_EDGES_PIPELINED:
                if (partitioner instanceof ForwardPartitioner) {
                    return ResultPartitionType.PIPELINED_BOUNDED;
                } else {
                    return ResultPartitionType.BLOCKING;
                }
            case POINTWISE_EDGES_PIPELINED:
                if (partitioner.isPointwise()) {
                    return ResultPartitionType.PIPELINED_BOUNDED;
                } else {
                    return ResultPartitionType.BLOCKING;
                }
            case ALL_EDGES_PIPELINED:
                return ResultPartitionType.PIPELINED_BOUNDED;
            case ALL_EDGES_PIPELINED_APPROXIMATE:
                return ResultPartitionType.PIPELINED_APPROXIMATE;
            case ALL_EDGES_HYBRID_FULL:
                return ResultPartitionType.HYBRID_FULL;
            case ALL_EDGES_HYBRID_SELECTIVE:
                return ResultPartitionType.HYBRID_SELECTIVE;
            default:
                throw new RuntimeException(
                        "Unrecognized global data exchange mode "
                                + streamGraph.getGlobalStreamExchangeMode());
        }
    }

    public static boolean isChainable(StreamEdge edge, StreamGraph streamGraph) {
        return isChainable(edge, streamGraph, false);
    }

    public static boolean isChainable(
            StreamEdge edge, StreamGraph streamGraph, boolean allowChainWithDefaultParallelism) {

        StreamNode downStreamVertex = streamGraph.getTargetVertex(edge);

        return downStreamVertex.getInEdges().size() == 1                                     // 下游必须只有一个输入
                && isChainableInput(edge, streamGraph, allowChainWithDefaultParallelism);    // 上游下游并行度相同，且分区模式为 Forward
    }

    public static boolean isChainableSource(StreamNode streamNode, StreamGraph streamGraph) {

        // 条件1: 必须是SourceOperatorFactory
        //        只能有一个输出边（source有多个输出则不能chain）
        if (streamNode.getOperatorFactory() == null
                || !(streamNode.getOperatorFactory() instanceof SourceOperatorFactory)
                || streamNode.getOutEdges().size() != 1) {
            return false;
        }


        // 获取下游节点信息
        final StreamEdge sourceOutEdge = streamNode.getOutEdges().get(0);
        final StreamNode target = streamGraph.getStreamNode(sourceOutEdge.getTargetId());

        // 获取下游算子的chain策略
        final ChainingStrategy targetChainingStrategy = Preconditions.checkNotNull(target.getOperatorFactory()).getChainingStrategy();


        // source -> union 的场景使用
        return targetChainingStrategy == ChainingStrategy.HEAD_WITH_SOURCES                          // 下游的chain策略必须是 HEAD_WITH_SOURCES
                && isChainableInput(sourceOutEdge, streamGraph, false);    // source到下游的边必须满足可chain条件
    }

    private static boolean isChainableInput(
            StreamEdge edge, StreamGraph streamGraph, boolean allowChainWithDefaultParallelism) {
        StreamNode upStreamVertex = streamGraph.getSourceVertex(edge);     // 上游节点
        StreamNode downStreamVertex = streamGraph.getTargetVertex(edge);   // 下游节点

        if (!(streamGraph.isChainingEnabled()
                && upStreamVertex.isSameSlotSharingGroup(downStreamVertex)    // 条件1 ：位于相同的 Slot 标签
                && areOperatorsChainable(                                     // 条件2 ：具有相同的并行度
                        upStreamVertex,
                        downStreamVertex,
                        streamGraph,
                        allowChainWithDefaultParallelism)
                && arePartitionerAndExchangeModeChainable(                   // 条件3 ： 两个算子之间数据分区器兼容（ForwardPartitioner）， ExchangeMode兼容
                        edge.getPartitioner(), edge.getExchangeMode(), streamGraph.isDynamic()))) {

            return false;
        }

        // check that we do not have a union operation, because unions currently only work
        // through the network/byte-channel stack.
        // we check that by testing that each "type" (which means input position) is used only once
        for (StreamEdge inEdge : downStreamVertex.getInEdges()) {
            if (inEdge != edge && inEdge.getTypeNumber() == edge.getTypeNumber()) {
                return false;
            }
        }
        return true;
    }

    @VisibleForTesting
    static boolean arePartitionerAndExchangeModeChainable(
            StreamPartitioner<?> partitioner,
            StreamExchangeMode exchangeMode,
            boolean isDynamicGraph) {
        if (partitioner instanceof ForwardForConsecutiveHashPartitioner) {
            checkState(isDynamicGraph);
            return true;
        } else if ((partitioner instanceof ForwardPartitioner)
                && exchangeMode != StreamExchangeMode.BATCH) {
            return true;
        } else {
            return false;
        }
    }

    @VisibleForTesting
    static boolean areOperatorsChainable(
            StreamNode upStreamVertex,
            StreamNode downStreamVertex,
            StreamGraph streamGraph,
            boolean allowChainWithDefaultParallelism) {
        StreamOperatorFactory<?> upStreamOperator = upStreamVertex.getOperatorFactory();
        StreamOperatorFactory<?> downStreamOperator = downStreamVertex.getOperatorFactory();
        if (downStreamOperator == null || upStreamOperator == null) {
            return false;
        }

        // yielding operators cannot be chained to legacy sources
        // unfortunately the information that vertices have been chained is not preserved at this
        // point
        if (downStreamOperator instanceof YieldingOperatorFactory
                && getHeadOperator(upStreamVertex, streamGraph).isLegacySource()) {
            return false;
        }

        // we use switch/case here to make sure this is exhaustive if ever values are added to the
        // ChainingStrategy enum
        boolean isChainable;

        switch (upStreamOperator.getChainingStrategy()) {
            case NEVER:
                isChainable = false;
                break;
            case ALWAYS:
            case HEAD:
            case HEAD_WITH_SOURCES:
                isChainable = true;
                break;
            default:
                throw new RuntimeException(
                        "Unknown chaining strategy: " + upStreamOperator.getChainingStrategy());
        }

        switch (downStreamOperator.getChainingStrategy()) {
            case NEVER:
            case HEAD:
                isChainable = false;
                break;
            case ALWAYS:
                // keep the value from upstream
                break;
            case HEAD_WITH_SOURCES:
                // only if upstream is a source
                isChainable &= (upStreamOperator instanceof SourceOperatorFactory);
                break;
            default:
                throw new RuntimeException(
                        "Unknown chaining strategy: " + downStreamOperator.getChainingStrategy());
        }

        // When allowChainWithDefaultParallelism is true, any vertex with default parallelism can
        // be chained, otherwise only vertices with the same parallelism can be chained.
        if (allowChainWithDefaultParallelism) {
            isChainable &= (upStreamVertex.getParallelism() == downStreamVertex.getParallelism()
                            || upStreamVertex.getParallelism() == ExecutionConfig.PARALLELISM_DEFAULT
                            || downStreamVertex.getParallelism() == ExecutionConfig.PARALLELISM_DEFAULT);
        } else {
            isChainable &= upStreamVertex.getParallelism() == downStreamVertex.getParallelism();
        }

        if (!streamGraph.isChainingOfOperatorsWithDifferentMaxParallelismEnabled()) {
            isChainable &=
                    upStreamVertex.getMaxParallelism() == downStreamVertex.getMaxParallelism();
        }

        return isChainable;
    }

    /** Backtraces the head of an operator chain. */
    private static StreamOperatorFactory<?> getHeadOperator(
            StreamNode upStreamVertex, StreamGraph streamGraph) {
        if (streamGraph.getHeadOperatorForNodeFromCache(upStreamVertex) == null) {
            if (upStreamVertex.getInEdges().size() == 1
                    && isChainable(upStreamVertex.getInEdges().get(0), streamGraph)) {
                StreamOperatorFactory<?> headOperator =
                        getHeadOperator(
                                streamGraph.getSourceVertex(upStreamVertex.getInEdges().get(0)),
                                streamGraph);
                streamGraph.cacheHeadOperatorForNode(upStreamVertex, headOperator);
            } else {
                Preconditions.checkNotNull(upStreamVertex.getOperatorFactory());
                streamGraph.cacheHeadOperatorForNode(
                        upStreamVertex, upStreamVertex.getOperatorFactory());
            }
        }

        return streamGraph.getHeadOperatorForNodeFromCache(upStreamVertex);
    }

    public static void markSupportingConcurrentExecutionAttempts(
            JobVertexBuildContext jobVertexBuildContext) {
        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();
        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();

        for (Map.Entry<Integer, JobVertex> entry : jobVertices.entrySet()) {
            final JobVertex jobVertex = entry.getValue();
            final Set<Integer> vertexOperators = new HashSet<>();
            vertexOperators.add(entry.getKey());
            final Map<Integer, StreamConfig> vertexChainedConfigs =
                    jobVertexBuildContext.getChainedConfigs().get(entry.getKey());
            if (vertexChainedConfigs != null) {
                vertexOperators.addAll(vertexChainedConfigs.keySet());
            }

            // disable supportConcurrentExecutionAttempts of job vertex if there is any stream node
            // does not support it
            boolean supportConcurrentExecutionAttempts = true;
            for (int nodeId : vertexOperators) {
                final StreamNode streamNode = streamGraph.getStreamNode(nodeId);
                if (!streamNode.isSupportsConcurrentExecutionAttempts()) {
                    supportConcurrentExecutionAttempts = false;
                    break;
                }
            }
            jobVertex.setSupportsConcurrentExecutionAttempts(supportConcurrentExecutionAttempts);
        }
    }

    public static void setSlotSharingAndCoLocation(JobVertexBuildContext jobVertexBuildContext) {
        setSlotSharing(jobVertexBuildContext);
        setCoLocation(jobVertexBuildContext);
    }

    private static void setSlotSharing(JobVertexBuildContext jobVertexBuildContext) {
        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();  // 获取当前的 StreamGraph

        final Map<String, SlotSharingGroup> specifiedSlotSharingGroups = new HashMap<>();

        final Map<JobVertexID, SlotSharingGroup> vertexRegionSlotSharingGroups = buildVertexRegionSlotSharingGroups(jobVertexBuildContext);

        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();

        for (Map.Entry<Integer, JobVertex> entry : jobVertices.entrySet()) {

            final JobVertex vertex = entry.getValue();
            final String slotSharingGroupKey =
                    streamGraph.getStreamNode(entry.getKey()).getSlotSharingGroup();

            checkNotNull(slotSharingGroupKey, "StreamNode slot sharing group must not be null");

            final SlotSharingGroup effectiveSlotSharingGroup;
            if (slotSharingGroupKey.equals(StreamGraphGenerator.DEFAULT_SLOT_SHARING_GROUP)) {   // 如果当前指定的是默认slot-tag, 则
                // fallback to the region slot sharing group by default
                effectiveSlotSharingGroup =
                        checkNotNull(vertexRegionSlotSharingGroups.get(vertex.getID()));
            } else {         // 如果设置了 slotgroup , 则创建一个新的
                checkState(
                        !jobVertexBuildContext.hasHybridResultPartition(),
                        "hybrid shuffle mode currently does not support setting non-default slot sharing group.");

                effectiveSlotSharingGroup =
                        specifiedSlotSharingGroups.computeIfAbsent(
                                slotSharingGroupKey,
                                k -> {
                                    SlotSharingGroup ssg = new SlotSharingGroup();
                                    streamGraph
                                            .getSlotSharingGroupResource(k)
                                            .ifPresent(ssg::setResourceProfile);
                                    return ssg;
                                });
            }

            vertex.setSlotSharingGroup(effectiveSlotSharingGroup);
        }
    }

    public static void validateHybridShuffleExecuteInBatchMode(
            JobVertexBuildContext jobVertexBuildContext) {
        if (jobVertexBuildContext.hasHybridResultPartition()) {
            checkState(
                    jobVertexBuildContext.getStreamGraph().getJobType() == JobType.BATCH,
                    "hybrid shuffle mode only supports batch job, please set %s to %s",
                    ExecutionOptions.RUNTIME_MODE.key(),
                    RuntimeExecutionMode.BATCH.name());
        }
    }

    /**
     * Maps a vertex to its region slot sharing group. If {@link
     * StreamGraph#isAllVerticesInSameSlotSharingGroupByDefault()} returns true, all regions will be
     * in the same slot sharing group.
     */
    private static Map<JobVertexID, SlotSharingGroup> buildVertexRegionSlotSharingGroups(JobVertexBuildContext jobVertexBuildContext) {

        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        final Map<JobVertexID, SlotSharingGroup> vertexRegionSlotSharingGroups = new HashMap<>();

        // 获取默认共享Slot组
        final SlotSharingGroup defaultSlotSharingGroup = jobVertexBuildContext.getDefaultSlotSharingGroup();

        streamGraph
                .getSlotSharingGroupResource(StreamGraphGenerator.DEFAULT_SLOT_SHARING_GROUP)
                .ifPresent(defaultSlotSharingGroup::setResourceProfile);

        final boolean allRegionsInSameSlotSharingGroup = streamGraph.isAllVerticesInSameSlotSharingGroupByDefault();

        final Iterable<DefaultLogicalPipelinedRegion> regions = DefaultLogicalTopology.fromJobGraph(jobVertexBuildContext.getJobGraph())
                        .getAllPipelinedRegions();

        for (DefaultLogicalPipelinedRegion region : regions) {  // 遍历所有的Region

            final SlotSharingGroup regionSlotSharingGroup;
            if (allRegionsInSameSlotSharingGroup) {
                regionSlotSharingGroup = defaultSlotSharingGroup;
            } else {
                regionSlotSharingGroup = new SlotSharingGroup();
                streamGraph.getSlotSharingGroupResource(StreamGraphGenerator.DEFAULT_SLOT_SHARING_GROUP)
                        .ifPresent(regionSlotSharingGroup::setResourceProfile);
            }

            for (LogicalVertex vertex : region.getVertices()) {
                vertexRegionSlotSharingGroups.put(vertex.getId(), regionSlotSharingGroup);
            }
        }

        return vertexRegionSlotSharingGroups;
    }

    private static void setCoLocation(JobVertexBuildContext jobVertexBuildContext) {
        final Map<String, Tuple2<SlotSharingGroup, CoLocationGroupImpl>> coLocationGroups = new HashMap<>();
        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();
        final StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();

        for (Map.Entry<Integer, JobVertex> entry : jobVertices.entrySet()) {

            final StreamNode node = streamGraph.getStreamNode(entry.getKey());
            final JobVertex vertex = entry.getValue();
            final SlotSharingGroup sharingGroup = vertex.getSlotSharingGroup();

            // configure co-location constraint
            final String coLocationGroupKey = node.getCoLocationGroup();
            if (coLocationGroupKey != null) {
                if (sharingGroup == null) {
                    throw new IllegalStateException("Cannot use a co-location constraint without a slot sharing group");
                }

                Tuple2<SlotSharingGroup, CoLocationGroupImpl> constraint = coLocationGroups.computeIfAbsent(
                                coLocationGroupKey,
                                k -> new Tuple2<>(sharingGroup, new CoLocationGroupImpl()));

                if (constraint.f0 != sharingGroup) {
                    throw new IllegalStateException("Cannot co-locate operators from different slot sharing groups");
                }

                vertex.updateCoLocationGroup(constraint.f1);
                constraint.f1.addVertex(vertex);
            }
        }
    }

    public static void setManagedMemoryFraction(JobVertexBuildContext jobVertexBuildContext) {

        final Map<Integer, JobVertex> jobVertices = jobVertexBuildContext.getJobVerticesInOrder();

        // all slot sharing groups in this job
        final Set<SlotSharingGroup> slotSharingGroups =
                Collections.newSetFromMap(new IdentityHashMap<>());

        // maps a job vertex ID to its head operator ID
        final Map<JobVertexID, Integer> vertexHeadOperators = new HashMap<>();

        // maps a job vertex ID to IDs of all operators in the vertex
        final Map<JobVertexID, Set<Integer>> vertexOperators = new HashMap<>();

        for (Map.Entry<Integer, JobVertex> entry : jobVertices.entrySet()) {
            final int headOperatorId = entry.getKey();
            final JobVertex jobVertex = entry.getValue();

            final SlotSharingGroup jobVertexSlotSharingGroup = jobVertex.getSlotSharingGroup();

            checkState(
                    jobVertexSlotSharingGroup != null,
                    "JobVertex slot sharing group must not be null");
            slotSharingGroups.add(jobVertexSlotSharingGroup);

            vertexHeadOperators.put(jobVertex.getID(), headOperatorId);

            final Set<Integer> operatorIds = new HashSet<>();
            operatorIds.add(headOperatorId);
            operatorIds.addAll(
                    jobVertexBuildContext
                            .getChainedConfigs()
                            .getOrDefault(headOperatorId, Collections.emptyMap())
                            .keySet());
            vertexOperators.put(jobVertex.getID(), operatorIds);
        }

        for (SlotSharingGroup slotSharingGroup : slotSharingGroups) {
            setManagedMemoryFractionForSlotSharingGroup(
                    slotSharingGroup, vertexHeadOperators, vertexOperators, jobVertexBuildContext);
        }
    }

    private static void setManagedMemoryFractionForSlotSharingGroup(
            final SlotSharingGroup slotSharingGroup,
            final Map<JobVertexID, Integer> vertexHeadOperators,
            final Map<JobVertexID, Set<Integer>> vertexOperators,
            final JobVertexBuildContext jobVertexBuildContext) {
        final StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();
        final Map<Integer, Map<Integer, StreamConfig>> vertexChainedConfigs =
                jobVertexBuildContext.getChainedConfigs();
        // In the progressive job graph generation algorithm, if the user specified the
        // SlotSharingGroupResource or the AllVerticesInSameSlotSharingGroupByDefault is set to
        // true, job vertices generated in different phase may be assigned to the same
        // slotSharingGroup. Therefore, we need to filter out the job vertices that belong to the
        // current phase.
        final Set<JobVertexID> jobVertexIds =
                slotSharingGroup.getJobVertexIds().stream()
                        .filter(vertexOperators::containsKey)
                        .collect(Collectors.toSet());
        final Set<Integer> groupOperatorIds =
                jobVertexIds.stream()
                        .flatMap((vid) -> vertexOperators.get(vid).stream())
                        .collect(Collectors.toSet());

        final Map<ManagedMemoryUseCase, Integer> groupOperatorScopeUseCaseWeights =
                groupOperatorIds.stream()
                        .flatMap(
                                (oid) ->
                                        streamGraph
                                                .getStreamNode(oid)
                                                .getManagedMemoryOperatorScopeUseCaseWeights()
                                                .entrySet()
                                                .stream())
                        .collect(
                                Collectors.groupingBy(
                                        Map.Entry::getKey,
                                        Collectors.summingInt(Map.Entry::getValue)));

        final Set<ManagedMemoryUseCase> groupSlotScopeUseCases =
                groupOperatorIds.stream()
                        .flatMap(
                                (oid) ->
                                        streamGraph
                                                .getStreamNode(oid)
                                                .getManagedMemorySlotScopeUseCases()
                                                .stream())
                        .collect(Collectors.toSet());

        for (JobVertexID jobVertexID : jobVertexIds) {
            final int headOperatorNodeId = vertexHeadOperators.get(jobVertexID);
            for (int operatorNodeId : vertexOperators.get(jobVertexID)) {
                final StreamConfig operatorConfig =
                        jobVertexBuildContext
                                .getChainInfo(headOperatorNodeId)
                                .getOperatorInfo(operatorNodeId)
                                .getVertexConfig();
                final Map<ManagedMemoryUseCase, Integer> operatorScopeUseCaseWeights =
                        streamGraph
                                .getStreamNode(operatorNodeId)
                                .getManagedMemoryOperatorScopeUseCaseWeights();
                final Set<ManagedMemoryUseCase> slotScopeUseCases =
                        streamGraph
                                .getStreamNode(operatorNodeId)
                                .getManagedMemorySlotScopeUseCases();
                setManagedMemoryFractionForOperator(
                        operatorScopeUseCaseWeights,
                        slotScopeUseCases,
                        groupOperatorScopeUseCaseWeights,
                        groupSlotScopeUseCases,
                        operatorConfig);
            }

            // need to refresh the chained task configs because they are serialized
            final StreamConfig vertexConfig = jobVertexBuildContext
                            .getChainInfo(headOperatorNodeId)
                            .getOperatorInfo(headOperatorNodeId)
                            .getVertexConfig();

            vertexConfig.setTransitiveChainedTaskConfigs(vertexChainedConfigs.get(headOperatorNodeId));
        }
    }

    private static void setManagedMemoryFractionForOperator(
            final Map<ManagedMemoryUseCase, Integer> operatorScopeUseCaseWeights,
            final Set<ManagedMemoryUseCase> slotScopeUseCases,
            final Map<ManagedMemoryUseCase, Integer> groupManagedMemoryWeights,
            final Set<ManagedMemoryUseCase> groupSlotScopeUseCases,
            final StreamConfig operatorConfig) {

        // For each operator, make sure fractions are set for all use cases in the group, even if
        // the operator does not have the use case (set the fraction to 0.0). This allows us to
        // learn which use cases exist in the group from either one of the stream configs.
        for (Map.Entry<ManagedMemoryUseCase, Integer> entry :
                groupManagedMemoryWeights.entrySet()) {
            final ManagedMemoryUseCase useCase = entry.getKey();
            final int groupWeight = entry.getValue();
            final int operatorWeight = operatorScopeUseCaseWeights.getOrDefault(useCase, 0);
            operatorConfig.setManagedMemoryFractionOperatorOfUseCase(
                    useCase,
                    operatorWeight > 0
                            ? ManagedMemoryUtils.getFractionRoundedDown(operatorWeight, groupWeight)
                            : 0.0);
        }
        for (ManagedMemoryUseCase useCase : groupSlotScopeUseCases) {
            operatorConfig.setManagedMemoryFractionOperatorOfUseCase(
                    useCase, slotScopeUseCases.contains(useCase) ? 1.0 : 0.0);
        }
    }

    private static String nameWithChainedSourcesInfo(
            String operatorName, Collection<ChainedSourceInfo> chainedSourceInfos) {
        return chainedSourceInfos.isEmpty()
                ? operatorName
                : String.format(
                        "%s [%s]",
                        operatorName,
                        chainedSourceInfos.stream()
                                .map(
                                        chainedSourceInfo ->
                                                chainedSourceInfo
                                                        .getOperatorConfig()
                                                        .getOperatorName())
                                .collect(Collectors.joining(", ")));
    }
}
