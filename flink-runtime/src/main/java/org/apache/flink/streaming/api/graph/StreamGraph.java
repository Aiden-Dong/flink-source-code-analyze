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
import org.apache.flink.api.common.InvalidProgramException;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.attribute.Attribute;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.api.common.functions.Function;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.io.OutputFormat;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.MissingTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.StateChangelogOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobStatusHook;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.checkpoint.CheckpointRetentionPolicy;
import org.apache.flink.runtime.checkpoint.MasterTriggerRestoreHook;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration;
import org.apache.flink.runtime.jobgraph.tasks.JobCheckpointingSettings;
import org.apache.flink.runtime.jobgraph.tasks.TaskInvokable;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.util.Hardware;
import org.apache.flink.streaming.api.checkpoint.WithMasterCheckpointHook;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.operators.InternalTimeServiceManager;
import org.apache.flink.streaming.api.operators.OutputFormatOperatorFactory;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.UdfStreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.runtime.partitioner.ForwardForConsecutiveHashPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardForUnspecifiedPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.RebalancePartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.tasks.MultipleInputStreamTask;
import org.apache.flink.streaming.runtime.tasks.OneInputStreamTask;
import org.apache.flink.streaming.runtime.tasks.SourceOperatorStreamTask;
import org.apache.flink.streaming.runtime.tasks.SourceStreamTask;
import org.apache.flink.streaming.runtime.tasks.StreamTaskException;
import org.apache.flink.streaming.runtime.tasks.TwoInputStreamTask;
import org.apache.flink.streaming.runtime.watermark.AbstractInternalWatermarkDeclaration;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.TernaryBoolean;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration.MINIMAL_CHECKPOINT_TIME;
import static org.apache.flink.streaming.util.watermark.WatermarkUtils.getInternalWatermarkDeclarationsFromStreamGraph;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * 表示流式拓扑的类。它包含构建执行作业图所需的所有信息。
 */
@Internal
public class StreamGraph implements Pipeline, ExecutionPlan {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(StreamGraph.class);

    private long initialClientHeartbeatTimeout;

    private String jobName;                      // 作业名称
    private JobID jobId;                         // 作业唯一标识ID
    private JobType jobType = JobType.STREAMING;   // 作业类型
    private boolean isEmpty;                       // 是否为空图

    private final Configuration jobConfiguration;            // 配置信息来源
    private transient ExecutionConfig executionConfig;       // 执行配置
    private final CheckpointConfig checkpointConfig;         // checkpoint 配置
    private SavepointRestoreSettings savepointRestoreSettings = SavepointRestoreSettings.none();   // savepoint 配置

    private JobCheckpointingSettings checkpointingSettings;
    private boolean enableCheckpointsAfterTasksFinish;   // 是否在任务完成后启用 Checkpoint

    private GlobalStreamExchangeMode globalExchangeMode;   // 全局流交换模式（PIPELINED、BATCH、HYBRID）

    //// ========= 核心流程图 =========== ////
    private transient Map<Integer, StreamNode> streamNodes;            // 所有流节点
    private Set<Integer> sources;                                      // Source 节点ID 集合
    private Set<Integer> sinks;                                        // Sink 节点 ID 集合
    private transient Map<Integer, Tuple2<Integer, OutputTag>> virtualSideOutputNodes;                                // 虚拟侧输出节点（节点 ID → (上游节点 ID, OutputTag)）
    private transient Map<Integer, Tuple3<Integer, StreamPartitioner<?>, StreamExchangeMode>> virtualPartitionNodes;  // 虚拟分区节点（节点 ID → (上游节点, 分区器, 交换模式)）

    protected Map<Integer, String> vertexIDtoBrokerID;                  // 顶点 ID 到 Broker ID 的映射（用于迭代）
    protected Map<Integer, Long> vertexIDtoLoopTimeout;                 // 顶点 ID 到循环超时时间的映射

    private transient StateBackend stateBackend;                        // 状态后端
    private transient CheckpointStorage checkpointStorage;              // Checkpoint 存储
    private InternalTimeServiceManager.Provider timerServiceProvider;   // 定时器服务提供者
    private byte[] serializedWatermarkDeclarations;                     // 序列化的 Watermark 声明

    private boolean allVerticesInSameSlotSharingGroupByDefault = true;                  // 是否所有顶点默认在同一个 Slot 共享组
    private Map<String, ResourceProfile> slotSharingGroupResources;                     // Slot 共享组资源配置（组名 → 资源配置）
    private final Map<Integer, ResourceSpec> streamNodeMinResources = new HashMap<>();  // 流节点最小资源需求（节点 ID → 资源规格）

    private boolean dynamic;                                            // 是否启用动态图
    private boolean autoParallelismEnabled;                             // 是否启用自动并行度

    private PipelineOptions.VertexDescriptionMode descriptionMode = PipelineOptions.VertexDescriptionMode.TREE;   // 顶点描述模式（TREE 或 CASCADING）
    private boolean vertexNameIncludeIndexPrefix = false;                                                         // 顶点名称是否包含索引前缀
    private transient LineageGraph lineageGraph;                                                                  // 血缘图（用于追踪数据流向）

    private final List<JobStatusHook> jobStatusHooks = new ArrayList<>();

    private final Map<StreamNode, StreamOperatorFactory<?>> nodeToHeadOperatorCache = new HashMap<>();   // 节点到头部算子的缓存（避免重复计算）

    private final List<PermanentBlobKey> userJarBlobKeys = new ArrayList<>();          // 用户 JAR 文件的 Blob 键列表
    private List<URL> classpath = Collections.emptyList();                             // 类路径 URL 列表
    private final List<Path> userJars = new ArrayList<>();                             // 用户 JAR 文件路径列表
    private final Map<String, DistributedCache.DistributedCacheEntry> userArtifacts = new HashMap<>();  // 用户自定义工件（文件名 → 分布式缓存条目）

    private UserDefinedObjectsHolder userDefinedObjectsHolder;

    public StreamGraph(
            Configuration jobConfiguration,
            ExecutionConfig executionConfig,
            CheckpointConfig checkpointConfig,
            SavepointRestoreSettings savepointRestoreSettings) {
        this.jobConfiguration = new Configuration(checkNotNull(jobConfiguration));
        this.executionConfig = checkNotNull(executionConfig);
        this.checkpointConfig = checkNotNull(checkpointConfig);
        this.savepointRestoreSettings = checkNotNull(savepointRestoreSettings);
        this.jobId = new JobID();
        this.jobName = "(unnamed job)";

        // create an empty new stream graph.
        clear();
    }

    /** Remove all registered nodes etc. */
    public void clear() {
        streamNodes = new HashMap<>();
        virtualSideOutputNodes = new HashMap<>();
        virtualPartitionNodes = new HashMap<>();
        vertexIDtoBrokerID = new HashMap<>();
        vertexIDtoLoopTimeout = new HashMap<>();
        sources = new HashSet<>();
        sinks = new HashSet<>();
        slotSharingGroupResources = new HashMap<>();
    }

    public ExecutionConfig getExecutionConfig() {
        return executionConfig;
    }

    @Override
    public Configuration getJobConfiguration() {
        return jobConfiguration;
    }

    public CheckpointConfig getCheckpointConfig() {
        return checkpointConfig;
    }

    void cacheHeadOperatorForNode(StreamNode node, StreamOperatorFactory<?> headOperator) {
        nodeToHeadOperatorCache.put(node, headOperator);
    }

    StreamOperatorFactory<?> getHeadOperatorForNodeFromCache(StreamNode node) {
        return nodeToHeadOperatorCache.get(node);
    }

    public CheckpointingMode getCheckpointingMode() {
        return this.checkpointConfig.getCheckpointingConsistencyMode();
    }

    /**
     * Adds the path of a JAR file required to run the job on a task manager.
     *
     * @param jar path of the JAR file required to run the job on a task manager
     */
    public void addJar(Path jar) {
        if (jar == null) {
            throw new IllegalArgumentException();
        }

        if (!userJars.contains(jar)) {
            userJars.add(jar);
        }
    }

    /**
     * Gets the list of assigned user jar paths.
     *
     * @return The list of assigned user jar paths
     */
    @Override
    public List<Path> getUserJars() {
        return userJars;
    }

    public void createJobCheckpointingSettings() {
        this.checkpointingSettings = createJobCheckpointingSettingsInternal();
    }

    private JobCheckpointingSettings createJobCheckpointingSettingsInternal() {
        CheckpointConfig cfg = getCheckpointConfig();

        long interval = cfg.getCheckpointInterval();
        if (interval < MINIMAL_CHECKPOINT_TIME) {
            interval = CheckpointCoordinatorConfiguration.DISABLED_CHECKPOINT_INTERVAL;
        }

        //  --- configure options ---

        CheckpointRetentionPolicy retentionAfterTermination;
        if (cfg.isExternalizedCheckpointsEnabled()) {
            ExternalizedCheckpointRetention cleanup = cfg.getExternalizedCheckpointRetention();
            // Sanity check
            if (cleanup == null) {
                throw new IllegalStateException(
                        "Externalized checkpoints enabled, but no cleanup mode configured.");
            }
            retentionAfterTermination =
                    cleanup.deleteOnCancellation()
                            ? CheckpointRetentionPolicy.RETAIN_ON_FAILURE
                            : CheckpointRetentionPolicy.RETAIN_ON_CANCELLATION;
        } else {
            retentionAfterTermination = CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION;
        }

        //  --- configure the master-side checkpoint hooks ---

        final ArrayList<MasterTriggerRestoreHook.Factory> hooks = new ArrayList<>();

        for (StreamNode node : getStreamNodes()) {
            if (node.getOperatorFactory() != null
                    && node.getOperatorFactory() instanceof UdfStreamOperatorFactory) {
                Function f =
                        ((UdfStreamOperatorFactory<?>) node.getOperatorFactory()).getUserFunction();

                if (f instanceof WithMasterCheckpointHook) {
                    hooks.add(
                            new FunctionMasterCheckpointHookFactory(
                                    (WithMasterCheckpointHook<?>) f));
                }
            }
        }

        // because the hooks can have user-defined code, they need to be stored as
        // eagerly serialized values
        final SerializedValue<MasterTriggerRestoreHook.Factory[]> serializedHooks;
        if (hooks.isEmpty()) {
            serializedHooks = null;
        } else {
            try {
                MasterTriggerRestoreHook.Factory[] asArray =
                        hooks.toArray(new MasterTriggerRestoreHook.Factory[0]);
                serializedHooks = new SerializedValue<>(asArray);
            } catch (IOException e) {
                throw new FlinkRuntimeException("Trigger/restore hook is not serializable", e);
            }
        }

        // because the state backend can have user-defined code, it needs to be stored as
        // eagerly serialized value
        SerializedValue<StateBackend> serializedStateBackend;
        if (this.stateBackend == null) {
            serializedStateBackend = null;
        } else {
            try {
                serializedStateBackend = new SerializedValue<>(this.stateBackend);
            } catch (IOException e) {
                throw new FlinkRuntimeException("State backend is not serializable", e);
            }
        }

        // because the checkpoint storage can have user-defined code, it needs to be stored as
        // eagerly serialized value
        SerializedValue<CheckpointStorage> serializedCheckpointStorage;
        if (this.checkpointStorage == null) {
            serializedCheckpointStorage = null;
        } else {
            try {
                serializedCheckpointStorage = new SerializedValue<>(this.checkpointStorage);
            } catch (IOException e) {
                throw new FlinkRuntimeException("Checkpoint storage is not serializable", e);
            }
        }

        //  --- done, put it all together ---

        return new JobCheckpointingSettings(
                CheckpointCoordinatorConfiguration.builder()
                        .setCheckpointInterval(interval)
                        .setCheckpointIntervalDuringBacklog(
                                cfg.getCheckpointIntervalDuringBacklog())
                        .setCheckpointTimeout(cfg.getCheckpointTimeout())
                        .setMinPauseBetweenCheckpoints(cfg.getMinPauseBetweenCheckpoints())
                        .setMaxConcurrentCheckpoints(cfg.getMaxConcurrentCheckpoints())
                        .setCheckpointRetentionPolicy(retentionAfterTermination)
                        .setExactlyOnce(getCheckpointingMode() == CheckpointingMode.EXACTLY_ONCE)
                        .setTolerableCheckpointFailureNumber(
                                cfg.getTolerableCheckpointFailureNumber())
                        .setUnalignedCheckpointsEnabled(cfg.isUnalignedCheckpointsEnabled())
                        .setCheckpointIdOfIgnoredInFlightData(
                                cfg.getCheckpointIdOfIgnoredInFlightData())
                        .setAlignedCheckpointTimeout(cfg.getAlignedCheckpointTimeout().toMillis())
                        .setEnableCheckpointsAfterTasksFinish(isEnableCheckpointsAfterTasksFinish())
                        .build(),
                serializedStateBackend,
                getJobConfiguration()
                        .getOptional(StateChangelogOptions.ENABLE_STATE_CHANGE_LOG)
                        .map(TernaryBoolean::fromBoolean)
                        .orElse(TernaryBoolean.UNDEFINED),
                serializedCheckpointStorage,
                serializedHooks,
                Optional.ofNullable(stateBackend)
                        .map(StateBackend::useManagedMemory)
                        .map(TernaryBoolean::fromBoolean)
                        .orElse(TernaryBoolean.UNDEFINED));
    }

    @Override
    public void setSavepointRestoreSettings(SavepointRestoreSettings savepointRestoreSettings) {
        this.savepointRestoreSettings = savepointRestoreSettings;
    }

    @Override
    public SerializedValue<ExecutionConfig> getSerializedExecutionConfig() {
        checkNotNull(userDefinedObjectsHolder);
        return userDefinedObjectsHolder.serializedExecutionConfig;
    }

    @Override
    public SavepointRestoreSettings getSavepointRestoreSettings() {
        return savepointRestoreSettings;
    }

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName;
    }

    public LineageGraph getLineageGraph() {
        return lineageGraph;
    }

    public void setLineageGraph(LineageGraph lineageGraph) {
        this.lineageGraph = lineageGraph;
    }

    public void setStateBackend(StateBackend backend) {
        this.stateBackend = backend;
    }

    @VisibleForTesting
    public StateBackend getStateBackend() {
        return this.stateBackend;
    }

    public void setCheckpointStorage(CheckpointStorage checkpointStorage) {
        this.checkpointStorage = checkpointStorage;
    }

    public InternalTimeServiceManager.Provider getTimerServiceProvider() {
        return timerServiceProvider;
    }

    public void setTimerServiceProvider(InternalTimeServiceManager.Provider timerServiceProvider) {
        this.timerServiceProvider = checkNotNull(timerServiceProvider);
    }

    public GlobalStreamExchangeMode getGlobalStreamExchangeMode() {
        return globalExchangeMode;
    }

    public void setGlobalStreamExchangeMode(GlobalStreamExchangeMode globalExchangeMode) {
        this.globalExchangeMode = globalExchangeMode;
    }

    public void setSlotSharingGroupResource(
            Map<String, ResourceProfile> slotSharingGroupResources) {
        this.slotSharingGroupResources.putAll(slotSharingGroupResources);
    }

    public Optional<ResourceProfile> getSlotSharingGroupResource(String groupId) {
        return Optional.ofNullable(slotSharingGroupResources.get(groupId));
    }

    public boolean hasFineGrainedResource() {
        return slotSharingGroupResources.values().stream()
                .anyMatch(resourceProfile -> !resourceProfile.equals(ResourceProfile.UNKNOWN));
    }

    /**
     * Set whether to put all vertices into the same slot sharing group by default.
     *
     * @param allVerticesInSameSlotSharingGroupByDefault indicates whether to put all vertices into
     *     the same slot sharing group by default.
     */
    public void setAllVerticesInSameSlotSharingGroupByDefault(
            boolean allVerticesInSameSlotSharingGroupByDefault) {
        this.allVerticesInSameSlotSharingGroupByDefault =
                allVerticesInSameSlotSharingGroupByDefault;
    }

    /**
     * Gets whether to put all vertices into the same slot sharing group by default.
     *
     * @return whether to put all vertices into the same slot sharing group by default.
     */
    public boolean isAllVerticesInSameSlotSharingGroupByDefault() {
        return allVerticesInSameSlotSharingGroupByDefault;
    }

    public boolean isEnableCheckpointsAfterTasksFinish() {
        return enableCheckpointsAfterTasksFinish;
    }

    public void setEnableCheckpointsAfterTasksFinish(boolean enableCheckpointsAfterTasksFinish) {
        this.enableCheckpointsAfterTasksFinish = enableCheckpointsAfterTasksFinish;
    }

    // Checkpointing

    public boolean isChainingEnabled() {
        return jobConfiguration.get(PipelineOptions.OPERATOR_CHAINING);
    }

    public boolean isChainingOfOperatorsWithDifferentMaxParallelismEnabled() {
        return jobConfiguration.get(
                PipelineOptions.OPERATOR_CHAINING_CHAIN_OPERATORS_WITH_DIFFERENT_MAX_PARALLELISM);
    }

    public boolean isIterative() {
        return !vertexIDtoLoopTimeout.isEmpty();
    }

    ///////////////////////////////////////////////////////////////////////////////////////
    ///                                                                                 ///
    ///                          添加顶点操作                                             ///
    ///                                                                                 ///
    ///////////////////////////////////////////////////////////////////////////////////////

    // 添加数据源
    public <IN, OUT> void addSource(
            Integer vertexID,
            @Nullable String slotSharingGroup,
            @Nullable String coLocationGroup,
            SourceOperatorFactory<OUT> operatorFactory,
            TypeInformation<IN> inTypeInfo,
            TypeInformation<OUT> outTypeInfo,
            String operatorName) {

        addOperator(
                vertexID,
                slotSharingGroup,
                coLocationGroup,
                operatorFactory,
                inTypeInfo,
                outTypeInfo,
                operatorName,
                SourceOperatorStreamTask.class);

        sources.add(vertexID);
    }

    public <IN, OUT> void addLegacySource(
            Integer vertexID,
            @Nullable String slotSharingGroup,
            @Nullable String coLocationGroup,
            StreamOperatorFactory<OUT> operatorFactory,
            TypeInformation<IN> inTypeInfo,
            TypeInformation<OUT> outTypeInfo,
            String operatorName) {

        addOperator(vertexID, slotSharingGroup, coLocationGroup,
                operatorFactory, inTypeInfo, outTypeInfo, operatorName);

        sources.add(vertexID);
    }

    // 添加 Sink 节点
    public <IN, OUT> void addSink(
            Integer vertexID,
            @Nullable String slotSharingGroup,
            @Nullable String coLocationGroup,
            StreamOperatorFactory<OUT> operatorFactory,
            TypeInformation<IN> inTypeInfo,
            TypeInformation<OUT> outTypeInfo,
            String operatorName) {

        addOperator(vertexID, slotSharingGroup, coLocationGroup, operatorFactory,
                inTypeInfo, outTypeInfo, operatorName);

        if (operatorFactory instanceof OutputFormatOperatorFactory) {
            setOutputFormat(vertexID, ((OutputFormatOperatorFactory) operatorFactory).getOutputFormat());
        }

        sinks.add(vertexID);
    }

    public <IN, OUT> void addOperator(Integer vertexID,
            @Nullable String slotSharingGroup, @Nullable String coLocationGroup, StreamOperatorFactory<OUT> operatorFactory,
            TypeInformation<IN> inTypeInfo, TypeInformation<OUT> outTypeInfo, String operatorName) {

        // SourceTransformation -> SourceStreamTask
        // OneInputTransformation -> OneInputStreamTask

        //  目标执行类
        Class<? extends TaskInvokable> invokableClass = operatorFactory.isStreamSource() ? SourceStreamTask.class : OneInputStreamTask.class;

        addOperator(vertexID, slotSharingGroup, coLocationGroup, operatorFactory, inTypeInfo, outTypeInfo, operatorName, invokableClass);

    }

    private <IN, OUT> void addOperator(
            Integer vertexID,                            // 顶点 ID -> TransformationId
            @Nullable String slotSharingGroup,           // Slot 共享资源组
            @Nullable String coLocationGroup,            // co-local 资源对齐标签
            StreamOperatorFactory<OUT> operatorFactory,  // 具体的算子执行工厂
            TypeInformation<IN> inTypeInfo,              // 输入数据类型
            TypeInformation<OUT> outTypeInfo,            // 输出数据类型
            String operatorName,                         // 算子执行名
            Class<? extends TaskInvokable> invokableClass) {    // 要执行的 StreamTask

        // 将当前的算子创建并添加 StreamNode
        addNode(vertexID, slotSharingGroup, coLocationGroup, invokableClass, operatorFactory, operatorName);

        // 设置 StreamNode 输入输出的序列化、反序列化器
        setSerializers(vertexID, createSerializer(inTypeInfo), null, createSerializer(outTypeInfo));

        // 配置输出输出的类型信息
        if (operatorFactory.isOutputTypeConfigurable() && outTypeInfo != null) {
            operatorFactory.setOutputType(outTypeInfo, executionConfig);
        }

        if (operatorFactory.isInputTypeConfigurable()) {
            operatorFactory.setInputType(inTypeInfo, executionConfig);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Vertex: {}", vertexID);
        }
    }

    // TwoInputTransformationTranslator
    public <IN1, IN2, OUT> void addCoOperator(
            Integer vertexID,                             // 定点ID
            String slotSharingGroup,                      // 共享资源组
            @Nullable String coLocationGroup,
            StreamOperatorFactory<OUT> taskOperatorFactory,   // 具体的算子操作实现
            TypeInformation<IN1> in1TypeInfo,                 // 上游输入类型1
            TypeInformation<IN2> in2TypeInfo,                 // 上游输入类型2
            TypeInformation<OUT> outTypeInfo,                 // 输出类型
            String operatorName) {                            // 操作名称

        Class<? extends TaskInvokable> vertexClass = TwoInputStreamTask.class;

        addNode(vertexID, slotSharingGroup, coLocationGroup, vertexClass, taskOperatorFactory, operatorName);

        TypeSerializer<OUT> outSerializer = createSerializer(outTypeInfo);

        setSerializers(vertexID,
                in1TypeInfo.createSerializer(executionConfig.getSerializerConfig()),
                in2TypeInfo.createSerializer(executionConfig.getSerializerConfig()), outSerializer);

        if (taskOperatorFactory.isOutputTypeConfigurable()) {
            // sets the output type which must be known at StreamGraph creation time
            taskOperatorFactory.setOutputType(outTypeInfo, executionConfig);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("CO-TASK: {}", vertexID);
        }
    }

    // 多输入类型算子
    public <OUT> void addMultipleInputOperator(
            Integer vertexID,
            String slotSharingGroup,
            @Nullable String coLocationGroup,
            StreamOperatorFactory<OUT> operatorFactory,
            List<TypeInformation<?>> inTypeInfos,
            TypeInformation<OUT> outTypeInfo,
            String operatorName) {

        Class<? extends TaskInvokable> vertexClass = MultipleInputStreamTask.class;

        addNode(vertexID, slotSharingGroup, coLocationGroup, vertexClass, operatorFactory, operatorName);

        setSerializers(vertexID, inTypeInfos, createSerializer(outTypeInfo));

        if (operatorFactory.isOutputTypeConfigurable()) {
            // sets the output type which must be known at StreamGraph creation time
            operatorFactory.setOutputType(outTypeInfo, executionConfig);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("CO-TASK: {}", vertexID);
        }
    }


    // 构造 StreamNode
    protected StreamNode addNode(Integer vertexID, @Nullable String slotSharingGroup, @Nullable String coLocationGroup,
            Class<? extends TaskInvokable> vertexClass, @Nullable StreamOperatorFactory<?> operatorFactory, String operatorName) {

        if (streamNodes.containsKey(vertexID)) {
            throw new RuntimeException("Duplicate vertexID " + vertexID);
        }

        StreamNode vertex = new StreamNode(vertexID, slotSharingGroup, coLocationGroup, operatorFactory, operatorName, vertexClass);

        streamNodes.put(vertexID, vertex);
        isEmpty = false;

        return vertex;
    }

    /**
     * 添加一个新的虚拟节点，用于将下游顶点仅连接到具有所选侧输出 {@link OutputTag} 的输出。
     *
     * @param originalId 应该连接到的节点的ID。
     * @param virtualId 虚拟节点的ID。
     * @param outputTag 所选的侧输出 {@code OutputTag}。
     */
    public void addVirtualSideOutputNode(
            Integer originalId, Integer virtualId, OutputTag outputTag) {

        if (virtualSideOutputNodes.containsKey(virtualId)) {
            throw new IllegalStateException("Already has virtual output node with id " + virtualId);
        }

        // verify that we don't already have a virtual node for the given originalId/outputTag
        // combination with a different TypeInformation. This would indicate that someone is trying
        // to read a side output from an operation with a different type for the same side output
        // id.

        for (Tuple2<Integer, OutputTag> tag : virtualSideOutputNodes.values()) {
            if (!tag.f0.equals(originalId)) {
                // different source operator
                continue;
            }

            if (tag.f1.getId().equals(outputTag.getId())
                    && !tag.f1.getTypeInfo().equals(outputTag.getTypeInfo())) {
                throw new IllegalArgumentException(
                        "Trying to add a side output for the same "
                                + "side-output id with a different type. This is not allowed. Side-output ID: "
                                + tag.f1.getId());
            }
        }

        virtualSideOutputNodes.put(virtualId, new Tuple2<>(originalId, outputTag));
    }

    /**
     * 添加一个新的虚拟节点，用于将下游顶点连接到具有特定分区的输入。
     *
     * <p>当添加从虚拟节点到下游节点的边时，连接将建立到原始节点， 但使用这里给定的分区方式。
     *
     * @param originalId 应该连接到的节点的ID。
     * @param virtualId 虚拟节点的ID。
     * @param partitioner 分区器
     */
    public void addVirtualPartitionNode(
            Integer originalId,     // 原始的上游节点
            Integer virtualId,      // 改虚拟分区操作的节点ID
            StreamPartitioner<?> partitioner,   // 分区标识
            StreamExchangeMode exchangeMode) {   // 数据交换模式

        if (virtualPartitionNodes.containsKey(virtualId)) {
            throw new IllegalStateException("Already has virtual partition node with id " + virtualId);
        }

        virtualPartitionNodes.put(virtualId, new Tuple3<>(originalId, partitioner, exchangeMode));
    }

    /** Determines the slot sharing group of an operation across virtual nodes. */
    public String getSlotSharingGroup(Integer id) {
        if (virtualSideOutputNodes.containsKey(id)) {
            Integer mappedId = virtualSideOutputNodes.get(id).f0;
            return getSlotSharingGroup(mappedId);
        } else if (virtualPartitionNodes.containsKey(id)) {
            Integer mappedId = virtualPartitionNodes.get(id).f0;
            return getSlotSharingGroup(mappedId);
        } else {
            StreamNode node = getStreamNode(id);
            return node.getSlotSharingGroup();
        }
    }

    ///////////////////////////////////////////////////////////////////////////////////////
    ///                                                                                 ///
    ///                            添加边操作                                             ///
    ///                                                                                 ///
    ///////////////////////////////////////////////////////////////////////////////////////

    //  添加一个边(上游定点ID, 下游定点ID)
    public void addEdge(Integer upStreamVertexID, Integer downStreamVertexID, int typeNumber) {
        addEdge(upStreamVertexID, downStreamVertexID, typeNumber, null);
    }

    public void addEdge(Integer upStreamVertexID, Integer downStreamVertexID, int typeNumber, IntermediateDataSetID intermediateDataSetId) {

        addEdgeInternal(upStreamVertexID, downStreamVertexID, typeNumber, null,
                new ArrayList<String>(), null, null, intermediateDataSetId);
    }

    // 添加一个边类型
    private void addEdgeInternal(
            Integer upStreamVertexID,       // 上游节点
            Integer downStreamVertexID,     // 下游节点
            int typeNumber,                 // 类型编码
            StreamPartitioner<?> partitioner,  // 数据分区信息
            List<String> outputNames,          // 输出名称
            OutputTag outputTag,               // 输出标识
            StreamExchangeMode exchangeMode,    // 数据Exchange 模式
            IntermediateDataSetID intermediateDataSetId) {


        if (virtualSideOutputNodes.containsKey(upStreamVertexID)) {          // 如果上游来自侧输出流
            int virtualId = upStreamVertexID;
            upStreamVertexID = virtualSideOutputNodes.get(virtualId).f0;     // 获取到真实节点

            if (outputTag == null) {
                outputTag = virtualSideOutputNodes.get(virtualId).f1;    // 获取侧输出流的标识
            }

            // 添加真实边
            addEdgeInternal(upStreamVertexID, downStreamVertexID, typeNumber, partitioner, null, outputTag, exchangeMode, intermediateDataSetId);

        } else if (virtualPartitionNodes.containsKey(upStreamVertexID)) {   //  上游是分区节点
            int virtualId = upStreamVertexID;

            upStreamVertexID = virtualPartitionNodes.get(virtualId).f0;   // 真实的上游算子

            // 分区器
            if (partitioner == null) {
                partitioner = virtualPartitionNodes.get(virtualId).f1;
            }
            // 数据交换模式
            exchangeMode = virtualPartitionNodes.get(virtualId).f2;

            // 加入真实的边
            addEdgeInternal(upStreamVertexID, downStreamVertexID, typeNumber, partitioner, outputNames, outputTag, exchangeMode, intermediateDataSetId);
        } else {
            createActualEdge(upStreamVertexID, downStreamVertexID, typeNumber, partitioner, outputTag, exchangeMode, intermediateDataSetId);
        }
    }

    // 创建边操作
    private void createActualEdge(Integer upStreamVertexID,          // 上游节点 ID
                                  Integer downStreamVertexID,        // 下游节点 ID
                                  int typeNumber,                    // 边类型
                                  StreamPartitioner<?> partitioner,  // 上游数据分区信息
                                  OutputTag outputTag,               // 侧输出流标签
                                  StreamExchangeMode exchangeMode,   // 数据交换模式 -- map/filter之类的为null
                                  IntermediateDataSetID intermediateDataSetId) {  // 数据交换模式 -- map/filter之类的为null


        StreamNode upstreamNode = getStreamNode(upStreamVertexID);           // 上游的 StreamNode
        StreamNode downstreamNode = getStreamNode(downStreamVertexID);       // 下游的 StreamNode

        // map/filter ... 不需要shuffle 算子
        if (partitioner == null && upstreamNode.getParallelism() == downstreamNode.getParallelism()) {
            partitioner = dynamic ? new ForwardForUnspecifiedPartitioner<>() : new ForwardPartitioner<>();
        }

        // rebalace 算子
        else if (partitioner == null) {
            partitioner = new RebalancePartitioner<Object>();
        }

        if (partitioner instanceof ForwardPartitioner) {
            if (upstreamNode.getParallelism() != downstreamNode.getParallelism()) {   // 上下游分区不相同
                if (partitioner instanceof ForwardForConsecutiveHashPartitioner) {
                    partitioner = ((ForwardForConsecutiveHashPartitioner<?>) partitioner).getHashPartitioner();
                } else {
                    throw new UnsupportedOperationException(
                            "Forward partitioning does not allow change of parallelism. Upstream operation: "
                                    + upstreamNode + " parallelism: " + upstreamNode.getParallelism()
                                    + ", downstream operation: " + downstreamNode
                                    + " parallelism: " + downstreamNode.getParallelism()
                                    + " You must use another partitioning strategy, such as broadcast, rebalance, shuffle or global.");
                }
            }
        }

        if (exchangeMode == null) {
            exchangeMode = StreamExchangeMode.UNDEFINED;
        }

        /**
         * 只需确保连接相同节点的 {@link StreamEdge}（例如由于 {@link DataStream} 的自联合产生的）是不同且唯一的。
         * 否则在 {@link StreamTask} 上将 {@link RecordWriter} 分配给正确的{@link StreamEdge} 会很困难。
         */
        int uniqueId = getStreamEdges(upstreamNode.getId(), downstreamNode.getId()).size();

        // 创建一个边结构
        StreamEdge edge = new StreamEdge(upstreamNode, downstreamNode, typeNumber, partitioner, outputTag,
                        exchangeMode, uniqueId, intermediateDataSetId);

        // 将边加入到上下游节点中
        getStreamNode(edge.getSourceId()).addOutEdge(edge);
        getStreamNode(edge.getTargetId()).addInEdge(edge);
    }

    public void setParallelism(Integer vertexID, int parallelism) {
        if (getStreamNode(vertexID) != null) {
            getStreamNode(vertexID).setParallelism(parallelism);
        }
    }

    @Override
    public boolean isDynamic() {
        return dynamic;
    }

    @Override
    public JobCheckpointingSettings getCheckpointingSettings() {
        if (checkpointingSettings == null) {
            createJobCheckpointingSettings();
        }

        return checkpointingSettings;
    }

    @Override
    public boolean isEmpty() {
        return streamNodes == null ? isEmpty : streamNodes.isEmpty();
    }

    public void setParallelism(Integer vertexId, int parallelism, boolean parallelismConfigured) {
        if (getStreamNode(vertexId) != null) {
            getStreamNode(vertexId).setParallelism(parallelism, parallelismConfigured);
        }
    }

    public void setDynamic(boolean dynamic) {
        this.dynamic = dynamic;
    }

    public void setMaxParallelism(int vertexID, int maxParallelism) {
        if (getStreamNode(vertexID) != null) {
            getStreamNode(vertexID).setMaxParallelism(maxParallelism);
        }
    }

    public void setResources(int vertexID, ResourceSpec minResources, ResourceSpec preferredResources) {

        if (getStreamNode(vertexID) != null) {
            getStreamNode(vertexID).setResources(minResources, preferredResources);
            streamNodeMinResources.put(vertexID, minResources);
        }
    }

    public void setManagedMemoryUseCaseWeights(
            int vertexID,
            Map<ManagedMemoryUseCase, Integer> operatorScopeUseCaseWeights,
            Set<ManagedMemoryUseCase> slotScopeUseCases) {
        if (getStreamNode(vertexID) != null) {
            getStreamNode(vertexID).setManagedMemoryUseCaseWeights(operatorScopeUseCaseWeights, slotScopeUseCases);
        }
    }

    public void setOneInputStateKey(
            Integer vertexID, KeySelector<?, ?> keySelector, TypeSerializer<?> keySerializer) {
        StreamNode node = getStreamNode(vertexID);
        node.setStatePartitioners(keySelector);
        node.setStateKeySerializer(keySerializer);
    }

    public void setTwoInputStateKey(
            Integer vertexID,
            KeySelector<?, ?> keySelector1,
            KeySelector<?, ?> keySelector2,
            TypeSerializer<?> keySerializer) {
        StreamNode node = getStreamNode(vertexID);
        node.setStatePartitioners(keySelector1, keySelector2);
        node.setStateKeySerializer(keySerializer);
    }

    public void setMultipleInputStateKey(
            Integer vertexID,
            List<KeySelector<?, ?>> keySelectors,
            TypeSerializer<?> keySerializer) {
        StreamNode node = getStreamNode(vertexID);
        node.setStatePartitioners(keySelectors.stream().toArray(KeySelector[]::new));
        node.setStateKeySerializer(keySerializer);
    }

    public void setBufferTimeout(Integer vertexID, long bufferTimeout) {
        if (getStreamNode(vertexID) != null) {
            getStreamNode(vertexID).setBufferTimeout(bufferTimeout);
        }
    }

    public void setSerializers(Integer vertexID, TypeSerializer<?> in1, TypeSerializer<?> in2, TypeSerializer<?> out) {
        StreamNode vertex = getStreamNode(vertexID);
        vertex.setSerializersIn(in1, in2);
        vertex.setSerializerOut(out);
    }

    private <OUT> void setSerializers(Integer vertexID, List<TypeInformation<?>> inTypeInfos, TypeSerializer<OUT> out) {

        StreamNode vertex = getStreamNode(vertexID);

        vertex.setSerializersIn(
                inTypeInfos.stream()
                        .map(
                                typeInfo ->
                                        typeInfo.createSerializer(
                                                executionConfig.getSerializerConfig()))
                        .toArray(TypeSerializer[]::new));
        vertex.setSerializerOut(out);
    }

    public void setInputFormat(Integer vertexID, InputFormat<?, ?> inputFormat) {
        getStreamNode(vertexID).setInputFormat(inputFormat);
    }

    public void setOutputFormat(Integer vertexID, OutputFormat<?> outputFormat) {
        getStreamNode(vertexID).setOutputFormat(outputFormat);
    }

    public void setTransformationUID(Integer nodeId, String transformationId) {
        StreamNode node = streamNodes.get(nodeId);
        if (node != null) {
            node.setTransformationUID(transformationId);
        }
    }

    public void setAdditionalMetricVariables(
            Integer nodeId, Map<String, String> additionalMetricVariables) {
        StreamNode node = streamNodes.get(nodeId);
        if (node != null) {
            node.setAdditionalMetricVariables(additionalMetricVariables);
        }
    }

    void setTransformationUserHash(Integer nodeId, String nodeHash) {
        StreamNode node = streamNodes.get(nodeId);
        if (node != null) {
            node.setUserHash(nodeHash);
        }
    }

    public StreamNode getStreamNode(Integer vertexID) {
        return streamNodes.get(vertexID);
    }

    protected Collection<? extends Integer> getVertexIDs() {
        return streamNodes.keySet();
    }

    @VisibleForTesting
    public List<StreamEdge> getStreamEdges(int sourceId) {
        return getStreamNode(sourceId).getOutEdges();
    }

    public List<StreamEdge> getStreamEdges(int sourceId, int targetId) {
        List<StreamEdge> result = new ArrayList<>();
        for (StreamEdge edge : getStreamNode(sourceId).getOutEdges()) {
            if (edge.getTargetId() == targetId) {
                result.add(edge);
            }
        }
        return result;
    }

    @VisibleForTesting
    @Deprecated
    public List<StreamEdge> getStreamEdgesOrThrow(int sourceId, int targetId) {
        List<StreamEdge> result = getStreamEdges(sourceId, targetId);
        if (result.isEmpty()) {
            throw new RuntimeException(
                    "No such edge in stream graph: " + sourceId + " -> " + targetId);
        }
        return result;
    }

    public Collection<Integer> getSourceIDs() {
        return sources;
    }

    public Collection<Integer> getSinkIDs() {
        return sinks;
    }

    public Collection<StreamNode> getStreamNodes() {
        return streamNodes.values();
    }

    public String getBrokerID(Integer vertexID) {
        return vertexIDtoBrokerID.get(vertexID);
    }

    public long getLoopTimeout(Integer vertexID) {
        return vertexIDtoLoopTimeout.get(vertexID);
    }

    public StreamNode getSourceVertex(StreamEdge edge) {
        return streamNodes.get(edge.getSourceId());
    }

    public StreamNode getTargetVertex(StreamEdge edge) {
        return streamNodes.get(edge.getTargetId());
    }

    /** Gets the assembled {@link JobGraph} with a random {@link JobID}. */
    @VisibleForTesting
    public JobGraph getJobGraph() {
        return getJobGraph(Thread.currentThread().getContextClassLoader(), jobId);
    }

    public JobGraph getJobGraph(ClassLoader userClassLoader) {
        return getJobGraph(userClassLoader, jobId);
    }

    /** Gets the assembled {@link JobGraph} with a specified {@link JobID}. */
    public JobGraph getJobGraph(ClassLoader userClassLoader, @Nullable JobID jobID) {
        return StreamingJobGraphGenerator.createJobGraph(userClassLoader, this, jobID);
    }

    public String getStreamingPlanAsJSON() {
        try {
            return new JSONGenerator(this).getJSON();
        } catch (Exception e) {
            throw new RuntimeException("JSON plan creation failed", e);
        }
    }

    private <T> TypeSerializer<T> createSerializer(TypeInformation<T> typeInfo) {
        return typeInfo != null && !(typeInfo instanceof MissingTypeInfo)
                ? typeInfo.createSerializer(executionConfig.getSerializerConfig())
                : null;
    }

    public void setJobType(JobType jobType) {
        this.jobType = jobType;
        if (jobType == JobType.STREAMING) {
            jobConfiguration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
        } else if (jobType == JobType.BATCH) {
            jobConfiguration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        } else {
            throw new IllegalArgumentException("Unsupported job type: " + jobType);
        }
    }

    @Override
    public String getName() {
        return jobName;
    }

    @Override
    public JobType getJobType() {
        return jobType;
    }

    public boolean isAutoParallelismEnabled() {
        return autoParallelismEnabled;
    }

    public void setAutoParallelismEnabled(boolean autoParallelismEnabled) {
        this.autoParallelismEnabled = autoParallelismEnabled;
    }

    public PipelineOptions.VertexDescriptionMode getVertexDescriptionMode() {
        return descriptionMode;
    }

    public void setVertexDescriptionMode(PipelineOptions.VertexDescriptionMode mode) {
        this.descriptionMode = mode;
    }

    public void setVertexNameIncludeIndexPrefix(boolean includePrefix) {
        this.vertexNameIncludeIndexPrefix = includePrefix;
    }

    public boolean isVertexNameIncludeIndexPrefix() {
        return this.vertexNameIncludeIndexPrefix;
    }

    /** Registers the JobStatusHook. */
    public void registerJobStatusHook(JobStatusHook hook) {
        checkNotNull(hook, "Registering a null JobStatusHook is not allowed. ");
        if (!jobStatusHooks.contains(hook)) {
            this.jobStatusHooks.add(hook);
        }
    }

    public List<JobStatusHook> getJobStatusHooks() {
        return this.jobStatusHooks;
    }

    public void setSupportsConcurrentExecutionAttempts(
            Integer vertexId, boolean supportsConcurrentExecutionAttempts) {
        final StreamNode streamNode = getStreamNode(vertexId);
        if (streamNode != null) {
            streamNode.setSupportsConcurrentExecutionAttempts(supportsConcurrentExecutionAttempts);
        }
    }

    public void setAttribute(Integer vertexId, Attribute attribute) {
        if (getStreamNode(vertexId) != null) {
            getStreamNode(vertexId).setAttribute(attribute);
        }
    }

    public void setJobId(JobID jobId) {
        this.jobId = jobId;
    }

    @Override
    public JobID getJobID() {
        return jobId;
    }

    /**
     * Sets the classpath required to run the job on a task manager.
     *
     * @param paths paths of the directories/JAR files required to run the job on a task manager
     */
    public void setClasspath(List<URL> paths) {
        classpath = paths;
    }

    public List<URL> getClasspath() {
        return classpath;
    }

    /**
     * Adds the given jar files to the {@link JobGraph} via {@link JobGraph#addJar}.
     *
     * @param jarFilesToAttach a list of the {@link URL URLs} of the jar files to attach to the
     *     jobgraph.
     * @throws RuntimeException if a jar URL is not valid.
     */
    public void addJars(final List<URL> jarFilesToAttach) {
        for (URL jar : jarFilesToAttach) {
            try {
                addJar(new Path(jar.toURI()));
            } catch (URISyntaxException e) {
                throw new RuntimeException("URL is invalid. This should not happen.", e);
            }
        }
    }

    /**
     * Returns a list of BLOB keys referring to the JAR files required to run this job.
     *
     * @return list of BLOB keys referring to the JAR files required to run this job
     */
    @Override
    public List<PermanentBlobKey> getUserJarBlobKeys() {
        return this.userJarBlobKeys;
    }

    @Override
    public List<URL> getClasspaths() {
        return classpath;
    }

    public void addUserArtifact(String name, DistributedCache.DistributedCacheEntry file) {
        if (file == null) {
            throw new IllegalArgumentException();
        }

        userArtifacts.putIfAbsent(name, file);
    }

    @Override
    public Map<String, DistributedCache.DistributedCacheEntry> getUserArtifacts() {
        return userArtifacts;
    }

    @Override
    public void addUserJarBlobKey(PermanentBlobKey key) {
        if (key == null) {
            throw new IllegalArgumentException();
        }

        if (!userJarBlobKeys.contains(key)) {
            userJarBlobKeys.add(key);
        }
    }

    @Override
    public void setUserArtifactBlobKey(String entryName, PermanentBlobKey blobKey)
            throws IOException {
        byte[] serializedBlobKey;
        serializedBlobKey = InstantiationUtil.serializeObject(blobKey);

        userArtifacts.computeIfPresent(
                entryName,
                (key, originalEntry) ->
                        new DistributedCache.DistributedCacheEntry(
                                originalEntry.filePath,
                                originalEntry.isExecutable,
                                serializedBlobKey,
                                originalEntry.isZipped));
    }

    @Override
    public void writeUserArtifactEntriesToConfiguration() {
        for (Map.Entry<String, DistributedCache.DistributedCacheEntry> userArtifact :
                userArtifacts.entrySet()) {
            DistributedCache.writeFileInfoToConfig(
                    userArtifact.getKey(), userArtifact.getValue(), jobConfiguration);
        }
    }

    @Override
    public int getMaximumParallelism() {
        int maxParallelism = -1;
        for (StreamNode node : streamNodes.values()) {
            maxParallelism = Math.max(node.getParallelism(), maxParallelism);
        }
        return maxParallelism;
    }

    public void setInitialClientHeartbeatTimeout(long initialClientHeartbeatTimeout) {
        this.initialClientHeartbeatTimeout = initialClientHeartbeatTimeout;
    }

    @Override
    public long getInitialClientHeartbeatTimeout() {
        return initialClientHeartbeatTimeout;
    }

    @Override
    public boolean isPartialResourceConfigured() {
        boolean hasVerticesWithUnknownResource = false;
        boolean hasVerticesWithConfiguredResource = false;

        for (ResourceSpec minResource : streamNodeMinResources.values()) {
            if (minResource == ResourceSpec.UNKNOWN) {
                hasVerticesWithUnknownResource = true;
            } else {
                hasVerticesWithConfiguredResource = true;
            }

            if (hasVerticesWithUnknownResource && hasVerticesWithConfiguredResource) {
                return true;
            }
        }

        return false;
    }

    public void serializeUserDefinedInstances() throws IOException {
        final ExecutorService serializationExecutor =
                Executors.newFixedThreadPool(
                        Math.max(
                                1,
                                Math.min(
                                        Hardware.getNumberCPUCores(),
                                        getExecutionConfig().getParallelism())),
                        new ExecutorThreadFactory("flink-operator-serialization-io"));
        try {
            this.userDefinedObjectsHolder =
                    new UserDefinedObjectsHolder(
                            streamNodes,
                            virtualSideOutputNodes,
                            virtualPartitionNodes,
                            executionConfig,
                            serializationExecutor);
        } finally {
            serializationExecutor.shutdown();
        }
    }

    public void deserializeUserDefinedInstances(
            ClassLoader userClassLoader, Executor serializationExecutor) throws Exception {
        this.userDefinedObjectsHolder.deserialize(userClassLoader, serializationExecutor);
    }

    // --------------------------------------------------------------------------------------------
    //  Topological Graph Access
    // --------------------------------------------------------------------------------------------

    public List<StreamNode> getStreamNodesSortedTopologicallyFromSources()
            throws InvalidProgramException {
        // early out on empty lists
        if (this.streamNodes.isEmpty()) {
            return Collections.emptyList();
        }

        List<StreamNode> sorted = new ArrayList<>(streamNodes.size());
        Set<StreamNode> remaining = new LinkedHashSet<>(streamNodes.values());

        // start by source nodes
        for (Integer sourceNodeId : sources) {
            StreamNode streamNode = getStreamNode(sourceNodeId);
            sorted.add(streamNode);
            remaining.remove(streamNode);
        }

        int startNodePos = 0;

        // traverse from the nodes that were added until we found all elements
        while (!remaining.isEmpty()) {

            // first check if we have more candidates to start traversing from. if not, then the
            // graph is cyclic, which is not permitted
            if (startNodePos >= sorted.size()) {
                throw new InvalidProgramException("The stream graph is cyclic.");
            }

            StreamNode current = sorted.get(startNodePos++);
            addNodesThatHaveNoNewPredecessors(current, sorted, remaining);
        }

        return sorted;
    }

    private void addNodesThatHaveNoNewPredecessors(
            StreamNode start, List<StreamNode> target, Set<StreamNode> remaining) {

        // forward traverse over all stream nodes
        for (StreamEdge outEdge : start.getOutEdges()) {
            StreamNode v = getStreamNode(outEdge.getTargetId());
            if (!remaining.contains(v)) {
                continue;
            }

            boolean hasNewPredecessors = false;

            for (StreamEdge e : v.getInEdges()) {
                // skip the edge through which we came
                if (e == outEdge) {
                    continue;
                }

                StreamNode source = getStreamNode(e.getSourceId());
                if (remaining.contains(source)) {
                    hasNewPredecessors = true;
                    break;
                }
            }

            if (!hasNewPredecessors) {
                target.add(v);
                remaining.remove(v);
                addNodesThatHaveNoNewPredecessors(v, target, remaining);
            }
        }
    }

    public void serializeAndSaveWatermarkDeclarations() {
        Set<AbstractInternalWatermarkDeclaration<?>> watermarkDeclarations =
                getInternalWatermarkDeclarationsFromStreamGraph(this);
        if (!watermarkDeclarations.isEmpty()) {
            try {
                this.serializedWatermarkDeclarations =
                        InstantiationUtil.serializeObject(watermarkDeclarations);
            } catch (IOException e) {
                throw new StreamTaskException("Could not serialize watermark declarations.", e);
            }
        }
    }

    /** Get serialized watermark declarations, note that it may be null. */
    public byte[] getSerializedWatermarkDeclarations() {
        return serializedWatermarkDeclarations;
    }

    @Override
    public String toString() {
        return "StreamGraph(jobId: " + jobId + ")";
    }

    /**
     * A static inner class designed to hold user-defined objects for serialization and
     * deserialization in the stream graph.
     */
    private class UserDefinedObjectsHolder implements Serializable {

        private static final long serialVersionUID = 1L;

        private final SerializedValue<
                        Map<Integer, Tuple3<Integer, StreamPartitioner<?>, StreamExchangeMode>>>
                serializedVirtualPartitionNodes;

        private final SerializedValue<ExecutionConfig> serializedExecutionConfig;

        private SerializedValue<Map<Integer, StreamNode>> serializedStreamNodes;

        /**
         * This collection stores operator factories serialized separately from the {@link
         * StreamGraph}. This separation allows for the parallel serialization of operator
         * factories, improving the overall performance of the serialization process.
         *
         * <p>Each tuple in this collection consists of an integer key that identifies the stream
         * node, and a value that wraps the serialized representation of the associated {@link
         * StreamOperatorFactory} instance.
         */
        private Collection<Tuple2<Integer, SerializedValue<StreamOperatorFactory<?>>>>
                streamNodeToSerializedOperatorFactories;

        private final SerializedValue<Map<Integer, Tuple2<Integer, OutputTag>>>
                serializedVirtualSideOutputNodes;

        public UserDefinedObjectsHolder(
                Map<Integer, StreamNode> streamNodes,
                Map<Integer, Tuple2<Integer, OutputTag>> virtualSideOutputNodes,
                Map<Integer, Tuple3<Integer, StreamPartitioner<?>, StreamExchangeMode>>
                        virtualPartitionNodes,
                ExecutionConfig executionConfig,
                Executor serializationExecutor)
                throws IOException {
            serializeStreamNodes(streamNodes, serializationExecutor);

            this.serializedVirtualSideOutputNodes = new SerializedValue<>(virtualSideOutputNodes);
            this.serializedVirtualPartitionNodes = new SerializedValue<>(virtualPartitionNodes);
            this.serializedExecutionConfig = new SerializedValue<>(executionConfig);
        }

        private void serializeStreamNodes(
                Map<Integer, StreamNode> toBeSerializedStreamNodes,
                Executor serializationExecutor) {
            try {
                this.streamNodeToSerializedOperatorFactories =
                        serializeOperatorFactories(
                                toBeSerializedStreamNodes.values(), serializationExecutor);
                this.serializedStreamNodes = new SerializedValue<>(toBeSerializedStreamNodes);
            } catch (Exception e) {
                throw new RuntimeException("Could not serialize stream nodes", e);
            }
        }

        private Collection<Tuple2<Integer, SerializedValue<StreamOperatorFactory<?>>>>
                serializeOperatorFactories(
                        Collection<StreamNode> streamNodes, Executor serializationExecutor)
                        throws Exception {
            List<CompletableFuture<Tuple2<Integer, SerializedValue<StreamOperatorFactory<?>>>>>
                    futures =
                            streamNodes.stream()
                                    .filter(node -> node.getOperatorFactory() != null)
                                    .map(
                                            node ->
                                                    serializeOperatorFactoriesAsync(
                                                            serializationExecutor, node))
                                    .collect(Collectors.toList());
            return FutureUtils.combineAll(futures).get();
        }

        private CompletableFuture<Tuple2<Integer, SerializedValue<StreamOperatorFactory<?>>>>
                serializeOperatorFactoriesAsync(Executor serializationExecutor, StreamNode node) {
            return CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            return Tuple2.of(
                                    node.getId(), new SerializedValue<>(node.getOperatorFactory()));
                        } catch (Throwable throwable) {
                            throw new RuntimeException(
                                    String.format("Could not serialize stream node %s", node),
                                    throwable);
                        }
                    },
                    serializationExecutor);
        }

        private void deserialize(ClassLoader userClassLoader, Executor serializationExecutor)
                throws Exception {
            Collection<Tuple2<Integer, StreamOperatorFactory<?>>> streamNodeToOperatorFactories =
                    deserializeOperators(userClassLoader, serializationExecutor);

            virtualSideOutputNodes =
                    serializedVirtualSideOutputNodes.deserializeValue(userClassLoader);
            virtualPartitionNodes =
                    serializedVirtualPartitionNodes.deserializeValue(userClassLoader);
            executionConfig = serializedExecutionConfig.deserializeValue(userClassLoader);
            streamNodes = serializedStreamNodes.deserializeValue(userClassLoader);
            streamNodeToOperatorFactories.forEach(
                    tuple2 -> getStreamNode(tuple2.f0).setOperatorFactory(tuple2.f1));
        }

        private Collection<Tuple2<Integer, StreamOperatorFactory<?>>> deserializeOperators(
                ClassLoader userClassLoader, Executor serializationExecutor) throws Exception {
            List<CompletableFuture<Tuple2<Integer, StreamOperatorFactory<?>>>> futures =
                    streamNodeToSerializedOperatorFactories.stream()
                            .map(
                                    tuple2 ->
                                            deserializeOperatorFactoriesAsync(
                                                    userClassLoader, serializationExecutor, tuple2))
                            .collect(Collectors.toList());
            return FutureUtils.combineAll(futures).get();
        }

        private CompletableFuture<Tuple2<Integer, StreamOperatorFactory<?>>>
                deserializeOperatorFactoriesAsync(
                        ClassLoader userClassLoader,
                        Executor serializationExecutor,
                        Tuple2<Integer, SerializedValue<StreamOperatorFactory<?>>> tuple2) {
            return CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            StreamOperatorFactory<?> streamOperatorFactory =
                                    tuple2.f1.deserializeValue(userClassLoader);
                            return Tuple2.of(tuple2.f0, streamOperatorFactory);
                        } catch (Throwable throwable) {
                            throw new RuntimeException(
                                    String.format(
                                            "Could not deserialize stream node %s", tuple2.f0),
                                    throwable);
                        }
                    },
                    serializationExecutor);
        }
    }
}
