/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.api.operators;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.PrioritizedOperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.StateObjectCollection;
import org.apache.flink.runtime.checkpoint.SubTaskInitializationMetricsBuilder;
import org.apache.flink.runtime.checkpoint.filemerging.FileMergingSnapshotManager;
import org.apache.flink.runtime.checkpoint.filemerging.SubtaskFileMergingManagerRestoreOperation;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.state.AsyncKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.DefaultOperatorStateBackend;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider;
import org.apache.flink.runtime.state.KeyGroupsStateHandle;
import org.apache.flink.runtime.state.KeyedStateBackendParametersImpl;
import org.apache.flink.runtime.state.KeyedStateCheckpointOutputStream;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.OperatorStateBackendParametersImpl;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.StateObject;
import org.apache.flink.runtime.state.StatePartitionStreamProvider;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.state.TaskStateManager;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.runtime.state.v2.adaptor.AsyncKeyedStateBackendAdaptor;
import org.apache.flink.runtime.util.OperatorSubtaskDescriptionText;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.StreamTaskCancellationContext;
import org.apache.flink.util.CloseableIterable;
import org.apache.flink.util.Disposable;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.clock.SystemClock;

import org.apache.commons.io.IOUtils;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.apache.flink.runtime.state.StateBackendLoader.loadStateBackendFromKeyedStateHandles;
import static org.apache.flink.runtime.state.StateUtil.unexpectedStateHandleException;

/**
 * This class is the main implementation of a {@link StreamTaskStateInitializer}. This class obtains
 * the state to create {@link StreamOperatorStateContext} objects for stream operators from the
 * {@link TaskStateManager} of the task that runs the stream task and hence the operator.
 *
 * <p>This implementation operates on top a {@link TaskStateManager}, from which it receives
 * everything required to restore state in the backends from checkpoints or savepoints.
 *
 * ## Checkpoint 远程存储布局
 *
 * ### 一、目录结构
 *
 * hdfs://namenode/flink-checkpoints/
 * └── {jobId}/                                    ← Job 级别目录
 *     ├── shared/                                 ← 跨 checkpoint 共享的文件（RocksDB 增量用）
 *     │   └── {backendUUID}/
 *     │       ├── {sstFile1}.sst                  ← 不变的 SST 文件（多个 checkpoint 引用）
 *     │       └── {sstFile2}.sst
 *     ├── taskowned/                              ← TM 自己管理的文件（不由 JM 清理）
 *     └── chk-{checkpointId}/                    ← 每次 checkpoint 独占目录
 *         ├── _metadata                           ← checkpoint 元数据（最重要的文件）
 *         ├── {operatorId}_{subtaskIndex}_0       ← 算子状态文件（Heap backend）
 *         └── {operatorId}_{subtaskIndex}_1       ← 另一个算子的状态文件
 * ### 二、_metadata 文件内容
 *
 * _metadata 是整个 checkpoint 的"目录"，记录了所有算子的状态句柄位置：
 *
 * _metadata
 * ├── CheckpointMetadata
 * │   ├── checkpointId
 * │   ├── masterStates（JobManager 级别的状态，如 Kafka offset coordinator）
 * │   └── operatorStates[]
 * │       └── OperatorState（每个 JobVertex 一个）
 * │           ├── operatorID
 * │           └── subtaskStates[]（每个并行实例一个）
 * │               └── OperatorSubtaskState
 * │                   ├── managedKeyedState    ← KeyedStateHandle（指向状态文件）
 * │                   ├── rawKeyedState        ← 自定义 raw keyed state
 * │                   ├── managedOperatorState ← OperatorStateHandle
 * │                   └── rawOperatorState     ← 自定义 raw operator state
 *
 * ### 三、Heap Backend 的状态文件格式
 *
 * 每个算子实例的 keyed state 写入一个文件，文件内部按 key group 分段：
 *
 * {operatorId}_{subtaskIndex}_0 文件内容:
 * ┌───────────────────────────────────────────────────────┐
 * │ Header: KeyedBackendSerializationProxy                │
 * │   ├── key serializer（key 的序列化器）                  │
 * │   ├── isCompressed（是否压缩）                          │
 * │   └── stateMetaInfoSnapshots[]（所有状态的元信息）       │
 * │       ├── state[0]: name="count", type=VALUE, ...     │
 * │       └── state[1]: name="items", type=LIST, ...      │
 * ├───────────────────────────────────────────────────────┤
 * │ KeyGroup[0] 数据段  ← offset 记录在 KeyGroupsStateHandle│
 * │   ├── keyGroupId = 0                                  │
 * │   ├── stateId=0 (count state)                         │
 * │   │   ├── (key="user_001", namespace=VOID) → 42       │
 * │   │   └── (key="user_002", namespace=VOID) → 18       │
 * │   └── stateId=1 (items state)                         │
 * │       └── (key="user_001", namespace=VOID) → [a,b,c]  │
 * ├───────────────────────────────────────────────────────┤
 * │ KeyGroup[1] 数据段                                     │
 * │   ├── keyGroupId = 1                                  │
 * │   └── ...                                             │
 * ├───────────────────────────────────────────────────────┤
 * │ ...                                                   │
 *
 * ### 四、RocksDB 增量 Checkpoint 的存储布局
 *
 * RocksDB 利用 LSM 树的不变性，只上传新增的 SST 文件：
 *
 * hdfs://namenode/flink-checkpoints/{jobId}/
 * ├── shared/
 * │   └── {backendUUID}/
 * │       ├── 000010.sst   ← chk-1 新增，chk-2、chk-3 继续引用
 * │       ├── 000011.sst   ← chk-1 新增
 * │       ├── 000015.sst   ← chk-2 新增，chk-3 继续引用
 * │       └── 000020.sst   ← chk-3 新增
 * ├── chk-1/
 * │   ├── _metadata
 * │   └── {subtask}_0/
 * │       ├── MANIFEST-000001  ← private state（每次 checkpoint 都变）
 * │       └── OPTIONS-000001   ← private state
 * ├── chk-2/
 * │   ├── _metadata
 * │   └── {subtask}_0/
 * │       ├── MANIFEST-000002
 * │       └── OPTIONS-000002
 * └── chk-3/
 *     ├── _metadata
 *     └── {subtask}_0/
 *         ├── MANIFEST-000003
 *         └── OPTIONS-000003
 */
public class StreamTaskStateInitializerImpl implements StreamTaskStateInitializer {

    // 任务运行时的环境信息
    private final Environment environment;

    // Task 级别的状态管理器，持有从 checkpoint 恢复的状态数据句柄
    private final TaskStateManager taskStateManager;

    // 状态后端工厂，决定状态存储在哪里以及如何存储
    private final StateBackend stateBackend;

    //  收集 Task 初始化阶段的性能指标
    private final SubTaskInitializationMetricsBuilder initializationMetrics;

    // 为 TTL（Time-To-Live）状态提供时间戳
    private final TtlTimeProvider ttlTimeProvider;

    // 创建内部定时器服务管理器的工厂
    private final InternalTimeServiceManager.Provider timeServiceManagerProvider;

    // 提供 Task 是否被取消的查询能力
    private final StreamTaskCancellationContext cancellationContext;

    public StreamTaskStateInitializerImpl(Environment environment, StateBackend stateBackend) {
        this(
                environment,
                stateBackend,
                new SubTaskInitializationMetricsBuilder(SystemClock.getInstance().absoluteTimeMillis()),
                TtlTimeProvider.DEFAULT,
                InternalTimeServiceManagerImpl::create,
                StreamTaskCancellationContext.alwaysRunning()
        );
    }

    public StreamTaskStateInitializerImpl(
            Environment environment,
            StateBackend stateBackend,
            SubTaskInitializationMetricsBuilder initializationMetrics,
            TtlTimeProvider ttlTimeProvider,
            InternalTimeServiceManager.Provider timeServiceManagerProvider,
            StreamTaskCancellationContext cancellationContext) {

        this.environment = environment;
        this.taskStateManager = Preconditions.checkNotNull(environment.getTaskStateManager());
        this.stateBackend = Preconditions.checkNotNull(stateBackend);
        this.initializationMetrics = initializationMetrics;
        this.ttlTimeProvider = ttlTimeProvider;
        this.timeServiceManagerProvider = Preconditions.checkNotNull(timeServiceManagerProvider);
        this.cancellationContext = cancellationContext;
    }

    // -----------------------------------------------------------------------------------------------------------------

    // 为一个算子创建完整的状态上下文（StreamOperatorStateContext），包括从 checkpoint 恢复所有类型的状态后端和定时器服务
    @Override
    public StreamOperatorStateContext streamOperatorStateContext(
            @Nonnull OperatorID operatorID,                           // 算子唯一ID
            @Nonnull String operatorClassName,                        // 算子类名（用于日志）
            @Nonnull ProcessingTimeService processingTimeService,     // 处理时间服务（定时器用）
            @Nonnull KeyContext keyContext,                           // 提供当前key的上下文（定时器触发时切换key）
            @Nullable TypeSerializer<?> keySerializer,                // key的序列化器（null表示非keyed算子）
            @Nonnull CloseableRegistry streamTaskCloseableRegistry,   // Task级别的资源关闭注册表
            @Nonnull MetricGroup metricGroup,                         // 指标组（状态后端监控）
            double managedMemoryFraction,                             // 该算子分配的托管内存比例(RocksDB 用)
            boolean isUsingCustomRawKeyedState,                       // 算子是否自定义了raw keyed state
            boolean isAsyncState)                                     // 是否使用异步状态访问
            throws Exception {

        TaskInfo taskInfo = environment.getTaskInfo();      // 获取当前的任务信息

        // 如果启用了文件合并快照（FileMerging），将恢复的状态注册到FileMergingSnapshotManager
        registerRestoredStateToFileMergingManager(environment.getJobID(), taskInfo, environment.getJobVertexId(), operatorID);

        // 构建算子描述文本
        OperatorSubtaskDescriptionText operatorSubtaskDescription = new OperatorSubtaskDescriptionText(
                        operatorID,
                        operatorClassName,
                        taskInfo.getIndexOfThisSubtask(),          // 当前subtask索引
                        taskInfo.getNumberOfParallelSubtasks());   // 总并行度

        // 生成如 "operatorName(1/4)" 这样的描述文本
        final String operatorIdentifierText = operatorSubtaskDescription.toString();

        // TODO : 从 TaskStateManager 获取该算子的所有状态句柄
        final PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates = taskStateManager.prioritizedOperatorState(operatorID);

        CheckpointableKeyedStateBackend<?> keyedStatedBackend = null;
        AsyncKeyedStateBackend asyncKeyedStateBackend = null;
        OperatorStateBackend operatorStateBackend = null;
        CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs = null;
        CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs = null;
        InternalTimeServiceManager<?> timeServiceManager = null;
        InternalTimeServiceManager<?> asyncTimeServiceManager = null;

        final StateObject.StateObjectSizeStatsCollector statsCollector = StateObject.StateObjectSizeStatsCollector.create();

        try {

            // TODO : 创建 KeyStateBackend
            if (isAsyncState) {
                if (stateBackend.supportsAsyncKeyedStateBackend()) {
                    // 使用原生异步KeyedStateBackend
                    asyncKeyedStateBackend = keyedStatedBackend(
                                    keySerializer,
                                    operatorIdentifierText,
                                    prioritizedOperatorSubtaskStates,
                                    streamTaskCloseableRegistry,
                                    metricGroup,
                                    managedMemoryFraction,
                                    statsCollector,
                                    StateBackend::createAsyncKeyedStateBackend);
                } else {
                    // 适配器将同步操作包装成异步接口
                    asyncKeyedStateBackend = new AsyncKeyedStateBackendAdaptor<>(
                                    keyedStatedBackend(
                                            keySerializer,
                                            operatorIdentifierText,
                                            prioritizedOperatorSubtaskStates,
                                            streamTaskCloseableRegistry,
                                            metricGroup,
                                            managedMemoryFraction,
                                            statsCollector,
                                            StateBackend::createKeyedStateBackend));
                }
            } else {
                // 普通同步KeyedStateBackend
                keyedStatedBackend = keyedStatedBackend(
                                keySerializer,
                                operatorIdentifierText,
                                prioritizedOperatorSubtaskStates,
                                streamTaskCloseableRegistry,
                                metricGroup,
                                managedMemoryFraction,
                                statsCollector,
                                StateBackend::createKeyedStateBackend);
            }

            // TODO : 创建 OperatorStateBackend
            operatorStateBackend = operatorStateBackend(operatorIdentifierText, prioritizedOperatorSubtaskStates,
                            streamTaskCloseableRegistry,  statsCollector);


            // TODO : 创建 Raw State 输入流
            rawKeyedStateInputs = rawKeyedStateInputs(prioritizedOperatorSubtaskStates.getPrioritizedRawKeyedState().iterator(), statsCollector);

            streamTaskCloseableRegistry.registerCloseable(rawKeyedStateInputs);

            // 创建 Raw Operator State的输入流
            rawOperatorStateInputs = rawOperatorStateInputs(prioritizedOperatorSubtaskStates.getPrioritizedRawOperatorState().iterator(), statsCollector);
            streamTaskCloseableRegistry.registerCloseable(rawOperatorStateInputs);

            // TODO : 创建 InternalTimeServiceManager（定时器服务）

            final Iterable<KeyGroupStatePartitionStreamProvider> restoredRawKeyedStateTimers =
                    (prioritizedOperatorSubtaskStates.isRestored() && !isUsingCustomRawKeyedState) ? rawKeyedStateInputs : Collections.emptyList();

            if (isAsyncState) {
                if (asyncKeyedStateBackend != null) {
                    asyncTimeServiceManager = timeServiceManagerProvider.create(
                                    environment.getMetricGroup().getIOMetricGroup(),
                                    asyncKeyedStateBackend,
                                    asyncKeyedStateBackend.getKeyGroupRange(),
                                    environment.getUserCodeClassLoader().asClassLoader(),
                                    keyContext,
                                    processingTimeService,
                                    restoredRawKeyedStateTimers,
                                    cancellationContext
                    );
                }
            } else {
                if (keyedStatedBackend != null) {
                    timeServiceManager = timeServiceManagerProvider.create(
                                    environment.getMetricGroup().getIOMetricGroup(),
                                    keyedStatedBackend,
                                    keyedStatedBackend.getKeyGroupRange(),
                                    environment.getUserCodeClassLoader().asClassLoader(),
                                    keyContext,
                                    processingTimeService,
                                    restoredRawKeyedStateTimers,
                                    cancellationContext);
                }
            }
            // Add stats for input channel and result partition state
            Stream.concat(
                    prioritizedOperatorSubtaskStates
                                    .getPrioritizedInputChannelState()
                                    .stream(),
                            prioritizedOperatorSubtaskStates
                                    .getPrioritizedResultSubpartitionState()
                                    .stream())
                    .filter(Objects::nonNull)
                    .forEach(channelHandle -> channelHandle.collectSizeStats(statsCollector));

            // Report collected stats to metrics
            statsCollector.getStats()
                    .forEach(
                            (location, metricValue) ->
                                    initializationMetrics.addDurationMetric(MetricNames.RESTORED_STATE_SIZE + "." + location, metricValue)
                    );

            // TODO : 构建并返回 StreamOperatorStateContext

            return new StreamOperatorStateContextImpl(
                    prioritizedOperatorSubtaskStates.getRestoredCheckpointId(),   // 恢复的 CheckpointID
                    operatorStateBackend,          // OperatorState后端
                    keySerializer,                 // key 序列化器
                    keyedStatedBackend,            // KeyedState后端（同步）
                    asyncKeyedStateBackend,        // KeyedState后端（异步）
                    timeServiceManager,            // 时器服务管理器（同步）
                    asyncTimeServiceManager,       // 时器服务管理器（异步）
                    rawOperatorStateInputs,        // Raw OperatorState输入流
                    rawKeyedStateInputs);          // Raw KeyedState输入流

        } catch (Exception ex) {

            if (keyedStatedBackend != null) {
                if (streamTaskCloseableRegistry.unregisterCloseable(keyedStatedBackend)) {
                    IOUtils.closeQuietly(keyedStatedBackend);
                }

                keyedStatedBackend.dispose();
            }

            if (asyncKeyedStateBackend != null) {
                if (streamTaskCloseableRegistry.unregisterCloseable(asyncKeyedStateBackend)) {
                    IOUtils.closeQuietly(asyncKeyedStateBackend);
                }
                asyncKeyedStateBackend.dispose();
            }

            if (operatorStateBackend != null) {
                if (streamTaskCloseableRegistry.unregisterCloseable(operatorStateBackend)) {
                    IOUtils.closeQuietly(operatorStateBackend);
                }
                operatorStateBackend.dispose();
            }

            if (streamTaskCloseableRegistry.unregisterCloseable(rawKeyedStateInputs)) {
                IOUtils.closeQuietly(rawKeyedStateInputs);
            }

            if (streamTaskCloseableRegistry.unregisterCloseable(rawOperatorStateInputs)) {
                IOUtils.closeQuietly(rawOperatorStateInputs);
            }

            throw new Exception("Exception while creating StreamOperatorStateContext.", ex);
        }
    }

    private void registerRestoredStateToFileMergingManager(JobID jobID, TaskInfo taskInfo, JobVertexID jobVertexID, OperatorID operatorID) {

        FileMergingSnapshotManager fileMergingSnapshotManager = taskStateManager.getFileMergingSnapshotManager();

        Optional<Long> restoredCheckpointId = taskStateManager.getRestoreCheckpointId();

        if (fileMergingSnapshotManager == null || !restoredCheckpointId.isPresent()) {
            return;
        }
        Optional<OperatorSubtaskState> subtaskState =
                taskStateManager.getSubtaskJobManagerRestoredState(operatorID);
        if (subtaskState.isPresent()) {
            SubtaskFileMergingManagerRestoreOperation restoreOperation =
                    new SubtaskFileMergingManagerRestoreOperation(
                            restoredCheckpointId.get(),
                            fileMergingSnapshotManager,
                            jobID,
                            taskInfo,
                            jobVertexID,
                            subtaskState.get());
            restoreOperation.restore();
        }
    }

    protected OperatorStateBackend operatorStateBackend(
            String operatorIdentifierText,
            PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates,
            CloseableRegistry backendCloseableRegistry,
            StateObject.StateObjectSizeStatsCollector statsCollector)
            throws Exception {

        String logDescription = "operator state backend for " + operatorIdentifierText;

        // Now restore processing is included in backend building/constructing process, so we need
        // to make sure
        // each stream constructed in restore could also be closed in case of task cancel, for
        // example the data
        // input stream opened for serDe during restore.
        CloseableRegistry cancelStreamRegistryForRestore = new CloseableRegistry();
        backendCloseableRegistry.registerCloseable(cancelStreamRegistryForRestore);
        BackendRestorerProcedure<OperatorStateBackend, OperatorStateHandle> backendRestorer =
                new BackendRestorerProcedure<>(
                        (stateHandles) ->
                                stateBackend.createOperatorStateBackend(
                                        new OperatorStateBackendParametersImpl(
                                                environment,
                                                operatorIdentifierText,
                                                stateHandles,
                                                cancelStreamRegistryForRestore)),
                        backendCloseableRegistry,
                        logDescription);

        try {
            return backendRestorer.createAndRestore(
                    prioritizedOperatorSubtaskStates.getPrioritizedManagedOperatorState(),
                    statsCollector);
        } finally {
            if (backendCloseableRegistry.unregisterCloseable(cancelStreamRegistryForRestore)) {
                IOUtils.closeQuietly(cancelStreamRegistryForRestore);
            }
        }
    }

    protected <K, R extends Disposable & Closeable> R keyedStatedBackend(
            TypeSerializer<K> keySerializer,                                     // key 的序列化器
            String operatorIdentifierText,                                       // 算子标识（用于日志）
            PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates,    // 优先级排序的状态句柄
            CloseableRegistry backendCloseableRegistry,                          // 资源注册表（Task 取消时关闭）
            MetricGroup metricGroup,                                             // 指标组
            double managedMemoryFraction,                                        // 托管内存比例（RocksDB 用）
            StateObject.StateObjectSizeStatsCollector statsCollector,            // 状态大小统计
            KeyedStateBackendCreator<K, R> keyedStateBackendCreator)             // 实际创建 backend 的工厂
            throws Exception {

        // 非 keyed 算子直接返回 null
        if (keySerializer == null) {
            return null;
        }

        String logDescription = "keyed state backend for " + operatorIdentifierText;

        // 获取任务信息
        TaskInfo taskInfo = environment.getTaskInfo();

        // 每个算子实例只恢复自己负责的 key group 的状态
        final KeyGroupRange keyGroupRange = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                        taskInfo.getMaxNumberOfParallelSubtasks(),       // maxParallelism（key group 总数）
                        taskInfo.getNumberOfParallelSubtasks(),          // 当前并行度
                        taskInfo.getIndexOfThisSubtask()                 // 当前实例索引（0-based）
        );

        CloseableRegistry cancelStreamRegistryForRestore = new CloseableRegistry();
        backendCloseableRegistry.registerCloseable(cancelStreamRegistryForRestore);

        // 创建 BackendRestorerProcedure
        BackendRestorerProcedure<R, KeyedStateHandle> backendRestorer = new BackendRestorerProcedure<>(
                        (stateHandles) -> {

                            // 构建 KeyedStateBackendParameters（包含所有创建 backend 需要的参数）
                            KeyedStateBackendParametersImpl<K> parameters = new KeyedStateBackendParametersImpl<>(
                                            environment,
                                            environment.getJobID(),
                                            operatorIdentifierText,
                                            keySerializer,
                                            taskInfo.getMaxNumberOfParallelSubtasks(),
                                            keyGroupRange,
                                            environment.getTaskKvStateRegistry(),
                                            ttlTimeProvider,
                                            metricGroup,
                                            initializationMetrics::addDurationMetric,
                                            stateHandles,
                                            cancelStreamRegistryForRestore,
                                            managedMemoryFraction);

                            // 从状态句柄中推断应该使用哪个 StateBackend
                            return keyedStateBackendCreator.create(
                                    loadStateBackendFromKeyedStateHandles(stateBackend, environment.getUserCodeClassLoader().asClassLoader(), stateHandles),
                                    parameters);
                        },
                        backendCloseableRegistry,
                        logDescription
        );

        //  执行恢复，支持多备选方案
        //  获取优先级排序的状态句柄列表
        //  优先级: 本地状态 > 远程状态（本地恢复更快）
        //  如果本地恢复失败，自动回退到下一个备选方案
        try {
            return backendRestorer.createAndRestore(
                    prioritizedOperatorSubtaskStates.getPrioritizedManagedKeyedState(),    // 优先级排序的备选方案列表
                    statsCollector);
        } finally {
            if (backendCloseableRegistry.unregisterCloseable(cancelStreamRegistryForRestore)) {
                IOUtils.closeQuietly(cancelStreamRegistryForRestore);
            }
        }
    }

    /** Functional interface to create the keyed state backend. */
    @FunctionalInterface
    protected interface KeyedStateBackendCreator<K, R extends Disposable & Closeable> {

        /** Create the keyed state backend. */
        R create(
                StateBackend stateBackend,
                StateBackend.KeyedStateBackendParameters<K> keyedStateBackendParameters)
                throws Exception;
    }

    protected CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs(
            @Nonnull Iterator<StateObjectCollection<OperatorStateHandle>> restoreStateAlternatives,
            @Nonnull StateObject.StateObjectSizeStatsCollector statsCollector) {

        if (restoreStateAlternatives.hasNext()) {

            Collection<OperatorStateHandle> rawOperatorState = restoreStateAlternatives.next();
            // TODO currently this does not support local state recovery, so we expect there is only
            // one handle.
            Preconditions.checkState(
                    !restoreStateAlternatives.hasNext(),
                    "Local recovery is currently not implemented for raw operator state, but found state alternative.");

            if (rawOperatorState != null) {
                // Report restore size stats
                rawOperatorState.forEach(
                        stateObject -> stateObject.collectSizeStats(statsCollector));

                return new CloseableIterable<StatePartitionStreamProvider>() {

                    final CloseableRegistry closeableRegistry = new CloseableRegistry();

                    @Override
                    public void close() throws IOException {
                        closeableRegistry.close();
                    }

                    @Nonnull
                    @Override
                    public Iterator<StatePartitionStreamProvider> iterator() {
                        return new OperatorStateStreamIterator(
                                DefaultOperatorStateBackend.DEFAULT_OPERATOR_STATE_NAME,
                                rawOperatorState.iterator(),
                                closeableRegistry);
                    }
                };
            }
        }

        return CloseableIterable.empty();
    }

    protected CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs(
            @Nonnull Iterator<StateObjectCollection<KeyedStateHandle>> restoreStateAlternatives,
            @Nonnull StateObject.StateObjectSizeStatsCollector statsCollector) {

        if (restoreStateAlternatives.hasNext()) {
            Collection<KeyedStateHandle> rawKeyedState = restoreStateAlternatives.next();

            // TODO currently this does not support local state recovery, so we expect there is only
            // one handle.
            Preconditions.checkState(
                    !restoreStateAlternatives.hasNext(),
                    "Local recovery is currently not implemented for raw keyed state, but found state alternative.");

            if (rawKeyedState != null) {
                Collection<KeyGroupsStateHandle> keyGroupsStateHandles = transform(rawKeyedState);
                // Report restore size stats
                keyGroupsStateHandles.forEach(
                        stateObject -> stateObject.collectSizeStats(statsCollector));
                final CloseableRegistry closeableRegistry = new CloseableRegistry();

                return new CloseableIterable<KeyGroupStatePartitionStreamProvider>() {
                    @Override
                    public void close() throws IOException {
                        closeableRegistry.close();
                    }

                    @Override
                    public Iterator<KeyGroupStatePartitionStreamProvider> iterator() {
                        return new KeyGroupStreamIterator(
                                keyGroupsStateHandles.iterator(), closeableRegistry);
                    }
                };
            }
        }

        return CloseableIterable.empty();
    }

    // =================================================================================================================

    private static class KeyGroupStreamIterator
            extends AbstractStateStreamIterator<
                    KeyGroupStatePartitionStreamProvider, KeyGroupsStateHandle> {

        private Iterator<Tuple2<Integer, Long>> currentOffsetsIterator;

        KeyGroupStreamIterator(
                Iterator<KeyGroupsStateHandle> stateHandleIterator,
                CloseableRegistry closableRegistry) {

            super(stateHandleIterator, closableRegistry);
        }

        @Override
        public boolean hasNext() {

            if (null != currentStateHandle && currentOffsetsIterator.hasNext()) {

                return true;
            }

            closeCurrentStream();

            while (stateHandleIterator.hasNext()) {
                currentStateHandle = stateHandleIterator.next();
                if (currentStateHandle.getKeyGroupRange().getNumberOfKeyGroups() > 0) {
                    currentOffsetsIterator = unsetOffsetsSkippingIterator(currentStateHandle);

                    if (currentOffsetsIterator.hasNext()) {
                        return true;
                    }
                }
            }

            return false;
        }

        private static Iterator<Tuple2<Integer, Long>> unsetOffsetsSkippingIterator(
                KeyGroupsStateHandle keyGroupsStateHandle) {
            return StreamSupport.stream(
                            keyGroupsStateHandle.getGroupRangeOffsets().spliterator(), false)
                    .filter(
                            keyGroupIdAndOffset ->
                                    keyGroupIdAndOffset.f1
                                            != KeyedStateCheckpointOutputStream.NO_OFFSET_SET)
                    .iterator();
        }

        @Override
        public KeyGroupStatePartitionStreamProvider next() {

            if (!hasNext()) {

                throw new NoSuchElementException("Iterator exhausted");
            }

            Tuple2<Integer, Long> keyGroupOffset = currentOffsetsIterator.next();
            try {
                if (null == currentStream) {
                    openCurrentStream();
                }

                currentStream.seek(keyGroupOffset.f1);
                return new KeyGroupStatePartitionStreamProvider(currentStream, keyGroupOffset.f0);

            } catch (IOException ioex) {
                return new KeyGroupStatePartitionStreamProvider(ioex, keyGroupOffset.f0);
            }
        }
    }

    private static class OperatorStateStreamIterator
            extends AbstractStateStreamIterator<StatePartitionStreamProvider, OperatorStateHandle> {

        private final String
                stateName; // TODO since we only support a single named state in raw, this could be
        // dropped
        private long[] offsets;
        private int offPos;

        OperatorStateStreamIterator(
                String stateName,
                Iterator<OperatorStateHandle> stateHandleIterator,
                CloseableRegistry closableRegistry) {

            super(stateHandleIterator, closableRegistry);
            this.stateName = Preconditions.checkNotNull(stateName);
        }

        @Override
        public boolean hasNext() {

            if (null != offsets && offPos < offsets.length) {

                return true;
            }

            closeCurrentStream();

            while (stateHandleIterator.hasNext()) {
                currentStateHandle = stateHandleIterator.next();
                OperatorStateHandle.StateMetaInfo metaInfo =
                        currentStateHandle.getStateNameToPartitionOffsets().get(stateName);

                if (null != metaInfo) {
                    long[] metaOffsets = metaInfo.getOffsets();
                    if (null != metaOffsets && metaOffsets.length > 0) {
                        this.offsets = metaOffsets;
                        this.offPos = 0;

                        if (closableRegistry.unregisterCloseable(currentStream)) {
                            IOUtils.closeQuietly(currentStream);
                            currentStream = null;
                        }

                        return true;
                    }
                }
            }

            return false;
        }

        @Override
        public StatePartitionStreamProvider next() {

            if (!hasNext()) {

                throw new NoSuchElementException("Iterator exhausted");
            }

            long offset = offsets[offPos++];

            try {
                if (null == currentStream) {
                    openCurrentStream();
                }

                currentStream.seek(offset);
                return new StatePartitionStreamProvider(currentStream);

            } catch (IOException ioex) {
                return new StatePartitionStreamProvider(ioex);
            }
        }
    }

    private abstract static class AbstractStateStreamIterator<
                    T extends StatePartitionStreamProvider, H extends StreamStateHandle>
            implements Iterator<T> {

        protected final Iterator<H> stateHandleIterator;
        protected final CloseableRegistry closableRegistry;

        protected H currentStateHandle;
        protected FSDataInputStream currentStream;

        AbstractStateStreamIterator(
                Iterator<H> stateHandleIterator, CloseableRegistry closableRegistry) {

            this.stateHandleIterator = Preconditions.checkNotNull(stateHandleIterator);
            this.closableRegistry = Preconditions.checkNotNull(closableRegistry);
        }

        protected void openCurrentStream() throws IOException {

            Preconditions.checkState(currentStream == null);

            FSDataInputStream stream = currentStateHandle.openInputStream();
            closableRegistry.registerCloseable(stream);
            currentStream = stream;
        }

        protected void closeCurrentStream() {
            if (closableRegistry.unregisterCloseable(currentStream)) {
                IOUtils.closeQuietly(currentStream);
            }
            currentStream = null;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException("Read only Iterator");
        }
    }

    private static Collection<KeyGroupsStateHandle> transform(
            Collection<KeyedStateHandle> keyedStateHandles) {

        if (keyedStateHandles == null) {
            return null;
        }

        List<KeyGroupsStateHandle> keyGroupsStateHandles =
                new ArrayList<>(keyedStateHandles.size());

        for (KeyedStateHandle keyedStateHandle : keyedStateHandles) {

            if (keyedStateHandle instanceof KeyGroupsStateHandle) {
                keyGroupsStateHandles.add((KeyGroupsStateHandle) keyedStateHandle);
            } else if (keyedStateHandle != null) {
                throw unexpectedStateHandleException(
                        KeyGroupsStateHandle.class, keyedStateHandle.getClass());
            }
        }

        return keyGroupsStateHandles;
    }

    private static class StreamOperatorStateContextImpl implements StreamOperatorStateContext {

        private final @Nullable Long restoredCheckpointId;

        private final OperatorStateBackend operatorStateBackend;
        private final @Nullable TypeSerializer<?> keySerializer;
        private final CheckpointableKeyedStateBackend<?> keyedStateBackend;
        private final AsyncKeyedStateBackend<?> asyncKeyedStateBackend;
        private final InternalTimeServiceManager<?> internalTimeServiceManager;
        private final InternalTimeServiceManager<?> asyncInternalTimeServiceManager;

        private final CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs;
        private final CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs;

        StreamOperatorStateContextImpl(
                @Nullable Long restoredCheckpointId,
                OperatorStateBackend operatorStateBackend,
                @Nullable TypeSerializer<?> keySerializer,
                CheckpointableKeyedStateBackend<?> keyedStateBackend,
                AsyncKeyedStateBackend<?> asyncKeyedStateBackend,
                InternalTimeServiceManager<?> internalTimeServiceManager,
                InternalTimeServiceManager<?> asyncInternalTimeServiceManager,
                CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs,
                CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs) {

            this.restoredCheckpointId = restoredCheckpointId;
            this.operatorStateBackend = operatorStateBackend;
            this.keySerializer = keySerializer;
            this.keyedStateBackend = keyedStateBackend;
            this.asyncKeyedStateBackend = asyncKeyedStateBackend;
            this.internalTimeServiceManager = internalTimeServiceManager;
            this.asyncInternalTimeServiceManager = asyncInternalTimeServiceManager;
            this.rawOperatorStateInputs = rawOperatorStateInputs;
            this.rawKeyedStateInputs = rawKeyedStateInputs;
        }

        @Override
        public OptionalLong getRestoredCheckpointId() {
            return restoredCheckpointId == null
                    ? OptionalLong.empty()
                    : OptionalLong.of(restoredCheckpointId);
        }

        @Override
        public TypeSerializer<?> keySerializer() {
            return keySerializer;
        }

        @Override
        public CheckpointableKeyedStateBackend<?> keyedStateBackend() {
            return keyedStateBackend;
        }

        @Override
        public AsyncKeyedStateBackend<?> asyncKeyedStateBackend() {
            return asyncKeyedStateBackend;
        }

        @Override
        public OperatorStateBackend operatorStateBackend() {
            return operatorStateBackend;
        }

        @Override
        public InternalTimeServiceManager<?> internalTimerServiceManager() {
            return internalTimeServiceManager;
        }

        @Override
        public InternalTimeServiceManager<?> asyncInternalTimerServiceManager() {
            return asyncInternalTimeServiceManager;
        }

        @Override
        public CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs() {
            return rawOperatorStateInputs;
        }

        @Override
        public CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs() {
            return rawKeyedStateInputs;
        }
    }
}
