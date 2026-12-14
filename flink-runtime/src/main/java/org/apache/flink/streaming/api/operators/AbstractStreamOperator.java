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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.IndexedCombinedWatermarkStatus;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.groups.InternalOperatorMetricGroup;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.StreamOperatorStateHandler.CheckpointedStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributesBuilder;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.LatencyStats;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Optional;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * 它是所有流算子的基类，实现了 StreamOperator 接口，并额外实现了：
 * • YieldingOperator           — 支持 mailbox 机制让出执行权
 * • CheckpointedStreamOperator — 提供更细粒度的 checkpoint hook
 * • KeyContextHandler          — 管理 key context
 *
 * 包含用户函数的算子应改为继承 {@link AbstractUdfStreamOperator}（它是本类的一个专用子类）。
 *
 * <p>具体实现类还必须实现以下两个接口之一，以标明该算子是单输入还是双输入： {@link OneInputStreamOperator} 或 {@link TwoInputStreamOperator}。
 *
 * <p>{@code StreamOperator} 的各方法保证不会被并发调用。此外，如果使用了定时器服务，定时器回调也保证不会与 {@code StreamOperator} 的方法并发执行。
 *
 * <p>注意：本类将在未来被 {@link AbstractStreamOperatorV2} 移除并替代。
 *    但由于 {@link AbstractStreamOperatorV2} 目前仍处于实验阶段，{@link AbstractStreamOperator} 暂时还未被标记为废弃。
 *
 * @param <OUT> 算子的输出类型。
 */

@PublicEvolving
public abstract class AbstractStreamOperator<OUT>
        implements StreamOperator<OUT>,               // 核心基本接口
                YieldingOperator<OUT>,                // 支持 mailbox 机制让出执行权
                CheckpointedStreamOperator,           // 提供更细粒度的 checkpoint hook
                KeyContextHandler,                    // 管理 key context
                Serializable {
    private static final long serialVersionUID = 1L;

    /** The logger used by the operator class and its subclasses. */
    protected static final Logger LOG = LoggerFactory.getLogger(AbstractStreamOperator.class);

    // ---------------- 运行时填充 ------------------

    private transient StreamTask<?, ?> container;                             // 包含该算子的 StreamTask
    protected transient StreamConfig config;                                  // 算子配置

    protected transient Output<StreamRecord<OUT>> output;                     // 下游发送数据出口
    protected transient IndexedCombinedWatermarkStatus combinedWatermark;     //合并多输入流 watermark 的状态（取最小值）

    private transient StreamingRuntimeContext runtimeContext;                 // 暴露给 UDF 的运行时上下文

    private transient @Nullable MailboxExecutor mailboxExecutor;              // 所有操作（处理数据、触发定时器、执行 checkpoint 等）都在同一个 mailbox 线程上串行执行，避免并发问题。
    private transient @Nullable MailboxWatermarkProcessor watermarkProcessor;

    // ---------------- key/value state ------------------

    // 从 record 中提取 key 的选择器，用于 keyed state 路由
    protected transient KeySelector<?, ?> stateKeySelector1;
    protected transient KeySelector<?, ?> stateKeySelector2;

    protected transient StreamOperatorStateHandler stateHandler;                 // 封装了所有状态操作（keyed/operator state backend）=
    protected transient InternalTimeServiceManager<?> timeServiceManager;        // 管理所有 InternalTimerService

    // --------------- Metrics ---------------------------

    /** Metric group for the operator. */
    protected transient InternalOperatorMetricGroup metrics;
    protected transient LatencyStats latencyStats;

    // ---------------- time handler ------------------

    protected transient ProcessingTimeService  processingTimeService;          // 获取当前处理时间、注册处理时间定时器(机器当前时间)
    protected transient RecordAttributes lastRecordAttributes1;
    protected transient RecordAttributes lastRecordAttributes2;

    public AbstractStreamOperator() {}


    public AbstractStreamOperator(StreamOperatorParameters<OUT> parameters) {
        if (parameters != null) {
            // 来自与 StreamTask 构造
            setup(
                    parameters.getContainingTask(),       // 获取到 StreamTask
                    parameters.getStreamConfig(),         // 运行时配置
                    parameters.getOutput()                // 数据写出下游
            );
            this.processingTimeService = Preconditions.checkNotNull(parameters.getProcessingTimeService());
        }
    }

    // ------------------------------------------------------------------------
    //  Life Cycle
    // ------------------------------------------------------------------------

    protected void setup(StreamTask<?, ?> containingTask, StreamConfig config, Output<StreamRecord<OUT>> output) {

        final Environment environment = containingTask.getEnvironment();

        this.container = containingTask;    // StreamTask
        this.config = config;               // StreamConfig
        this.output = output;               // 下游数据输出

        this.combinedWatermark = IndexedCombinedWatermarkStatus.forInputsCount(2);

        // 指标处理

        this.metrics = environment.getMetricGroup().getOrAddOperator(
                                config.getOperatorID(),
                                config.getOperatorName(),
                                config.getAdditionalMetricVariables()
        );

        try {
            Configuration taskManagerConfig = environment.getTaskManagerInfo().getConfiguration();

            int historySize = taskManagerConfig.get(MetricOptions.LATENCY_HISTORY_SIZE);

            if (historySize <= 0) {
                LOG.warn("{} has been set to a value equal or below 0: {}. Using default.", MetricOptions.LATENCY_HISTORY_SIZE, historySize);
                historySize = MetricOptions.LATENCY_HISTORY_SIZE.defaultValue();
            }

            final String configuredGranularity = taskManagerConfig.get(MetricOptions.LATENCY_SOURCE_GRANULARITY);

            LatencyStats.Granularity granularity;
            try {
                granularity = LatencyStats.Granularity.valueOf(configuredGranularity.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException iae) {
                granularity = LatencyStats.Granularity.OPERATOR;
                LOG.warn("Configured value {} option for {} is invalid. Defaulting to {}.", configuredGranularity, MetricOptions.LATENCY_SOURCE_GRANULARITY.key(), granularity);
            }

            MetricGroup taskMetricGroup = this.metrics.getTaskMetricGroup();

            this.latencyStats = new LatencyStats(taskMetricGroup.addGroup("latency"), historySize, container.getIndexInSubtaskGroup(), getOperatorID(), granularity);

        } catch (Exception e) {
            LOG.warn("An error occurred while instantiating latency metrics.", e);
            this.latencyStats = new LatencyStats(
                    UnregisteredMetricGroups.createUnregisteredTaskMetricGroup().addGroup("latency"), 1, 0, new OperatorID(), LatencyStats.Granularity.SINGLE);
        }

        // 构建运行上下文  -- RuntimeContext
        this.runtimeContext = new StreamingRuntimeContext(
                environment,
                environment.getAccumulatorRegistry().getUserMap(),
                getMetricGroup(),
                getOperatorID(),
                getProcessingTimeService(),
                null,
                environment.getExternalResourceInfoProvider()
        );

        // 分区器读取
        stateKeySelector1 = config.getStatePartitioner(0, getUserCodeClassloader());
        stateKeySelector2 = config.getStatePartitioner(1, getUserCodeClassloader());

        lastRecordAttributes1 = RecordAttributes.EMPTY_RECORD_ATTRIBUTES;
        lastRecordAttributes2 = RecordAttributes.EMPTY_RECORD_ATTRIBUTES;
    }

    protected void setProcessingTimeService(ProcessingTimeService processingTimeService) {
        this.processingTimeService = Preconditions.checkNotNull(processingTimeService);
    }

    @Override
    public OperatorMetricGroup getMetricGroup() {
        return metrics;
    }

    /** Initialize necessary state components before initializing state components. */
    protected void beforeInitializeStateHandler() {}

    /***
     * • 算子状态初始化的**入口方法**（final修饰，子类不能重写）
     * • 负责创建状态相关的所有基础设施：StateBackend、TimerService、StateHandler
     * • 从checkpoint恢复状态（如果是恢复场景）
     */
    @Override
    public final void initializeState(StreamTaskStateInitializer streamTaskStateManager)
            throws Exception {

        // 从StreamConfig获取 key 的序列化器
        // 用途：Keyed算子需要序列化currentKey到状态后端
        final TypeSerializer<?> keySerializer = config.getStateKeySerializer(getUserCodeClassloader());

        // 获取包含此算子的StreamTask（不能为null）
        final StreamTask<?, ?> containingTask = Preconditions.checkNotNull(getContainingTask());

        // 任务结束回调函数
        final CloseableRegistry streamTaskCloseableRegistry = Preconditions.checkNotNull(containingTask.getCancelables());

        /**
         * TODO : 创建StreamOperatorStateContext {@link StreamTaskStateInitializerImpl#streamOperatorStateContext}
         *        创建并尝试恢复 Keyed State / Operator State
         */
        final StreamOperatorStateContext context = streamTaskStateManager.streamOperatorStateContext(
                        getOperatorID(),               // 算子的唯一标识符
                        getClass().getSimpleName(),    // 算子简单类型
                        getProcessingTimeService(),    // ProcessingTime服务
                        this,                          // 算子自身引用
                        keySerializer,                 // key 序列化器
                        streamTaskCloseableRegistry,   // 资源注册表
                        metrics,                       // 算子的  MetricGroup
                        config.getManagedMemoryFractionOperatorUseCaseOfSlot(      // 获取分配给状态后端的托管内存比例
                                ManagedMemoryUseCase.STATE_BACKEND,
                                runtimeContext.getJobConfiguration(),
                                runtimeContext.getTaskManagerRuntimeInfo().getConfiguration(),
                                runtimeContext.getUserCodeClassLoader()),

                        isUsingCustomRawKeyedState(),           // 算子是否使用自定义RawKeyedState
                        isAsyncKeyOrderedProcessingEnabled());  // 是否启用异步keyed状态


        //TODO-2  : 创建StreamOperatorStateHandler
        // StreamOperatorStateHandler的职责：
        //   1. 封装StateContext，提供更高层的状态访问接口
        //   2. 管理状态的初始化（从checkpoint恢复）
        //   3. 管理状态的快照（snapshot时调用）
        //   4. 提供 KeyedStateStore（供RuntimeContext使用）
        stateHandler = new StreamOperatorStateHandler(context, getExecutionConfig(), streamTaskCloseableRegistry);

        // ↑ TimerServiceManager的作用：
        // 1. 为算子提供EventTime和ProcessingTime定时器
        // 2. 管理定时器状态的checkpoint（定时器也是状态的一部分）
        // 3. 触发定时器回调（onEventTime/onProcessingTime）
        // 对于non-keyed算子：返回null（没有定时器）
        timeServiceManager = isAsyncKeyOrderedProcessingEnabled()
                        ? context.asyncInternalTimerServiceManager()
                        : context.internalTimerServiceManager();

        // 在初始化StateHandler之后，恢复状态之前调用
        beforeInitializeStateHandler();

        // TODO-3 : 初始化算子状态
        // 1. 调用算子的initializeState(StateInitializationContext)钩子
        //    - StateInitializationContext提供对StateBackend的访问
        //    - 算子在此方法中注册状态（如getState()、getListState()）
        //    - 如果是恢复场景，状态会从checkpoint加载
        // 2. 恢复OperatorState（ListState、BroadcastState等）
        // 3. 恢复KeyedState（ValueState、ListState、MapState等）
        // 4. 恢复定时器状态
        stateHandler.initializeOperatorState(this);

        // TODO-4  : 设置KeyedStateStore到RuntimeContext
        // ↑ 将KeyedStateStore设置到RuntimeContext
        // 为什么？
        // - 用户通过getRuntimeContext().getState()访问状态
        // - RuntimeContext内部需要KeyedStateStore来创建状态对象
        // 对于non-keyed算子：设置为null（无keyed state）
        // 对于keyed算子：设置KeyedStateStore实例
        //   - KeyedStateStore封装了KeyedStateBackend
        //   - 提供getState()、getListState()等方法
        runtimeContext.setKeyedStateStore(stateHandler.getKeyedStateStore().orElse(null));
    }

    /**
     * Indicates whether or not implementations of this class is writing to the raw keyed state
     * streams on snapshots, using {@link #snapshotState(StateSnapshotContext)}. If yes, subclasses
     * should override this method to return {@code true}.
     *
     * <p>Subclasses need to explicitly indicate the use of raw keyed state because, internally, the
     * {@link AbstractStreamOperator} may attempt to read from it as well to restore heap-based
     * timers and ultimately fail with read errors. By setting this flag to {@code true}, this
     * allows the {@link AbstractStreamOperator} to know that the data written in the raw keyed
     * states were not written by the timer services, and skips the timer restore attempt.
     *
     * <p>Please refer to FLINK-19741 for further details.
     *
     * <p>TODO: this method can be removed once all timers are moved to be managed by state
     * backends.
     *
     * @return flag indicating whether or not this operator is writing to raw keyed state via {@link
     *     #snapshotState(StateSnapshotContext)}.
     */
    @Internal
    protected boolean isUsingCustomRawKeyedState() {
        return false;
    }

    /**
     * Indicates whether this operator is enabling the async state. Can be overridden by subclasses.
     */
    @Internal
    public boolean isAsyncKeyOrderedProcessingEnabled() {
        return false;
    }

    @Internal
    @Override
    public void setMailboxExecutor(MailboxExecutor mailboxExecutor) {
        this.mailboxExecutor = mailboxExecutor;
    }

    /**
     * Can be overridden to disable splittable timers for this particular operator even if config
     * option is enabled. By default, splittable timers are disabled.
     *
     * @return {@code true} if splittable timers should be used (subject to {@link
     *     CheckpointingOptions#isUnalignedCheckpointInterruptibleTimersEnabled(Configuration)}.
     *     {@code false} if splittable timers should never be used.
     */
    @Internal
    public boolean useInterruptibleTimers() {
        return false;
    }

    @Internal
    private boolean areInterruptibleTimersConfigured() {
        return CheckpointingOptions.isUnalignedCheckpointInterruptibleTimersEnabled(
                getContainingTask().getJobConfiguration());
    }

    /**
     * This method is called immediately before any elements are processed, it should contain the
     * operator's initialization logic, e.g. state initialization.
     *
     * <p>The default implementation does nothing.
     *
     * @throws Exception An exception in this method causes the operator to fail.
     */
    @Override
    public void open() throws Exception {
        if (useInterruptibleTimers() && areInterruptibleTimersConfigured()
                && getTimeServiceManager().isPresent()) {

            this.watermarkProcessor = new MailboxWatermarkProcessor(output, mailboxExecutor, getTimeServiceManager().get());
        }
    }

    @Override
    public void finish() throws Exception {}

    @Override
    public void close() throws Exception {
        if (stateHandler != null) {
            stateHandler.dispose();
        }
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    }

    // checkpoint 触发时的框架入口，委托给 stateHandler 完成所有快照工作
    @Override
    public OperatorSnapshotFutures snapshotState(
            long checkpointId,                          // checkpoint 的唯一 ID
            long timestamp,                             // checkpoint 触发时间戳
            CheckpointOptions checkpointOptions,        // checkpoint 类型（普通/savepoint/增量等）
            CheckpointStreamFactory factory)            // 创建输出流的工厂（指向 HDFS/S3）
            throws Exception {

        return stateHandler.snapshotState(
                this, Optional.ofNullable(timeServiceManager),
                getOperatorName(), checkpointId, timestamp,
                checkpointOptions, factory, isUsingCustomRawKeyedState(), isAsyncKeyOrderedProcessingEnabled());
    }

    /**
     * Stream operators with state, which want to participate in a snapshot need to override this
     * hook method.
     *
     * @param context context that provides information and means required for taking a snapshot
     */
    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {}

    /**
     * Stream operators with state which can be restored need to override this hook method.
     *
     * @param context context that allows to register different states.
     */
    @Override
    public void initializeState(StateInitializationContext context) throws Exception {}

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        stateHandler.notifyCheckpointComplete(checkpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        stateHandler.notifyCheckpointAborted(checkpointId);
    }

    // ------------------------------------------------------------------------
    //  Properties and Services
    // ------------------------------------------------------------------------

    /**
     * Gets the execution config defined on the execution environment of the job to which this
     * operator belongs.
     *
     * @return The job's execution config.
     */
    public ExecutionConfig getExecutionConfig() {
        return container.getExecutionConfig();
    }

    public StreamConfig getOperatorConfig() {
        return config;
    }

    public StreamTask<?, ?> getContainingTask() {
        return container;
    }

    public ClassLoader getUserCodeClassloader() {
        return container.getUserCodeClassLoader();
    }

    /**
     * Return the operator name. If the runtime context has been set, then the task name with
     * subtask index is returned. Otherwise, the simple class name is returned.
     *
     * @return If runtime context is set, then return task name with subtask index. Otherwise return
     *     simple class name.
     */
    protected String getOperatorName() {
        if (runtimeContext != null) {
            return runtimeContext.getTaskInfo().getTaskNameWithSubtasks();
        } else {
            return getClass().getSimpleName();
        }
    }

    /**
     * Returns a context that allows the operator to query information about the execution and also
     * to interact with systems such as broadcast variables and managed state. This also allows to
     * register timers.
     */
    @VisibleForTesting
    public StreamingRuntimeContext getRuntimeContext() {
        return runtimeContext;
    }

    public <K> KeyedStateBackend<K> getKeyedStateBackend() {
        return stateHandler.getKeyedStateBackend();
    }

    @VisibleForTesting
    public OperatorStateBackend getOperatorStateBackend() {
        return stateHandler.getOperatorStateBackend();
    }

    /**
     * Returns the {@link ProcessingTimeService} responsible for getting the current processing time
     * and registering timers.
     */
    @VisibleForTesting
    public ProcessingTimeService getProcessingTimeService() {
        return processingTimeService;
    }

    /**
     * Creates a partitioned state handle, using the state backend configured for this task.
     *
     * @throws IllegalStateException Thrown, if the key/value state was already initialized.
     * @throws Exception Thrown, if the state backend cannot create the key/value state.
     */
    protected <S extends State> S getPartitionedState(StateDescriptor<S, ?> stateDescriptor)
            throws Exception {
        return getPartitionedState(VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, stateDescriptor);
    }

    protected <N, S extends State, T> S getOrCreateKeyedState(TypeSerializer<N> namespaceSerializer, StateDescriptor<S, T> stateDescriptor)
            throws Exception {
        return stateHandler.getOrCreateKeyedState(namespaceSerializer, stateDescriptor);
    }

    /**
     * Creates a partitioned state handle, using the state backend configured for this task.
     *
     * @throws IllegalStateException Thrown, if the key/value state was already initialized.
     * @throws Exception Thrown, if the state backend cannot create the key/value state.
     */
    public <S extends State, N> S getPartitionedState(
            N namespace,
            TypeSerializer<N> namespaceSerializer,
            StateDescriptor<S, ?> stateDescriptor)
            throws Exception {
        return stateHandler.getPartitionedState(namespace, namespaceSerializer, stateDescriptor);
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void setKeyContextElement1(StreamRecord record) throws Exception {
        setKeyContextElement(record, stateKeySelector1);
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void setKeyContextElement2(StreamRecord record) throws Exception {
        setKeyContextElement(record, stateKeySelector2);
    }

    @Internal
    @Override
    public boolean hasKeyContext1() {
        return stateKeySelector1 != null;
    }

    @Internal
    @Override
    public boolean hasKeyContext2() {
        return stateKeySelector2 != null;
    }

    private <T> void setKeyContextElement(StreamRecord<T> record, KeySelector<T, ?> selector)
            throws Exception {
        if (selector != null) {
            Object key = selector.getKey(record.getValue());
            setCurrentKey(key);
        }
    }

    public void setCurrentKey(Object key) {
        stateHandler.setCurrentKey(key);
    }

    public Object getCurrentKey() {
        return stateHandler.getCurrentKey();
    }

    public KeyedStateStore getKeyedStateStore() {
        if (stateHandler == null) {
            return null;
        }
        return stateHandler.getKeyedStateStore().orElse(null);
    }

    protected KeySelector<?, ?> getStateKeySelector1() {
        return stateKeySelector1;
    }

    protected KeySelector<?, ?> getStateKeySelector2() {
        return stateKeySelector2;
    }

    // ------------------------------------------------------------------------
    //  Context and chaining properties
    // ------------------------------------------------------------------------

    // ------------------------------------------------------------------------
    //  Metrics
    // ------------------------------------------------------------------------

    // ------- One input stream
    public void processLatencyMarker(LatencyMarker latencyMarker) throws Exception {
        reportOrForwardLatencyMarker(latencyMarker);
    }

    // ------- Two input stream
    public void processLatencyMarker1(LatencyMarker latencyMarker) throws Exception {
        reportOrForwardLatencyMarker(latencyMarker);
    }

    public void processLatencyMarker2(LatencyMarker latencyMarker) throws Exception {
        reportOrForwardLatencyMarker(latencyMarker);
    }

    protected void reportOrForwardLatencyMarker(LatencyMarker marker) {
        // all operators are tracking latencies
        this.latencyStats.reportLatency(marker);

        // everything except sinks forwards latency markers
        this.output.emitLatencyMarker(marker);
    }

    // ------------------------------------------------------------------------
    //  Watermark handling
    // ------------------------------------------------------------------------

    /**
     * Returns a {@link InternalTimerService} that can be used to query current processing time and
     * event time and to set timers. An operator can have several timer services, where each has its
     * own namespace serializer. Timer services are differentiated by the string key that is given
     * when requesting them, if you call this method with the same key multiple times you will get
     * the same timer service instance in subsequent requests.
     *
     * <p>Timers are always scoped to a key, the currently active key of a keyed stream operation.
     * When a timer fires, this key will also be set as the currently active key.
     *
     * <p>Each timer has attached metadata, the namespace. Different timer services can have a
     * different namespace type. If you don't need namespace differentiation you can use {@link
     * VoidNamespaceSerializer} as the namespace serializer.
     *
     * @param name The name of the requested timer service. If no service exists under the given
     *     name a new one will be created and returned.
     * @param namespaceSerializer {@code TypeSerializer} for the timer namespace.
     * @param triggerable The {@link Triggerable} that should be invoked when timers fire
     * @param <N> The type of the timer namespace.
     */
    public <K, N> InternalTimerService<N> getInternalTimerService(
            String name, TypeSerializer<N> namespaceSerializer, Triggerable<K, N> triggerable) {
        if (timeServiceManager == null) {
            throw new RuntimeException("The timer service has not been initialized.");
        }
        @SuppressWarnings("unchecked")
        InternalTimeServiceManager<K> keyedTimeServiceHandler = (InternalTimeServiceManager<K>) timeServiceManager;

        TypeSerializer<K> keySerializer = stateHandler.getKeySerializer();
        checkState(keySerializer != null, "Timers can only be used on keyed operators.");

        return keyedTimeServiceHandler.getInternalTimerService(name, keySerializer, namespaceSerializer, triggerable);
    }

    public void processWatermark(Watermark mark) throws Exception {
        if (watermarkProcessor != null) {
            watermarkProcessor.emitWatermarkInsideMailbox(mark);
        } else {
            emitWatermarkDirectly(mark);
        }
    }

    private void emitWatermarkDirectly(Watermark mark) throws Exception {
        if (timeServiceManager != null) {
            timeServiceManager.advanceWatermark(mark);
        }
        output.emitWatermark(mark);
    }

    private void processWatermark(Watermark mark, int index) throws Exception {
        if (combinedWatermark.updateWatermark(index, mark.getTimestamp())) {
            processWatermark(new Watermark(combinedWatermark.getCombinedWatermark()));
        }
    }

    public void processWatermark1(Watermark mark) throws Exception {
        processWatermark(mark, 0);
    }

    public void processWatermark2(Watermark mark) throws Exception {
        processWatermark(mark, 1);
    }

    public void processWatermarkStatus(WatermarkStatus watermarkStatus) throws Exception {
        output.emitWatermarkStatus(watermarkStatus);
    }

    protected void processWatermarkStatus(WatermarkStatus watermarkStatus, int index)
            throws Exception {
        boolean wasIdle = combinedWatermark.isIdle();
        if (combinedWatermark.updateStatus(index, watermarkStatus.isIdle())) {
            processWatermark(new Watermark(combinedWatermark.getCombinedWatermark()));
        }
        if (wasIdle != combinedWatermark.isIdle()) {
            output.emitWatermarkStatus(watermarkStatus);
        }
    }

    public final void processWatermarkStatus1(WatermarkStatus watermarkStatus) throws Exception {
        processWatermarkStatus(watermarkStatus, 0);
    }

    public final void processWatermarkStatus2(WatermarkStatus watermarkStatus) throws Exception {
        processWatermarkStatus(watermarkStatus, 1);
    }

    @Override
    public OperatorID getOperatorID() {
        return config.getOperatorID();
    }

    protected Optional<InternalTimeServiceManager<?>> getTimeServiceManager() {
        return Optional.ofNullable(timeServiceManager);
    }

    @Experimental
    public void processRecordAttributes(RecordAttributes recordAttributes) throws Exception {
        output.emitRecordAttributes(
                new RecordAttributesBuilder(Collections.singletonList(recordAttributes)).build());
    }

    @Experimental
    public void processRecordAttributes1(RecordAttributes recordAttributes) {
        lastRecordAttributes1 = recordAttributes;
        output.emitRecordAttributes(
                new RecordAttributesBuilder(
                                Arrays.asList(lastRecordAttributes1, lastRecordAttributes2))
                        .build());
    }

    @Experimental
    public void processRecordAttributes2(RecordAttributes recordAttributes) {
        lastRecordAttributes2 = recordAttributes;
        output.emitRecordAttributes(
                new RecordAttributesBuilder(
                                Arrays.asList(lastRecordAttributes1, lastRecordAttributes2))
                        .build());
    }

    @Experimental
    public void processWatermark(WatermarkEvent watermark) throws Exception {
        output.emitWatermark(watermark);
    }

    @Experimental
    public void processWatermark1(WatermarkEvent watermark) throws Exception {
        output.emitWatermark(watermark);
    }

    @Experimental
    public void processWatermark2(WatermarkEvent watermark) throws Exception {
        output.emitWatermark(watermark);
    }
}
