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

package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriter;
import org.apache.flink.runtime.event.AbstractEvent;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.io.network.api.StopMode;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.api.writer.RecordWriterDelegate;
import org.apache.flink.runtime.io.network.partition.consumer.IndexedInputGate;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.InternalOperatorMetricGroup;
import org.apache.flink.runtime.metrics.groups.TaskIOMetricGroup;
import org.apache.flink.runtime.operators.coordination.AcknowledgeCheckpointEvent;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.operators.coordination.OperatorEventDispatcher;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.runtime.state.ChannelStateHelper;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.streaming.api.graph.NonChainedOutput;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.operators.BoundedMultiInput;
import org.apache.flink.streaming.api.operators.CountingOutput;
import org.apache.flink.streaming.api.operators.Input;
import org.apache.flink.streaming.api.operators.MultipleInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactoryUtil;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;
import org.apache.flink.streaming.runtime.io.RecordWriterOutput;
import org.apache.flink.streaming.runtime.io.StreamTaskSourceInput;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorFactory;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.SerializedValue;

import org.apache.flink.shaded.guava33.com.google.common.io.Closer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * OperatorChain 是 Flink 算子链执行的核心管理者
 * 它通过精心设计的结构和方法，实现了高效的算子组织、数据流转和生命周期管理，是Flink性能优化的关键组件。
 *
 * {@code OperatorChain} 包含了在单个 {@link StreamTask} 内作为一条链执行的所有算子。
 *
 * <p>链的主要入口点是它的 {@code mainOperator}。{@code mainOperator} 驱动 {@link StreamTask}
 * 的执行，通过从网络输入和/或source输入拉取记录，并将产生的记录推送到链中其余的算子。
 *
 * @param <OUT> 链接受的元素类型，即链的主算子的输入类型。
 */
public abstract class OperatorChain<OUT, OP extends StreamOperator<OUT>>
        implements BoundedMultiInput, Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(OperatorChain.class);

    // Chain 算子链
    @Nullable protected final StreamOperatorWrapper<?, ?> firstOperatorWrapper;                           // 第一个算子的包装器 : Chain 的头部
    @Nullable protected final StreamOperatorWrapper<?, ?> tailOperatorWrapper;                            // 最后一个算子的包装器 : Chain 的尾部

    // 算子链是接受上游数据的入口
    // 上游 Task                   当前 Task (OperatorChain)
    //┌────────┐                 ┌─────────────────────────────┐
    //│        │                 │                             │
    //│ Source │ ─ 序列化 ─ 网络 ─→│ mainOperator (入口)         │
    //│        │                 │       ↓                     │
    //└────────┘                 │  chainedOp1                 │
    //                           │       ↓                     │
    //                           │  chainedOp2                 │
    //                           │       ↓                     │
    //                           │  [输出]                      │
    //                           └─────────────────────────────┘
    // ------------------------------------------------------------------
    // ┌────────────────────────────────────┐
    // │ Task                               │
    // │                                    │
    // │ KafkaSource (ChainedSource)        │
    // │       │                            │
    // │       └────┐                       │
    // │            ↓                       │
    // │       Union (MainOperator) ←───────┼─ NetworkInput
    // │            ↓                       │
    // │          Map                       │
    // │            ↓                       │
    // │          Sink                      │
    // └────────────────────────────────────┘
    /**
     * 对于迭代，{@link StreamIterationHead} 和 {@link StreamIterationTail} 用于执行反馈边，
     * 不包含任何算子，在这种情况下，{@code mainOperatorWrapper} 和 {@code tailOperatorWrapper} 为 null。
     *
     * <p>通常链中的第一个算子与 {@link #mainOperatorWrapper} 相同，但如果存在 chained source 输入，
     * 情况就不同了。在这种情况下，其中一个 source 输入将成为第一个算子。例如，以下算子链是可能的：
     *
     * <pre>
     *   first
     *        \
     *          main (multi-input)  ->   ...   ->   tail
     *        /
     *   second
     * </pre>
     *
     * <p>其中 "first" 和 "second"（可能更多）是 chained source 算子。当涉及到关闭、状态初始化
     *    或状态快照时，算子链会被遍历：first, second, main, ..., tail 或相反顺序：tail, ..., main, second, first
     */
    @Nullable protected final StreamOperatorWrapper<OUT, OP> mainOperatorWrapper;

    protected final Map<StreamConfig.SourceInputConfig, ChainedSource> chainedSources;          // 对于 MultipleInputStreamTask链接的 Source 算子

    // 假设 chain: Source → Map → Filter，其中 Map 是 mainOperator
    //
    //mainOperatorOutput 的结构：
    //  CountingOutput (统计Map的输出)
    //      └─ ChainingOutput (连接到Filter)
    //             └─ CountingOutput (统计Filter的输出)
    //                  └─ RecordWriterOutput (发送到网络)
    //
    //
    //当 Map operator 执行 output.collect(record) 时：
    //   1. CountingOutput 统计 Map 的输出数
    //   2. ChainingOutput 直接调用 Filter.processElement(record)
    //   3. Filter 处理完后输出到 RecordWriterOutput
    //   4. RecordWriterOutput 序列化并发送到网络
    protected final WatermarkGaugeExposingOutput<StreamRecord<OUT>> mainOperatorOutput;         // 主算子包装器 : 驱动整个算子执行

    protected final RecordWriterOutput<?>[] streamOutputs;                                      // 非链接的输出 (需要网络传输的输出)  -- 可能会有多个输出


    protected final int numOperators;         // 算子的数量

    protected final OperatorEventDispatcherImpl operatorEventDispatcher;                       // 算子事件分发器

    protected final Closer closer = Closer.create();

    protected final @Nullable FinishedOnRestoreInput finishedOnRestoreInput;

    protected boolean isClosed;

    public OperatorChain(StreamTask<OUT, OP> containingTask,
            RecordWriterDelegate<SerializationDelegate<StreamRecord<OUT>>> recordWriterDelegate) {

        // 创建事件分发器，用于接收 JobManager 上的 OperatorCoordinator 发来的事件（如 Source 的 SplitAssignment），并分发给对应的算
        this.operatorEventDispatcher = new OperatorEventDispatcherImpl(
                        containingTask.getEnvironment().getUserCodeClassLoader().asClassLoader(),
                        containingTask.getEnvironment().getOperatorCoordinatorEventGateway()
        );

        // 获取用户代码类加载器和当前 Task 的 StreamConfig 配置

        final ClassLoader userCodeClassloader = containingTask.getUserCodeClassLoader();   // 获取子类的类加载器
        final StreamConfig configuration = containingTask.getConfiguration();              // TaskConfiguration == Header-Configuration

        // 获取当前 Task 的主算子工厂（如 SourceOperatorFactory、OneInputStreamOperatorFactory）。如果这个 Task 没有算子（纯转发节点），则为 null
        StreamOperatorFactory<OUT> operatorFactory = configuration.getStreamOperatorFactory(userCodeClassloader);   // header-streamoperator-factory

        // 获取当前 Task 内所有被链接的算子配置。Key 是算子 ID，Value 是算子的 StreamConfig。
        Map<Integer, StreamConfig> chainedConfigs = configuration.getTransitiveChainedTaskConfigsWithSelf(userCodeClassloader);

        // 获取需要通过网络发送到其他 Task 的输出边。
        // 每个 NonChainedOutput 代表一个需要跨网络传输的数据流
        List<NonChainedOutput> outputsInOrder = configuration.getVertexNonChainedOutputs(userCodeClassloader);

        this.streamOutputs = new RecordWriterOutput<?>[outputsInOrder.size()];

        // 如果从 Checkpoint 恢复时发现任务已完成，创建特殊的输入处理器，直接忽略输入数据
        this.finishedOnRestoreInput = this.isTaskDeployedAsFinished()
                ? new FinishedOnRestoreInput(streamOutputs, configuration.getInputs(userCodeClassloader).length) : null;


        Map<IntermediateDataSetID, RecordWriterOutput<?>> recordWriterOutputs = CollectionUtil.newHashMapWithExpectedSize(outputsInOrder.size());
        // from here on, we need to make sure that the output writers are shut down again on failure
        boolean success = false;
        try {
            /** 将所有的 NonChainedOutput -> RecordWriterOutput  并填充到 {@code recordWriterOutputs}  中 */
            createChainOutputs(outputsInOrder, recordWriterDelegate, chainedConfigs, containingTask, recordWriterOutputs);

            // 初始化算子列表， 注意该列表是一个倒序的算子列表 : tail -> operator .. -> header

            List<StreamOperatorWrapper<?, ?>> allOpWrappers = new ArrayList<>(chainedConfigs.size());


            // TODO-1 : 递归遍历当前 task 下面的算子链， 构建 output 跟 operator
            // 由于是递归， 只汇算到了 mainOperator 的 output , 但是mainOperator 甚至之前的operator 还没有获取到，
            // 需要在后续继续
            this.mainOperatorOutput = createOutputCollector(containingTask, configuration, chainedConfigs, userCodeClassloader,
                            recordWriterOutputs, allOpWrappers, containingTask.getMailboxExecutorFactory(), operatorFactory != null);

            // TODO-2 : 创建 mainOperaotr 过程
            if (operatorFactory != null) {
                // 利用  MainOperatorFactory + MainOperatorOutput -> MainOperator
                Tuple2<OP, Optional<ProcessingTimeService>> mainOperatorAndTimeService =
                        StreamOperatorFactoryUtil.createOperator(operatorFactory, containingTask, configuration, mainOperatorOutput, operatorEventDispatcher);

                OP mainOperator = mainOperatorAndTimeService.f0;   // 得到 MainOperator

                mainOperator.getMetricGroup()
                        .gauge(MetricNames.IO_CURRENT_OUTPUT_WATERMARK, mainOperatorOutput.getWatermarkGauge());

                //  获取到 MainOperator 的包装器
                this.mainOperatorWrapper = createOperatorWrapper(mainOperator, containingTask, configuration, mainOperatorAndTimeService.f1, true);

                // 此时 allOpWrappers 完整顺序：[尾算子, 中间算子..., Main算子）]
                allOpWrappers.add(mainOperatorWrapper);

                this.tailOperatorWrapper = allOpWrappers.get(0);
            } else {     // 处理算子不存在的情况
                checkState(allOpWrappers.size() == 0);
                this.mainOperatorWrapper = null;
                this.tailOperatorWrapper = null;
            }

            // TODO-3 : 针对 MultipleInputStreamTask
            // 为每个 SourceInputConfig 创建链式 Source 算子（如 Source → Map → MultiInput 场景中的 Source）
            this.chainedSources = createChainedSources(containingTask, configuration.getInputs(userCodeClassloader),
                            chainedConfigs, userCodeClassloader, allOpWrappers);

            // 记录算子数量
            this.numOperators = allOpWrappers.size();

            // 将倒序的算子列表转换成算子链， 并返回头结点
            firstOperatorWrapper = linkOperatorWrappers(allOpWrappers);

            success = true;
        } finally {
            // make sure we clean up after ourselves in case of a failure after acquiring
            // the first resources
            if (!success) {
                for (int i = 0; i < streamOutputs.length; i++) {
                    if (streamOutputs[i] != null) {
                        streamOutputs[i].close();
                    }
                    streamOutputs[i] = null;
                }
            }
        }
    }

    @VisibleForTesting
    OperatorChain(
            List<StreamOperatorWrapper<?, ?>> allOperatorWrappers,
            RecordWriterOutput<?>[] streamOutputs,
            WatermarkGaugeExposingOutput<StreamRecord<OUT>> mainOperatorOutput,
            StreamOperatorWrapper<OUT, OP> mainOperatorWrapper) {
        this.streamOutputs = streamOutputs;
        this.finishedOnRestoreInput = null;
        this.mainOperatorOutput = checkNotNull(mainOperatorOutput);
        this.operatorEventDispatcher = null;

        checkState(allOperatorWrappers != null && allOperatorWrappers.size() > 0);
        this.mainOperatorWrapper = checkNotNull(mainOperatorWrapper);
        this.tailOperatorWrapper = allOperatorWrappers.get(0);
        this.numOperators = allOperatorWrappers.size();
        this.chainedSources = Collections.emptyMap();

        firstOperatorWrapper = linkOperatorWrappers(allOperatorWrappers);
    }

    public abstract boolean isTaskDeployedAsFinished();


    /***
     * 将OperatorEvent分发到正确的算子
     *   1. 根据OperatorID查找目标算子
     *   2. 反序列化OperatorEvent
     *   3. 调用算子的 handleOperatorEvent() 方法
     *   4. 处理事件分发失败的情况
     */
    public abstract void dispatchOperatorEvent(OperatorID operator, SerializedValue<OperatorEvent> event) throws FlinkException;


    /// ///////////         checkpoint 相关算子       ////////////////////

    /***
     * checkpoint barrier到达前的准备工作
     *  1. 通知所有算子即将进行checkpoint
     *  2. 准备状态快照的前置工作
     *  3. 对齐多输入的barrier（如果需要）
     */
    public abstract void prepareSnapshotPreBarrier(long checkpointId) throws Exception;

    // 执行所有算子的状态快照
    // 1. 遍历所有算子
    // 2. 调用每个算子的 snapshotState() 方法
    // 3. 收集所有算子的快照Future
    // 4. 处理channel state（网络缓冲区状态）
    // 5. 返回Future供checkpoint协调器等待
    public abstract void snapshotState(Map<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress, CheckpointMetaData checkpointMetaData,
            CheckpointOptions checkpointOptions, Supplier<Boolean> isRunning, ChannelStateWriter.ChannelStateWriteResult channelStateWriteResult, CheckpointStreamFactory storage)
            throws Exception;

    /**
     * 结束多输入算子的某个输入
     *  1. 通知主算子（MultipleInputStreamOperator）某个输入已结束
     *  2. 触发算子的 endInput(inputId) 方法
     *  3. 处理部分输入结束的逻辑.
     */
    public abstract void endInput(int inputId) throws Exception;

    /**
     * 初始化所有算子的状态并打开算子
     * 1. 从checkpoint恢复每个算子的状态
     * 2. 按顺序调用所有算子的 open() 方法
     * 3. 注册指标（metrics）
     * 4. 初始化timer service
     */
    public abstract void initializeStateAndOpenOperators(StreamTaskStateInitializer streamTaskStateInitializer) throws Exception;

    /**
     * 结束所有算子的处理
     *   1. 调用所有算子的 finish() 方法
     *   2. 刷新所有输出缓冲区
     *   3. 发送最终的watermark
     *   4. 处理StopMode（DRAIN或NO_DRAIN）
     */
    public abstract void finishOperators(StreamTaskActionExecutor actionExecutor, StopMode stopMode)
            throws Exception;

    public abstract void notifyCheckpointComplete(long checkpointId) throws Exception;

    public abstract void notifyCheckpointAborted(long checkpointId) throws Exception;

    public abstract void notifyCheckpointSubsumed(long checkpointId) throws Exception;



    public OperatorEventDispatcher getOperatorEventDispatcher() {
        return operatorEventDispatcher;
    }

    public void broadcastEvent(AbstractEvent event) throws IOException {
        broadcastEvent(event, false);
    }

    public void broadcastEvent(AbstractEvent event, boolean isPriorityEvent) throws IOException {
        for (RecordWriterOutput<?> streamOutput : streamOutputs) {
            streamOutput.broadcastEvent(event, isPriorityEvent);
        }
    }

    public void alignedBarrierTimeout(long checkpointId) throws IOException {
        for (RecordWriterOutput<?> streamOutput : streamOutputs) {
            streamOutput.alignedBarrierTimeout(checkpointId);
        }
    }

    public void abortCheckpoint(long checkpointId, CheckpointException cause) {
        for (RecordWriterOutput<?> streamOutput : streamOutputs) {
            streamOutput.abortCheckpoint(checkpointId, cause);
        }
    }

    /**
     * Execute {@link StreamOperator#close()} of each operator in the chain of this {@link
     * StreamTask}. Closing happens from <b>tail to head</b> operator in the chain.
     */
    public void closeAllOperators() throws Exception {
        isClosed = true;
    }

    public RecordWriterOutput<?>[] getStreamOutputs() {
        return streamOutputs;
    }

    /** Returns an {@link Iterable} which traverses all operators in forward topological order. */
    @VisibleForTesting
    public Iterable<StreamOperatorWrapper<?, ?>> getAllOperators() {
        return getAllOperators(false);
    }

    /**
     * Returns an {@link Iterable} which traverses all operators in forward or reverse topological
     * order.
     */
    protected Iterable<StreamOperatorWrapper<?, ?>> getAllOperators(boolean reverse) {
        return reverse
                ? new StreamOperatorWrapper.ReadIterator(tailOperatorWrapper, true)
                : new StreamOperatorWrapper.ReadIterator(mainOperatorWrapper, false);
    }

    public Input getFinishedOnRestoreInputOrDefault(Input defaultInput) {
        return finishedOnRestoreInput == null ? defaultInput : finishedOnRestoreInput;
    }

    public int getNumberOfOperators() {
        return numOperators;
    }


    // 获取主算子实例
    @Nullable
    public OP getMainOperator() {
        return (mainOperatorWrapper == null) ? null : mainOperatorWrapper.getStreamOperator();
    }

    // 获取主算子的输出通道
    public WatermarkGaugeExposingOutput<StreamRecord<OUT>> getMainOperatorOutput() {
        return mainOperatorOutput;
    }

    // 获取所有chained source
    public ChainedSource getChainedSource(StreamConfig.SourceInputConfig sourceInput) {
        checkArgument(
                chainedSources.containsKey(sourceInput),
                "Chained source with sourcedId = [%s] was not found",
                sourceInput);
        return chainedSources.get(sourceInput);
    }

    public List<Output<StreamRecord<?>>> getChainedSourceOutputs() {
        return chainedSources.values().stream()
                .map(ChainedSource::getSourceOutput)
                .collect(Collectors.toList());
    }

    public StreamTaskSourceInput<?> getSourceTaskInput(StreamConfig.SourceInputConfig sourceInput) {
        checkArgument(
                chainedSources.containsKey(sourceInput),
                "Chained source with sourcedId = [%s] was not found",
                sourceInput);
        return chainedSources.get(sourceInput).getSourceTaskInput();
    }

    public List<StreamTaskSourceInput<?>> getSourceTaskInputs() {
        return chainedSources.values().stream()
                .map(ChainedSource::getSourceTaskInput)
                .collect(Collectors.toList());
    }

    /**
     * This method should be called before finishing the record emission, to make sure any data that
     * is still buffered will be sent. It also ensures that all data sending related exceptions are
     * recognized.
     *
     * @throws IOException Thrown, if the buffered data cannot be pushed into the output streams.
     */
    public void flushOutputs() throws IOException {
        for (RecordWriterOutput<?> streamOutput : getStreamOutputs()) {
            streamOutput.flush();
        }
    }

    /**
     * 关闭整个算子链，释放所有资源
     *  1. 从尾到头遍历，调用所有算子的 close() 方法
     *  2. 关闭所有Output
     *  3. 关闭所有ChainedSource
     *  4. 释放网络资源
     *  5. 通过Closer关闭所有注册的资源
     *
     */
    public void close() throws IOException {
        closer.close();
    }



    @Nullable
    protected StreamOperator<?> getTailOperator() {
        return (tailOperatorWrapper == null) ? null : tailOperatorWrapper.getStreamOperator();
    }

    protected void snapshotChannelStates(
            StreamOperator<?> op,
            ChannelStateWriter.ChannelStateWriteResult channelStateWriteResult,
            OperatorSnapshotFutures snapshotInProgress) {
        if (op == getMainOperator()) {
            snapshotInProgress.setInputChannelStateFuture(
                    channelStateWriteResult
                            .getInputChannelStateHandles()
                            .thenApply(ChannelStateHelper::mergeInputStateCollection)
                            .thenApply(SnapshotResult::of));
        }
        if (op == getTailOperator()) {
            snapshotInProgress.setResultSubpartitionStateFuture(
                    channelStateWriteResult
                            .getResultSubpartitionStateHandles()
                            .thenApply(ChannelStateHelper::mergeOutputStateCollection)
                            .thenApply(SnapshotResult::of));
        }
    }

    public boolean isClosed() {
        return isClosed;
    }

    /** Wrapper class to access the chained sources and their's outputs. */
    public static class ChainedSource {
        private final WatermarkGaugeExposingOutput<StreamRecord<?>> chainedSourceOutput;
        private final StreamTaskSourceInput<?> sourceTaskInput;

        public ChainedSource(
                WatermarkGaugeExposingOutput<StreamRecord<?>> chainedSourceOutput,
                StreamTaskSourceInput<?> sourceTaskInput) {
            this.chainedSourceOutput = chainedSourceOutput;
            this.sourceTaskInput = sourceTaskInput;
        }

        public WatermarkGaugeExposingOutput<StreamRecord<?>> getSourceOutput() {
            return chainedSourceOutput;
        }

        public StreamTaskSourceInput<?> getSourceTaskInput() {
            return sourceTaskInput;
        }
    }

    // ------------------------------------------------------------------------
    //  initialization utilities
    // ------------------------------------------------------------------------

    private void createChainOutputs(List<NonChainedOutput> outputsInOrder, RecordWriterDelegate<SerializationDelegate<StreamRecord<OUT>>> recordWriterDelegate,
            Map<Integer, StreamConfig> chainedConfigs,
            StreamTask<OUT, OP> containingTask,
            Map<IntermediateDataSetID, RecordWriterOutput<?>> recordWriterOutputs) {

        for (int i = 0; i < outputsInOrder.size(); ++i) {
            NonChainedOutput output = outputsInOrder.get(i);

            RecordWriterOutput<?> recordWriterOutput = createStreamOutput(recordWriterDelegate.getRecordWriter(i), output, chainedConfigs.get(output.getSourceNodeId()), containingTask.getEnvironment());

            this.streamOutputs[i] = recordWriterOutput;
            recordWriterOutputs.put(output.getDataSetId(), recordWriterOutput);
        }
    }

    private RecordWriterOutput<OUT> createStreamOutput(
            RecordWriter<SerializationDelegate<StreamRecord<OUT>>> recordWriter,     // 真实的数据写出器
            NonChainedOutput streamOutput,                    // RecordWriterOupput 元信息
            StreamConfig upStreamConfig,
            Environment taskEnvironment) {

        OutputTag sideOutputTag = streamOutput.getOutputTag(); // 侧输出标签
        TypeSerializer outSerializer;

        if (streamOutput.getOutputTag() != null) {
            // side output
            outSerializer = upStreamConfig.getTypeSerializerSideOut(streamOutput.getOutputTag(),
                            taskEnvironment.getUserCodeClassLoader().asClassLoader());
        } else {
            // main output
            outSerializer = upStreamConfig.getTypeSerializerOut(taskEnvironment.getUserCodeClassLoader().asClassLoader());
        }

        return closer.register(new RecordWriterOutput<OUT>(recordWriter,
                        outSerializer, sideOutputTag, streamOutput.supportsUnalignedCheckpoints()));
    }

    // 创建 Chain 内部的 Source
    @SuppressWarnings("rawtypes")
    private Map<StreamConfig.SourceInputConfig, ChainedSource> createChainedSources(
            StreamTask<OUT, OP> containingTask,                  // // 当前StreamTask
            StreamConfig.InputConfig[] configuredInputs,         // 所有输入配置（网络+source）
            Map<Integer, StreamConfig> chainedConfigs,           // chain中所有operator的配置
            ClassLoader userCodeClassloader,
            List<StreamOperatorWrapper<?, ?>> allOpWrappers) {

        // 检查 configuredInputs 中是否有任何 SourceInputConfig 类型
        // 如果没有chained source → 直接返回空Map
        if (Arrays.stream(configuredInputs)
                .noneMatch(input -> input instanceof StreamConfig.SourceInputConfig)) {
            return Collections.emptyMap();
        }


        // 断言 mainOperator 必须是 MultipleInputStreamOperator
        //• ChainedSource 只能chain到多输入operator上
        //• 单输入operator没有多个Input端口，无法连接chained source
        checkState(mainOperatorWrapper.getStreamOperator() instanceof MultipleInputStreamOperator,
                "Creating chained input is only supported with MultipleInputStreamOperator and MultipleInputStreamTask");



        // 初始化核心数据结构  ： SourceInputConfig（配置元数据） → ChainedSource（运行时对象）
        Map<StreamConfig.SourceInputConfig, ChainedSource> chainedSourceInputs = new HashMap<>();


        // 获取MainOperator
        MultipleInputStreamOperator<?> multipleInputOperator = (MultipleInputStreamOperator<?>) mainOperatorWrapper.getStreamOperator();

        // 得到 MainOperator 的所有输入
        // 每个Input负责处理一路输入数据
        // 例如Union有2个Input，对应两路输入流
        // Input接口定义了processElement、processWatermark等方法
        List<Input> operatorInputs = multipleInputOperator.getInputs();

        // 计算虚拟InputGate索引起始值
        int sourceInputGateIndex = Arrays.stream(containingTask.getEnvironment().getAllInputGates())
                                .mapToInt(IndexedInputGate::getInputGateIndex)   // 获取所有网络InputGate的索引（真实的网络连接）
                                .max()                                           // 找到最大的索引值
                                .orElse(-1)
                        + 1;                // 从 max+1 开始， 为chained source 分配虚拟索引

        for (int inputId = 0; inputId < configuredInputs.length; inputId++) {      // 遍历所有输入配置，创建每个chained source

            // 跳过 NetworkInputConfig 网络输入， 网络输入通过 InputGate 处理， 不在这里创建
            if (!(configuredInputs[inputId] instanceof StreamConfig.SourceInputConfig)) {
                continue;
            }

            // 提取 source 配置信息, 安全转换为SourceInputConfig类型
            StreamConfig.SourceInputConfig sourceInput = (StreamConfig.SourceInputConfig) configuredInputs[inputId];

            // 获取 source 算子链的头部ID
            int sourceEdgeId = sourceInput.getInputEdge().getSourceId();
            StreamConfig sourceInputConfig = chainedConfigs.get(sourceEdgeId);   // 获取 source 的输入配置
            // 如果是side output场景，获取OutputTag标识
            OutputTag outputTag = sourceInput.getInputEdge().getOutputTag();

            // 创建 chainedSourceOutput
            // ChainedSource算子链内部结构：
            //  ┌─────────────────────────────────────────────┐
            //  │  Chained Source 链                          │
            //  │                                             │
            //  │  [Source2]  → [chainedSourceOutput]         │
            //  │     ↑                      ↑                │
            //  │   头部                     尾部              │
            //  │                              (输出通道)      │
            //  └─────────────────────────────────────────────┘
            //                  ↓
            //                  ↓ (指向)
            //         ┌─────────────────┐
            //         │  Union.Input[1] │ ← mainOperator的第2个输入端口
            //         └─────────────────┘
            WatermarkGaugeExposingOutput chainedSourceOutput = createChainedSourceOutput(containingTask, sourceInputConfig, userCodeClassloader,
                            getFinishedOnRestoreInputOrDefault(operatorInputs.get(inputId)), multipleInputOperator.getMetricGroup(), outputTag);

            // 创建 source 算子链实例
            SourceOperator<?, ?> sourceOperator = (SourceOperator<?, ?>) createOperator(containingTask, sourceInputConfig, userCodeClassloader,
                                    (WatermarkGaugeExposingOutput<StreamRecord<OUT>>) chainedSourceOutput, allOpWrappers, true);

            // 封装为ChainedSource并存入结果Map
            // 1. chainedSourceOutput: 数据流出方向（source链 → mainOperator）
            // 2. StreamTaskSourceInput/FinishedOnRestoreSourceInput:
            //       - 封装source算子链的调度逻辑
            //       - 负责触发source.emitNext()拉取数据
            //       - 提供统一的输入抽象（与网络输入对称）
            chainedSourceInputs.put(sourceInput,
                    new ChainedSource(chainedSourceOutput,
                            this.isTaskDeployedAsFinished()   // 判断Task是否从checkpoint恢复时，所有operator都已经处于**finished状态**（不再需要处理数据）
                                    ? new StreamTaskFinishedOnRestoreSourceInput<>(sourceOperator, sourceInputGateIndex++, inputId)
                                    : new StreamTaskSourceInput<>(sourceOperator, sourceInputGateIndex++, inputId)
                    )
            );
        }

        return chainedSourceInputs;
    }

    /**
     * Get the numRecordsOut counter for the operator represented by the given config. And re-use
     * the operator-level counter for the task-level numRecordsOut counter if this operator is at
     * the end of the operator chain.
     *
     * <p>Return null if we should not use the numRecordsOut counter to track the records emitted by
     * this operator.
     */
    @Nullable
    private Counter getOperatorRecordsOutCounter(
            StreamTask<?, ?> containingTask, StreamConfig operatorConfig) {
        ClassLoader userCodeClassloader = containingTask.getUserCodeClassLoader();
        Class<StreamOperatorFactory<?>> streamOperatorFactoryClass =
                operatorConfig.getStreamOperatorFactoryClass(userCodeClassloader);

        // Do not use the numRecordsOut counter on output if this operator is SinkWriterOperator.
        //
        // Metric "numRecordsOut" is defined as the total number of records written to the
        // external system in FLIP-33, but this metric is occupied in AbstractStreamOperator as the
        // number of records sent to downstream operators, which is number of Committable batches
        // sent to SinkCommitter. So we skip registering this metric on output and leave this metric
        // to sink writer implementations to report.
        try {
            Class<?> sinkWriterFactoryClass =
                    userCodeClassloader.loadClass(SinkWriterOperatorFactory.class.getName());
            if (sinkWriterFactoryClass.isAssignableFrom(streamOperatorFactoryClass)) {
                return null;
            }
        } catch (ClassNotFoundException e) {
            throw new StreamTaskException(
                    "Could not load SinkWriterOperatorFactory class from userCodeClassloader.", e);
        }

        InternalOperatorMetricGroup operatorMetricGroup =
                containingTask
                        .getEnvironment()
                        .getMetricGroup()
                        .getOrAddOperator(
                                operatorConfig.getOperatorID(),
                                operatorConfig.getOperatorName(),
                                operatorConfig.getAdditionalMetricVariables());

        return operatorMetricGroup.getIOMetricGroup().getNumRecordsOutCounter();
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private WatermarkGaugeExposingOutput<StreamRecord> createChainedSourceOutput(
            StreamTask<?, OP> containingTask,
            StreamConfig sourceInputConfig,
            ClassLoader userCodeClassloader,
            Input input,
            OperatorMetricGroup metricGroup,
            OutputTag outputTag) {

        Counter recordsOutCounter = getOperatorRecordsOutCounter(containingTask, sourceInputConfig);

        WatermarkGaugeExposingOutput<StreamRecord> chainedSourceOutput;

        if (containingTask.getExecutionConfig().isObjectReuseEnabled()) {
            chainedSourceOutput = new ChainingOutput(input, recordsOutCounter, metricGroup, outputTag);
        } else {
            TypeSerializer<?> inSerializer = sourceInputConfig.getTypeSerializerOut(userCodeClassloader);
            chainedSourceOutput = new CopyingChainingOutput(input, inSerializer, recordsOutCounter, metricGroup, outputTag);
        }


        return closer.register(chainedSourceOutput);
    }

    private <T> WatermarkGaugeExposingOutput<StreamRecord<T>> createOutputCollector(
            StreamTask<?, ?> containingTask,             // 当前算子所在的Task
            StreamConfig operatorConfig,                 // 当前算子配置- 初始化是header
            Map<Integer, StreamConfig> chainedConfigs,   // chain 中所有的算子配置映射
            ClassLoader userCodeClassloader,             // 用户的类加载器
            Map<IntermediateDataSetID, RecordWriterOutput<?>> recordWriterOutputs,    // 跨链的输出数据集
            List<StreamOperatorWrapper<?, ?>> allOperatorWrappers,      // 收集所有 operator 的list容器
            MailboxExecutorFactory mailboxExecutorFactory,
            boolean shouldAddMetric) {


        // allOutputs 用来当前 operator 的所有输出
        List<OutputWithChainingCheck<StreamRecord<T>>> allOutputs = new ArrayList<>(4);

        // TODO-1 : allOutputs 首先填充当前算子的所有跨链输出 (RecordWriterOutput 类型)
        for (NonChainedOutput streamOutput : operatorConfig.getOperatorNonChainedOutputs(userCodeClassloader)) {
            @SuppressWarnings("unchecked")
            RecordWriterOutput<T> recordWriterOutput = (RecordWriterOutput<T>) recordWriterOutputs.get(streamOutput.getDataSetId());
            allOutputs.add(recordWriterOutput);
        }


        // TODO-2 : allOutputs 填充当前算子的所有的下游算子调用输出 (ChainingOutput 类型)
        for (StreamEdge outputEdge : operatorConfig.getChainedOutputs(userCodeClassloader)) {   // 遍历当前operator的所有**chain内下游， 可能没有下游

            int outputId = outputEdge.getTargetId();                       // 获取下游operator的节点ID
            StreamConfig chainedOpConfig = chainedConfigs.get(outputId);   // 获取下游 Operator 配置

            // 递归调用** createOperatorChain，创建下游operator及其output，返回一个 ChainingOutput（包装了下游operator）
            WatermarkGaugeExposingOutput<StreamRecord<T>> output = createOperatorChain(containingTask,
                    operatorConfig, chainedOpConfig,
                            chainedConfigs, userCodeClassloader, recordWriterOutputs, allOperatorWrappers,
                            outputEdge.getOutputTag(), mailboxExecutorFactory, shouldAddMetric);

            checkState(output instanceof OutputWithChainingCheck);

            allOutputs.add((OutputWithChainingCheck) output);
            shouldAddMetric = false;
        }

        WatermarkGaugeExposingOutput<StreamRecord<T>> result;

        if (allOutputs.size() == 1) {      // 如果只有一个输出下游 (跨链或者是本链)
            result = allOutputs.get(0);    //  直接拿到第一个作为返回类型
            // only if this is a single RecordWriterOutput, reuse its numRecordOut for task.
            if (result instanceof RecordWriterOutput) {
                Counter numRecordsOutCounter = createNumRecordsOutCounter(containingTask);
                ((RecordWriterOutput<T>) result).setNumRecordsOut(numRecordsOutCounter);
            }
        } else {        // 如果存在多个输出
            @SuppressWarnings({"unchecked"})
            OutputWithChainingCheck<StreamRecord<T>>[] allOutputsArray = new OutputWithChainingCheck[allOutputs.size()];
            for (int i = 0; i < allOutputs.size(); i++) {
                allOutputsArray[i] = allOutputs.get(i);
            }

            // This is the inverse of creating the normal ChainingOutput.
            // If the chaining output does not copy we need to copy in the broadcast output,
            // otherwise multi-chaining would not work correctly.
            Counter numRecordsOutForTask = createNumRecordsOutCounter(containingTask);


            if (containingTask.getExecutionConfig().isObjectReuseEnabled()) {
                result = closer.register(new CopyingBroadcastingOutputCollector<>(allOutputsArray, numRecordsOutForTask));
            } else {
                result = closer.register(new BroadcastingOutputCollector<>(allOutputsArray, numRecordsOutForTask));
            }
        }

        if (shouldAddMetric) {
            // Create a CountingOutput to increment the recordsOutCounter for this operator
            // if we have not added the counter to any downstream chained operator.
            Counter recordsOutCounter =
                    getOperatorRecordsOutCounter(containingTask, operatorConfig);
            if (recordsOutCounter != null) {
                result = new CountingOutput<>(result, recordsOutCounter);
            }
        }
        return result;
    }

    private static Counter createNumRecordsOutCounter(StreamTask<?, ?> containingTask) {
        TaskIOMetricGroup taskIOMetricGroup =
                containingTask.getEnvironment().getMetricGroup().getIOMetricGroup();
        Counter counter = new SimpleCounter();
        taskIOMetricGroup.reuseRecordsOutputCounter(counter);
        return counter;
    }

    /**
     * Recursively create chain of operators that starts from the given {@param operatorConfig}.
     * Operators are created tail to head and wrapped into an {@link WatermarkGaugeExposingOutput}.
     */
    private <IN, OUT> WatermarkGaugeExposingOutput<StreamRecord<IN>> createOperatorChain(
            StreamTask<OUT, ?> containingTask,
            StreamConfig prevOperatorConfig,             // 上游  operator 配置
            StreamConfig operatorConfig,                 // 当前 operator 配置中
            Map<Integer, StreamConfig> chainedConfigs,   // operator 配置集合
            ClassLoader userCodeClassloader,
            Map<IntermediateDataSetID, RecordWriterOutput<?>> recordWriterOutputs,
            List<StreamOperatorWrapper<?, ?>> allOperatorWrappers,
            OutputTag<IN> outputTag,
            MailboxExecutorFactory mailboxExecutorFactory,
            boolean shouldAddMetricForPrevOperator) {
        // create the output that the operator writes to first. this may recursively create more
        // operators


        // 构建基于当前 operator 的下游输出
        // 可能为三种类型 : BroadcastingOutputCollector(多个输出下游)， ChainingOutput(只有一个链内输出下游)， RecordWriterOutput(跨链的输出下游-网络)
        WatermarkGaugeExposingOutput<StreamRecord<OUT>> chainedOperatorOutput = createOutputCollector(containingTask, operatorConfig, chainedConfigs, userCodeClassloader,
                        recordWriterOutputs, allOperatorWrappers, mailboxExecutorFactory, true);

        // 构建当前 operator 算子 StreamOperator
        OneInputStreamOperator<IN, OUT> chainedOperator = createOperator(containingTask, operatorConfig, userCodeClassloader, chainedOperatorOutput,
                allOperatorWrappers, false);


        // 基于当前的 Operator 构建 ChainingOutput， 他的目的是将通过 ChainingOutput 的输出发送给 Operator
        return wrapOperatorIntoOutput(chainedOperator, containingTask, prevOperatorConfig,
                operatorConfig, userCodeClassloader, outputTag,
                shouldAddMetricForPrevOperator);
    }

    /**
     * Create and return a single operator from the given {@param operatorConfig} that will be
     * producing records to the {@param output}.
     */
    private <OUT, OP extends StreamOperator<OUT>> OP createOperator(
            StreamTask<OUT, ?> containingTask,                          // 包含此operator的StreamTask
            StreamConfig operatorConfig,                                // 此operator的配置
            ClassLoader userCodeClassloader,                            // 用户代码类加载器
            WatermarkGaugeExposingOutput<StreamRecord<OUT>> output,     // 此operator的输出接口
            List<StreamOperatorWrapper<?, ?>> allOperatorWrappers,      // 收集所有wrapper的列表
            boolean isHead) {                                           // 是否是chain头部

        // 1. 从 operatorConfig 中获取 StreamOperatorFactory（operator工厂）
        // 2. 调用工厂方法创建真实的operator实例（如 MapOperator、FilterOperator）
        // 3. 将 output 传给operator，设置到operator的 this.output 字段
        // 4. 返回：operator实例 + ProcessingTimeService（可选）
        Tuple2<OP, Optional<ProcessingTimeService>> chainedOperatorAndTimeService = StreamOperatorFactoryUtil.createOperator(
                        operatorConfig.getStreamOperatorFactory(userCodeClassloader),
                        containingTask,
                        operatorConfig,
                        output,
                        operatorEventDispatcher);

        // 从返回的Tuple2中取出operator实例
        OP chainedOperator = chainedOperatorAndTimeService.f0;

        // 1. 调用 createOperatorWrapper 创建 StreamOperatorWrapper
        // 2. wrapper包装了operator，负责生命周期管理
        // 3. 添加到 allOperatorWrappers 列表（后续用于链接成双向链表）
        allOperatorWrappers.add(createOperatorWrapper(chainedOperator, containingTask, operatorConfig, chainedOperatorAndTimeService.f1, isHead));

        // • 为operator注册一个metric gauge
        //• 监控此operator输出的当前watermark值
        //• 用于监控和调试
        chainedOperator.getMetricGroup().gauge(
                        MetricNames.IO_CURRENT_OUTPUT_WATERMARK,
                        output.getWatermarkGauge()::getValue);

        return chainedOperator;
    }


    // 基于当前的 Operator 构建 ChainingOutput， 他的目的是将通过 ChainingOutput 的输出发送给 Operator
    private <IN, OUT> WatermarkGaugeExposingOutput<StreamRecord<IN>> wrapOperatorIntoOutput(
            OneInputStreamOperator<IN, OUT> operator,          // 当前operator 算子
            StreamTask<OUT, ?> containingTask,                 // 当前 operator 所在的 Task
            StreamConfig prevOperatorConfig,                   // 上游 operator 的配置
            StreamConfig operatorConfig,                       // 当前 operator 的配置
            ClassLoader userCodeClassloader,                   // 用户类加载器
            OutputTag<IN> outputTag,
            boolean shouldAddMetricForPrevOperator) {

        Counter recordsOutCounter = null;

        if (shouldAddMetricForPrevOperator) {
            recordsOutCounter = getOperatorRecordsOutCounter(containingTask, prevOperatorConfig);
        }

        WatermarkGaugeExposingOutput<StreamRecord<IN>> currentOperatorOutput;
        if (containingTask.getExecutionConfig().isObjectReuseEnabled()) {
            currentOperatorOutput = new ChainingOutput<>(operator, recordsOutCounter, operator.getMetricGroup(), outputTag);
        } else {
            TypeSerializer<IN> inSerializer = operatorConfig.getTypeSerializerIn1(userCodeClassloader);

            currentOperatorOutput = new CopyingChainingOutput<>(operator, inSerializer, recordsOutCounter, operator.getMetricGroup(), outputTag);
        }

        // wrap watermark gauges since registered metrics must be unique
        operator.getMetricGroup().gauge(
                        MetricNames.IO_CURRENT_INPUT_WATERMARK,
                        currentOperatorOutput.getWatermarkGauge()::getValue);

        return closer.register(currentOperatorOutput);
    }

    /**
     * allOperatorWrappers 是一个倒序排列的算子列表， 该方法利用倒序的算子列表构建算子链
     * */
    private StreamOperatorWrapper<?, ?> linkOperatorWrappers(List<StreamOperatorWrapper<?, ?>> allOperatorWrappers) {
        StreamOperatorWrapper<?, ?> previous = null;
        for (StreamOperatorWrapper<?, ?> current : allOperatorWrappers) {
            if (previous != null) {
                previous.setPrevious(current);
            }
            current.setNext(previous);
            previous = current;
        }
        return previous;
    }

    private <T, P extends StreamOperator<T>> StreamOperatorWrapper<T, P> createOperatorWrapper(
            P operator,
            StreamTask<?, ?> containingTask,
            StreamConfig operatorConfig,
            Optional<ProcessingTimeService> processingTimeService,
            boolean isHead) {
        return new StreamOperatorWrapper<>(
                operator,
                processingTimeService,
                containingTask
                        .getMailboxExecutorFactory()
                        .createExecutor(operatorConfig.getChainIndex()),
                isHead);
    }

    protected void sendAcknowledgeCheckpointEvent(long checkpointId) {
        if (operatorEventDispatcher == null) {
            return;
        }

        operatorEventDispatcher
                .getRegisteredOperators()
                .forEach(
                        x ->
                                operatorEventDispatcher
                                        .getOperatorEventGateway(x)
                                        .sendEventToCoordinator(
                                                new AcknowledgeCheckpointEvent(checkpointId)));
    }
}
