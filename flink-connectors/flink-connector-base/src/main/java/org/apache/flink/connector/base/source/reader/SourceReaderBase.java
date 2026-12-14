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

package org.apache.flink.connector.base.source.reader;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.fetcher.SplitFetcherManager;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * SourceReader 的抽象实现，提供了邮箱主线程和 SourceReader 内部线程之间的同步。
 * 用户只需提供 SplitReader 和快照 split 状态即可。
 *
 * ## 整体架构：生产者-消费者模式
 *
 *     后台线程（生产者）                        主线程（消费者）
 *          ↓                                       ↓
 *     SplitFetcherManager  →  elementsQueue  →  pollNext()
 *         (拉取数据)              (缓冲队列)        (消费数据)
 *
 * ## 主要优势
 * 1. 异步读取架构已实现
 *   • SourceReaderBase 提供了完整的异步读取框架：后台线程（SplitFetcherManager）负责数据拉取，主线程通过 elementsQueue 消费数据
 *   • 直接实现 SourceReader 需要自己处理线程模型和并发控制
 *
 * 2. 状态管理和 Checkpoint 支持
 *   • SourceReaderBase 已经实现了 snapshotState() 方法，自动管理 split 的状态
 *   • 直接实现 SourceReader 需要自己处理状态序列化、恢复逻辑
 *
 * 3. Split 分配和管理
 *   • SourceReaderBase 通过 addSplits() 和 SplitFetcherManager 自动管理 split 的分配和读取
 *   • 直接实现需要自己维护 split 队列和分配逻辑
 * 4. 背压处理
 *   • elementsQueue 作为有界队列，自动提供背压机制
 *   • 直接实现需要自己设计背压策略
 *
 * 5. 减少重复代码
 * • SourceReaderBase 封装了通用逻辑，开发者只需实现特定数据源的读取逻辑
 * • 直接实现 SourceReader 需要重复实现这些通用功能
 *
 * @param <E> 富元素类型（包含 split 状态更新或时间戳提取信息）
 * @param <T> 最终发送的元素类型
 * @param <SplitT> 不可变的 split 类型
 * @param <SplitStateT> 可变的 split State类型
 */
@PublicEvolving
public abstract class SourceReaderBase<E, T, SplitT extends SourceSplit, SplitStateT>
        implements SourceReader<T, SplitT> {

    private static final Logger LOG = LoggerFactory.getLogger(SourceReaderBase.class);

    // • 作用：缓冲队列，存储后台线程拉取的数据, 支持 Future 完成通知
    // • 机制：后台 fetcher 线程写入，主线程读取消费
    // • 背压：队列满时自动阻塞，实现背压控制
    private final FutureCompletingBlockingQueue<RecordsWithSplitIds<E>> elementsQueue;

    // 维护每个 split 的状态信息, checkpoint 时保存状态，恢复时重建读取位置
    private final Map<String, SplitContext<T, SplitStateT>> splitStates;

    /**
     * 作用：记录发射器，负责将原始记录转换为最终输出
     * 职责：类型转换（E → T）, 更新 split 状态, 提取时间戳和 watermark
     */
    protected final RecordEmitter<E, T, SplitStateT> recordEmitter;

    /**
     * ┌───────────────────────────────────────────────────────────────────────┐
     * │                  SplitFetcherManager                                  │
     * │                  (管理后台 Fetcher 线程)                                │
     * │                                                                       │
     * │  ┌──────────────────────────────────────────────────────────────┐     │
     * │  │  fetchers: Map<fetcherId, SplitFetcher>                      │     │
     * │  │  elementsQueue: 共享队列引用                                   │     │
     * │  │  splitReaderFactory: SplitReader 工厂                         │     │
     * │  └──────────────────────────────────────────────────────────────┘     │
     * │                                                                       │
     * │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                    │
     * │  │ SplitFetcher│  │ SplitFetcher│  │ SplitFetcher│                    │
     * │  │   Thread 1  │  │   Thread 2  │  │   Thread 3  │                    │
     * │  │             │  │             │  │             │                    │
     * │  │ SplitReader │  │ SplitReader │  │ SplitReader │                    │
     * │  │  [Split1]   │  │  [Split2]   │  │  [Split3]   │                    │
     * │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘                    │
     * │         │                │                │                           │
     * │         └────────────────┴────────────────┘                           │
     * │                          │                                            │
     * │                          ▼                                            │
     * │              fetch() → RecordsWithSplitIds<E>                         │
     * │                          │                                            │
     * │                          ▼                                            │
     * │                  放入 elementsQueue                                   │
     * └───────────────────────────────────────────────────────────────────────┘
     * 作用 ：管理所有的 split fetcher 线程
     * 职责 ：创建和管理后台线程, 分配 split 给 fetcher, 协调多个 fetcher 的工作
     *
     * • SplitFetcherManager 创建 SplitFetcher 线程
     * • SplitFetcher 调用 SplitReader.fetch() 读取数据
     * • 读取的数据放入 elementsQueue
     */
    protected final SplitFetcherManager<E, SplitT> splitFetcherManager;

    /***
     * • 作用 ：Reader 的配置选项
     * • 内容 ：如队列容量（ELEMENT_QUEUE_CAPACITY）等配置
     */
    protected final SourceReaderOptions options;

    /**
     *  作用 ：原始配置对象
     *  用途 ：子类可能需要访问额外的配置项
     */
    protected final Configuration config;

    /***
     * • **作用**：Metrics 计数器，统计读取的记录数
     * • **集成**：与 Flink 的 Metrics 系统集成
     */
    private final Counter numRecordsInCounter;

    /**
     * • **作用**：Source Reader 的上下文信息
     * • **提供**：并行度、索引、Metrics 组等运行时信息
     **/
    protected SourceReaderContext context;

    /**
     * 作用    ：当前正在处理的一批记录
     * 生命周期 ：从 elementsQueue 取出 → 逐条处理 → 处理完后置 null
     **/
    @Nullable private RecordsWithSplitIds<E> currentFetch;

    /****
     * • **作用**：当前正在处理的 split 的上下文
     * • **关联**：与 currentFetch 对应
     */
    @Nullable private SplitContext<T, SplitStateT> currentSplitContext;

    /***
     * • **作用**：当前 split 的输出对象
     * • **用途**：发射记录时使用，携带 split 信息
     */
    @Nullable private SourceOutput<T> currentSplitOutput;

    /**
     * • **作用**：标记是否还会分配更多 split
     * • **用途**：判断 Reader 是否可以结束（所有 split 处理完 + 不再分配新 split）
     **/
    private boolean noMoreSplitsAssignment;

    /****
     * • **作用**：评估记录是否为 EOF（文件结束）标记
     * • **可选**：某些数据源需要特殊的 EOF 判断逻辑
     */
    @Nullable protected final RecordEvaluator<T> eofRecordEvaluator;

    /**
     * • **作用**：标记是否启用限流功能
     * • **判断**：rateLimiterStrategy 是否为 null
     * */
    private final boolean rateLimitingEnabled;

    /**
     * • **作用**：限流器，控制读取速率
     * • **用途**：防止数据源读取过快导致下游压力过大
     */
    @Nullable private final RateLimiter<SplitT> rateLimiter;

    /**
     * • **作用**：异步获取限流许可的 Future
     * • **机制**：未获得许可时返回 AVAILABLE_LATER，避免阻塞主线程
     * */
    @Nullable private CompletableFuture<Void> rateLimitPermissionFuture;

    /**
     * The primary constructor for the source reader.
     *
     * <p>The reader will use a handover queue sized as configured via {@link
     * SourceReaderOptions#ELEMENT_QUEUE_CAPACITY}.
     */
    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            Configuration config,
            SourceReaderContext context) {
        this(splitFetcherManager, recordEmitter, null, config, context, null);
    }

    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            @Nullable RecordEvaluator<T> eofRecordEvaluator,
            Configuration config,
            SourceReaderContext context) {
        this(splitFetcherManager, recordEmitter, eofRecordEvaluator, config, context, null);
    }

    public SourceReaderBase(
            SplitFetcherManager<E, SplitT> splitFetcherManager,
            RecordEmitter<E, T, SplitStateT> recordEmitter,
            @Nullable RecordEvaluator<T> eofRecordEvaluator,
            Configuration config,
            SourceReaderContext context,
            @Nullable RateLimiterStrategy<SplitT> rateLimiterStrategy) {

        this.elementsQueue = splitFetcherManager.getQueue();
        this.splitFetcherManager = splitFetcherManager;
        this.recordEmitter = recordEmitter;
        this.splitStates = new HashMap<>();
        this.options = new SourceReaderOptions(config);
        this.config = config;
        this.context = context;
        this.noMoreSplitsAssignment = false;
        this.eofRecordEvaluator = eofRecordEvaluator;
        this.rateLimitingEnabled = rateLimiterStrategy != null;

        numRecordsInCounter = context.metricGroup().getIOMetricGroup().getNumRecordsInCounter();

        rateLimiter = rateLimitingEnabled
                ? rateLimiterStrategy.createRateLimiter(context.currentParallelism()) : null;

        LOG.info("Rate limiting of SourceReader is {}", rateLimitingEnabled ? "enabled" : "disabled");
        rateLimitPermissionFuture = CompletableFuture.completedFuture(null);
    }

    @Override
    public void start() {}

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {

        // Step 1: 获取当前批次数据
        RecordsWithSplitIds<E> recordsWithSplitId = this.currentFetch;

        if (recordsWithSplitId == null) {
            recordsWithSplitId = getNextFetch(output);        // 从队列取一个batch 数据开始操作
            if (recordsWithSplitId == null) {
                return trace(finishedOrAvailableLater());     // 队列空，返回状态
            }
        }

        // Step 2: 处理数据（有/无限流）
        if (rateLimitingEnabled) {
            return pollNextWithRateLimiting(recordsWithSplitId, output);        // 在限流的情况下处理改批次数据
        } else {
            return pollNextWithoutRateLimiting(recordsWithSplitId, output);     // 在没有开启限流的前提下处理该批次数据
        }
    }

    // 在没有开启限流的前提下处理一个批次的数据
    private InputStatus pollNextWithoutRateLimiting(
            RecordsWithSplitIds<E> recordsWithSplitId, ReaderOutput<T> output) throws Exception {
        while (true) {
            // 处理一条数据
            final E record = recordsWithSplitId.nextRecordFromSplit();

            if (record != null) {
                // emit the record.
                numRecordsInCounter.inc(1);     // 计数器 + 1
                recordEmitter.emitRecord(record, currentSplitOutput, currentSplitContext.state);  // 将当年数据写出， 同时更新 state
                LOG.trace("Emitted record: {}", record);
                // 我们总是在这里发出 MORE_AVAILABLE 信号，即使我们并不严格知道是否还有更多数据可用。
                // 如果没有更多数据可用，下一次调用会发现这一点并返回正确的状态。
                // 这意味着我们偶尔会发出"误报"的可用性信号，但这样可以避免对每条记录都进行检查。
                // 最终，这种方式成本更低。
                return trace(InputStatus.MORE_AVAILABLE);
            } else if (!moveToNextSplit(recordsWithSplitId, output)) {    // 切换到下一个 Split
                // 切换到下一个 Split 失败， 表示当前的 Batch 已经消费完成，可以从下一个 Batch 获取消费了
                return pollNext(output);
            }
        }
    }

    private InputStatus pollNextWithRateLimiting(RecordsWithSplitIds<E> recordsWithSplitId, ReaderOutput<T> output) throws Exception {

        while (true) {
            // 检查限流许可是否就绪.
            if (!rateLimitPermissionFuture.isDone()) {
                return trace(InputStatus.MORE_AVAILABLE);
            }
            // 如果限流许可就绪， 则获取下一条数据.
            final E record = recordsWithSplitId.nextRecordFromSplit();

            if (record != null) {

                // 消费一条数据
                numRecordsInCounter.inc(1);
                recordEmitter.emitRecord(record, currentSplitOutput, currentSplitContext.state);

                LOG.trace("Emitted record: {}", record);
                RateLimitingSourceOutputWrapper<T> rateLimitingSourceOutputWrapper = (RateLimitingSourceOutputWrapper<T>) currentSplitOutput;

                // 获取限流包装器
                if (rateLimitingSourceOutputWrapper.getRecordsOfCurrentWindow() > 0) {
                    // Acquire permit from rateLimiter.
                    rateLimitPermissionFuture =
                            rateLimiter.acquire(rateLimitingSourceOutputWrapper.getRecordsOfCurrentWindow())
                                    .toCompletableFuture();
                }

                // 请求新的限流许可
                rateLimitingSourceOutputWrapper.resetWindowRecordCount();


                return trace(InputStatus.MORE_AVAILABLE);  // 返回数据可用
            } else if (!moveToNextSplit(recordsWithSplitId, output)) {   //  当前数据为空，切换到下一个 Split

                // 没有待消费的
                return pollNext(output);
            }
        }
    }

    private InputStatus trace(InputStatus status) {
        LOG.trace("Source reader status: {}", status);
        return status;
    }

    @Nullable
    private RecordsWithSplitIds<E> getNextFetch(final ReaderOutput<T> output) {
        splitFetcherManager.checkErrors();

        LOG.trace("Getting next source data batch from queue");

        // 从该队列中拿到下一个批次的数据
        final RecordsWithSplitIds<E> recordsWithSplitId = elementsQueue.poll();

        // 移动到新的待处理Split
        if (recordsWithSplitId == null || !moveToNextSplit(recordsWithSplitId, output)) {
            // No element available, set to available later if needed.
            return null;
        }

        currentFetch = recordsWithSplitId;
        return recordsWithSplitId;
    }

    // 结束当前Batch 数据， 清理相关上下文
    private void finishCurrentFetch(
            final RecordsWithSplitIds<E> fetch, final ReaderOutput<T> output) {

        // ========== 步骤 1: 清空当前批次的状态 ==========
        currentFetch = null;
        currentSplitContext = null;
        currentSplitOutput = null;

        // ========== 步骤 2: 获取已完成的 Split 列表 ==========
        final Set<String> finishedSplits = fetch.finishedSplits();

        // ========== 步骤 3: 处理已完成的 Split ==========
        if (!finishedSplits.isEmpty()) {
            LOG.info("Finished reading split(s) {}", finishedSplits);
            Map<String, SplitStateT> stateOfFinishedSplits = new HashMap<>();

            for (String finishedSplitId : finishedSplits) {
                // 步骤 3.1: 从 splitStates 移除并保存状态
                stateOfFinishedSplits.put(finishedSplitId, splitStates.remove(finishedSplitId).state);
                // 步骤 3.2: 释放该 Split 的输出资源
                output.releaseOutputForSplit(finishedSplitId);
            }


            // 步骤 3.3: 调用子类钩子方法
            onSplitFinished(stateOfFinishedSplits);
        }

        fetch.recycle();
    }

    /************
     * 切换 Split, 同时更换 currentSplitContext 为要切换的待处理 Split 状态信息
     *            currentSplitOutput 指向待处理Split 的数据写出器
     *****/
    private boolean moveToNextSplit(RecordsWithSplitIds<E> recordsWithSplitIds, ReaderOutput<T> output) {
        final String nextSplitId = recordsWithSplitIds.nextSplit();

        if (nextSplitId == null) {
            // // 当前批次所有 split 都处理完了
            LOG.trace("Current fetch is finished.");
            finishCurrentFetch(recordsWithSplitIds, output);
            return false;
        }

        // 切换到下一个 split
        currentSplitContext = splitStates.get(nextSplitId);
        checkState(currentSplitContext != null, "Have records for a split that was not registered");

        Function<T, Boolean> eofRecordHandler = null;
        if (eofRecordEvaluator != null) {

            eofRecordHandler = record -> {
                if (!eofRecordEvaluator.isEndOfStream(record)) {
                    return false;
                }

                SplitT split = toSplitType(currentSplitContext.splitId, currentSplitContext.state);
                splitFetcherManager.removeSplits(Collections.singletonList(split));
                return true;
            };
        }

        if (rateLimitingEnabled) {
            rateLimiter.notifyAddingSplit(this.toSplitType(this.currentSplitContext.splitId, this.currentSplitContext.state));
        }

        currentSplitOutput = currentSplitContext.getOrCreateSplitOutput(output, eofRecordHandler, rateLimitingEnabled);

        LOG.trace("Emitting records from fetch for split {}", nextSplitId);
        return true;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return currentFetch != null
                ? FutureCompletingBlockingQueue.AVAILABLE
                : elementsQueue.getAvailabilityFuture();
    }

    @Override
    public List<SplitT> snapshotState(long checkpointId) {
        // 设置当前要保存的状态
        List<SplitT> splits = new ArrayList<>();
        splitStates.forEach((id, context) -> splits.add(toSplitType(id, context.state)));
        return splits;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        splitStates.forEach(
                (id, context) -> {
                    if (rateLimitingEnabled) {
                        rateLimiter.notifyCheckpointComplete(checkpointId);
                    }
                });
    }

    // 添加 Split 集合到该 Reader 中
    @Override
    public void addSplits(List<SplitT> splits) {
        LOG.info("Adding split(s) to reader: {}", splits);

        // 将 Split 的状态维护到 SplitStates 列表里
        splits.forEach(s ->
                splitStates.put(s.splitId(), new SplitContext<>(s.splitId(), initializedState(s)))
        );

        // 将该 Split 添加到 Split 集合中.
        splitFetcherManager.addSplits(splits);
    }

    @Override
    public void notifyNoMoreSplits() {
        LOG.info("Reader received NoMoreSplits event.");
        noMoreSplitsAssignment = true;
        elementsQueue.notifyAvailable();
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        LOG.info("Received unhandled source event: {}", sourceEvent);
    }

    @Override
    public void pauseOrResumeSplits(Collection<String> splitsToPause, Collection<String> splitsToResume) {
        splitFetcherManager.pauseOrResumeSplits(splitsToPause, splitsToResume);
    }

    @Override
    public void close() throws Exception {
        LOG.info("Closing Source Reader.");
        splitFetcherManager.close(options.sourceReaderCloseTimeout);
    }

    /**
     * Gets the number of splits the reads has currently assigned.
     *
     * <p>These are the splits that have been added via {@link #addSplits(List)} and have not yet
     * been finished by returning them from the {@link SplitReader#fetch()} as part of {@link
     * RecordsWithSplitIds#finishedSplits()}.
     */
    public int getNumberOfCurrentlyAssignedSplits() {
        return splitStates.size();
    }

    // -------------------- Abstract method to allow different implementations ------------------

    /** 当 Split 读取完成时，执行自定义的清理或后续操作。. */
    protected abstract void onSplitFinished(Map<String, SplitStateT> finishedSplitIds);

    /**
     * 当新的 Split 被分配给 Reader 时，将**不可变的 Split** 转换为**可变的 SplitState**。
     */
    protected abstract SplitStateT initializedState(SplitT split);

    /**
     * 将**可变的 SplitState** 转换回**不可变的 Split**，用于 Checkpoint。
     */
    protected abstract SplitT toSplitType(String splitId, SplitStateT splitState);

    // ------------------ private helper methods ---------------------

    private InputStatus finishedOrAvailableLater() {
        final boolean allFetchersHaveShutdown = splitFetcherManager.maybeShutdownFinishedFetchers();
        if (!(noMoreSplitsAssignment && allFetchersHaveShutdown)) {
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (elementsQueue.isEmpty()) {
            // We may reach here because of exceptional split fetcher, check it.
            splitFetcherManager.checkErrors();
            return InputStatus.END_OF_INPUT;
        } else {
            // We can reach this case if we just processed all data from the queue and finished a
            // split,
            // and concurrently the fetcher finished another split, whose data is then in the queue.
            return InputStatus.MORE_AVAILABLE;
        }
    }

    // ------------------ private helper classes ---------------------

    private static final class SplitContext<T, SplitStateT> {

        final String splitId;
        final SplitStateT state;
        @Nullable SourceOutput<T> sourceOutput;

        private SplitContext(String splitId, SplitStateT state) {
            this.state = state;
            this.splitId = splitId;
        }

        SourceOutput<T> getOrCreateSplitOutput(
                ReaderOutput<T> mainOutput,
                @Nullable Function<T, Boolean> eofRecordHandler,
                boolean rateLimitingEnabled) {
            if (sourceOutput == null) {
                // The split output should have been created when AddSplitsEvent was processed in
                // SourceOperator. Here we just use this method to get the previously created
                // output.
                sourceOutput = mainOutput.createOutputForSplit(splitId);
                if (eofRecordHandler != null) {
                    sourceOutput = new SourceOutputWrapper<>(sourceOutput, eofRecordHandler);
                }
                if (rateLimitingEnabled) {
                    sourceOutput = new RateLimitingSourceOutputWrapper<>(sourceOutput);
                }
            }
            return sourceOutput;
        }
    }

    /** This output will stop sending records after receiving the eof record. */
    private static final class SourceOutputWrapper<T> implements SourceOutput<T> {
        final SourceOutput<T> sourceOutput;
        final Function<T, Boolean> eofRecordHandler;

        private boolean isStreamEnd = false;

        public SourceOutputWrapper(
                SourceOutput<T> sourceOutput, Function<T, Boolean> eofRecordHandler) {
            this.sourceOutput = sourceOutput;
            this.eofRecordHandler = eofRecordHandler;
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            sourceOutput.emitWatermark(watermark);
        }

        @Override
        public void markIdle() {
            sourceOutput.markIdle();
        }

        @Override
        public void markActive() {
            sourceOutput.markActive();
        }

        @Override
        public void collect(T record) {
            if (!isEndOfStreamReached(record)) {
                sourceOutput.collect(record);
            }
        }

        @Override
        public void collect(T record, long timestamp) {
            if (!isEndOfStreamReached(record)) {
                sourceOutput.collect(record, timestamp);
            }
        }

        /**
         * Judge and handle the eof record.
         *
         * @return whether the record is the eof record.
         */
        private boolean isEndOfStreamReached(T record) {
            if (isStreamEnd) {
                return true;
            }
            if (eofRecordHandler.apply(record)) {
                isStreamEnd = true;
            }
            return isStreamEnd;
        }
    }

    /**
     * A wrapper around {@link SourceOutput} that counts the number of records during the current
     * rate-limiting window.
     *
     * <p>This wrapper is used when rate limiting is enabled to track how many records have been
     * emitted since the last rate limit check, allowing the reader to properly apply backpressure
     * when the rate limit is exceeded.
     *
     * @param <T> The type of records being emitted
     */
    private static final class RateLimitingSourceOutputWrapper<T> implements SourceOutput<T> {
        /** The underlying source output to delegate to. */
        final SourceOutput<T> sourceOutput;

        /** Number of records handled during the current rate-limiting window. */
        private int recordsOfCurrentWindow;

        /**
         * Creates a new RecordCountingSourceOutputWrapper.
         *
         * @param sourceOutput The underlying source output to wrap
         */
        public RateLimitingSourceOutputWrapper(SourceOutput<T> sourceOutput) {
            this.sourceOutput = sourceOutput;
            this.recordsOfCurrentWindow = 0;
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            sourceOutput.emitWatermark(watermark);
        }

        @Override
        public void markIdle() {
            sourceOutput.markIdle();
        }

        @Override
        public void markActive() {
            sourceOutput.markActive();
        }

        @Override
        public void collect(T record) {
            sourceOutput.collect(record);
            recordsOfCurrentWindow++;
        }

        @Override
        public void collect(T record, long timestamp) {
            sourceOutput.collect(record, timestamp);
            recordsOfCurrentWindow++;
        }

        /**
         * Gets the recordsOfCurrentWindow.
         *
         * @return the number of current window.
         */
        public int getRecordsOfCurrentWindow() {
            return recordsOfCurrentWindow;
        }

        /** Resets the recordsOfCurrentWindow to 0. */
        public void resetWindowRecordCount() {
            recordsOfCurrentWindow = 0;
        }
    }
}
