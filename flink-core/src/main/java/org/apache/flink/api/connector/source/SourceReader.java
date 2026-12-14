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

package org.apache.flink.api.connector.source;

import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 *
 *  SourceReader 是 TaskManager 上的数据读取引擎，从 {@link SplitEnumerator} 分配的源分片中读取记录。
 *  负责：
 *   1. 接收分片：从 Enumerator 接收分配的分片
 *   2. 读取数据：从分片中读取记录并输出
 *   3. 状态管理：保存读取进度用于 checkpoint
 *   4. 背压控制：通过异步机制避免阻塞
 *
 *
 *   Reader (TaskManager)              Enumerator (JobManager)
 *     │                                    │
 *     │ start()                            │
 *     │ sendSplitRequest()                 │
 *     ├───────────────────────────────────►│
 *     │                                    │ handleSplitRequest(0)
 *     │                                    │ assignSplit(Split-1, 0)
 *     │   AddSplitEvent(Split-1)           │
 *     │◄───────────────────────────────────┤
 *     │ addSplits([Split-1])               │
 *     │ availability.complete()            │
 *     │                                    │
 *     │ pollNext()                         │
 *     │ → 读取 Split-1 数据                 │
 *     │                                    │
 *     │ Split-1 读完                        │
 *     │ sendSplitRequest()                 │
 *     ├───────────────────────────────────►│
 *     │                                    │ assignSplit(Split-2, 0)
 *     │   AddSplitEvent(Split-2)           │
 *     │◄───────────────────────────────────┤
 *
 *   TaskManager
 *  ┌────────────────────────────────────────┐
 *  │  SourceReader (Task 线程)               │
 *  │  ┌──────────────────────────────────┐  │
 *  │  │  Split Queue                     │  │
 *  │  │  [Split-1, Split-3, Split-5]     │  │
 *  │  └──────────────────────────────────┘  │
 *  │              ↓                         │
 *  │  ┌──────────────────────────────────┐  │
 *  │  │  Current Split: Split-1          │  │
 *  │  │  Position: 12345                 │  │
 *  │  └──────────────────────────────────┘  │
 *  │              ↓                         │
 *  │  ┌──────────────────────────────────┐  │
 *  │  │  pollNext()                      │  │
 *  │  │  → 读取数据                       │  │
 *  │  │  → output.collect(record)        │  │
 *  │  └──────────────────────────────────┘  │
 *  └────────────────────────────────────────┘
 *
 * <p>对于大多数非平凡的源读取器，建议使用 {@link org.apache.flink.connector.base.source.reader.SourceReaderBase}，
 * 它提供了一个高效的交接协议来避免在任务线程内阻塞 I/O，并支持各种分片线程模型。
 *
 * <p>实现可以提供以下指标：
 *
 * <ul>
 *   <li>{@link OperatorIOMetricGroup#getNumRecordsInCounter()} (强烈推荐)
 *   <li>{@link OperatorIOMetricGroup#getNumBytesInCounter()} (推荐)
 *   <li>{@link SourceReaderMetricGroup#getNumRecordsInErrorsCounter()} (推荐)
 *   <li>{@link SourceReaderMetricGroup#setPendingRecordsGauge(Gauge)}
 *   <li>{@link SourceReaderMetricGroup#setPendingBytesGauge(Gauge)}
 *
 * @param <T> The type of the record emitted by this source reader.
 * @param <SplitT> The type of the source splits.
 */
@Public
public interface SourceReader<T, SplitT extends SourceSplit>
        extends AutoCloseable, CheckpointListener {

    /**
     * 启动 Reader, 作用：初始化 Reader 并请求第一个分片
     **/
    void start();

    /**
     * 从当前分片读取一条记录并输出
     *
     * 返回值：
     *  • InputStatus.MORE_AVAILABLE - 还有更多数据可读
     *  • InputStatus.NOTHING_AVAILABLE - 暂时没有数据（等待分片分配）
     *  • InputStatus.END_OF_INPUT - 数据读取完毕（有界流）
     *
     * @return The InputStatus of the SourceReader after the method invocation.
     */
    InputStatus pollNext(ReaderOutput<T> output) throws Exception;

    /**
     * 保存 Reader 的状态（分片 + 读取位置）
     */
    List<SplitT> snapshotState(long checkpointId);

    /**
     * 返回一个 future，表示读取器有数据可用。
     *
     * <p>
     *     一旦 future 完成，运行时将持续调用 {@link #pollNext(ReaderOutput)} 方法，直到该方法返回 {@link InputStatus#MORE_AVAILABLE} 以外的状态。
     *     之后，运行时将再次调用此方法以获取下一个 future。
     *     一旦完成，它将再次调用 {@link #pollNext(ReaderOutput)}，依此类推。
     * <p>
     *     约定如下：如果读取器有可用数据，那么此方法之前返回的所有 future 最终都必须完成。否则源可能会无限期地停滞。
     *
     * <p>
     *     偶尔出现"误报"不是问题，即使没有可用数据也完成 future。
     *     但是，在没有数据可用的情况下，不应使用"始终完成"的 future，因为这会导致忙等待循环不断调用 {@code pollNext(...)}，即使没有可用数据。
     *
     * @return 一个 future，一旦有记录可供轮询时将完成。
     */
    CompletableFuture<Void> isAvailable();

    /**
     * 为此读取器添加要读取的分片列表。
     * 当枚举器通过 {@link SplitEnumeratorContext#assignSplit(SourceSplit, int)}
     *         或 {@link SplitEnumeratorContext#assignSplits(SplitsAssignment)} 分配分片时，会调用此方法。
     *
     * @param splits 由分片枚举器分配的分片。
     */
    void addSplits(List<SplitT> splits);

    /**
     * 当 SourceReader 被通知不会再接收任何进一步的分片时，会调用此方法。
     *
     * <p>当枚举器使用读取器的并行子任务调用 {@link SplitEnumeratorContext#signalNoMoreSplits(int)} 时触发。
     */
    void notifyNoMoreSplits();

    /**
     * 处理由 {@link SplitEnumerator} 发送的自定义源事件。当枚举器通过
     * {@link SplitEnumeratorContext#sendEventToSourceReader(int, SourceEvent)}
     * 发送事件时，会调用此方法。
     *
     * <p>此方法有一个默认实现，不执行任何操作，因为大多数源不需要任何自定义事件。
     *
     * @param sourceEvent 由 {@link SplitEnumerator} 发送的事件。
     */
    default void handleSourceEvents(SourceEvent sourceEvent) {}

    /**
     * 通知 Reader 某个 checkpoint 已完成（可选）
     *
     * @see CheckpointListener#notifyCheckpointComplete(long)
     */
    @Override
    default void notifyCheckpointComplete(long checkpointId) throws Exception {}

    /**
     * 暂停/恢复分片读取, 用于 Watermark 对齐，暂停或恢复某些分片的读取
     *
     * <p>请注意，没有其他方法可以并行调用，因此可以原子地更新订阅。
     * 此方法只是为具有更具表现力 API 的连接器提供一次性更新所有订阅的机会。
     *
     * <p>如果使用水位线对齐且源从多个分片读取，则当前用于对齐分片的水位线。
     *
     * <p>默认实现会抛出 {@link UnsupportedOperationException}，该默认实现将在未来版本中删除。
     * 为了与未来版本兼容，建议实现此方法并覆盖默认实现。
     * @param splitsToPause the splits to pause
     * @param splitsToResume the splits to resume
     */
    @PublicEvolving
    default void pauseOrResumeSplits(Collection<String> splitsToPause, Collection<String> splitsToResume) {

        throw new UnsupportedOperationException(
                "This source reader does not support pausing or resuming splits which can lead to unaligned splits.\n"
                        + "Unaligned splits are splits where the output watermarks of the splits have diverged more than the allowed limit.\n"
                        + "It is highly discouraged to use unaligned source splits, as this leads to unpredictable\n"
                        + "watermark alignment if there is more than a single split per reader. It is recommended to implement pausing splits\n"
                        + "for this source. At your own risk, you can allow unaligned source splits by setting the\n"
                        + "configuration parameter `pipeline.watermark-alignment.allow-unaligned-source-splits' to true.\n"
                        + "Beware that this configuration parameter will be dropped in a future Flink release.");
    }
}
