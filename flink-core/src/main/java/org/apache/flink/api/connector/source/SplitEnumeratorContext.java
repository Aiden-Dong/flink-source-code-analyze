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
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;

import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/**
 * {@link SplitEnumerator} 的上下文类。此类用于以下目的：
 *
 * <ol>
 *   <li> 托管 SplitEnumerator 做出分片分配决策所需的信息。
 *   <li> 接受并跟踪来自枚举器的分片分配。
 *   <li> 提供托管的线程模型，使分片枚举器无需创建自己的内部线程。
 * </ol>
 *
 *  ┌─────────────────────────────────────────────┐
 *  │  SplitEnumerator                            │
 *  │  ┌───────────────────────────────────────┐  │
 *  │  │  业务逻辑：                             │  │
 *  │  │  - 发现分片                            │  │
 *  │  │  - 分配策略                            │  │
 *  │  └───────────────────────────────────────┘  │
 *  │              ↓ 使用                         │
 *  │  ┌───────────────────────────────────────┐  │
 *  │  │  SplitEnumeratorContext               │  │
 *  │  │  - 查询 Reader 信息                    │  │
 *  │  │  - 分配分片给 Reader                   │  │
 *  │  │  - 执行异步任务                         │  │
 *  │  │  - 发送事件                            │  │
 *  │  └───────────────────────────────────────┘  │
 *  │              ↓ 底层实现                     │
 *  │  ┌───────────────────────────────────────┐  │
 *  │  │  SourceCoordinator (Flink 运行时)      │  │
 *  │  │  - RPC 通信                            │  │
 *  │  │  - 线程池管理                           │  │
 *  │  │  - 状态跟踪                            │  │
 *  │  └───────────────────────────────────────┘  │
 *  └─────────────────────────────────────────────┘
 *
 * @param <SplitT> 分片的类型。
 */
@Public
public interface SplitEnumeratorContext<SplitT extends SourceSplit> {


    ////////////////////// 信息查询类 //////////////////////

    /**
     * 获取此 Source 的当前并行度。 请注意，由于自动扩缩容，并行度可能会随时间变化。
     * 因此，SplitEnumerator 不应缓存此方法的返回值，而应始终调用此方法以获取最新的并行度。
     *
     * @return Source 的并行度。
     */
    int currentParallelism();

    /**
     * 获取当前已注册的读取器。映射关系是从子任务 ID 到读取器信息。
     *
     * <p>请注意，如果一个子任务有多个并发尝试，映射将包含该子任务的最早尝试。
     *    这是为了兼容性目的。建议改用 {@link #registeredReadersOfAttempts()}。
     *
     * @return 当前已注册的读取器。
     */
    Map<Integer, ReaderInfo> registeredReaders();



    // 注册和报告监控指标
    SplitEnumeratorMetricGroup metricGroup();


    ////////////////////// 分片分配类  //////////////////////


    /**
     * 一次性给多个 Reader 分配分片（更高效）
     * @param newSplitAssignments 要添加的新分片分配。
     */
    void assignSplits(SplitsAssignment<SplitT> newSplitAssignments);

    /**
     * 将一个分片分配给指定的 Reader
     *
     * <p>当分配多个分片时，在单次调用 {@link #assignSplits(SplitsAssignment)} 方法中分配所有分片会更高效。
     *
     * @param split 新分片
     * @param subtask 应接收分片的算子并行子任务的索引。
     */
    default void assignSplit(SplitT split, int subtask) {
        assignSplits(new SplitsAssignment<>(split, subtask));
    }

    /**
     * 通知指定 Reader 不会再收到新分片（用于有界流）
     *
     * @param subtask 应被通知不会再接收任何进一步分片的算子并行子任务的索引。
     */
    void signalNoMoreSplits(int subtask);


    ////////////////// 线程管理类  //////////////////

    /**
     *
     * 作用：在线程池中执行耗时操作，结果在事件循环线程中处理
     *
     * 线程模型：
     *
     * 事件循环线程                线程池                  事件循环线程
     *     │                       │                       │
     *     │ callAsync(...)        │                       │
     *     ├──────────────────────►│                       │
     *     │                       │ callable.call()       │
     *     │                       ├─┐                     │
     *     │                       │ │ 扫描文件系统          │
     *     │                       │ │ 查询数据库            │
     *     │                       │ │ 网络请求             │
     *     │                       │ └─► return result     │
     *     │                       │                       │
     *     │                       ├──────────────────────►│
     *     │                       │                       │ handler(result, null)
     *     │                       │                       ├─┐
     *     │                       │                       │ │ 更新 pendingSplits
     *     │                       │                       │ └─►
     *
     * <p>重要的是要确保 callable 不会修改任何共享状态，尤其是将成为 {@link SplitEnumerator#snapshotState(long)} 一部分的状态。否则，可能会出现意外行为。
     * <p>请注意，从处理器抛出的异常将导致作业失败。
     *
     * @param callable 要调用的 callable。
     * @param handler 处理 callable 返回值或抛出的异常的处理器。
     */
    <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler);

    /**
     * 作用：定期执行异步任务（如动态分片发现）
     *
     * <p>重要的是要确保 callable 不会修改任何共享状态，尤其是将成为{@link SplitEnumerator#snapshotState(long)} 一部分的状态。
     *    否则，可能会出现意外行为。
     *
     * <p>请注意，从处理器抛出的异常将导致作业失败。
     *
     * @param callable 要调用的 callable。
     * @param handler 处理 callable 返回值或抛出的异常的处理器。
     * @param initialDelayMillis 调用 callable 的初始延迟，以毫秒为单位。
     * @param periodMillis 两次调用 callable 之间的周期，以毫秒为单位。
     */
    <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler, long initialDelayMillis, long periodMillis);

    /**
     * 将外部触发的操作调度到事件循环线程执行（保证线程安全）。
     *
     * <p>当Enumerator 需要执行由某些外部事件触发的操作（如 assignSplits）时，这会很有用。
     *     例如，来自另一个源的水位线前进了，现在此源可以向等待的读取器分配分片。
     *     触发器可以从另一个源的协调器线程启动。
     * 此 API 允许在协调器线程中运行这种外部触发的操作，而不是使用锁来保证线程安全。因此，我们可以确保所有枚举器操作在单个协调器线程中串行化。
     *
     * <p>重要的是 runnable 不能阻塞。
     *
     * @param runnable 要执行的 runnable
     */
    void runInCoordinatorThread(Runnable runnable);


    /**
     * 向源读取器发送源事件。源读取器通过其子任务 ID 标识。
     *
     * @param subtaskId 要发送此事件的源读取器的子任务 ID。
     * @param event 要发送的源事件。
     */
    void sendEventToSourceReader(int subtaskId, SourceEvent event);

    /**
     * 向源读取器发送源事件。源读取器通过其子任务 ID 和尝试编号标识。
     * 它类似于 {@link #sendEventToSourceReader(int, SourceEvent)}，但它会感知要发送此事件的子任务执行尝试。
     *
     * <p>如果在子任务可以有多个并发执行尝试的情况下使用（例如，如果启用了推测执行），
     * {@link SplitEnumerator} 必须调用此方法而不是 {@link #sendEventToSourceReader(int, SourceEvent)}。
     * 否则，当分片枚举器尝试发送自定义源事件时将抛出错误。
     *
     * @param subtaskId 要发送此事件的源读取器的子任务 ID。
     * @param attemptNumber 要发送此事件的源读取器的尝试编号。
     * @param event 要发送的源事件。
     */
    default void sendEventToSourceReader(int subtaskId, int attemptNumber, SourceEvent event) {
        throw new UnsupportedOperationException();
    }


    /**
     * 获取所有子任务尝试的当前已注册读取器。
     * 映射关系是从子任务 ID 到一个映射，该映射将尝试映射到其读取器信息。
     *
     * @return 当前已注册的读取器。
     */
    default Map<Integer, Map<Integer, ReaderInfo>> registeredReadersOfAttempts() {
        throw new UnsupportedOperationException();
    }



    /**
     * 向 JM（作业管理器）报告此源当前是否正在处理积压数据。
     *
     * <p>当源正在处理积压数据时，意味着此源发出的记录已经过时，并且这些记录没有处理延迟要求。
     *    这允许下游算子优化吞吐量，而不是减少中间结果的延迟。
     *
     * <p>如果没有显式调用 API 来指定源的积压状态，则默认情况下源被视为 isProcessingBacklog=false。
     */
    @PublicEvolving
    default void setIsProcessingBacklog(boolean isProcessingBacklog) {
        throw new UnsupportedOperationException();
    }
}
