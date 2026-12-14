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

package org.apache.flink.runtime.io.network.partition.consumer;

import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriter;
import org.apache.flink.runtime.checkpoint.channel.InputChannelInfo;
import org.apache.flink.runtime.event.TaskEvent;
import org.apache.flink.runtime.io.PullingAsyncDataInput;
import org.apache.flink.runtime.io.network.partition.ChannelStateHolder;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * 一个输入门消费单个产生的中间结果的一个或多个分区。
 *
 * <p>每个中间结果在其产生它的并行子任务之间进行分区；
 *    这些分区中的每一个都进一步划分为一个或多个子分区。
 *
 *  {@link org.apache.flink.runtime.io.network.partition.consumer.SingleInputGate}     : 核心实现 - 单个中间结果的消费者
 *  {@link org.apache.flink.runtime.io.network.partition.consumer.UnionInputGate}      : 组合多个InputGate
 *  {@link org.apache.flink.runtime.io.network.partition.consumer.IndexedInputGate}    : 带索引的包装器
 *
 * -----------------------------------------------------------------------------------------------------
 * ┌─────────────────────────────────────────────────┐
 * │            InputGate 生态协作图                   │
 * ├─────────────────────────────────────────────────┤
 * │                                                 │
 * │  上游                                            │
 * │  ResultPartition → ResultSubpartition           │
 * │         ↓                                       │
 * │  ═══════════ 网络/内存 ═══════════               │
 * │         ↓                                       │
 * │  InputChannel (RemoteInputChannel/Local)        │
 * │         ↓ 汇聚                                   │
 * │  SingleInputGate (PrioritizedDeque)             │
 * │         ↓ 包装                                  │
 * │  CheckpointedInputGate (Checkpoint拦截)         │
 * │         ↓ 反序列化                               │
 * │  StreamTaskNetworkInput                         │
 * │         ↓ 推送                                   │
 * │  DataOutput → Operator                          │
 * │                                                 │
 * └─────────────────────────────────────────────────┘
 * ----------------------------------------------------------------------------------------------------------
 * InputGate 在 StreamTask 中的地位:
 *   1. 唯一的网络数据入口 - 所有跨 Task 的数据都通过 InputGate 接收
 *   2. Checkpoint 的关键参与者 - 支持 barrier 对齐、Unaligned Checkpoint
 *   3. 反压机制的载体 - 通过 buffer 管理和 credit 机制实现反压
 *   4. 生命周期管理 - 从初始化、状态恢复、数据处理到结束的完整流程
 *
 * <p>例如，考虑一个 map-reduce 程序，其中 map 操作符产生数据，reduce 操作符消费产生的数据。
 *
 * <pre>{@code
 *     +-----+                  +---------------------+                  +--------+
 *     | Map |     = 产生 =>     |      中间结果        |     <= 消费 =     | Reduce |
 *     +-----+                  +---------------------+                  +--------+
 * }</pre>
 *
 * <p>当并行部署这样的程序时，中间结果将在其产生它的并行子任务之间进行分区；
 *    这些分区中的每一个都进一步划分为一个或多个子分区。
 *
 * <pre> {@code
 *                            中间结果
 *                    +------------------------------------------+
 *                    |                       +----------------+ |              +-----------------------+
 * +-------+          | +-------------+   +=> | 子分区 1        | | <=======+=== | 输入门 | Reduce 1      |
 * | Map 1 | ==>      | |  分区 1      | = |   +----------------+ |         |    +-----------------------+
 * +-------+          | +-------------+   +=> | 子分区 2        | | <==+    |
 *                    |                       +----------------+ |    |    |      子分区请求
 *                    |                                          |    |    |
 *                    |                      +----------------+  |    |    |
 * +-------+          | +-------------+  +=> | 子分区 1        |  | <==+====+
 * | Map 2 | ==>      | |  分区 2      | =|   +----------------+  |    |         +-----------------------+
 * +-------+          | +-------------+  +=> | 子分区 2        |  | <==+======== | 输入门 | Reduce 2      |
 *                    |                      +----------------+  |              +-----------------------+
 *                    +------------------------------------------+
 * }</pre>
 *
 * <p>在上述示例中，两个 map 子任务并行产生中间结果，生成两个分区（分区 1 和分区 2）。
 * 这些分区中的每一个都进一步划分为两个子分区——每个并行 reduce 子任务对应一个子分区。
 * 如图所示，每个 reduce 任务都会附加一个输入门。输入门提供其输入，该输入由中间结果的每个分区中的一个子分区组成。
 */
public abstract class InputGate
        implements PullingAsyncDataInput<BufferOrEvent>, AutoCloseable, ChannelStateHolder {

    protected final AvailabilityHelper availabilityHelper = new AvailabilityHelper();

    protected final AvailabilityHelper priorityAvailabilityHelper = new AvailabilityHelper();

    // 初始化 : 注入Unaligned Checkpoint的writer
    @Override
    public void setChannelStateWriter(ChannelStateWriter channelStateWriter) {
        for (int index = 0, numChannels = getNumberOfInputChannels();
                index < numChannels;
                index++) {
            final InputChannel channel = getChannel(index);
            if (channel instanceof ChannelStateHolder) {
                ((ChannelStateHolder) channel).setChannelStateWriter(channelStateWriter);
            }
        }
    }

    public abstract int getNumberOfInputChannels();

    // Checkpoint/结束检查 : 判断InputGate是否接收完所有数据
    public abstract boolean isFinished();

    /**
     * 数据处理循环 : 拉取BufferOrEvent
     */
    public abstract Optional<BufferOrEvent> getNext() throws IOException, InterruptedException;

    /**
     * 数据处理循环 : 拉取BufferOrEvent
     */
    public abstract Optional<BufferOrEvent> pollNext() throws IOException, InterruptedException;

    public abstract void sendTaskEvent(TaskEvent event) throws IOException;

    /**
     * @return a future that is completed if there are more records available. If there are more
     *     records available immediately, {@link #AVAILABLE} should be returned. Previously returned
     *     not completed futures should become completed once there are more records available.
     */
    @Override
    public CompletableFuture<?> getAvailableFuture() {
        return availabilityHelper.getAvailableFuture();
    }

    public abstract void resumeGateConsumption() throws IOException;

    public abstract void resumeConsumption(InputChannelInfo channelInfo) throws IOException;

    public abstract void acknowledgeAllRecordsProcessed(InputChannelInfo channelInfo)
            throws IOException;

    /** Returns the channel of this gate. */
    public abstract InputChannel getChannel(int channelIndex);

    /** Returns the channel infos of this gate. */
    public List<InputChannelInfo> getChannelInfos() {
        return IntStream.range(0, getNumberOfInputChannels())
                .mapToObj(index -> getChannel(index).getChannelInfo())
                .collect(Collectors.toList());
    }

    /**
     * Notifies when a priority event has been enqueued. If this future is queried from task thread,
     * it is guaranteed that a priority event is available and retrieved through {@link #getNext()}.
     */
    public CompletableFuture<?> getPriorityEventAvailableFuture() {
        return priorityAvailabilityHelper.getAvailableFuture();
    }

    // Task 部署 : 设置InputGate（重量级初始化）
    public abstract void setup() throws IOException;

    // 状态恢复完成后 : 向上游请求数据连接
    public abstract void requestPartitions() throws IOException;

    // 数据不可用时 : 返回Future，数据到达时完成
    public abstract CompletableFuture<Void> getStateConsumedFuture();

    public abstract void finishReadRecoveredState() throws IOException;

    /** Simple pojo for INPUT, DATA and moreAvailable. */
    protected static class InputWithData<INPUT, DATA> {
        protected final INPUT input;
        protected final DATA data;
        protected final boolean moreAvailable;
        protected final boolean morePriorityEvents;

        InputWithData(INPUT input, DATA data, boolean moreAvailable, boolean morePriorityEvents) {
            this.input = checkNotNull(input);
            this.data = checkNotNull(data);
            this.moreAvailable = moreAvailable;
            this.morePriorityEvents = morePriorityEvents;
        }

        @Override
        public String toString() {
            return "InputWithData{"
                    + "input="
                    + input
                    + ", data="
                    + data
                    + ", moreAvailable="
                    + moreAvailable
                    + ", morePriorityEvents="
                    + morePriorityEvents
                    + '}';
        }
    }

}
