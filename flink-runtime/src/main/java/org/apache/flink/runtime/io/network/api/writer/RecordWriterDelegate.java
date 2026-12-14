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

package org.apache.flink.runtime.io.network.api.writer;

import org.apache.flink.core.io.IOReadableWritable;
import org.apache.flink.runtime.event.AbstractEvent;
import org.apache.flink.runtime.io.AvailabilityProvider;

import java.io.IOException;

/**
 * • {@link RecordWriter} 的委托/代理接口
 * • 为 task 处理器提供可用性检查功能
 * • 可能代表单个或多个 {@link RecordWriter} 实例
 *
 * 适配器模式 + 外观模式
 * ┌────────────────────────────────────────────┐
 * │         Task / OperatorChain               │
 * │   (只需要知道 RecordWriterDelegate)        │
 * └──────────────────┬─────────────────────────┘
 *                    ↓
 * ┌────────────────────────────────────────────┐
 * │      RecordWriterDelegate (接口)           │
 * │   统一接口：getRecordWriter(index)         │
 * └──────────────────┬─────────────────────────┘
 *                    ↓
 *        ┌───────────┴───────────┐
 *        ↓                       ↓
 * ┌──────────────────┐   ┌──────────────────────┐
 * │SingleRecordWriter│   │MultipleRecordWriters │
 * │  (单输出)         │   │  (多输出)             │
 * │  1个RecordWriter │   │  N个RecordWriter      │
 * └──────────────────┘   └──────────────────────┘
 *
 *
 * ### 3. 在系统中的位置
 *
 * ┌─────────────────────────────────────────────────┐
 * │              OperatorChain                       │
 * │  createChainOutputs(                             │
 * │      outputsInOrder,                             │
 * │      recordWriterDelegate, ◄── 我在这里！        │
 * │      ...                                         │
 * │  )                                               │
 * └──────────────────┬──────────────────────────────┘
 *                    ↓
 * ┌─────────────────────────────────────────────────┐
 * │         RecordWriterDelegate                     │
 * │  getRecordWriter(0) → RecordWriter[0]           │
 * │  getRecordWriter(1) → RecordWriter[1]           │
 * │  ...                                             │
 * └──────────────────┬──────────────────────────────┘
 *                    ↓
 * ┌─────────────────────────────────────────────────┐
 * │         RecordWriter[]                           │
 * │  每个对应一个网络输出                            │
 * └─────────────────────────────────────────────────┘
 *
 */
public interface RecordWriterDelegate<T extends IOReadableWritable>
        extends AvailabilityProvider, AutoCloseable {

    /**
     * 向所有内部的 RecordWriter 广播事件
     *
     * 典型事件：
     * • CheckpointBarrier（Checkpoint 屏障）
     * • EndOfPartitionEvent（分区结束事件）
     * • CancelCheckpointMarker（取消 Checkpoint）
     */
    void broadcastEvent(AbstractEvent event) throws IOException;

    /**
     * 根据索引获取对应的 RecordWriter
     *
     * 核心方法：用于创建 RecordWriterOutput
     */
    RecordWriter<T> getRecordWriter(int outputIndex);

    /** Sets the max overdraft buffer size of per gate. */
    void setMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate);
}
