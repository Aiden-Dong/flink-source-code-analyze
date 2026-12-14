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

package org.apache.flink.streaming.runtime.io;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.event.AbstractEvent;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.runtime.io.network.api.CheckpointBarrier;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.watermark.InternalWatermark;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.metrics.WatermarkGauge;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamElement;
import org.apache.flink.streaming.runtime.streamrecord.StreamElementSerializer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.OutputWithChainingCheck;
import org.apache.flink.streaming.runtime.tasks.WatermarkGaugeExposingOutput;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.apache.flink.util.Preconditions.checkNotNull;

/*************************************************************************************************
 * Output 接口的实现，使用 {@link RecordWriter} 发送数据
 * RecordWriterOutput 是 OperatorChain 与网络层之间的桥梁，负责将 operator 的输出通过网络发送到下游 Task。
 *
 * ┌────────────────────────────────────────────────────────────────┐
 * │                     OperatorChain (Task1)                      │
 * ├────────────────────────────────────────────────────────────────┤
 * │                                                                │
 * │  MapOperator                                                   │
 * │      ↓ output.collect()                                        │
 * │  ChainingOutput (chain 内部)                                    │
 * │      ↓ 直接方法调用                                              │
 * │  FilterOperator                                                │
 * │      ↓ output.collect()                                        │
 * │  RecordWriterOutput ◄─── 我在这里！                              │
 * │      ↓ 序列化 + 网络发送                                          │
 * └──────┼─────────────────────────────────────────────────────────┘
 *        │
 *        ↓ 网络传输（TCP/Netty）
 *        │
 * ┌──────┼──────────────────────────────────────────────────────────┐
 * │      ↓                                                          │
 * │  NetworkInput (Task2)                                           │
 * │      ↓                                                          │
 * │  OperatorChain                                                  │
 * └─────────────────────────────────────────────────────────────────┘
 *
 * 核心定位：
 *    • 这是 OperatorChain 中**跨网络发送数据**的输出实现
 *    • 与 ChainingOutput（chain 内部）相对应
 *    • 负责将数据序列化并通过网络发送到下游 Task
 *************************************************************************************************/
@Internal
public class RecordWriterOutput<OUT> implements WatermarkGaugeExposingOutput<StreamRecord<OUT>>,
                OutputWithChainingCheck<StreamRecord<OUT>> {

    private static final Logger LOG = LoggerFactory.getLogger(RecordWriterOutput.class);

    // 底层的网络记录写入器
    // 作用：
    //    • 负责将序列化后的数据写入网络缓冲区
    //    • 管理下游的多个子分区（subpartition）
    //    • 提供各种发送模式（单播、广播、随机）
    private RecordWriter<SerializationDelegate<StreamElement>> recordWriter;

    // 序列化委托对象
    //  • 封装了 StreamElementSerializer
    //  • 避免每次发送都创建序列化对象
    //  • 复用序列化逻辑
    private SerializationDelegate<StreamElement> serializationDelegate;

    // 是否支持非对齐 checkpoint
    // 作用：
    //  • 影响 checkpoint barrier 的发送方式
    //  • 非对齐 checkpoint 可以降低延迟，但增加状态大小
    private final boolean supportsUnalignedCheckpoints;

    // 侧输出标签（Side Output Tag）
    // 作用：
    //  • 标识这是主输出还是侧输出
    //  • 如果不为 null，表示这是侧输出
    //  • 用于过滤：只处理匹配的输出
    private final OutputTag outputTag;

    // Watermark 监控指标
    //  • 记录通过此输出的最新 watermark 值
    //  • 提供给监控系统（Flink UI、Metrics）
    private final WatermarkGauge watermarkGauge = new WatermarkGauge();

    // 当前 watermark 状态（ACTIVE / IDLE）
    private WatermarkStatus announcedStatus = WatermarkStatus.ACTIVE;

    // 输出记录计数器
    private Counter numRecordsOut = new SimpleCounter();

    @SuppressWarnings("unchecked")
    public RecordWriterOutput(
            RecordWriter<SerializationDelegate<StreamRecord<OUT>>> recordWriter,
            TypeSerializer<OUT> outSerializer,
            OutputTag outputTag,
            boolean supportsUnalignedCheckpoints) {

        checkNotNull(recordWriter);
        this.outputTag = outputTag;

        // 为什么需要类型转换？
        //  • 原始类型：RecordWriter<SerializationDelegate<StreamRecord<OUT>>>
        //  • 需要发送多种类型：StreamRecord、Watermark、LatencyMarker 等
        //  • 统一为父类型：StreamElement（所有流元素的基类）
        this.recordWriter = (RecordWriter<SerializationDelegate<StreamElement>>) (RecordWriter<?>) recordWriter;

        TypeSerializer<StreamElement> outRecordSerializer = new StreamElementSerializer<>(outSerializer);

        if (outSerializer != null) {
            serializationDelegate = new SerializationDelegate<>(outRecordSerializer);
        }

        this.supportsUnalignedCheckpoints = supportsUnalignedCheckpoints;
    }

    // 接收上游 operator 的主输出数据
    @Override
    public void collect(StreamRecord<OUT> record) {
        if (collectAndCheckIfChained(record)) {
            numRecordsOut.inc();
        }
    }

    // 接收上游 operator 的侧输出数据
    @Override
    public <X> void collect(OutputTag<X> outputTag, StreamRecord<X> record) {
        if (collectAndCheckIfChained(outputTag, record)) {
            numRecordsOut.inc();
        }
    }

    @Override
    public boolean collectAndCheckIfChained(StreamRecord<OUT> record) {
        if (this.outputTag != null) {
            // we are not responsible for emitting to the main output.
            return false;
        }

        pushToRecordWriter(record);
        return true;
    }

    @Override
    public <X> boolean collectAndCheckIfChained(OutputTag<X> outputTag, StreamRecord<X> record) {
        if (!OutputTag.isResponsibleFor(this.outputTag, outputTag)) {
            // we are not responsible for emitting to the side-output specified by this
            // OutputTag.
            return false;
        }

        pushToRecordWriter(record);
        return true;
    }

    /***
     * 真正执行序列化和网络发送
     *
     * 执行流程：
     * 1. 序列化准备：将 record 设置到 serializationDelegate
     * 2. 网络发送：调用 recordWriter.emit() 写入网络缓冲区
     * 3. 异常处理：将 IOException 包装为 UncheckedIOException
     */
    private <X> void pushToRecordWriter(StreamRecord<X> record) {
        serializationDelegate.setInstance(record);

        try {
            recordWriter.emit(serializationDelegate);
        } catch (IOException e) {
            throw new UncheckedIOException(e.getMessage(), e);
        }
    }

    @Override
    public void emitWatermark(Watermark mark) {
        if (announcedStatus.isIdle()) {
            return;
        }

        watermarkGauge.setCurrentWatermark(mark.getTimestamp());

        if (recordWriter.isSubpartitionDerivable()) {
            serializationDelegate.setInstance(mark);

            try {
                recordWriter.broadcastEmit(serializationDelegate);
            } catch (IOException e) {
                throw new UncheckedIOException(e.getMessage(), e);
            }
        } else {
            for (int i = 0; i < recordWriter.getNumberOfSubpartitions(); i++) {
                serializationDelegate.setInstance(new InternalWatermark(mark.getTimestamp(), i));

                try {
                    recordWriter.emit(serializationDelegate, i);
                } catch (IOException e) {
                    throw new UncheckedIOException(e.getMessage(), e);
                }
            }
        }
    }

    @Override
    public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {
        if (!announcedStatus.equals(watermarkStatus)) {
            announcedStatus = watermarkStatus;
            serializationDelegate.setInstance(watermarkStatus);
            try {
                recordWriter.broadcastEmit(serializationDelegate);
            } catch (IOException e) {
                throw new UncheckedIOException(e.getMessage(), e);
            }
        }
    }

    @Override
    public void emitLatencyMarker(LatencyMarker latencyMarker) {
        serializationDelegate.setInstance(latencyMarker);

        try {
            recordWriter.randomEmit(serializationDelegate);
        } catch (IOException e) {
            throw new UncheckedIOException(e.getMessage(), e);
        }
    }

    public void setNumRecordsOut(Counter numRecordsOut) {
        this.numRecordsOut = checkNotNull(numRecordsOut);
    }

    public void broadcastEvent(AbstractEvent event, boolean isPriorityEvent) throws IOException {
        if (event instanceof CheckpointBarrier && !supportsUnalignedCheckpoints) {
            final CheckpointBarrier barrier = (CheckpointBarrier) event;
            event = barrier.withOptions(barrier.getCheckpointOptions().withUnalignedUnsupported());
            isPriorityEvent = false;
        }
        recordWriter.broadcastEvent(event, isPriorityEvent);
    }

    public void alignedBarrierTimeout(long checkpointId) throws IOException {
        recordWriter.alignedBarrierTimeout(checkpointId);
    }

    public void abortCheckpoint(long checkpointId, CheckpointException cause) {
        recordWriter.abortCheckpoint(checkpointId, cause);
    }

    public void flush() throws IOException {
        recordWriter.flushAll();
    }

    @Override
    public void close() {
        recordWriter.close();
    }

    @Override
    public Gauge<Long> getWatermarkGauge() {
        return watermarkGauge;
    }

    @Override
    public void emitRecordAttributes(RecordAttributes recordAttributes) {
        if (!recordWriter.isSubpartitionDerivable()) {
            LOG.warn(
                    recordAttributes
                            + " will be ignored, because its correctness cannot not be "
                            + "guaranteed when the subpartition information is not derivable.");
            return;
        }

        try {
            serializationDelegate.setInstance(recordAttributes);
            recordWriter.broadcastEmit(serializationDelegate);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void emitWatermark(WatermarkEvent watermark) {
        if (!recordWriter.isSubpartitionDerivable()) {
            LOG.warn(
                    watermark
                            + " will be ignored, because its correctness cannot not be "
                            + "guaranteed when the subpartition information is not derivable.");
            return;
        }

        try {
            recordWriter.broadcastEvent(watermark, false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
