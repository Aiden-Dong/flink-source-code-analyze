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
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * 流式输出接口（扩展流式特性）
 * {@link org.apache.flink.streaming.api.operators.StreamOperator} 会被提供此接口的对象，
 * 用于从算子中发送元素和其他消息，例如屏障（barrier）和水位线（watermark）。
 *
 * 用与 Chain内部的数据发送管道 {@link org.apache.flink.streaming.runtime.tasks.ChainingOutput}
 * 用于 Chain之间的数据网络通道 {@link org.apache.flink.streaming.runtime.io.RecordWriterOutput}
 *
 * @param <T> 可以发送的元素类型.
 */
@PublicEvolving
public interface Output<T> extends Collector<T> {

    /***
     *
     * 作用：发送watermark到下游，标记事件时间进度
     *
     * 核心概念：
     * • Watermark 表示"时间戳 ≤ watermark 的事件都已到达"
     * • 用于触发基于事件时间的窗口计算
     * • 单调递增（不能回退）
     *
     * 使用场景：
     * {@code
     *   // Source operator定期生成watermark
     *   output.emitWatermark(new Watermark(currentMaxTimestamp - allowedLateness));
     * }
     *
     * 实现示例（ChainingOutput）：
     * @Override
     * public void emitWatermark(Watermark mark) {
     *     watermarkGauge.setCurrentWatermark(mark.getTimestamp());  // 更新监控
     *     input.processWatermark(mark);  // 传递给下游operator
     * }
     * @param mark
     */
    void emitWatermark(Watermark mark);


    /***
     * 作用：发送watermark状态（ACTIVE / IDLE）
     *
     * 核心概念：
     * • ACTIVE：数据流活跃，watermark有效
     * • IDLE：数据流空闲，下游不应等待此流的watermark
     *
     * 使用场景：
     * {@code
     *   // Source在一段时间没有数据时标记为IDLE
     *   if (noDataFor(idleTimeout)) {
     *     output.emitWatermarkStatus(WatermarkStatus.IDLE);
     *   }
     * }
     */
    void emitWatermarkStatus(WatermarkStatus watermarkStatus);

    /***
     * 作用：发送数据到**侧输出流**（Side Output）
     *
     * 核心概念：
     * • 主输出：operator的正常输出
     * • 侧输出：额外的输出流，用于分流数据
     *
     * 参数：
     * • outputTag：标识侧输出流的标签
     * • record：要发送到侧输出的数据
     *
     * 使用场景：
     * {@code
     *     // 在ProcessFunction中使用侧输出
     *     OutputTag<String> lateDataTag = new OutputTag<String>("late-data"){};
     *
     *     public void processElement(StreamRecord<String> element, Context ctx, Collector<String> out) {
     *         if (element.getTimestamp() < ctx.getCurrentWatermark()) {
     *             ctx.output(lateDataTag, element);  // 迟到数据发送到侧输出
     *         } else {
     *             out.collect(element);  // 正常数据发送到主输出
     *         }

     *     }
     * }
     *
     *实现示例（ChainingOutput）：
     * {@code
     *
     *    @Override
     *    public <X> void collect(OutputTag<X> outputTag, StreamRecord<X> record) {
     *       if (OutputTag.isResponsibleFor(this.outputTag, outputTag)) {
     *         pushToOperator(record);  // 只处理匹配的outputTag
     *       }
     *    }
     * }
     */
    <X> void collect(OutputTag<X> outputTag, StreamRecord<X> record);

    /***
     * 作用：发送延迟标记，用于测量端到端延迟
     *
     * 核心概念：
     * • LatencyMarker 包含创建时间戳和operator ID
     * • 随数据流传播，不影响业务逻辑
     * • 用于监控系统延迟
     *
     * 使用场景：
     * {@code
     *     // Source定期发送LatencyMarker
     *     output.emitLatencyMarker(new LatencyMarker(System.currentTimeMillis(), operatorId, subtaskIndex));
     * }
     *
     * 实现示例（RecordWriterOutput）：
     *
     * {@code
     *     @Override
     *     public void emitLatencyMarker(LatencyMarker latencyMarker) {
     *         serializationDelegate.setInstance(latencyMarker);
     *         recordWriter.randomEmit(serializationDelegate);  // 随机发送到一个分区
     *     }
     * }
     */
    void emitLatencyMarker(LatencyMarker latencyMarker);

    /**
     * 作用：发送记录属性元数据（如backlog状态）
     *
     * 核心概念：
     * • RecordAttributes 携带记录的元信息
     * • 例如：是否是积压数据（backlog）
     *
     * 使用场景：
     * {@code
     *   // Source通知下游当前是否有积压
     *   output.emitRecordAttributes(new RecordAttributes(isBacklog));
     * }
     */
    @Experimental
    void emitRecordAttributes(RecordAttributes recordAttributes);

    /**
     * 作用：发送新版本的watermark事件（包装在WatermarkEvent中）
     * 这是Flink正在演进的新API，可能未来会替代旧的 emitWatermark(Watermark mark)。
     */
    @Experimental
    void emitWatermark(WatermarkEvent watermark);
}
