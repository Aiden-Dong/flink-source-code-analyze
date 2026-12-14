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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.Serializable;

/**
 * StreamOperator 是 Flink 流处理的**核心算子接口**，定义了所有流处理算子的基本行为规范
 *
 * 流算子的基本接口。实现者会实现 {@link org.apache.flink.streaming.api.operators.OneInputStreamOperator}
 * 或 {@link org.apache.flink.streaming.api.operators.TwoInputStreamOperator} 之一来创建处理元素的算子。
 *
 * <p>类 {@link org.apache.flink.streaming.api.operators.AbstractStreamOperator} 为生命周期和
 * 属性方法提供了默认实现。
 *
 * <p>{@code StreamOperator} 的方法保证不会被并发调用。此外，如果使用定时器服务，定时器回调也保证
 * 不会与 {@code StreamOperator} 上的方法并发调用。
 *
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │          DataStream API → StreamOperator 映射表                      │
 * ├─────────────────────────────────────────────────────────────────────┤
 * │                                                                     │
 * │  用户 API                        →    StreamOperator                 │
 * │  ───────────────────────────────────────────────────────────────────│
 * │                                                                     │
 * │  .socketTextStream(...)         →    SocketSourceOperator           │
 * │  .fromSource(...)               →    SourceOperator                 │
 * │  .fromElements(...)             →    FromElementsOperator           │
 * │                                                                     │
 * │  .map(MapFunction)              →    StreamMap                      │
 * │  .flatMap(FlatMapFunction)      →    StreamFlatMap                  │
 * │  .filter(FilterFunction)        →    StreamFilter                   │
 * │                                                                     │
 * │  .keyBy(...).reduce(...)        →    StreamGroupedReduce            │
 * │  .keyBy(...).sum(...)           →    StreamGroupedFold              │
 * │                                                                     │
 * │  .window(...)                   →    WindowOperator                 │
 * │  .process(ProcessFunction)      →    ProcessOperator                │
 * │  .processElement(...)           →    KeyedProcessOperator           │
 * │                                                                     │
 * │  .union(...)                    →    (无独立算子，直接连接)            │
 * │  .connect(...).process(...)     →    TwoInputStreamOperator         │
 * │                                                                     │
 * │  .print()                       →    PrintSinkOperator              │
 * │  .addSink(SinkFunction)         →    StreamSink                     │
 * │  .sinkTo(Sink)                  →    SinkOperator                   │
 * │                                                                     │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 * StreamOperator 只是一个**基础接口**，定义了生命周期和状态管理的规范，但**不包含具体的数据处理逻辑**。
 * 真正的处理逻辑在子接口中：
 *
 * 1. OneInputStreamOperator<IN, OUT> - 单输入算子
 *      void processElement(StreamRecord<IN> element) throws Exception;
 *      void processWatermark(Watermark mark) throws Exception;
 *
 * 2. TwoInputStreamOperator<IN1, IN2, OUT> - 双输入算子
 *      void processElement1(StreamRecord<IN1> element) throws Exception;
 *      void processElement2(StreamRecord<IN2> element) throws Exception;
 *
 *
 * @param <OUT> The output type of the operator
 */
@PublicEvolving
public interface StreamOperator<OUT> extends CheckpointListener, KeyContext, Serializable {

    // ------------------------------------------------------------------------
    //  life cycle
    // ------------------------------------------------------------------------

    /**
     * • 作用：算子初始化逻辑，比如初始化连接、加载模型、注册定时器等
     * • 调用时机：Task 启动后，第一条数据到来之前调用。恢复场景下，会从 tail operator 到 head operator 依次调用，确保恢复数据的顺序性
     */
    void open() throws Exception;

    /**
     * • 作用：数据处理结束时，flush 所有缓冲数据到下游
     * • 调用时机：所有输入数据处理完毕后（收到 EOF）调用，此后不能再向下游发送数据
     * • 注意：不能在这里做事务提交等 side effect，只做数据 flush；资源释放放到 close() 里
     */
    void finish() throws Exception;

    /**
     * • 作用：释放算子持有的所有外部资源（连接、文件句柄等）
     * • 调用时机：无论正常结束还是异常/取消，都会调用。是生命周期的最后一步
     * • 注意：此时不能再 emit 数据
     */
    void close() throws Exception;

    // ------------------------------------------------------------------------
    //  state snapshots
    // ------------------------------------------------------------------------

    /**
     * • 作用：在发出 checkpoint barrier 之前，把一些轻量的 transient state flush 到下游（而不是持久化到状态后端）
     * • 调用时机：checkpoint 触发时，发出 barrier 之前，在同步阶段执行
     * • 典型场景：pre-aggregation 算子把预聚合结果提前发下去，避免 checkpoint 这部分状态
     * • 注意：这里是同步阶段，不要做重操作，否则影响 checkpoint 延迟
     */
    void prepareSnapshotPreBarrier(long checkpointId) throws Exception;

    /**
     * • 作用：真正做状态快照，把算子状态持久化到状态后端
     * • 调用时机：prepareSnapshotPreBarrier 之后，返回一个 OperatorSnapshotFutures，异步部分可以在后台线程完成
     */
    OperatorSnapshotFutures snapshotState(
            long checkpointId,
            long timestamp, CheckpointOptions checkpointOptions, CheckpointStreamFactory storageLocation) throws Exception;

    /**
     * • 作用：初始化算子状态，包括从 checkpoint 恢复状态
     * • 调用时机：open() 之前调用，提供状态初始化的上下文
     *  */
    void initializeState(StreamTaskStateInitializer streamTaskStateManager) throws Exception;

    // ------------------------------------------------------------------------
    //  miscellaneous
    // ------------------------------------------------------------------------


    // • 作用：在处理 record 之前，设置当前的 KeyContext（即当前 key），使得 keyed state 能正确路由
    // • 调用时机：每条 record 处理前由框架自动调用，用户一般不需要关心
    // • 1 对应第一条输入流，2 对应 TwoInputStreamOperator 的第二条输入流
    void setKeyContextElement1(StreamRecord<?> record) throws Exception;
    void setKeyContextElement2(StreamRecord<?> record) throws Exception;

    // 作用：返回该算子的 metrics 组，用于注册和上报指标
    OperatorMetricGroup getMetricGroup();

    // 作用：返回算子唯一 ID，用于 checkpoint 状态的对应和恢复
    OperatorID getOperatorID();

    /**
     * 作用：返回算子的属性描述（如是否是 internal sorter 等），供框架做优化决策
     * • 默认返回空属性，有特殊需求的算子可以 override
     */
    @Experimental
    default OperatorAttributes getOperatorAttributes() {
        return new OperatorAttributesBuilder().build();
    }
}
