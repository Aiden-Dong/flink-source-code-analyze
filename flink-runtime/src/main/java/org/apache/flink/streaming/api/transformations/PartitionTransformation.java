/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.api.transformations;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;

import org.apache.flink.shaded.guava33.com.google.common.collect.Lists;

import java.util.Collections;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 *
 * 代表数据流中的**分区策略变更节点**，指定上游数据如何路由到下游算子的不同并行实例。
 *
 * 存在意义:
 * • Flink的分布式计算需要在不同Task之间传输数据
 * • **这不是物理算子**，而是**虚拟转换**（virtual transformation）
 * • 只影响上游算子如何连接到下游算子，不会创建实际的运算逻辑
 * • 在StreamGraph生成时，会转换为StreamEdge的分区策略配置
 * • 在运行时，由RecordWriter根据分区策略选择目标channel
 *
 * <p>这不会创建物理操作，它只影响上游操作如何连接到下游操作。
 *
 * {@code
 *  dataStream
 *     .keyBy(x -> x.key)        // 创建 PartitionTransformation(KeyGroupPartitioner)
 *     .shuffle()                // 创建 PartitionTransformation(ShufflePartitioner)
 *     .rebalance()              // 创建 PartitionTransformation(RebalancePartitioner)
 *     .rescale()                // 创建 PartitionTransformation(RescalePartitioner)
 *     .broadcast()              // 创建 PartitionTransformation(BroadcastPartitioner)
 *     .forward()                // 创建 PartitionTransformation(ForwardPartitioner)
 * }
 *
 * @param <T> 此 {@link PartitionTransformation} 产生的元素类型
 */
@Internal
public class PartitionTransformation<T> extends Transformation<T> {

    private final Transformation<T> input;    // 上游 Transformation
    private final StreamPartitioner<T> partitioner;
    private final StreamExchangeMode exchangeMode;


    public PartitionTransformation(Transformation<T> input, StreamPartitioner<T> partitioner) {
        this(input, partitioner, StreamExchangeMode.UNDEFINED);
    }

    public PartitionTransformation(
            Transformation<T> input,
            StreamPartitioner<T> partitioner,
            StreamExchangeMode exchangeMode) {
        super("Partition", input.getOutputType(), input.getParallelism());
        this.input = input;
        this.partitioner = partitioner;
        this.exchangeMode = checkNotNull(exchangeMode);
    }

    /**
     * 获取分区策略
     */
    public StreamPartitioner<T> getPartitioner() {
        return partitioner;
    }

    /** Returns the {@link StreamExchangeMode} of this {@link PartitionTransformation}. */
    public StreamExchangeMode getExchangeMode() {
        return exchangeMode;
    }

    @Override
    protected List<Transformation<?>> getTransitivePredecessorsInternal() {
        List<Transformation<?>> result = Lists.newArrayList();
        result.add(this);
        result.addAll(input.getTransitivePredecessors());
        return result;
    }

    // 上游 Transformation 信息
    @Override
    public List<Transformation<?>> getInputs() {
        return Collections.singletonList(input);
    }
}
