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

package org.apache.flink.streaming.api.graph;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.util.OutputTag;

import java.io.Serializable;
import java.util.Objects;

/**
 *
 * NonChainedOutput 就是描述非 chain 输出（跨网络输出）的元信息/配置对象
 *
 * ┌─────────────────────────────────────────────────────┐
 * │              JobGraph 构建阶段 (Client/JobManager)   │
 * ├─────────────────────────────────────────────────────┤
 * │                                                     │
 * │  StreamEdge (non-chainable)                         │
 * │      ↓                                              │
 * │  转换为 NonChainedOutput (元信息)                     │
 * │      ↓                                              │
 * │  序列化到 StreamConfig                               │
 * │      ↓                                              │
 * │  发送到 TaskManager                                  │
 * │                                                     │
 * └─────────────────────────────────────────────────────┘
 *                     ↓
 * ┌─────────────────────────────────────────────────────┐
 * │              Task 运行阶段 (TaskManager)             │
 * ├─────────────────────────────────────────────────────┤
 * │                                                     │
 * │  反序列化 NonChainedOutput (元信息)                   │
 * │      ↓                                              │
 * │  根据元信息创建 RecordWriterOutput (实际对象)           │
 * │      ↓                                              │
 * │  RecordWriterOutput 使用元信息:                       │
 * │    - dataSetId → 确定目标分区                         │
 * │    - partitioner → 创建 ChannelSelector              │
 * │    - bufferTimeout → 设置刷新策略                     │
 * │    - supportsUnalignedCheckpoints → 配置checkpoint   │
 * │                                                     │
 * └─────────────────────────────────────────────────────┘
 */
@Internal
public class NonChainedOutput implements Serializable {

    private static final long serialVersionUID = 1L;

    private final IntermediateDataSetID dataSetId;           // 数据集 ID
    private StreamPartitioner<?> partitioner;                // 数据分区器
    private ResultPartitionType partitionType;               // 分区类型

    private final int sourceNodeId;                          // 生产这个数据集的节点ID
    private final int consumerParallelism;                   // 数据集的下游并行度

    private final OutputTag<?> outputTag;                    // 侧输出的标签信息（默认 null）

    private final long bufferTimeout;                        // 缓冲超时时间
    private final boolean supportsUnalignedCheckpoints;      // 是否支持非对齐 checkpoint

    private final int consumerMaxParallelism;
    private final boolean isPersistentDataSet;

    public NonChainedOutput(
            boolean supportsUnalignedCheckpoints,
            int sourceNodeId,
            int consumerParallelism,
            int consumerMaxParallelism,
            long bufferTimeout,
            boolean isPersistentDataSet,
            IntermediateDataSetID dataSetId,
            OutputTag<?> outputTag,
            StreamPartitioner<?> partitioner,
            ResultPartitionType partitionType) {
        this.supportsUnalignedCheckpoints = supportsUnalignedCheckpoints;
        this.sourceNodeId = sourceNodeId;
        this.consumerParallelism = consumerParallelism;
        this.consumerMaxParallelism = consumerMaxParallelism;
        this.bufferTimeout = bufferTimeout;
        this.isPersistentDataSet = isPersistentDataSet;
        this.dataSetId = dataSetId;
        this.outputTag = outputTag;
        this.partitioner = partitioner;
        this.partitionType = partitionType;
    }

    public boolean supportsUnalignedCheckpoints() {
        return supportsUnalignedCheckpoints;
    }

    public int getSourceNodeId() {
        return sourceNodeId;
    }

    public int getConsumerParallelism() {
        return consumerParallelism;
    }

    public int getConsumerMaxParallelism() {
        return consumerMaxParallelism;
    }

    public long getBufferTimeout() {
        return bufferTimeout;
    }

    public IntermediateDataSetID getDataSetId() {
        return dataSetId;
    }

    public IntermediateDataSetID getPersistentDataSetId() {
        return isPersistentDataSet ? dataSetId : null;
    }

    public OutputTag<?> getOutputTag() {
        return outputTag;
    }

    public void setPartitioner(StreamPartitioner<?> partitioner) {
        this.partitioner = partitioner;
    }

    public void setPartitionType(ResultPartitionType partitionType) {
        this.partitionType = partitionType;
    }

    public StreamPartitioner<?> getPartitioner() {
        return partitioner;
    }

    public ResultPartitionType getPartitionType() {
        return partitionType;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        NonChainedOutput output = (NonChainedOutput) o;
        return Objects.equals(dataSetId, output.dataSetId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dataSetId);
    }
}
