/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package org.apache.flink.streaming.api.transformations;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.operators.ChainingStrategy;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link PhysicalTransformation} for {@link Source}.
 *
 * <OUT>      -  source 产出的记录类型
 * <SplitT>   -  数据分片类型（如 Kafka 的一个 partition、文件的一个 split）
 * <EnumChkT> -  SplitEnumerator 的 checkpoint 状态类型
 * */
@Internal
public class SourceTransformation<OUT, SplitT extends SourceSplit, EnumChkT>
        extends TransformationWithLineage<OUT> implements WithBoundedness {

    private final Source<OUT, SplitT, EnumChkT> source;            // 真正的数据源（FLIP-27）
    private final WatermarkStrategy<OUT> watermarkStrategy;        // 水位线策略

    // Chain策略（默认允许chain）:
    //   - ALWAYS: 强制chain
    //   - NEVER: 禁止chain
    //   - HEAD: 只能作为chain的头部
    //   - HEAD_WITH_SOURCES: 可以chain到source
    private ChainingStrategy chainingStrategy = ChainingStrategy.DEFAULT_CHAINING_STRATEGY;  // 算子链策略
    private @Nullable String coordinatorListeningID;              // 协调器监听器 ID

    public SourceTransformation(String name, Source<OUT, SplitT, EnumChkT> source,
            WatermarkStrategy<OUT> watermarkStrategy, TypeInformation<OUT> outputType, int parallelism) {

        super(name, outputType, parallelism);
        this.source = source;
        this.watermarkStrategy = watermarkStrategy;
        this.extractLineageVertex();
    }

    public SourceTransformation(String name, Source<OUT, SplitT, EnumChkT> source,
            WatermarkStrategy<OUT> watermarkStrategy, TypeInformation<OUT> outputType, int parallelism, boolean parallelismConfigured) {

        super(name, outputType, parallelism, parallelismConfigured);
        this.source = source;
        this.watermarkStrategy = watermarkStrategy;
        this.extractLineageVertex();

    }

    public Source<OUT, SplitT, EnumChkT> getSource() {
        return source;
    }

    public WatermarkStrategy<OUT> getWatermarkStrategy() {
        return watermarkStrategy;
    }

    @Override
    public Boundedness getBoundedness() {
        return source.getBoundedness();
    }

    // 返回当前Transformation节点的**所有传递前驱（transitive predecessors）**，
    // 即从当前节点向上游追溯，能够到达的所有Transformation节点（包括自己）
    @Override
    protected List<Transformation<?>> getTransitivePredecessorsInternal() {
        return Collections.singletonList(this);
    }

    // Source 类型没有上游
    @Override
    public List<Transformation<?>> getInputs() {
        return Collections.emptyList();
    }

    @Override
    public void setChainingStrategy(ChainingStrategy chainingStrategy) {
        this.chainingStrategy = checkNotNull(chainingStrategy);
    }

    public ChainingStrategy getChainingStrategy() {
        return chainingStrategy;
    }

    public void setCoordinatorListeningID(@Nullable String coordinatorListeningID) {
        this.coordinatorListeningID = coordinatorListeningID;
    }

    @Nullable
    public String getCoordinatorListeningID() {
        return coordinatorListeningID;
    }

    private void extractLineageVertex() {
        if (source instanceof LineageVertexProvider) {
            setLineageVertex(((LineageVertexProvider) source).getLineageVertex());
        }
    }
}
