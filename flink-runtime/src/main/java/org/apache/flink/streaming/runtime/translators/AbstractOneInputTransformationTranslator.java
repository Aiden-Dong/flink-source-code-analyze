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

package org.apache.flink.streaming.runtime.translators;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.graph.SimpleTransformationTranslator;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.PhysicalTransformation;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * A utility base class for one input {@link Transformation transformations} that provides a
 * function for configuring common graph properties.
 */
abstract class AbstractOneInputTransformationTranslator<IN, OUT, OP extends Transformation<OUT>>
        extends SimpleTransformationTranslator<OUT, OP> {

    protected Collection<Integer> translateInternal(
            final Transformation<OUT> transformation,                  // 当前要翻译的 Transformation
            final StreamOperatorFactory<OUT> operatorFactory,          // 当前 Transformation 的算子工厂
            final TypeInformation<IN> inputType,                       // 输入数据类型
            @Nullable final KeySelector<IN, ?> stateKeySelector,       // keyBy 的 key 选择器
            @Nullable final TypeInformation<?> stateKeyType,           // key 的类型
            final Context context ) {                                  // 翻译上下文

        checkNotNull(transformation);
        checkNotNull(operatorFactory);
        checkNotNull(inputType);
        checkNotNull(context);

        final StreamGraph streamGraph = context.getStreamGraph();                // 获取当前的 StreamGraph
        final String slotSharingGroup = context.getSlotSharingGroup();           // 当前的 Transformation 资源组标签
        final int transformationId = transformation.getId();                     // 当前 Transofrmation ID
        final ExecutionConfig executionConfig = streamGraph.getExecutionConfig();  // flink 配置


        // TODO-1 : 创建并且配置 StreamNode

        // 创建  StreamNode
        streamGraph.addOperator(
                transformationId,                         // transformation-id
                slotSharingGroup,                         // slot资源标签
                transformation.getCoLocationGroupKey(),   // co-localtion 资源标签
                operatorFactory,                          // 算子执行工厂
                inputType,                                // 输入类型
                transformation.getOutputType(),           // 输出类型
                transformation.getName());                // 操作算子名

        // StreamNode.attribute 属性设置
        streamGraph.setAttribute(transformationId, transformation.getAttribute());  // 设置属性

        // 设置 StreamNode 的 key 分区器跟key 序列化器（如果执行了 keyby）
        if (stateKeySelector != null) {
            TypeSerializer<?> keySerializer = stateKeyType.createSerializer(executionConfig.getSerializerConfig());
            streamGraph.setOneInputStateKey(transformationId, stateKeySelector, keySerializer);
        }

        // 设置 StreamNode 的 并行度
        int parallelism = transformation.getParallelism() != ExecutionConfig.PARALLELISM_DEFAULT
                        ? transformation.getParallelism()
                        : executionConfig.getParallelism();
        streamGraph.setParallelism(transformationId, parallelism, transformation.isParallelismConfigured());
        streamGraph.setMaxParallelism(transformationId, transformation.getMaxParallelism());

        // TODO-2 : 设置 StreamingNode 的入边

        final List<Transformation<?>> parentTransformations = transformation.getInputs();

        checkState(parentTransformations.size() == 1,
                "Expected exactly one input transformation but found " + parentTransformations.size());

        // 添加一个边 : 上游的 StreamNode -> 本 StreamNode
        for (Integer inputId : context.getStreamNodeIds(parentTransformations.get(0))) {
            streamGraph.addEdge(inputId, transformationId, 0);
        }

        if (transformation instanceof PhysicalTransformation) {
            streamGraph.setSupportsConcurrentExecutionAttempts(
                    transformationId,
                    ((PhysicalTransformation<OUT>) transformation).isSupportsConcurrentExecutionAttempts());
        }

        return Collections.singleton(transformationId);
    }
}
