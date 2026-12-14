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

package org.apache.flink.streaming.runtime.translators;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.TransformationTranslator;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;

import java.util.Collection;

/**
 * 用于 {@link OneInputTransformation} 的 {@link TransformationTranslator}。
 *
 * @param <IN> 要转换的 transformation 的输入 {@code Transformation} 中元素的类型。
 * @param <OUT> 所提供的 {@code OneInputTransformation} 产生的元素类型。
 */

@Internal
public final class OneInputTransformationTranslator<IN, OUT>
        extends AbstractOneInputTransformationTranslator<IN, OUT, OneInputTransformation<IN, OUT>> {

    @Override
    public Collection<Integer> translateForBatchInternal(final OneInputTransformation<IN, OUT> transformation, final Context context) {

        Collection<Integer> ids = translateInternal(
                        transformation,                              // 要转换的 Transformation 操作
                        transformation.getOperatorFactory(),         // 算子工厂
                        transformation.getInputType(),                // 输入数据类型
                        transformation.getStateKeySelector(),         // key 选择器
                        transformation.getStateKeyType(),             // state-key 类型信息
                        context);

        maybeApplyBatchExecutionSettings(transformation, context);

        return ids;
    }

    @Override
    public Collection<Integer> translateForStreamingInternal(final OneInputTransformation<IN, OUT> transformation, final Context context) {

        Collection<Integer> ids = translateInternal(
                        transformation,
                        transformation.getOperatorFactory(),
                        transformation.getInputType(),
                        transformation.getStateKeySelector(),
                        transformation.getStateKeyType(),
                        context);

        if (transformation.isOutputOnlyAfterEndOfStream()
                || transformation.getAttribute().isNoOutputUntilEndOfInput()) {
            maybeApplyBatchExecutionSettings(transformation, context);
        }

        return ids;
    }

    private void maybeApplyBatchExecutionSettings(final OneInputTransformation<IN, OUT> transformation, final Context context) {

        KeySelector<IN, ?> keySelector = transformation.getStateKeySelector();
        if (keySelector != null && !transformation.isInternalSorterSupported()) {
            BatchExecutionUtils.applyBatchExecutionSettings(
                    transformation.getId(), context, StreamConfig.InputRequirement.SORTED);
        }
    }
}
