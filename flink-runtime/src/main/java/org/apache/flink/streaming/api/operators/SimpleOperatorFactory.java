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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.Function;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.InputTypeConfigurable;
import org.apache.flink.streaming.api.functions.sink.legacy.OutputFormatSinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.InputFormatSourceFunction;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Simple factory which just wrap existed {@link StreamOperator}.
 *
 * @param <OUT> The output type of the operator
 */
@Internal
public class SimpleOperatorFactory<OUT> extends AbstractStreamOperatorFactory<OUT> {

    private final StreamOperator<OUT> operator;

    /** Create a SimpleOperatorFactory from existed StreamOperator. */
    @SuppressWarnings("unchecked")
    public static <OUT> SimpleOperatorFactory<OUT> of(StreamOperator<OUT> operator) {

        // 空指针检查

        if (operator == null) {
            return null;
        }


        //  InputFormatSource（旧版批处理Source）
        else if (operator instanceof StreamSource && ((StreamSource) operator).getUserFunction() instanceof InputFormatSourceFunction) {

            return new SimpleInputFormatOperatorFactory<OUT>((StreamSource) operator);

        }

        // OutputFormatSink（旧版批处理Sink）
        else if (operator instanceof UserFunctionProvider &&
                (((UserFunctionProvider<Function>) operator).getUserFunction() instanceof OutputFormatSinkFunction)) {

            return new SimpleOutputFormatOperatorFactory<>((((OutputFormatSinkFunction<?>) ((UserFunctionProvider<Function>) operator).getUserFunction()).getFormat()), operator);

        }

        // AbstractUdfStreamOperator（用户函数算子）, 最常见的情况（约占90%）
        // AbstractUdfStreamOperator是大多数用户自定义算子的基类:
        //   - StreamMap: map()
        //   - StreamFlatMap: flatMap()
        //   - StreamFilter: filter()
        //   - KeyedProcessOperator: process()
        //   - WindowOperator: window()
        //   等等...
        // SimpleUdfStreamOperatorFactory额外提供:
        //   - getUserFunction(): 获取用户函数（MapFunction, FilterFunction等）
        //   - getUserFunctionClassName(): 获取用户函数类名（用于日志和监控）
        // 这对于调试、监控、Web UI显示非常有用
        else if (operator instanceof AbstractUdfStreamOperator) {
            return new SimpleUdfStreamOperatorFactory<OUT>((AbstractUdfStreamOperator) operator);
        }


        // 其他普通算子，适用于所有其他类型的operator
        // 场景:
        //   - 自定义的非UDF算子
        //   - 内部系统算子（如PartitionOperator）
        //   - 特殊算子（如IterationHead, IterationTail）
        // 只提供基础的createStreamOperator()方法
        else {
            return new SimpleOperatorFactory<>(operator);
        }
    }

    protected SimpleOperatorFactory(StreamOperator<OUT> operator) {
        this.operator = checkNotNull(operator);
    }

    public StreamOperator<OUT> getOperator() {
        return operator;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends StreamOperator<OUT>> T createStreamOperator(
            StreamOperatorParameters<OUT> parameters) {
        if (operator instanceof AbstractStreamOperator) {

            ((AbstractStreamOperator) operator).setProcessingTimeService(parameters.getProcessingTimeService());

            ((AbstractStreamOperator) operator).setup(parameters.getContainingTask(), parameters.getStreamConfig(), parameters.getOutput());
        }
        return (T) operator;
    }

    @Override
    public boolean isStreamSource() {
        return operator instanceof StreamSource;
    }

    @Override
    public boolean isLegacySource() {
        return operator instanceof StreamSource;
    }

    @Override
    public boolean isOutputTypeConfigurable() {
        return operator instanceof OutputTypeConfigurable;
    }

    @SuppressWarnings("unchecked")
    @Override
    public void setOutputType(TypeInformation<OUT> type, ExecutionConfig executionConfig) {
        ((OutputTypeConfigurable<OUT>) operator).setOutputType(type, executionConfig);
    }

    @Override
    public boolean isInputTypeConfigurable() {
        return operator instanceof InputTypeConfigurable;
    }

    @Override
    public void setInputType(TypeInformation<?> type, ExecutionConfig executionConfig) {
        ((InputTypeConfigurable) operator).setInputType(type, executionConfig);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
        return operator.getClass();
    }

    @Override
    public OperatorAttributes getOperatorAttributes() {
        return operator.getOperatorAttributes();
    }
}
