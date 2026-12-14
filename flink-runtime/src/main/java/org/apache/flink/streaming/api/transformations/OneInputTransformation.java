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
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.runtime.operators.asyncprocessing.AsyncKeyOrderedProcessingOperator;

import org.apache.flink.shaded.guava33.com.google.common.collect.Lists;

import java.util.Collections;
import java.util.List;

/**
 *
 * 代表**单输入流算子的转换节点**，封装了一个 {@link OneInputStreamOperator} 对其输入流进行处理。
 *
 * 存在意义:
 * • Flink中大部分算子都是单输入（map、filter、flatMap、process等）
 * • 这是**物理转换**（PhysicalTransformation），会生成真实的Task执行
 * • 在DataStream API层构建执行计划时创建
 * • 包含了构建StreamNode和算子实例所需的所有元数据：
 *   1. 上游Transformation（数据来源）
 *   2. StreamOperatorFactory（算子工厂）
 *   3. 类型信息（输入和输出类型）
 *   4. 状态相关配置（KeySelector、KeyType）
 *   5. 并行度和chain策略
 *
 * 此 Transformation 表示将 {@link org.apache.flink.streaming.api.operators.OneInputStreamOperator}
 *    应用于一个输入 {@link Transformation}。
 *
 * @param <IN> 输入 {@code Transformation} 中的元素类型
 * @param <OUT> 此 {@code OneInputTransformation} 产生的元素类型
 */
@Internal
public class OneInputTransformation<IN, OUT> extends PhysicalTransformation<OUT> {

    // 上游Transformation
    private final Transformation<IN> input;

    //  算子工厂，用于创建实际的StreamOperator实例
    private final StreamOperatorFactory<OUT> operatorFactory;

    // 场景: stream.keyBy(x -> x.userId).map(...)
    //      map算子需要保存stateKeySelector以访问keyed state
    // null表示non-keyed operator
    private KeySelector<IN, ?> stateKeySelector;

    // 状态Key的类型信息
    // 用于: key序列化、状态后端的key分组
    private TypeInformation<?> stateKeyType;


    public OneInputTransformation(
            Transformation<IN> input,
            String name,
            OneInputStreamOperator<IN, OUT> operator,
            TypeInformation<OUT> outputType,
            int parallelism) {
        this(input, name, SimpleOperatorFactory.of(operator), outputType, parallelism);
    }

    public OneInputTransformation(
            Transformation<IN> input,
            String name,
            OneInputStreamOperator<IN, OUT> operator,
            TypeInformation<OUT> outputType,
            int parallelism,
            boolean parallelismConfigured) {
        this(
                input,
                name,
                SimpleOperatorFactory.of(operator),
                outputType,
                parallelism,
                parallelismConfigured);
    }

    public OneInputTransformation(
            Transformation<IN> input,
            String name,
            StreamOperatorFactory<OUT> operatorFactory,
            TypeInformation<OUT> outputType,
            int parallelism) {
        super(name, outputType, parallelism);
        this.input = input;
        this.operatorFactory = operatorFactory;
    }


    public OneInputTransformation(
            Transformation<IN> input,
            String name,
            StreamOperatorFactory<OUT> operatorFactory,
            TypeInformation<OUT> outputType,
            int parallelism,
            boolean parallelismConfigured) {
        super(name, outputType, parallelism, parallelismConfigured);
        this.input = input;
        this.operatorFactory = operatorFactory;
    }

    // 获取输入类型
    public TypeInformation<IN> getInputType() {
        return input.getOutputType();
    }

    // 获取operator（测试）
    @VisibleForTesting
    public OneInputStreamOperator<IN, OUT> getOperator() {
        return (OneInputStreamOperator<IN, OUT>)
                ((SimpleOperatorFactory) operatorFactory).getOperator();
    }

    // 获取factory
    public StreamOperatorFactory<OUT> getOperatorFactory() {
        return operatorFactory;
    }

    // 设置key选择器
    public void setStateKeySelector(KeySelector<IN, ?> stateKeySelector) {
        this.stateKeySelector = stateKeySelector;
        updateManagedMemoryStateBackendUseCase(stateKeySelector != null);
    }

    // 获取key选择器
    public KeySelector<IN, ?> getStateKeySelector() {
        return stateKeySelector;
    }

    public void setStateKeyType(TypeInformation<?> stateKeyType) {
        this.stateKeyType = stateKeyType;
    }

    // 获取key类型
    public TypeInformation<?> getStateKeyType() {
        return stateKeyType;
    }

    // 获取所有上游
    @Override
    protected List<Transformation<?>> getTransitivePredecessorsInternal() {
        List<Transformation<?>> result = Lists.newArrayList();
        result.add(this);
        result.addAll(input.getTransitivePredecessors());
        return result;
    }

    // getInputs
    @Override
    public List<Transformation<?>> getInputs() {
        return Collections.singletonList(input);
    }

    // 设置成链规则
    @Override
    public final void setChainingStrategy(ChainingStrategy strategy) {
        operatorFactory.setChainingStrategy(strategy);
    }

    public boolean isOutputOnlyAfterEndOfStream() {
        return operatorFactory.getOperatorAttributes().isOutputOnlyAfterEndOfStream();
    }

    public boolean isInternalSorterSupported() {
        return operatorFactory.getOperatorAttributes().isInternalSorterSupported();
    }

    @Override
    public void enableAsyncState() {
        OneInputStreamOperator<IN, OUT> operator =
                (OneInputStreamOperator<IN, OUT>)
                        ((SimpleOperatorFactory<OUT>) operatorFactory).getOperator();
        if (!(operator instanceof AsyncKeyOrderedProcessingOperator)) {
            super.enableAsyncState();
        }
    }
}
