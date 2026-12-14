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

package org.apache.flink.core.execution;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;

import java.util.stream.Stream;

/**
 * PipelineExecutorServiceLoader 是一个服务发现和选择机制，负责：
 *
 * 1. 发现所有可用的 PipelineExecutorFactory（通过 Java SPI）
 * 2. 根据配置选择兼容的 Factory
 * 3. 确保只有一个 Factory 被选中（避免冲突）
 *
 * 实现 :
 * {@link org.apache.flink.core.execution.DefaultExecutorServiceLoader} 默认, 通过 SPI 找到一个兼容的Factory
 * {@link org.apache.flink.client.deployment.application.executors.EmbeddedExecutorServiceLoader}
 * {@link org.apache.flink.client.deployment.application.executors.WebSubmissionExecutorServiceLoader}
 * {@link org.apache.flink.test.util.MiniClusterPipelineExecutorServiceLoader}
 */
@Internal
public interface PipelineExecutorServiceLoader {

    /**
     * 加载与提供的配置兼容的 {@link PipelineExecutorFactory}。
     * 在可用的工厂中最多只能有一个兼容的工厂，否则将抛出异常。
     *
     * @return 一个兼容的 {@link PipelineExecutorFactory}。
     * @throws Exception 如果存在多个兼容的工厂，或者在加载已注册的工厂时出错。
     */
    PipelineExecutorFactory getExecutorFactory(final Configuration configuration) throws Exception;

    /** Loads and returns a stream of the names of all available executors. */
    Stream<String> getExecutorNames();
}
