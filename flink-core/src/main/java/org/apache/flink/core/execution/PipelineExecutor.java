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
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.configuration.Configuration;

import java.util.concurrent.CompletableFuture;

/** The entity responsible for executing a {@link Pipeline}, i.e. a user job. */
@Internal
public interface PipelineExecutor {

    /**
     * 基于提供的配置执行 {@link Pipeline}，并返回一个 {@link JobClient}，允许与正在执行的作业进行交互，例如取消作业或创建保存点。
     *
     * <p><b>注意：</b>调用者负责管理返回的 {@link JobClient} 的生命周期。
     * 这意味着例如 {@code close()} 方法应该在调用处显式调用。
     *
     * @param pipeline 要执行的 {@link Pipeline}
     * @param configuration 包含所需执行参数的 {@link Configuration}
     * @param userCodeClassloader 用于反序列化用户代码的 {@link ClassLoader}
     * @return 包含与该 pipeline 对应的 {@link JobClient} 的 {@link CompletableFuture}
     */
    CompletableFuture<JobClient> execute(final Pipeline pipeline, final Configuration configuration,
            final ClassLoader userCodeClassloader) throws Exception;
}
