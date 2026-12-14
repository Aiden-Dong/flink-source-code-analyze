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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.AsyncKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.StatePartitionStreamProvider;
import org.apache.flink.util.CloseableIterable;

import java.util.OptionalLong;

/**
 * {@link StreamOperatorStateContext} 是一个状态资源容器接口，封装了算子进行状态初始化所需的所有资源，包括状态后端、定时器服务、恢复信息等
 *
 * 这个接口代表一个上下文（context），stream operator 可以从中初始化所有与状态相关的内容，
 * 例如：state backends（状态后端）、raw state（原始状态）、timer service manager（定时器服务管理器）。
 *
 * 每个算子一个实例，在 {@code operator.initializeState()} 时创建并使用
 *
 * 架构层次：
 * ┌───────────────────────────────────────┐
 * │      StreamTask (任务层)               │
 * │        ↓ 调用                          │
 * │  StreamTaskStateInitializer (初始化层) │
 * │        ↓ 创建并返回                     │
 * │  StreamOperatorStateContext (资源层)   │ ← 我们在这里
 * │        ↓ 传递给                        │
 * │  StreamOperator (算子层)               │
 * │        ↓ 使用                         │
 * │    StateBackend/TimerService (存储层)  │
 * └───────────────────────────────────────┘
 */
public interface StreamOperatorStateContext {

    /**
     * 如果此context提供的状态是从 checkpoint/savepoint 恢复的，则返回true.
     * 方法作用:
     * • 判断当前算子是否处于恢复场景（从checkpoint/savepoint启动）
     */
    default boolean isRestored() {
        return getRestoredCheckpointId().isPresent();
    }

    // 获取恢复的checkpoint ID（用于追踪和日志）
    OptionalLong getRestoredCheckpointId();

    //• 获取非keyed的算子状态后端
    //• 用于注册和访问 OperatorState（如ListState、BroadcastState）
    OperatorStateBackend operatorStateBackend();

    // • 获取key类型的序列化器
    // • 用于序列化 currentKey 到状态后端
    TypeSerializer<?> keySerializer();

    // • 获取keyed状态后端（按key分区的状态）
    //• 支持ValueState、ListState、MapState等keyed状态
    CheckpointableKeyedStateBackend<?> keyedStateBackend();

    // • 获取异步keyed状态后端（实验性功能）
    // • 支持异步状态访问（返回CompletableFuture）
    AsyncKeyedStateBackend<?> asyncKeyedStateBackend();

    // • 获取定时器服务管理器
    // • 管理EventTime和ProcessingTime定时器
    InternalTimeServiceManager<?> internalTimerServiceManager();

    // • 获取异步定时器服务管理器
    // • 与 asyncKeyedStateBackend() 配合使用
    InternalTimeServiceManager<?> asyncInternalTimerServiceManager();

    /**
     * 返回一个可迭代对象，用于获取之前存储的、分配给此stream operator的operator state分区的输入流。
     * • 提供低级API访问raw operator state
     * • 用户完全控制序列化/反序列化
     * Raw State特点:
     * • **无自动序列化**: 用户自己管理字节流
     * • **灵活性高**: 可以自定义状态格式
     * • **兼容性**: 适合状态格式迁移
     */
    CloseableIterable<StatePartitionStreamProvider> rawOperatorStateInputs();

    /**
     * 返回一个可迭代对象，用于获取之前存储的、分配给此operator的keyed state分区的输入流。对于non-keyed算子，此方法返回null。
     * • 提供低级API访问raw keyed state
     * • 按KeyGroup分区提供输入流
     *
     * Raw Keyed State特点:
     * • **KeyGroup分区**: 每个KeyGroup一个输入流
     * • **用户控制**: 自己管理key和value的序列化
     * • **Rescale支持**: 按KeyGroup重新分配
     * */
    CloseableIterable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs();
}
