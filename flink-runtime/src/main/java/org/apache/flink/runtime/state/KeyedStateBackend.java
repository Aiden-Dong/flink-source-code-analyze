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

package org.apache.flink.runtime.state;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Disposable;

import java.util.List;
import java.util.stream.Stream;

/**
 * KeyedStateBackend 是 Flink keyed state 体系的顶层接口，定义了所有 keyed state backend 必须实现的契约.
 *    Flink state 是二维的：
 *
 *    state[namespace][key] → value
 *
 *    namespace 用途：
 *      - WindowOperator：namespace = Window（每个窗口独立状态）
 *      - 普通算子：namespace = VoidNamespace（单一命名空间）
 */
public interface KeyedStateBackend<K>
        extends KeyedStateFactory, PriorityQueueSetFactory, Disposable {

    /// ///////////////  Key 切换   /// ///////////////

    // 设置当前正在处理的 key（切换 key 上下文）
    // 这是 KeyedStateBackend 最核心的方法
    // 调用时机: 每条记录到来时，算子调用此方法切换到该记录的 key
    void setCurrentKey(K newKey);

    // 获取当前 key
    K getCurrentKey();


    // 同时设置 key 和 key group 索引（性能优化路径）
    void setCurrentKeyAndKeyGroup(K newKey, int newKeyGroupIndex);

    // 获取 key 的序列化器
    TypeSerializer<K> getKeySerializer();

    /// ///////////////  State 创建    /// ///////////

    // 创建或复用 state 实例，返回的是 internal state（带 namespace 切换能力）。框架内部用，用户代码不直接调用
    <N, S extends State, T> S getOrCreateKeyedState(TypeSerializer<N> namespaceSerializer, StateDescriptor<S, T> stateDescriptor) throws Exception;

    /// 在 getOrCreateKeyedState 基础上绑定到具体 namespace，返回用户直接操作的 state 句柄。算子里 getRuntimeContext().getState(descriptor) 最终调到这里。
    <N, S extends State> S getPartitionedState(N namespace, TypeSerializer<N> namespaceSerializer, StateDescriptor<S, ?> stateDescriptor) throws Exception;


    /// ////////////////   Key 遍历     /////////////////

    // 返回指定 state + namespace 下所有存在的 key 的流。常用于窗口触发时遍历所有 key 做清理。**遍历期间不能修改 state**。
    <N> Stream<K> getKeys(String state, N namespace);
    <N> Stream<K> getKeys(List<String> states, N namespace);

    // 同时返回 key 和 namespace，用于需要知道每个 key 属于哪个 namespace 的场景（如窗口状态迁移）。
    <N> Stream<Tuple2<K, N>> getKeysAndNamespaces(String state);

    // 遍历所有 key，对每个 key 执行 function。内部会自动 setCurrentKey，比手动 getKeys + 循环更安全。常用于状态批量清理
    <N, S extends State, T> void applyToAllKeys(final N namespace, final TypeSerializer<N> namespaceSerializer, final StateDescriptor<S, T> stateDescriptor,
                                                final KeyedStateFunction<K, S> function) throws Exception;


    //////////////     key 切换的监听事件    //////////////
    ///
    // 注册/注销 key 切换回调。每次 setCurrentKey 时触发 listener，Timer Service 用它来同步当前 key 上下文。
    void registerKeySelectionListener(KeySelectionListener<K> listener);
    boolean deregisterKeySelectionListener(KeySelectionListener<K> listener);

    // 是否可以复用从 state 读出的对象引用（不用每次深拷贝）。HeapBackend 默认 false（对象在堆上可能被修改），某些批处理场景可以返回 true 优化性能。
    default boolean isSafeToReuseKVState() {
        return false;
    }

    // 返回 backend 类型标识字符串，如 "hashmap"、"rocksdb"、"forst"，用于监控和日志。
    @Experimental
    String getBackendTypeIdentifier();

    /** Listener is given a callback when {@link #setCurrentKey} is called (key context changes). */
    @FunctionalInterface
    interface KeySelectionListener<K> {
        /** Callback when key context is switched. */
        void keySelected(K newKey);
    }


    // 彻底销毁 backend，释放所有资源（内存、文件句柄等），不可恢复。区别于 close()（关闭但可重新打开）。
    @Override
    void dispose();
}
