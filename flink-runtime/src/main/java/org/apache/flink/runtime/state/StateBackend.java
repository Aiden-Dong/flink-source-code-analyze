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

package org.apache.flink.runtime.state;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.query.TaskKvStateRegistry;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;

import javax.annotation.Nonnull;

import java.util.Collection;

/**
 * <b>State Backend</b> 定义了流应用的状态如何在集群内本地存储。
 * 不同的 State Backend 以不同的方式存储状态，并使用不同的数据结构来保存运行中应用的状态。
 *
 *   - {@link org.apache.flink.runtime.state.hashmap.HashMapStateBackend}
 *              将 working state 保存在 TaskManager 的内存中，轻量且无额外依赖。
 *
 *   - {@link org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend}
 *     将 working state 存储在嵌入式 RocksDB 中，能够将 working state 扩展到数 TB 的规模，仅受所有 TaskManager 可用磁盘空间的限制。
 *
 * <h2>原始字节存储 与 Backend</h2>
 *
 * <p>{@link StateBackend} 负责创建 KeyedState 和 OperatorState  的服务。
 *
 * <p>由该 StateBackend 创建的 {@link CheckpointableKeyedStateBackend} 和 {@link OperatorStateBackend} 定义了如何保存 key 和算子的 working state，
 *   以及如何对该状态进行 checkpoint（通常通过 {@code CheckpointStreamFactory} 写入原始字节存储）。
 *
 *   当然也存在另一种情况：keyed state backend 直接桥接到某个 key/value 存储，checkpoint 时无需向原始字节存储写入任何内容。
 *
 * <h2>可序列化性</h2>
 *
 * <p>State Backend 必须是 {@link java.io.Serializable 可序列化的}，
 * 因为它会随流应用代码一起分发到各并行进程中（用于分布式执行）。
 *
 * <p>因此，{@code StateBackend} 的实现（通常是 {@link AbstractStateBackend} 的子类）被设计为工厂模式，负责创建真正的状态存储——这些存储提供对持久化存储的访问，
 *    并持有 keyed state 和 operator state 的数据结构。
 *    这样 State Backend 本身可以非常轻量（只包含配置），从而更易于序列化。
 *
 * <h2>线程安全</h2>
 *
 * <p>State Backend 的实现必须是线程安全的，因为可能有多个线程并发地创建 keyed/operator state backend。
 */
@PublicEvolving
public interface StateBackend extends java.io.Serializable {

     /// 返回StateBackend的名称
    default String getName() {
        return this.getClass().getSimpleName();
    }


    // 创建 KeyedStateBackend
    //
    //   - 存储和访问 keyed state（ValueState、MapState、ListState等）
    //   - 按 key group 分区管理状态
    //   - checkpoint 时序列化状态到持久化存储
    //   - 从 checkpoint 恢复时反序列化状态
    <K> CheckpointableKeyedStateBackend<K> createKeyedStateBackend(KeyedStateBackendParameters<K> parameters) throws Exception;

    @Experimental
    default <K> AsyncKeyedStateBackend<K> createAsyncKeyedStateBackend(KeyedStateBackendParameters<K> parameters) throws Exception {
        throw new UnsupportedOperationException("Don't support createAsyncKeyedStateBackend by default");
    }

    // 是否支持异步 AsyncKeyedStateBackend
    @Experimental
    default boolean supportsAsyncKeyedStateBackend() {
        return false;
    }

    // 创建 OperatorStateBackend :
    //   - 存储和访问 operator state（ListState、BroadcastState等）
    //   - operator state 与算子实例绑定，不按key分区
    //   - checkpoint 时序列化状态
    //   - 从 checkpoint 恢复时反序列化状态（支持重分配）
    OperatorStateBackend createOperatorStateBackend(OperatorStateBackendParameters parameters) throws Exception;


    // 是否使用 Flink 的管理内存
    // 托管内存: Flink 预先分配的堆外内存，由 MemoryManager 统一管理
    default boolean useManagedMemory() {
        return false;
    }

    // 是否支持 NO_CLAIM 恢复模式
    //
    // RecoveryClaimMode 有三种:
    //   - CLAIM    : 恢复后可以修改/删除 checkpoint 文件（默认）
    //   - NO_CLAIM : 恢复后不能修改 checkpoint 文件（保留原始 checkpoint）
    //   - LEGACY   : 旧版行为
    //
    // NO_CLAIM 模式的使用场景:
    //   - 从 savepoint 恢复，但不想修改原始 savepoint
    //   - 多个 Job 共享同一个 checkpoint 数据
    //
    // 支持 NO_CLAIM 的要求:
    //   - 收到 FULL_CHECKPOINT 时，必须创建独立的快照（不引用原始文件）
    //   - 这样原始 checkpoint 文件不会被修改或删除
    //
    // EmbeddedRocksDBStateBackend 支持（可以做完整的文件拷贝）
    // HashMapStateBackend 默认不支持
    default boolean supportsNoClaimRestoreMode() {
        return false;
    }

    // 是否支持 Savepoint 格式
    default boolean supportsSavepointFormat(SavepointFormatType formatType) {
        return formatType == SavepointFormatType.CANONICAL;
    }

    /**
     * Parameters passed to {@link
     * StateBackend#createKeyedStateBackend(KeyedStateBackendParameters)}.
     *
     * @param <K> The type of the keys by which the state is organized.
     */
    @PublicEvolving
    interface KeyedStateBackendParameters<K> {
        // 运行时环境（TaskManager环境）
        Environment getEnv();

        // 当前Job的ID
        JobID getJobID();

        // 算子的唯一标识符
        String getOperatorIdentifier();

        // key的序列化器
        TypeSerializer<K> getKeySerializer();

        // key group的总数（等于最大并行度 maxParallelism）
        // key group是状态重分配的最小单位
        // 扩缩容时，key group在算子实例间重新分配
        int getNumberOfKeyGroups();

        // 当前算子实例负责的key group范围
        // 例如: 并行度4，maxParallelism=128
        //       实例0负责[0,31]，实例1负责[32,63]，以此类推
        KeyGroupRange getKeyGroupRange();

        // 可查询状态的注册表
        // 用于: 将状态注册为可查询（Queryable State）
        //       外部系统可以通过 QueryableStateClient 查询状态值
        TaskKvStateRegistry getKvStateRegistry();

        //  TTL时间提供者
        // 用于: 判断状态是否过期（state.ttl.enabled=true时）
        //       通常返回当前处理时间
        TtlTimeProvider getTtlTimeProvider();

        MetricGroup getMetricGroup();

        // 从checkpoint恢复时的状态句柄集合
        // 首次启动: 空集合
        // 从checkpoint恢复: 包含上次checkpoint保存的状态句柄
        // 状态句柄包含: 状态数据的存储位置（HDFS路径等）
        @Nonnull
        Collection<KeyedStateHandle> getStateHandles();

        // 取消流注册器
        // 用于: 注册在恢复过程中打开的流
        //       当Task被取消时，自动关闭这些流（防止资源泄漏）
        CloseableRegistry getCancelStreamRegistry();

        // 该算子可使用的托管内存占比（0.0~1.0）
        // 用于: RocksDB计算可用的内存大小
        //       managedMemory * fraction = 该算子的RocksDB内存上限
        double getManagedMemoryFraction();

        // 自定义初始化指标收集器
        // 用于: 记录状态初始化过程中的自定义指标
        //       如: 恢复耗时、恢复数据量等
        CustomInitializationMetrics getCustomInitializationMetrics();
    }

    /**
     * Parameters passed to {@link
     * StateBackend#createOperatorStateBackend(OperatorStateBackendParameters)}.
     */
    @PublicEvolving
    interface OperatorStateBackendParameters {
        // 运行时环境
        Environment getEnv();

        // 算子标识符
        String getOperatorIdentifier();

        // 从checkpoint恢复时的operator state句柄
        // 与KeyedStateHandle不同: OperatorStateHandle支持重分配
        // 扩缩容时，operator state会被重新分配给新的算子实例
        @Nonnull
        Collection<OperatorStateHandle> getStateHandles();

        // 取消流注册器
        CloseableRegistry getCancelStreamRegistry();

        // 自定义初始化指标
        CustomInitializationMetrics getCustomInitializationMetrics();
    }

    @Experimental
    interface CustomInitializationMetrics {
        void addMetric(String name, long value);
    }
}
