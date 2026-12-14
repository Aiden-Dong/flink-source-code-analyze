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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.SerializerFactory;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointFailureReason;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.checkpoint.SnapshotType;
import org.apache.flink.runtime.state.AbstractKeyedStateBackend;
import org.apache.flink.runtime.state.AsyncKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.DefaultKeyedStateStore;
import org.apache.flink.runtime.state.FullSnapshotResources;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.SavepointResources;
import org.apache.flink.runtime.state.SavepointSnapshotStrategy;
import org.apache.flink.runtime.state.SnapshotStrategyRunner;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateInitializationContextImpl;
import org.apache.flink.runtime.state.StatePartitionStreamProvider;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.runtime.state.StateSnapshotContextSynchronousImpl;
import org.apache.flink.util.CloseableIterable;
import org.apache.flink.util.IOUtils;

import org.apache.flink.shaded.guava33.com.google.common.io.Closer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.Optional;
import java.util.OptionalLong;

import static org.apache.flink.util.Preconditions.checkState;

/**
 *  将 StreamOperator 的 状态管理职责抽取出来的专用处理器，封装了算子状态的初始化、快照（checkpoint）、恢复、释放等所有状态相关操作
 *  统一管理三种状态后端：KeyedStateBackend（同步）、AsyncKeyedStateBackend（异步）、OperatorStateBackend（非 keyed）
 */
@Internal
public class StreamOperatorStateHandler {

    protected static final Logger LOG = LoggerFactory.getLogger(StreamOperatorStateHandler.class);

    // 状态初始化上下文，包含所有状态相关的配置和资源
    // 提供: keyedStateBackend、operatorStateBackend、rawStateInputs 等
    // 来源: StreamTaskStateInitializer 在 Task 启动时创建
    private final StreamOperatorStateContext context;

    // key 的序列化器
    // 来源: StreamOperatorStateContext.keySerializer()
    // 用途: checkpoint 时序列化 key，状态恢复时反序列化 key
    // null 表示: 非 keyed 算子（没有 keyBy）
    @Nullable private final TypeSerializer<?> keySerializer;


    // 同步 keyed 状态后端（传统实现）
    // 支持: HeapKeyedStateBackend（内存）、RocksDBKeyedStateBackend（磁盘）
    // null 表示: 非 keyed 算子，或使用异步状态后端
    // 职责: 存储和管理按 key 分区的状态，支持 checkpoint 快照
    @Nullable private final CheckpointableKeyedStateBackend<?> keyedStateBackend;

    // 异步 keyed 状态后端（新一代实现）
    // 特点: 状态读写是异步的，不阻塞数据处理线程，提高吞吐量
    // 与 keyedStateBackend 互斥（同时只有一个非 null）
    // 对应: ForStKeyedStateBackend 等支持异步访问的实现
    @Nullable private final AsyncKeyedStateBackend<?> asyncKeyedStateBackend;

    // Operator 状态后端（非 keyed 状态）
    // 存储: 不按 key 分区的状态（如 Kafka offset、广播状态）
    // 特点: 每个算子实例有独立的 operator 状态
    // 支持: ListState（扩缩容时重新分配）、BroadcastState（广播）
    private final OperatorStateBackend operatorStateBackend;


    // 用户 API 访问 keyed 状态的入口
    // 封装了 keyedStateBackend 和 asyncKeyedStateBackend
    // 用户代码通过 getRuntimeContext().getState() 最终调用到这里
    // null 表示: 非 keyed 算子
    @Nullable private final DefaultKeyedStateStore keyedStateStore;


    // 可关闭资源注册表
    // 作用: 统一管理所有需要关闭的资源（状态后端、流等）
    // 当 Task 被取消时，通过 registry 关闭所有注册的资源
    // 防止资源泄漏
    private final CloseableRegistry closeableRegistry;



    public StreamOperatorStateHandler(
            StreamOperatorStateContext context,
            ExecutionConfig executionConfig,
            CloseableRegistry closeableRegistry) {
        this.context = context;
        this.keySerializer = context.keySerializer();
        this.operatorStateBackend = context.operatorStateBackend();
        this.keyedStateBackend = context.keyedStateBackend();
        this.asyncKeyedStateBackend = context.asyncKeyedStateBackend();
        this.closeableRegistry = closeableRegistry;

        if (keyedStateBackend != null || asyncKeyedStateBackend != null) {
            keyedStateStore = new DefaultKeyedStateStore(keyedStateBackend, asyncKeyedStateBackend,
                            new SerializerFactory() {
                                @Override
                                public <T> TypeSerializer<T> createSerializer(TypeInformation<T> typeInformation) {
                                    return typeInformation.createSerializer(
                                            executionConfig.getSerializerConfig());
                                }
                            });
        } else {
            keyedStateStore = null;
        }
    }

    // 状态初始化 （从 checkpoint 恢复）
    public void initializeOperatorState(CheckpointedStreamOperator streamOperator) throws Exception {
        // 获取原始 KeyState 流
        CloseableIterable<KeyGroupStatePartitionStreamProvider> keyedStateInputs = context.rawKeyedStateInputs();
        // 获取原始  OperatorStete 流
        CloseableIterable<StatePartitionStreamProvider> operatorStateInputs = context.rawOperatorStateInputs();

        try {
            // 获取恢复的 checkpointIdd
            OptionalLong checkpointId = context.getRestoredCheckpointId();

            StateInitializationContext initializationContext = new StateInitializationContextImpl(
                            checkpointId.isPresent() ? checkpointId.getAsLong() : null,  // checkpointId
                            operatorStateBackend,
                            keyedStateStore,
                            keyedStateInputs,
                            operatorStateInputs);

            streamOperator.initializeState(initializationContext);
        } finally {
            closeFromRegistry(operatorStateInputs, closeableRegistry);
            closeFromRegistry(keyedStateInputs, closeableRegistry);
        }
    }

    // 状态快照
    public OperatorSnapshotFutures snapshotState(
            CheckpointedStreamOperator streamOperator,
            Optional<InternalTimeServiceManager<?>> timeServiceManager,
            String operatorName,
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            CheckpointStreamFactory factory,
            boolean isUsingCustomRawKeyedState,
            boolean useAsyncState)
            throws CheckpointException {

        //TODO-1 :  确定 key group 范围
        KeyGroupRange keyGroupRange = KeyGroupRange.EMPTY_KEY_GROUP_RANGE;

        if (keyedStateBackend != null) {
            keyGroupRange = keyedStateBackend.getKeyGroupRange();
        } else if (asyncKeyedStateBackend != null) {
            keyGroupRange = asyncKeyedStateBackend.getKeyGroupRange();
        }
        // 收集所有快照 Future 的容器，包含6个 Future
        OperatorSnapshotFutures snapshotInProgress = new OperatorSnapshotFutures();

        StateSnapshotContextSynchronousImpl snapshotContext = new StateSnapshotContextSynchronousImpl(checkpointId, timestamp, factory, keyGroupRange, closeableRegistry);

        snapshotState(
                streamOperator,
                timeServiceManager,
                operatorName,
                checkpointId,
                timestamp,
                checkpointOptions,
                factory,
                snapshotInProgress,
                snapshotContext,
                isUsingCustomRawKeyedState,
                useAsyncState);

        return snapshotInProgress;
    }

    @VisibleForTesting
    void snapshotState(
            CheckpointedStreamOperator streamOperator,
            Optional<InternalTimeServiceManager<?>> timeServiceManager,
            String operatorName,
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            CheckpointStreamFactory factory,
            OperatorSnapshotFutures snapshotInProgress,
            StateSnapshotContextSynchronousImpl snapshotContext,
            boolean isUsingCustomRawKeyedState,
            boolean useAsyncState)
            throws CheckpointException {

        //  快照定时器（同步部分）
        try {
            if (timeServiceManager.isPresent()) {
                boolean requiresLegacyRawKeyedStateSnapshots;
                if (useAsyncState) {

                    checkState(asyncKeyedStateBackend != null, "asyncKeyedStateBackend should be available with timeServiceManager");
                    requiresLegacyRawKeyedStateSnapshots = asyncKeyedStateBackend.requiresLegacySynchronousTimerSnapshots(checkpointOptions.getCheckpointType());

                } else {
                    checkState(keyedStateBackend != null, "keyedStateBackend should be available with timeServiceManager");

                    requiresLegacyRawKeyedStateSnapshots = keyedStateBackend instanceof AbstractKeyedStateBackend
                                    && ((AbstractKeyedStateBackend<?>) keyedStateBackend).requiresLegacySynchronousTimerSnapshots(checkpointOptions.getCheckpointType());
                }

                if (requiresLegacyRawKeyedStateSnapshots) {
                    checkState(!isUsingCustomRawKeyedState, "Attempting to snapshot timers to raw keyed state, but this operator has custom raw keyed state to write.");
                    final InternalTimeServiceManager<?> manager = timeServiceManager.get();
                    manager.snapshotToRawKeyedState(snapshotContext.getRawKeyedOperatorStateOutput(), operatorName);
                }
            }

            // 调算子的 snapshotState 钩子（同步部分）
            streamOperator.snapshotState(snapshotContext);

            // 收集 raw state 的 Future
            snapshotInProgress.setKeyedStateRawFuture(snapshotContext.getKeyedStateStreamFuture());
            snapshotInProgress.setOperatorStateRawFuture(snapshotContext.getOperatorStateStreamFuture());

            // TODO : 触发 operator state 的异步快照
            if (null != operatorStateBackend) {
                snapshotInProgress.setOperatorStateManagedFuture(operatorStateBackend.snapshot(checkpointId, timestamp, factory, checkpointOptions));
            }

            if (useAsyncState && null != asyncKeyedStateBackend) {
                if (isCanonicalSavepoint(checkpointOptions.getCheckpointType())) {
                    throw new UnsupportedOperationException("Not supported yet.");
                } else {
                    snapshotInProgress.setKeyedStateManagedFuture(asyncKeyedStateBackend.snapshot(checkpointId, timestamp, factory, checkpointOptions));
                }
            }

            // TODO : 触发 operator state 的异步快照
            if (!useAsyncState && null != keyedStateBackend) {
                if (isCanonicalSavepoint(checkpointOptions.getCheckpointType())) {

                    SnapshotStrategyRunner<KeyedStateHandle, ? extends FullSnapshotResources<?>> snapshotRunner = prepareCanonicalSavepoint(keyedStateBackend, closeableRegistry);

                    snapshotInProgress.setKeyedStateManagedFuture(snapshotRunner.snapshot(checkpointId, timestamp, factory, checkpointOptions));

                } else {
                    snapshotInProgress.setKeyedStateManagedFuture(keyedStateBackend.snapshot(checkpointId, timestamp, factory, checkpointOptions));
                }
            }

        } catch (Exception snapshotException) {
            try {
                snapshotInProgress.cancel();
            } catch (Exception e) {
                snapshotException.addSuppressed(e);
            }

            String snapshotFailMessage = "Could not complete snapshot " + checkpointId + " for operator " + operatorName + ".";

            try {
                snapshotContext.closeExceptionally();
            } catch (IOException e) {
                snapshotException.addSuppressed(e);
            }

            throw new CheckpointException(snapshotFailMessage, CheckpointFailureReason.CHECKPOINT_DECLINED, snapshotException);
        }
    }

    private boolean isCanonicalSavepoint(SnapshotType snapshotType) {
        return snapshotType.isSavepoint()
                && ((SavepointType) snapshotType).getFormatType() == SavepointFormatType.CANONICAL;
    }

    @Nonnull
    public static SnapshotStrategyRunner<KeyedStateHandle, ? extends FullSnapshotResources<?>>
            prepareCanonicalSavepoint(CheckpointableKeyedStateBackend<?> keyedStateBackend, CloseableRegistry closeableRegistry) throws Exception {

        SavepointResources<?> savepointResources = keyedStateBackend.savepoint();

        SavepointSnapshotStrategy<?> savepointSnapshotStrategy = new SavepointSnapshotStrategy<>(savepointResources.getSnapshotResources());

        return new SnapshotStrategyRunner<>("Asynchronous full Savepoint",
                savepointSnapshotStrategy, closeableRegistry, savepointResources.getPreferredSnapshotExecutionType());
    }

    public void notifyCheckpointComplete(long checkpointId) throws Exception {

        if (keyedStateBackend instanceof CheckpointListener) {
            ((CheckpointListener) keyedStateBackend).notifyCheckpointComplete(checkpointId);
        }

        if (asyncKeyedStateBackend != null) {
            asyncKeyedStateBackend.notifyCheckpointComplete(checkpointId);
        }
    }

    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        if (keyedStateBackend instanceof CheckpointListener) {
            ((CheckpointListener) keyedStateBackend).notifyCheckpointAborted(checkpointId);
        }

        if (asyncKeyedStateBackend != null) {
            asyncKeyedStateBackend.notifyCheckpointAborted(checkpointId);
        }
    }

    @SuppressWarnings("unchecked")
    public <K> TypeSerializer<K> getKeySerializer() {
        return (TypeSerializer<K>) keySerializer;
    }

    @SuppressWarnings("unchecked")
    public <K> KeyedStateBackend<K> getKeyedStateBackend() {
        return (KeyedStateBackend<K>) keyedStateBackend;
    }

    @Nullable
    @SuppressWarnings("unchecked")
    public <K> AsyncKeyedStateBackend<K> getAsyncKeyedStateBackend() {
        return (AsyncKeyedStateBackend<K>) asyncKeyedStateBackend;
    }

    public OperatorStateBackend getOperatorStateBackend() {
        return operatorStateBackend;
    }

    public <N, S extends State, T> S getOrCreateKeyedState(
            TypeSerializer<N> namespaceSerializer, StateDescriptor<S, T> stateDescriptor)
            throws Exception {

        if (keyedStateBackend != null) {
            return keyedStateBackend.getOrCreateKeyedState(namespaceSerializer, stateDescriptor);
        } else {
            throw new IllegalStateException(
                    "Cannot create partitioned state. " + "The keyed state backend has not been set." + "This indicates that the operator is not partitioned/keyed.");
        }
    }

    /** Create new state (v2) based on new state descriptor. */
    public <N, S extends org.apache.flink.api.common.state.v2.State, T> S getOrCreateKeyedState(
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer,
            org.apache.flink.api.common.state.v2.StateDescriptor<T> stateDescriptor)
            throws Exception {

        if (asyncKeyedStateBackend != null) {
            return asyncKeyedStateBackend.getOrCreateKeyedState(
                    defaultNamespace, namespaceSerializer, stateDescriptor);
        } else {
            throw new IllegalStateException(
                    "Cannot create partitioned state. "
                            + "The keyed state backend has not been set."
                            + "This indicates that the operator is not partitioned/keyed.");
        }
    }

    /**
     * Creates a partitioned state handle, using the state backend configured for this task.
     *
     * @throws IllegalStateException Thrown, if the key/value state was already initialized.
     * @throws Exception Thrown, if the state backend cannot create the key/value state.
     */
    protected <S extends State, N> S getPartitionedState(
            N namespace,
            TypeSerializer<N> namespaceSerializer,
            StateDescriptor<S, ?> stateDescriptor)
            throws Exception {

        /*
        TODO: NOTE: This method does a lot of work caching / retrieving states just to update the namespace.
        This method should be removed for the sake of namespaces being lazily fetched from the keyed
        state backend, or being set on the state directly.
        */

        if (keyedStateBackend != null) {
            return keyedStateBackend.getPartitionedState(
                    namespace, namespaceSerializer, stateDescriptor);
        } else {
            throw new RuntimeException(
                    "Cannot create partitioned state. The keyed state "
                            + "backend has not been set. This indicates that the operator is not "
                            + "partitioned/keyed.");
        }
    }

    @SuppressWarnings({"unchecked"})
    public void setCurrentKey(Object key) {
        if (keyedStateBackend != null) {
            try {
                // need to work around type restrictions
                @SuppressWarnings("rawtypes")
                CheckpointableKeyedStateBackend rawBackend = keyedStateBackend;

                rawBackend.setCurrentKey(key);
            } catch (Exception e) {
                throw new RuntimeException(
                        "Exception occurred while setting the current key context.", e);
            }
        }
    }

    public Object getCurrentKey() {
        if (keyedStateBackend != null) {
            return keyedStateBackend.getCurrentKey();
        } else {
            throw new UnsupportedOperationException("Key can only be retrieved on KeyedStream.");
        }
    }

    public InternalTimeServiceManager<?> getAsyncInternalTimerServiceManager() {
        return context.asyncInternalTimerServiceManager();
    }

    public Optional<KeyedStateStore> getKeyedStateStore() {
        return Optional.ofNullable(keyedStateStore);
    }

    /** Custom state handling hooks to be invoked by {@link StreamOperatorStateHandler}. */
    public interface CheckpointedStreamOperator {
        void initializeState(StateInitializationContext context) throws Exception;

        void snapshotState(StateSnapshotContext context) throws Exception;
    }

    private static void closeFromRegistry(Closeable closeable, CloseableRegistry registry) {
        if (registry.unregisterCloseable(closeable)) {
            IOUtils.closeQuietly(closeable);
        }
    }

    public void dispose() throws Exception {
        try (Closer closer = Closer.create()) {
            if (closeableRegistry.unregisterCloseable(operatorStateBackend)) {
                closer.register(operatorStateBackend);
            }
            if (closeableRegistry.unregisterCloseable(keyedStateBackend)) {
                closer.register(keyedStateBackend);
            }
            if (closeableRegistry.unregisterCloseable(asyncKeyedStateBackend)) {
                closer.register(asyncKeyedStateBackend);
            }
            if (operatorStateBackend != null) {
                closer.register(operatorStateBackend::dispose);
            }
            if (keyedStateBackend != null) {
                closer.register(keyedStateBackend::dispose);
            }
            if (asyncKeyedStateBackend != null) {
                closer.register(asyncKeyedStateBackend::dispose);
            }
        }
    }

}
