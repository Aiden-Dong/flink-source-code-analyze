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

import org.apache.flink.api.common.state.CheckpointListener;

import javax.annotation.Nonnull;

import java.io.Closeable;

/**
 * Interface that combines both, the {@link KeyedStateBackend} interface, which encapsulates methods
 * responsible for keyed state management and the {@link Snapshotable} which tells the system how to
 * snapshot the underlying state.
 *
 * <p><b>NOTE:</b> State backends that need to be notified of completed checkpoints can additionally
 * implement the {@link CheckpointListener} interface.
 *
 * @param <K> Type of the key by which state is keyed.
 */
public interface CheckpointableKeyedStateBackend<K>
        extends KeyedStateBackend<K>, Snapshotable<SnapshotResult<KeyedStateHandle>>, Closeable {

    // 返回当前 backend 负责的 keyGroup 范围，例如 [0, 63]。
    // 用于 checkpoint 时只写出自己负责的那部分状态，rescale 时按 keyGroup 重新分配状态。
    KeyGroupRange getKeyGroupRange();

    // 返回用于写 savepoint 的资源对象，供 SavepointSnapshotStrategy 使用
    @Nonnull
    SavepointResources<K> savepoint() throws Exception;
}
