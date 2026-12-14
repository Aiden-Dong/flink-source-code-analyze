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

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;

import javax.annotation.Nonnull;

import java.util.concurrent.RunnableFuture;

/**
 * Interface for objects that can snapshot its state (state backends currently). Implementing
 * classes should ideally be stateless or at least threadsafe, i.e. this is a functional interface
 * and is can be called in parallel by multiple checkpoints.
 *
 * @param <S> type of the returned state object that represents the result of the snapshot
 *     operation.
 * @see SnapshotStrategy
 * @see SnapshotStrategyRunner
 */
@Internal
public interface Snapshotable<S extends StateObject> {

    // 触发一次 checkpoint 快照，返回一个 RunnableFuture：
    //• 同步部分（在算子线程）：对状态做快照前的准备，如加锁、拷贝引用
    //• 异步部分（在后台线程）：实际序列化写出到 streamFactory 提供的流
    @Nonnull
    RunnableFuture<S> snapshot(long checkpointId, long timestamp, @Nonnull CheckpointStreamFactory streamFactory,
            @Nonnull CheckpointOptions checkpointOptions) throws Exception;
}
