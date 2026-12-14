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

package org.apache.flink.api.connector.sink2;

import org.apache.flink.annotation.Public;

import java.io.IOException;
import java.util.List;

/**
 * 作用：把 writer 的内部状态纳入 Flink 的 checkpoint 机制。
 *
 * checkpoint 时，Flink 调 {@code snapshotState()} 把 writer 当前状态（比如"正在写的临时文件路径 + 已写字节偏移量"）取出来，连同 checkpoint 一起持久化。
 * failover 时，Flink 调 {@code restoreWriter(ctx, recoveredState)}，用上次的状态重建 writer（而不是从零 createWriter），writer 据此把"半成品"接着写下去，而不是丢弃。
 * 注意它和普通 sink 的区别：基础 {@link SinkWriter}是无状态冷启动；有了 {@link SupportsWriterState}，恢复走 restoreWriter() 这条带状态的路径。
 *
 */
@Public
public interface StatefulSinkWriter<InputT, WriterStateT> extends SinkWriter<InputT> {

    /**
     *  checkpoint 时：把状态吐出来
     * @throws IOException if fail to snapshot writer's state.
     */
    List<WriterStateT> snapshotState(long checkpointId) throws IOException;
}
