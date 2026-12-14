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
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.IOException;
import java.util.Collection;

/**
 * {@link Sink} 的混入接口，使用两阶段提交协议支持精确一次语义。
 * {@link Sink} 由执行预提交的 {@link CommittingSinkWriter} 和实际提交数据的 {@link Committer} 组成。
 * 为了实现分离，{@link CommittingSinkWriter} 在 checkpoint 或输入结束时创建<i>可提交项</i>，然后将其发送给 {@link Committer}。
 *
 * <p>{@link Sink} 需要是可序列化的。所有配置都应该尽早验证。
 * 相应的 sink writer 和 committer 是瞬态的，只会在 taskmanager 上的子任务中创建。
 *
 * @param <CommittableT> 可提交项的类型。
 */
@Public
public interface SupportsCommitter<CommittableT> {
    /**
     * 创建一个 {@link Committer}，通过 {@link Committer#commit(Collection)} 永久地使先前写入的数据可见。
     *
     * @param context committer 初始化的上下文信息。
     * @return 用于两阶段提交协议的 committer。
     * @throws IOException 创建过程中的任何失败。
     */
    Committer<CommittableT> createCommitter(CommitterInitContext context) throws IOException;

    /** Returns the serializer of the committable type. */
    SimpleVersionedSerializer<CommittableT> getCommittableSerializer();
}
