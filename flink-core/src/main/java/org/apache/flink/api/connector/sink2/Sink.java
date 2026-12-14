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
import java.io.Serializable;

/**
 * 开发 sink 的基础接口。
 *
 * {@code
 *    stream.sinkTo(mySink)
 * }
 *
 * 光实现 SinkWriter，能力上限是 at-least-once，有两个缺口：
 *
 * - writer 自己的内存状态在崩溃时会丢。比如 writer 攒了一个 buffer 还没写出去就挂了，buffer 没进 checkpoint，恢复后这部分数据丢失或重复。 可以借助  {@link SupportsWriterState}
 * 没有"提交"概念。write 一调就把数据写出去了，一旦 failover 重放，外部系统就看到重复数据，做不到 exactly-once。 可以借助 {@link SupportsCommitter}。
 *
 * <p>{@link Sink} 需要是可序列化的。
 * 所有配置都应该尽早验证。相应的 sink writer 是瞬态的，只会在 taskmanager 上的子任务中创建。
 *
 * @param <InputT> sink 的输入类型
 */
@Public
public interface Sink<InputT> extends Serializable {

    /**
     * Creates a {@link SinkWriter}.
     *
     * @param context the runtime context.
     * @return A sink writer.
     * @throws IOException for any failure during creation.
     */
    SinkWriter<InputT> createWriter(WriterInitContext context) throws IOException;
}
