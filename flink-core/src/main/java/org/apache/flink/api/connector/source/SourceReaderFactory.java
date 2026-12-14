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

package org.apache.flink.api.connector.source;

import org.apache.flink.annotation.Public;

import java.io.Serializable;

/**
 * A factory for creating source reader instances.
 * @param <T> The type of the output elements.
 */
@Public
public interface SourceReaderFactory<T, SplitT extends SourceSplit> extends Serializable {

    /**
     * 创建一个新的读取器来读取分配给它的分片数据。读取器从头开始，没有任何需要恢复的状态。
     *
     * @param readerContext 源读取器的 {@link SourceReaderContext 上下文}。
     * @return 一个新的 SourceReader。
     * @throws Exception 实现者可以自由地直接转发所有异常。从此方法抛出的异常会导致任务失败/恢复。
     */
    SourceReader<T, SplitT> createReader(SourceReaderContext readerContext) throws Exception;
}
