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
import org.apache.flink.api.common.eventtime.Watermark;

import java.io.IOException;

/**
 * The {@code SinkWriter} is responsible for writing data.
 *
 * @param <InputT> The type of the sink writer's input
 */
@Public
public interface SinkWriter<InputT> extends AutoCloseable {

    /**
     * 向 writer 添加一个元素。
     *
     * @param element 输入记录
     * @param context 关于输入记录的附加信息
     * @throws IOException 如果添加元素失败。
     */
    void write(InputT element, Context context) throws IOException, InterruptedException;

    /**
     * 在 checkpoint 或输入结束时调用，以便 writer 刷新所有待处理的数据以实现至少一次语义。
     */
    void flush(boolean endOfInput) throws IOException, InterruptedException;

    /**
     * 向 writer 添加一个 watermark。
     *
     * <p>此方法适用于需要传播 watermark 的高级 sink。
     *
     * @param watermark watermark
     * @throws IOException 如果添加 watermark 失败。
     */
    default void writeWatermark(Watermark watermark) throws IOException, InterruptedException {}


    /** {@link #write} 可以用来获取输入记录附加数据的上下文。 */
    @Public
    interface Context {

        /** 返回当前的事件时间 watermark。 */
        long currentWatermark();

        /**
         * 返回当前输入记录的时间戳，如果该元素没有分配时间戳则返回 {@code null}。
         */
        Long timestamp();
    }
}
