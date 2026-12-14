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

package org.apache.flink.streaming.api.graph;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;

import java.util.Collection;

/**
 * {@code TransformationTranslator} 负责根据执行模式将给定的 {@link Transformation}
 * 转换为其运行时实现。
 *
 * @param <OUT> 被转换的 transformation 的输出元素类型。
 * @param <T> 被转换的 transformation 的类型。
 */
@Internal
public interface TransformationTranslator<OUT, T extends Transformation<OUT>> {

    /**
     * 将给定的 {@link Transformation} 转换为 BATCH 风格执行的运行时实现。
     *
     * @param transformation 要转换的 transformation。
     * @param context 转换上下文。
     * @return transformation 图中对应于此 transformation 的"最后"的 {@link StreamNode StreamNodes} 的 id。
     *         这些节点是后续 transformation 需要连接的节点。
     */
    Collection<Integer> translateForBatch(final T transformation, final Context context);

    /**
     * 将给定的 {@link Transformation} 转换为 STREAMING 风格执行的运行时实现。
     *
     * @param transformation 要转换的 transformation。
     * @param context 转换上下文。
     * @return transformation 图中对应于此 transformation 的"最后"的 {@link StreamNode StreamNodes} 的 id。
     *         这些节点是后续 transformation 需要连接的节点。
     */
    Collection<Integer> translateForStreaming(final T transformation, final Context context);

    /** 一个上下文，提供转换给定变换所需的必要信息。*/
    @Internal
    interface Context {

        /**
         * 返回正在创建的 {@link StreamGraph}，当管道的转换被翻译成运行时实现时生成。
         */
        StreamGraph getStreamGraph();

        /**
         * 返回 {@link StreamGraph} 中对应于所提供 transformation 的节点 id。
         *
         * @param transformation 要获取节点 id 的 transformation。
         * @return 请求的 id。
         */
        Collection<Integer> getStreamNodeIds(final Transformation<?> transformation);

        /** 返回给定 transformation 的 slot 共享组。 */
        String getSlotSharingGroup();

        /** 返回要使用的默认缓冲区超时时间。 */
        long getDefaultBufferTimeout();

        /** 检索图生成过程的附加配置。 */
        ReadableConfig getGraphGeneratorConfig();

        /** 转换 transformation 并更新当前流图。 */
        Collection<Integer> transform(Transformation<?> transformation);

        /** 返回所有应该被转换为 StreamGraph 的 sink transformation。 */
        Collection<Transformation<?>> getSinkTransformations();
    }
}
