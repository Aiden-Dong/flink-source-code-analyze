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

package org.apache.flink.streaming.api.transformations;

import org.apache.flink.annotation.Internal;
import org.apache.flink.streaming.api.graph.StreamGraph;

/** The data exchange mode between operators during {@link StreamGraph} generation. */
@Internal
public enum StreamExchangeMode {

    /**
     * 生产者和消费者同时在线,产出的数据立即被下游消费。
     *
     * 场景:流处理(STREAMING 模式)。数据无界、要低延迟,上下游必须同时跑、边产边消费。
     * 特点:延迟低;但上下游耦合——下游挂了会反压上游,容错时整条管道一起从 checkpoint 恢复。
     * 对应运行时的 PIPELINED_BOUNDED 等 ResultPartitionType。
     */
    PIPELINED,

    /**
     * 生产者先把全部结果产出并结束,之后消费者才启动消费。
     *
     * 场景:批处理(BATCH 模式),尤其是 shuffle/聚合这类需要"上游全部完成才能正确计算下游"的边。
     * 特点:数据落盘(blocking),上下游不同时运行,资源可以错峰复用(上游用完的 slot 释放给下游)。容错好——下游失败可直接从落盘的中间结果重读,不用重算上游。
     * 代价:延迟高(必须等上游全部完成),占磁盘。
     * 对应运行时的 BLOCKING。
     */
    BATCH,

    /**
     * 只要生产者开始产出,消费者随时可以开始消费。可重复消费(re-consumable)。
     *
     * 场景:批/OLAP 场景下既想要 BATCH 的容错和资源灵活,又想要 PIPELINED 的低延迟。Flink 的 Hybrid Shuffle(混合 shuffle)。
     * FULL 的含义:中间数据完整保留,失败后可以重新消费,容错性强。
     * 特点:数据优先留在内存/可溢写到磁盘,下游能尽早开始,资源也能灵活调度。是 BATCH 和 PIPELINED 的折中。
     */
    HYBRID_FULL,

    /**
     * 同样是生产者一开始产出消费者就能消费,但不可重复消费(not re-consumable)。
     *
     * 场景:同 Hybrid Shuffle,但更激进地省资源——数据不强制全量保留(可被尽早释放/消费掉)。
     * SELECTIVE 的含义:为了少占空间,牺牲了"可重复读"的能力,失败恢复时可能要重算。
     * 特点:比 HYBRID_FULL 更省空间,但容错弱一些。两者是"容错 vs 资源占用"的权衡。
     */
    HYBRID_SELECTIVE,

    /**
     * 交换模式未定,由框架最终决定,会落到 BATCH 或 PIPELINED 之一。
     *
     * 场景:绝大多数边的默认值。用户/算子不显式指定,让 Flink 根据执行模式(流/批)和全局配置自动选。
     */
    UNDEFINED
}
