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

@Public
public enum Boundedness {
    /**
     * BOUNDED 流是具有有限记录的流 --- 用于批处理模式
     *
     * <p>在 source 的上下文中，BOUNDED 流期望 source 为其发出的记录设置边界。
     * 此类边界可以是记录数、字节数、经过的时间等。这种如何限定流边界的指示通常通过配置传递给 source。
     * 当 source 发出 BOUNDED 流时，Flink 可以利用此属性在执行中进行特定的优化。
     *
     * <p>与无界流不同，有界流通常对顺序不敏感。这意味着 source 实现可能不必跟踪事件时间或水位线。
     * 相反，更高的吞吐量会更受青睐。
     */
    BOUNDED,

    /**
     * CONTINUOUS_UNBOUNDED 流是具有无限记录的流 ----  流处理模式
     *
     * <p>在 source 的上下文中，无限流期望 source 实现在运行时不会预先向 Flink 表明它们最终会停止。
     *   当用户取消作业或满足某些 source 特定的条件时，source 可能最终会被终止。
     *
     * <p>CONTINUOUS_UNBOUNDED 流也可能在某个时刻最终停止。
     *    但在此之前, Flink 始终假设 source 将永远运行。
     */
    CONTINUOUS_UNBOUNDED
}
