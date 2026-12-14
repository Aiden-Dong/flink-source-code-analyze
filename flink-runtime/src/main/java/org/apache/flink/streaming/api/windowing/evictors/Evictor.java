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

package org.apache.flink.streaming.api.windowing.evictors;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.windowing.windows.Window;
import org.apache.flink.streaming.runtime.operators.windowing.TimestampedValue;

import java.io.Serializable;

/**
 * 作用: 在窗口函数执行**前或后**，从窗格（pane）中**移除部分元素**，实现对窗口内数据的精细过滤控制。
 *
 * 在窗口计算中的位置:
 *   Trigger 触发
 *       ↓
 *   Evictor.evictBefore()  ← 在 WindowFunction 执行前移除元素
 *       ↓
 *   WindowFunction 执行（只看到未被移除的元素）
 *       ↓
 *   Evictor.evictAfter()   ← 在 WindowFunction 执行后移除元素
 *       ↓
 *    输出结果
 *
 *  重要限制: 使用 Evictor 后，Flink 无法进行增量聚合优化（如 reduce、aggregate），因为 Evictor 需要在触发时看到窗口内所有元素，所以数据必须全量存储在状态中，内存开销较大。
 *
 * @param <T> 该 Evictor 可以驱逐的元素类型
 * @param <W> 该 Evictor 可以操作的 Window 类型
 */
@PublicEvolving
public interface Evictor<T, W extends Window> extends Serializable {

    // 在 WindowFunction 执行前调用，可选择性地移除元素
    // 参数:
    //   - elements: 当前窗格中的所有元素（带时间戳的包装对象）
    //               通过 iterator.remove() 移除元素
    //   - size: 当前窗格中的元素数量
    //   - window: 当前窗口对象（可获取窗口的起止时间等信息）
    //   - evictorContext: 提供当前处理时间和水位线
    // 典型用法: 移除超出数量限制的旧元素，只保留最新的 N 条
    void evictBefore(Iterable<TimestampedValue<T>> elements, int size, W window, EvictorContext evictorContext);

    // 在 WindowFunction 执行后调用，可选择性地移除元素
    // 参数   : 同 evictBefore
    // 典型用法: 计算完成后清理部分数据，为下次触发做准备
    // 注意   : evictAfter 移除的元素不影响本次 WindowFunction 的计算结果
    //          只影响下次触发时窗格中的数据
    void evictAfter(Iterable<TimestampedValue<T>> elements, int size, W window, EvictorContext evictorContext);

    /** A context object that is given to {@link Evictor} methods. */
    interface EvictorContext {

        // 获取当前处理时间
        long getCurrentProcessingTime();

        /**
         * Returns the metric group for this {@link Evictor}. This is the same metric group that
         * would be returned from {@link RuntimeContext#getMetricGroup()} in a user function.
         *
         * <p>You must not call methods that create metric objects (such as {@link
         * MetricGroup#counter(int)} multiple times but instead call once and store the metric
         * object in a field.
         */
        MetricGroup getMetricGroup();

        // 获取当前水位线（事件时间）
        long getCurrentWatermark();
    }
}
