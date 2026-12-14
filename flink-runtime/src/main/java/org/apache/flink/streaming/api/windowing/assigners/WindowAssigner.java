/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.api.windowing.assigners;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.windows.Window;

import java.io.Serializable;
import java.util.Collection;

/**
 * 作用: 决定每条数据记录应该被分配到哪些窗口中，是 Flink 窗口计算的核心抽象。
 *
 * 存在意义:
 *   • 窗口计算的第一步就是"把数据分到窗口里"，WindowAssigner 负责这个逻辑
 *   • 不同的窗口语义（滚动、滑动、会话、全局）对应不同的 WindowAssigner 实现
 *   • 与 Trigger（触发器）、Evictor（驱逐器）配合，构成完整的窗口计算框架
 *   • 一条数据可以被分配到**多个窗口**（滑动窗口场景）
 *
 * 在窗口计算中的位置:
 *     数据流
 *       ↓
 *    WindowAssigner.assignWindows(element, timestamp)
 *       ↓ 返回 Collection<Window>（一条数据可属于多个窗口）
 *    WindowOperator 将数据存入对应窗口的状态
 *       ↓
 *     Trigger 决定何时触发窗口计算
 *       ↓
 *     WindowFunction 对窗口内数据进行计算
 *       ↓
 *     输出结果
 *
 * <p>在窗口操作中，元素按照其 key（如果有的话）以及被分配到的窗口进行分组。具有相同 key 和窗口的元素集合称为一个"窗格（pane）"。
 * 当 {@link Trigger} 决定某个窗格应该触发时，
 * 会对该窗格应用 {@link org.apache.flink.streaming.api.functions.windowing.WindowFunction} 来产生输出元素。
 *
 * @param <T> 该 WindowAssigner 可以分配窗口的元素类型。
 * @param <W> 该 assigner 所分配的 {@code Window} 类型。
 */
@PublicEvolving
public abstract class WindowAssigner<T, W extends Window> implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 返回应该分配给该元素的 {@code Window} 集合。
     *
     * @param element  需要被分配窗口的元素。
     * @param timestamp 该元素的时间戳。
     * @param context  该 assigner 运行所在的 {@link WindowAssignerContext}。
     */
    public abstract Collection<W> assignWindows(T element, long timestamp, WindowAssignerContext context);

    /**
     * 返回与该 {@code WindowAssigner} 关联的默认触发器。
     *
     * <p>1. 如果你重写了 {@code getDefaultTrigger()}，则会调用重写后的版本，而不会调用 {@code getDefaultTrigger(StreamExecutionEnvironment env)}。
     * 2. 如果你没有重写 {@code getDefaultTrigger()}，则会在默认实现中 调用 {@code getDefaultTrigger(StreamExecutionEnvironment env)}。
     */
    public abstract Trigger<T, W> getDefaultTrigger();

    /**
     * 返回一个 {@link TypeSerializer}，用于序列化该 {@code WindowAssigner} 所分配的窗口。
     */
    public abstract TypeSerializer<W> getWindowSerializer(ExecutionConfig executionConfig);

    /**
     * 如果元素是基于事件时间分配到窗口的，则返回 {@code true}，否则返回 {@code false}。
     */
    public abstract boolean isEventTime();

    /**
     * 提供给 {@link WindowAssigner} 的上下文，允许其查询当前的处理时间。
     *
     * <p>该上下文由 WindowAssigner 所在的 {@link org.apache.flink.streaming.runtime.operators.windowing.WindowOperator} 提供，
     *    而 WindowOperator 又从其所在的 {@link org.apache.flink.streaming.runtime.tasks.StreamTask} 中获取该上下文。
     */
    @PublicEvolving
    public abstract static class WindowAssignerContext {

        /** Returns the current processing time. */
        public abstract long getCurrentProcessingTime();
    }
}
