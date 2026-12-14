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

package org.apache.flink.streaming.api.windowing.triggers;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MergingState;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.windowing.windows.Window;

import java.io.Serializable;

/**
 *
 * 作用: 决定一个窗口的"窗格（pane）"**何时触发计算并输出结果**，是窗口计算的时机控制器。
 *
 * 存在意义:
 * • WindowAssigner 决定数据属于哪些窗口（分配）
 * • Trigger 决定窗口什么时候计算（触发）
 * • 两者分离使得窗口语义高度灵活：同一个 WindowAssigner 可以配不同的 Trigger
 * • 每个（key, window）对应一个独立的 Trigger 实例状态（通过 TriggerContext 管理）
 *
 * 在窗口计算中的位置:
 *    数据到来
 *        ↓
 *    WindowAssigner.assignWindows() → 分配到窗口
 *        ↓
 *    Trigger.onElement() → 决定是否立即触发
 *        ↓
 *     定时器到期
 *        ↓
 *     Trigger.onEventTime() / onProcessingTime() → 决定是否触发
 *         ↓
 *     TriggerResult.FIRE → 执行 WindowFunction → 输出结果
 *
 *
 * 当与 MergingWindowAssigner 配合使用时，Trigger 必须从 canMerge() 返回 true，
 * 并且必须正确实现 onMerge()。
 */
@PublicEvolving
public abstract class Trigger<T, W extends Window> implements Serializable {

    private static final long serialVersionUID = -4104633972991191369L;

    // 每当有元素被加入窗格时调用
    // 参数:
    //   - element: 到来的元素
    //   - timestamp: 元素的时间戳
    //   - window: 元素被加入的窗口
    //   - ctx: 可用于注册定时器回调的上下文对象
    // 返回: TriggerResult，决定是否触发窗口计算
    // 典型用法:
    //   - EventTimeTrigger: 注册事件时间定时器，返回 CONTINUE
    //   - CountTrigger    : 累加计数，达到阈值返回 FIRE
    public abstract TriggerResult onElement(T element, long timestamp, W window, TriggerContext ctx) throws Exception;

    // 当通过 TriggerContext 注册的处理时间定时器触发时调用
    // 参数:
    //   - time: 定时器触发的时间戳
    //   - window: 定时器所属的窗口
    //   - ctx: 上下文对象
    // 典型用法: ProcessingTimeTrigger 在此返回 FIRE
    public abstract TriggerResult onProcessingTime(long time, W window, TriggerContext ctx) throws Exception;

    // 当通过 TriggerContext 注册的事件时间定时器触发时调用（水位线推进时）
    // 参数:
    //   - time: 定时器触发的时间戳（即水位线到达的时间）
    //   - window: 定时器所属的窗口
    //   - ctx: 上下文对象
    // 典型用法: EventTimeTrigger 在此判断时间是否等于窗口结束时间，是则返回 FIRE
    public abstract TriggerResult onEventTime(long time, W window, TriggerContext ctx) throws Exception;

    // 默认返回 false，表示不支持窗口合并
    // 如果要与 MergingWindowAssigner（如会话窗口）配合使用，必须返回 true
    // 并正确实现 onMerge()
    public boolean canMerge() {
        return false;
    }

    // 当多个窗口被合并为一个窗口时调用
    // 参数:
    //   - window: 合并后的新窗口
    //   - ctx: 提供 mergePartitionedState() 方法，用于合并各窗口的 Trigger 状态
    // 典型用法: EventTimeTrigger 在此为合并后的窗口重新注册事件时间定时器
    public void onMerge(W window, OnMergeContext ctx) throws Exception {
        throw new UnsupportedOperationException("This trigger does not support merging.");
    }


    // 当窗口被清除（purge）时调用，用于清理 Trigger 持有的所有状态
    // 必须在此删除通过 registerEventTimeTimer / registerProcessingTimeTimer 注册的定时器
    // 以及通过 getPartitionedState 获取的状态
    // 否则会造成状态泄漏
    public abstract void clear(W window, TriggerContext ctx) throws Exception;

    // ------------------------------------------------------------------------

    /**
     * A context object that is given to {@link Trigger} methods to allow them to register timer
     * callbacks and deal with state.
     */
    public interface TriggerContext {

        // 获取当前处理时间（毫秒）
        long getCurrentProcessingTime();

        MetricGroup getMetricGroup();

        // 获取当前水位线（事件时间）
        long getCurrentWatermark();

        // 注册处理时间定时器
        // 当系统时间到达 time 时，触发 onProcessingTime(time, window, ctx)
        void registerProcessingTimeTimer(long time);

        // ↑ 删除处理时间定时器（在 clear() 中调用）
        void deleteProcessingTimeTimer(long time);

        // 注册事件时间定时器
        // 当水位线超过 time 时，触发 onEventTime(time, window, ctx)
        void registerEventTimeTimer(long time);

        // ↑ 删除事件时间定时器（在 clear() 中调用）
        void deleteEventTimeTimer(long time);

        // ↑ 获取 Trigger 的状态（按 key + window 分区）
        // 用于在多次调用之间保存 Trigger 的中间状态
        // 例如: CountTrigger 用 ReducingState<Long> 保存当前计数
        <S extends State> S getPartitionedState(StateDescriptor<S, ?> stateDescriptor);
    }


    public interface OnMergeContext extends TriggerContext {
        // ↑ 将多个被合并窗口的 Trigger 状态合并到新窗口中
        // 只在 onMerge() 中使用
        // 例如: CountTrigger 合并时将各窗口的计数累加
        <S extends MergingState<?, ?>> void mergePartitionedState(StateDescriptor<S, ?> stateDescriptor);
    }
}
