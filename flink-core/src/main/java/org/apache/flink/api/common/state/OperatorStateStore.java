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

package org.apache.flink.api.common.state;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.PublicEvolving;

import java.util.Set;

/**
 * 作用: 为算子提供**非 keyed 状态**（Operator State）的注册和访问接口.
 * 支持三种状态类型：ListState（轮询重分配）、UnionListState（广播重分配）、BroadcastState（广播流状态
 * */
@PublicEvolving
public interface OperatorStateStore {

    /**
     * 重分配策略: Round-Robin（轮询）
     *
     * rescaling 前 (并行度=2):
     *   Task[0]: [item1, item2, item3]
     *   Task[1]: [item4, item5, item6]
     *
     * rescaling 后 (并行度=3):
     *   逻辑全量: [item1, item2, item3, item4, item5, item6]
     *   Task[0]: [item1, item2]   ← 均匀分配
     *   Task[1]: [item3, item4]
     *   Task[2]: [item5, item6]
     */
    <S> ListState<S> getListState(ListStateDescriptor<S> stateDescriptor) throws Exception;

    @Experimental
    <S> org.apache.flink.api.common.state.v2.ListState<S> getListState(org.apache.flink.api.common.state.v2.ListStateDescriptor<S> stateDescriptor) throws Exception;



    /**
     *
     * 重分配策略: Union（广播）
     *
     * rescaling 前 (并行度=2):
     *   Task[0]: [item1, item2]
     *   Task[1]: [item3, item4]
     *
     * rescaling 后 (并行度=3):
     *   逻辑全量: [item1, item2, item3, item4]
     *   Task[0]: [item1, item2, item3, item4]  ← 每个Task都得到完整状态
     *   Task[1]: [item1, item2, item3, item4]
     *   Task[2]: [item1, item2, item3, item4]
     *
     *
     * 适用场景: 需要每个 Task 实例都持有完整状态的场景（如广播变量、全局配置）
     */
    <S> ListState<S> getUnionListState(ListStateDescriptor<S> stateDescriptor) throws Exception;

    @Experimental
    <S> org.apache.flink.api.common.state.v2.ListState<S> getUnionListState(org.apache.flink.api.common.state.v2.ListStateDescriptor<S> stateDescriptor) throws Exception;

    /**
     * • 专门用于 BroadcastStream（广播流）
     * • **key-value 格式**（Map 结构）
     * • 所有 Task 实例存储**相同的数据**（用户必须保证）
     * • rescaling 时每个新实例都得到完整的状态副本
     *
     * 适用场景: 动态规则引擎（规则通过广播流下发，所有 Task 都需要持有完整规则集）
     *
     * java
     * ////////////////////////////  典型用法    //////////////////////////////////
     *
     * ### 第1步：定义 MapStateDescriptor
     *
     * java
     * // 定义广播状态的描述符（全局共享，通常定义为静态常量）
     * static final MapStateDescriptor<String, Rule> RULE_STATE_DESCRIPTOR =
     *         new MapStateDescriptor<>(
     *                 "rules",           // 状态名称
     *                 String.class,      // key类型（规则ID）
     *                 Rule.class         // value类型（规则内容）
     *         );
     *
     *
     * ### 第2步：创建广播流
     *
     * java
     * // 普通数据流
     * DataStream<Transaction> transactionStream = env.addSource(...);
     *
     * // 规则流 → 广播给所有并行实例
     * BroadcastStream<Rule> ruleStream = env
     *         .addSource(new RuleSource())
     *         .broadcast(RULE_STATE_DESCRIPTOR);  // ← 关键：转为广播流
     *
     *
     * ### 第3步：连接两条流
     *
     * java
     * // 将普通流与广播流连接
     * BroadcastConnectedStream<Transaction, Rule> connectedStream =
     *         transactionStream.connect(ruleStream);
     *
     *
     * ### 第4步：实现 BroadcastProcessFunction
     *
     * java
     * connectedStream.process(new BroadcastProcessFunction<Transaction, Rule, Alert>() {
     *
     *     // ========== 处理广播流（规则流）的元素 ==========
     *     // 有读写权限访问 BroadcastState
     *     @Override
     *     public void processBroadcastElement(
     *             Rule rule,
     *             Context ctx,          // ← 可读写 BroadcastState
     *             Collector<Alert> out) throws Exception {
     *
     *         BroadcastState<String, Rule> ruleState =
     *                 ctx.getBroadcastState(RULE_STATE_DESCRIPTOR);
     *
     *         if (rule.isDelete()) {
     *             ruleState.remove(rule.getId());       // 删除规则
     *         } else {
     *             ruleState.put(rule.getId(), rule);    // 新增/更新规则
     *         }
     *     }
     *
     *     // ========== 处理普通流（数据流）的元素 ==========
     *     // 只有只读权限访问 BroadcastState
     *     @Override
     *     public void processElement(
     *             Transaction transaction,
     *             ReadOnlyContext ctx,  // ← 只读 BroadcastState
     *             Collector<Alert> out) throws Exception {
     *
     *         ReadOnlyBroadcastState<String, Rule> ruleState =
     *                 ctx.getBroadcastState(RULE_STATE_DESCRIPTOR);
     *
     *         // 遍历所有规则，检查是否触发
     *         for (Map.Entry<String, Rule> entry : ruleState.immutableEntries()) {
     *             Rule rule = entry.getValue();
     *             if (rule.matches(transaction)) {
     *                 out.collect(new Alert(transaction, rule));
     *             }
     *         }
     *     }
     * });
     */
    <K, V> BroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> stateDescriptor) throws Exception;

    @Experimental
    <K, V> BroadcastState<K, V> getBroadcastState(org.apache.flink.api.common.state.v2.MapStateDescriptor<K, V> stateDescriptor) throws Exception;



    /**
     * Returns a set with the names of all currently registered states.
     *
     * @return set of names for all registered states.
     */
    Set<String> getRegisteredStateNames();

    /**
     * Returns a set with the names of all currently registered broadcast states.
     *
     * @return set of names for all registered broadcast states.
     */
    Set<String> getRegisteredBroadcastStateNames();
}
