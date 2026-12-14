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

public enum TriggerResult {

    // 不做任何操作，继续等待
    // 场景: 数据到来但还未满足触发条件
    CONTINUE(false, false),

    // 触发窗口计算并输出结果，但保留窗口中的数据
    // fire=true, purge=false
    // 场景: 需要多次触发同一窗口（如每隔一段时间输出一次中间结果）
    // 注意: 如果窗口为空，WindowFunction 不会被调用
    FIRE(true, false),

    // 触发窗口计算并输出结果，同时清空窗口中的数据
    // fire=true, purge=true
    // 场景: 大多数标准窗口（计算完就清空）
    // 注意: 如果窗口为空，WindowFunction 不会被调用
    FIRE_AND_PURGE(true, true),


    // 清空窗口数据但不触发计算，直接丢弃
    // fire=false, purge=true
    // 场景: 需要丢弃某个窗口的数据（如超时清理）
    PURGE(false, true);

    // ------------------------------------------------------------------------

    private final boolean fire;
    private final boolean purge;

    TriggerResult(boolean fire, boolean purge) {
        this.purge = purge;
        this.fire = fire;
    }

    public boolean isFire() {
        return fire;
    }

    public boolean isPurge() {
        return purge;
    }
}
