/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flink.runtime.jobgraph.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointMetricsBuilder;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

/**
 * A task that participates in checkpointing.
 *
 * @see TaskInvokable
 * @see AbstractInvokable
 */
@Internal
public interface CheckpointableTask {

    /******************************************************************************************
     * • 作用：异步触发 Checkpoint，由 CheckpointCoordinator 调用
     * • 适用场景：Source 任务（数据源节点）主动发起 Checkpoint，通过注入初始 barrier 标记
     * • 参数：CheckpointMetaData（checkpoint ID、timestamp 等元数据）、CheckpointOptions（对齐模式、存储位置等选项）
     * • 返回：CompletableFuture<Boolean>，true 表示成功触发，false 表示未执行
     *****************************************************************************************/
    CompletableFuture<Boolean> triggerCheckpointAsync(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions);

    /****************************************************************************************
     * • 作用：收到所有输入流的 checkpoint barrier 后触发 Checkpoint
     * • 适用场景：下游算子（非 Source）的 Checkpoint 触发方式，被动响应上游传来的 barrier
     * • 时机：当所有输入 channel 的 barrier 对齐后调用
     * • 参数：除元数据外还包含 CheckpointMetricsBuilder（记录 barrier 对齐时间、处理延迟等指标）
     *****************************************************************************************/
    void triggerCheckpointOnBarrier(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions, CheckpointMetricsBuilder checkpointMetrics) throws IOException;

    /***************************************************************************************
     * • 作用：通知任务某个 Checkpoint 已完成
     * • 时机：CheckpointCoordinator 收到所有 Task 的确认后回调
     * • 用途：允许任务执行后续清理操作（如删除旧状态、提交事务等）
     * • 返回：Future<Void>，表示通知处理完成
     ***************************************************************************************/
    Future<Void> notifyCheckpointCompleteAsync(long checkpointId);

    /****************************************************************************************
     * • 作用：通知任务某个 Checkpoint 已中止
     * • 时机：某个 Task 拒绝 Checkpoint 或发生失败时，Coordinator 主动中止
     * • 参数：被中止的 checkpointId 和最新完成的 checkpointId
     * • 用途：回滚本次 Checkpoint 的中间状态，释放相关资源
     ***************************************************************************************/
    Future<Void> notifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId);

    /**
     * • 作用：通知任务某个 Checkpoint 已被后续 Checkpoint 取代
     * • 时机：新 Checkpoint 完成后，旧 Checkpoint 不再需要
     * • 用途：清理被替代的 Checkpoint 数据，避免状态堆积
     */
    Future<Void> notifyCheckpointSubsumedAsync(long checkpointId);

    /**
     * • 作用：收到 CancelCheckpointMarker 后中止 Checkpoint
     * • 时机：barrier 对齐过程中收到取消标记
     * • 责任：向下游转发 CancelCheckpointMarker，传播取消信号
     * • 参数：包含 CheckpointException 说明中止原因
     */
    void abortCheckpointOnBarrier(long checkpointId, CheckpointException cause) throws IOException;
}
