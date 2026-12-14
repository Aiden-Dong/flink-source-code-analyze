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
import org.apache.flink.api.common.state.CheckpointListener;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/**
 *
 * SplitEnumerator 运行在 JobManager 上，由 SourceCoordinator 管理，采用**单线程事件循环**模型：
 *
 * JobManager
 *  ┌────────────────────────────────────────────┐
 *  │  SourceCoordinator (事件循环线程)           │
 *  │  ┌──────────────────────────────────────┐  │
 *  │  │  Event Queue                         │  │
 *  │  │  [Event1, Event2, Event3, ...]       │  │
 *  │  └──────────────────────────────────────┘  │
 *  │              ↓                             │
 *  │  ┌──────────────────────────────────────┐  │
 *  │  │  SplitEnumerator                     │  │
 *  │  │  - pendingSplits: Queue<Split>       │  │
 *  │  │  - assignedSplits: Map<SubtaskId,    │  │
 *  │  │                        List<Split>>  │  │
 *  │  └──────────────────────────────────────┘  │
 *  │              ↓                             │
 *  │  ┌──────────────────────────────────────┐  │
 *  │  │  SplitEnumeratorContext              │  │
 *  │  │  - assignSplit()                     │  │
 *  │  │  - signalNoMoreSplits()              │  │
 *  │  │  - callAsync()                       │  │
 *  │  └──────────────────────────────────────┘  │
 *  └────────────────────────────────────────────┘
 *          ↓ RPC 通信
 *  TaskManager (多个)
 *  ┌──────────────────┐
 *  │  SourceReader #0 │
 *  └──────────────────┘
 * The interface for a split enumerator responsible for discovering the source splits, and assigning
 * them to the {@link SourceReader}.
 */
@Public
public interface SplitEnumerator<SplitT extends SourceSplit, CheckpointT>
        extends AutoCloseable, CheckpointListener {

    /**
     * 作用：初始化 Enumerator，通常在这里执行分片发现逻辑
     *
     * 使用场景：
     * • 扫描文件系统发现所有文件
     * • 连接 Kafka 获取所有 Partition 列表
     * • 查询数据库获取表的分片信息
     */
    void start();

    /**
     * 作用：响应 SourceReader 的分片请求，分配分片给指定的 Reader
     *
     * 参数：
     * • subtaskId - 请求分片的 Reader 的子任务 ID（对应并行度的索引）
     * • requesterHostname - 请求者所在的主机名（可用于数据本地性优化）
     */
    void handleSplitRequest(int subtaskId, @Nullable String requesterHostname);

    /**
     * 作用：当 SourceReader 失败时，将其持有的分片放回 Enumerator，以便重新分配
     *
     * 调用时机：
     * • Reader 所在的 TaskManager 崩溃
     * • 任务从 checkpoint 恢复时
     *
     * 容错保证：
     *    Reader #1 持有 [Split-A, Split-B]
     *           ↓ (崩溃)
     *    Checkpoint 恢复
     *           ↓
     *    addSplitsBack([Split-A, Split-B], 1)
     *           ↓
     *    重新分配给其他 Reader
     */
    void addSplitsBack(List<SplitT> splits, int subtaskId);

    /**
     * 作用：通知 Enumerator 有新的 Reader 加入（任务启动或恢复时）
     * 调用时机：
     *   • 任务首次启动
     *   • 任务从失败中恢复
     *   • 动态扩缩容（Reactive Mode）
     *
     * 注意：通常不在这里主动分配分片，而是等待 Reader 调用 sendSplitRequest()
     */
    void addReader(int subtaskId);

    /**
     * 作用：创建 Enumerator 状态的 Checkpoint，用于容错恢复
     *
     * 需要保存的状态：
     *   • 未分配的分片列表
     *   • 已发现但未处理的分片
     *   • 分片发现的进度（如文件扫描位置）
     *
     * • 已经通过 assignSplit() 分配出去的分片不需要保存（由 Reader 负责）
     * • 只保存 Enumerator 自己管理的状态
     *
     *
     * 主要存储 Enumerator 自己管理的状态，核心是：**还未分配给 Reader 的分片**。
     *
     * @param checkpointId The ID of the checkpoint for which the snapshot is created.
     * @return an object containing the state of the split enumerator.
     * @throws Exception when the snapshot cannot be taken.
     */
    CheckpointT snapshotState(long checkpointId) throws Exception;

    /**
     * 作用：释放 Enumerator 持有的资源
     */
    @Override
    void close() throws IOException;

    /**
     * 作用：通知 Enumerator 某个 checkpoint 已经完成（可选实现）
     *
     * 使用场景：
     * • 与外部系统同步 checkpoint 进度
     * • 清理旧的状态数据
     * • 提交事务
     *
     * @see CheckpointListener#notifyCheckpointComplete(long)
     */
    @Override
    default void notifyCheckpointComplete(long checkpointId) throws Exception {}

    /**
     * 作用：处理 Reader 发送的自定义事件（可选实现）
     *
     * 使用场景：
     * • Reader 向 Enumerator 报告特殊情况
     * • 实现自定义的协调协议
     *
     * @param subtaskId the subtask id of the source reader who sent the source event.
     * @param sourceEvent the source event from the source reader.
     */
    default void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {}
}
