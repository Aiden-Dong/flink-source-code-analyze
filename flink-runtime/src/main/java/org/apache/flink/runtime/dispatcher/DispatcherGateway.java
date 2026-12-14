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

package org.apache.flink.runtime.dispatcher;

import org.apache.flink.api.common.JobID;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.rpc.FencedRpcGateway;
import org.apache.flink.runtime.rpc.RpcTimeout;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.streaming.api.graph.ExecutionPlan;

import java.net.InetAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;

/** Gateway for the Dispatcher component. */
public interface DispatcherGateway extends FencedRpcGateway<DispatcherId>, RestfulGateway {


    ////////////////   作业提交相关 //////////////////////

    /**
     * 提交新作业到集群 : 检查作业是否已存在, 持久化作业信息到 HA 存储, 创建 JobManagerRunner, 启动 JobMaster 执行作业
     * @param executionPlan: StreamGraph 或 JobGraph
     * @param timeout: RPC 超时时间
     */
    CompletableFuture<Acknowledge> submitJob(ExecutionPlan executionPlan, @RpcTimeout Duration timeout);

    /**
     * 提交一个已失败的作业记录（用于记录初始化失败的作业）
     * • 不会真正执行作业，只记录失败状态
     * • 用于 HA 场景下保持作业历史完整性
     */
    CompletableFuture<Acknowledge> submitFailedJob(JobID jobId, String jobName, Throwable exception);

    /// ///////////// 作业查询相关  /////////////////////


    /**
     * 列出当前集群中所有作业的 ID : 包括 RUNNING、FINISHED、FAILED、CANCELED 等状态的作业
     */
    CompletableFuture<Collection<JobID>> listJobs(@RpcTimeout Duration timeout);


    /***
     * 获取指定作业的执行图（ExecutionGraph）
     * • 包含作业的完整拓扑结构、算子信息、并行度等
     * • 用于 Web UI 展示作业详情
     */
    /**
     * 获取 BlobServer 的端口号, **EmbeddedExecutor 用它来上传依赖文件**
     */
    CompletableFuture<Integer> getBlobServerPort(@RpcTimeout Duration timeout);

    /**
     * 获取 BlobServer 的主机地址, 与 getBlobServerPort 配合使用，构造完整地址
     */
    CompletableFuture<InetAddress> getBlobServerAddress(@RpcTimeout Duration timeout);

    default CompletableFuture<Acknowledge> shutDownCluster(ApplicationStatus applicationStatus) {
        return shutDownCluster();
    }

    /***
     * 手动触发一次 Checkpoint, 返回 Checkpoint 路径,  用于测试或手动备份
     */
    default CompletableFuture<String> triggerCheckpoint(JobID jobID, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**  触发 Savepoint 并等待完成, 返回路径 */
    default CompletableFuture<String> triggerSavepointAndGetLocation(JobID jobId, String targetDirectory,
            SavepointFormatType formatType, TriggerSavepointMode savepointMode, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * 停止作业并保存 Savepoint（优雅停止）, 等待所有数据处理完成, 保存最终状态, 停止作业
     */
    default CompletableFuture<String> stopWithSavepointAndGetLocation(JobID jobId, String targetDirectory, SavepointFormatType formatType,
            TriggerSavepointMode savepointMode, @RpcTimeout final Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * 触发 Checkpoint 并返回 Checkpoint ID
     * • checkpointType: CONFIGURED（配置的）、FULL（全量）、INCREMENTAL（增量）
     */
    default CompletableFuture<Long> triggerCheckpointAndGetCheckpointID(final JobID jobId, final CheckpointType checkpointType, final Duration timeout) {
        throw new UnsupportedOperationException();
    }
}
