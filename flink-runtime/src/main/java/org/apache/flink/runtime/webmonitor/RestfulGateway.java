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

package org.apache.flink.runtime.webmonitor;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.dispatcher.TriggerSavepointMode;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.messages.webmonitor.ClusterOverview;
import org.apache.flink.runtime.messages.webmonitor.MultipleJobsDetails;
import org.apache.flink.runtime.metrics.dump.MetricQueryService;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.rest.handler.async.OperationResult;
import org.apache.flink.runtime.rest.handler.job.AsynchronousJobOperationKey;
import org.apache.flink.runtime.rest.messages.ThreadDumpInfo;
import org.apache.flink.runtime.rpc.RpcGateway;
import org.apache.flink.runtime.rpc.RpcTimeout;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.FutureUtils;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;

/**
 * Gateway for restful endpoints.
 *
 * <p>Gateways which implement this method run a REST endpoint which is reachable under the returned
 * address.
 */
public interface RestfulGateway extends RpcGateway {

    /////////////////////// 作业查询相关 //////////////////////

    /**
     * 获取指定作业的执行图（ExecutionGraph）, 包含作业的完整拓扑结构、算子信息、并行度等, 用于 Web UI 展示作业详情
     */
    default CompletableFuture<ArchivedExecutionGraph> requestJob(JobID jobId, @RpcTimeout Duration timeout) {
        return requestExecutionGraphInfo(jobId, timeout)
                .thenApply(ExecutionGraphInfo::getArchivedExecutionGraph);
    }

    /**
     * 获取指定作业的执行图（ExecutionGraph）: 包含作业的完整拓扑结构、算子信息、并行度等, 用于 Web UI 展示作业详情
     */
    CompletableFuture<ExecutionGraphInfo> requestExecutionGraphInfo(JobID jobId, @RpcTimeout Duration timeout);

    /**
     * 获取作业的最终结果 : 包含作业状态、异常信息、累加器结果等, 如果作业还在运行，Future 会一直等待直到作业结束
     */
    CompletableFuture<JobResult> requestJobResult(JobID jobId, @RpcTimeout Duration timeout);

    /**
     * 获取所有作业的概览信息 : 用于 Web UI 的作业列表页面, 包含作业名称、状态、开始时间、持续时间等
     */
    CompletableFuture<MultipleJobsDetails> requestMultipleJobDetails(@RpcTimeout Duration timeout);

    /**
     * 查询作业当前状态  : 返回：INITIALIZING, RUNNING, FINISHED, FAILED, CANCELED 等, **EmbeddedExecutor 用它来轮询作业初始化状态**
     */
    default CompletableFuture<JobStatus> requestJobStatus(JobID jobId, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }


    /// /////////////////////////         作业控制相关         ////////////////////////////

    /**
     * 取消正在运行的作业 : 发送取消信号到 JobMaster, 停止所有 Task 执行, 不保存状态（与 stopWithSavepoint 不同）
     */
    CompletableFuture<Acknowledge> cancelJob(JobID jobId, @RpcTimeout Duration timeout);


    /// //////////////////////////       Checkpoint/Savepoint 相关   /////////////////////////////


    /**
     * 获取作业的 Checkpoint 统计信息 : 包含 Checkpoint 次数、大小、持续时间等, 用于 Web UI 的 Checkpoint 监控页面
     */
    CompletableFuture<CheckpointStatsSnapshot> requestCheckpointStats(JobID jobId, @RpcTimeout Duration timeout);

    /**
     * 异步触发 Checkpoint（立即返回，不等待完成）
     * • operationKey: 用于去重和查询状态
     */
    default CompletableFuture<Acknowledge> triggerCheckpoint(AsynchronousJobOperationKey operationKey,
                                                             CheckpointType checkpointType, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * 查询异步 Checkpoint 操作的状态, 返回 Checkpoint ID 或错误信息
     */
    default CompletableFuture<OperationResult<Long>> getTriggeredCheckpointStatus(AsynchronousJobOperationKey operationKey) {
        throw new UnsupportedOperationException();
    }

    /** 异步触发 Savepoint（立即返回） */
    default CompletableFuture<Acknowledge> triggerSavepoint(AsynchronousJobOperationKey operationKey, String targetDirectory,
                                                            SavepointFormatType formatType, TriggerSavepointMode savepointMode, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }
    /**
     * 异步停止作业并保存 Savepoint
     */
    default CompletableFuture<Acknowledge> stopWithSavepoint(final AsynchronousJobOperationKey operationKey, final String targetDirectory,
                                                             SavepointFormatType formatType, final TriggerSavepointMode savepointMode, @RpcTimeout final Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * 查询异步 Savepoint 操作的状态
     * • 返回 Savepoint 路径或错误信息
     */
    default CompletableFuture<OperationResult<String>> getTriggeredSavepointStatus(AsynchronousJobOperationKey operationKey) {
        throw new UnsupportedOperationException();
    }

    /**
     * 删除指定的 Savepoint : 清理不再需要的 Savepoint 文件, 释放存储空间
     */
    default CompletableFuture<Acknowledge> disposeSavepoint(
            final String savepointPath, @RpcTimeout final Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /// /////////////// 集群管理相关 ///////////////////////

    /**
     * 获取集群概览信息, TaskManager 数量, 可用 Slot 数量, 运行中的作业数量, 用于 Web UI 首页
     */
    CompletableFuture<ClusterOverview> requestClusterOverview(@RpcTimeout Duration timeout);

    /***
     * 关闭整个集群
     * • applicationStatus: 应用退出状态（SUCCEEDED、FAILED、CANCELED）
     * • 用于 Application Mode 结束时清理资源
     * */
    default CompletableFuture<Acknowledge> shutDownCluster() {
        throw new UnsupportedOperationException();
    }

    /// ///////////      监控和诊断相关      ///////////////////

    /**
     * 获取所有 Metric 查询服务的地址
     * • 用于 Prometheus、Grafana 等监控系统集成
     */
    CompletableFuture<Collection<String>> requestMetricQueryServiceAddresses(@RpcTimeout Duration timeout);

    /**
     * 获取所有 TaskManager 的 Metric 查询服务地址
     * • 返回 TaskManager ID 和对应的 Metric 服务地址
     */
    CompletableFuture<Collection<Tuple2<ResourceID, String>>> requestTaskManagerMetricQueryServiceAddresses(@RpcTimeout Duration timeout);

    /**
     * 获取 JobManager 的线程堆栈信息
     * • 用于诊断死锁、性能问题
     * • 类似 jstack 命令
     */
    CompletableFuture<ThreadDumpInfo> requestThreadDump(@RpcTimeout Duration timeout);

    /// ///////////////////  高级功能  //////////////////////

    /**
     * 向 OperatorCoordinator 发送自定义请求
     * • 用于实现自定义的算子协调逻辑
     * • 例如：Source Enumerator 的动态分片分配
     */
    default CompletableFuture<CoordinationResponse> deliverCoordinationRequestToCoordinator(JobID jobId,
            String operatorUid, SerializedValue<CoordinationRequest> serializedRequest, @RpcTimeout Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * 客户端向 Dispatcher 报告心跳
     * • 用于检测客户端是否存活
     * • 如果客户端长时间不发送心跳，可能触发作业清理
     * */
    default CompletableFuture<Void> reportJobClientHeartbeat(
            JobID jobId, long expiredTimestamp, Duration timeout) {
        return FutureUtils.completedVoidFuture();
    }

    /**
     * Read current {@link JobResourceRequirements job resource requirements} for a given job.
     *
     * @param jobId job to read the resource requirements for
     * @return Future which that contains current resource requirements.
     */
    default CompletableFuture<JobResourceRequirements> requestJobResourceRequirements(JobID jobId) {
        throw new UnsupportedOperationException("Operation is not yet implemented.");
    }

    /**
     * 查询作业的资源需求
     * • 返回每个算子的并行度和资源配置
     */
    default CompletableFuture<Acknowledge> updateJobResourceRequirements(JobID jobId, JobResourceRequirements jobResourceRequirements) {
        throw new UnsupportedOperationException("Operation is not yet implemented.");
    }
}
