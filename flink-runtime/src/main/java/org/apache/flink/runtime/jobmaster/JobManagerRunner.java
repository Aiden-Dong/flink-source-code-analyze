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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.webmonitor.JobDetails;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.util.AutoCloseableAsync;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * {@link JobMaster} 的**生命周期管理器**和**领导选举包装器**，负责启动、监控和关闭 {@link JobMaster} .
 * */
public interface JobManagerRunner extends AutoCloseableAsync {

    /**
     * 启动 JobManagerRunner，开始作业执行或资源清理
     */
    void start() throws Exception;

    /**
     * 获取 JobMaster 的 RPC 代理，用于与 JobMaster 通信
     */
    CompletableFuture<JobMasterGateway> getJobMasterGateway();

    /**
     * 获取作业最终执行结果的 Future
     */
    CompletableFuture<JobManagerRunnerResult> getResultFuture();

    /**
     * 获取当前 Runner 管理的作业 ID
     */
    JobID getJobID();

    /**
     * 取消正在运行的作业
     */
    CompletableFuture<Acknowledge> cancel(Duration timeout);

    /**
     * 查询作业当前状态
     */
    CompletableFuture<JobStatus> requestJobStatus(Duration timeout);

    /**
     * 查询作业详情
     */
    CompletableFuture<JobDetails> requestJobDetails(Duration timeout);

    /**
     * 查询执行图信息
     */
    CompletableFuture<ExecutionGraphInfo> requestJob(Duration timeout);

    /**
     * 检查是否已初始化
     */
    boolean isInitialized();
}
