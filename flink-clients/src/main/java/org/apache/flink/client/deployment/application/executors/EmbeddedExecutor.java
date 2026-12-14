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

package org.apache.flink.client.deployment.application.executors;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.client.cli.ClientOptions;
import org.apache.flink.client.deployment.executors.PipelineExecutorUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptionsInternal;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.JobStatusChangedListener;
import org.apache.flink.core.execution.JobStatusChangedListenerUtils;
import org.apache.flink.core.execution.PipelineExecutor;
import org.apache.flink.runtime.blob.BlobClient;
import org.apache.flink.runtime.client.ClientUtils;
import org.apache.flink.runtime.dispatcher.DispatcherGateway;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.function.FunctionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * {@link PipelineExecutor 执行器} 的基类，
 * 直接调用 {@link org.apache.flink.runtime.dispatcher.DispatcherGateway Dispatcher} 的方法，而不通过 REST API。
 *
 * 在 Application Mode（yarn-application、kubernetes-application）中：
 *        • 用户的 main() 方法运行在 JobManager 进程内部
 *        • 不需要通过 REST API 或网络通信
 *        • 直接调用本地 DispatcherGateway 提交作业
 */
@Internal
public class EmbeddedExecutor implements PipelineExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(EmbeddedExecutor.class);

    private final ExecutorService executorService = Executors.newFixedThreadPool(1, new ExecutorThreadFactory("Flink-EmbeddedClusterExecutor-IO"));

    public static final String NAME = "embedded";

    // 已提交的作业 ID 列表（用于恢复和去重）
    private final Collection<JobID> submittedJobIds;

    // 本地 Dispatcher 的 RPC 网关（直接方法调用）
    private final DispatcherGateway dispatcherGateway;

    // JobClient 创建器（lambda 表达式）
    private final EmbeddedJobClientCreator jobClientCreator;

    // 作业状态变更监听器
    private final List<JobStatusChangedListener> jobStatusChangedListeners;

    /**
     * 创建一个 {@link EmbeddedExecutor}。
     *
     * @param submittedJobIds 一个列表，将被填充即将提交的新作业的作业 ID。这本质上用于将已提交的作业 ID 返回给调用者。
     * @param dispatcherGateway 集群的调度器，将用于提交作业。
     * @param configuration Flink 应用程序配置
     * @param jobClientCreator 作业客户端创建器
     */
    public EmbeddedExecutor(final Collection<JobID> submittedJobIds, final DispatcherGateway dispatcherGateway,
            final Configuration configuration, final EmbeddedJobClientCreator jobClientCreator) {

        this.submittedJobIds = checkNotNull(submittedJobIds);
        this.dispatcherGateway = checkNotNull(dispatcherGateway);
        this.jobClientCreator = checkNotNull(jobClientCreator);
        this.jobStatusChangedListeners = JobStatusChangedListenerUtils.createJobStatusChangedListeners(Thread.currentThread().getContextClassLoader(), configuration, executorService);
    }

    @Override
    public CompletableFuture<JobClient> execute(final Pipeline pipeline,
            final Configuration configuration, ClassLoader userCodeClassloader) throws Exception {
        checkNotNull(pipeline);
        checkNotNull(configuration);

        // 检查是否是恢复的作业（HA 场景）
        final Optional<JobID> optJobId = configuration.getOptional(PipelineOptionsInternal.PIPELINE_FIXED_JOB_ID)  // $internal.pipeline.job-id
                        .map(JobID::fromHexString);

        if (optJobId.isPresent() && submittedJobIds.contains(optJobId.get())) {
            return getJobClientFuture(optJobId.get(), userCodeClassloader);
        }

        // 提交新作业
        return submitAndGetJobClientFuture(pipeline, configuration, userCodeClassloader);
    }

    private CompletableFuture<JobClient> getJobClientFuture(
            final JobID jobId, final ClassLoader userCodeClassloader) {
        LOG.info("Job {} was recovered successfully.", jobId);
        return CompletableFuture.completedFuture(
                jobClientCreator.getJobClient(jobId, userCodeClassloader));
    }

    /****
     * 1. 生成 StreamGraph
     * 2. 记录 JobID 到 submittedJobIds（用于后续恢复）
     * 3. 调用 submitJob() 提交到 Dispatcher
     * 4. 等待作业初始化完成
     * 5. 创建并返回 EmbeddedJobClient
     */
    private CompletableFuture<JobClient> submitAndGetJobClientFuture(final Pipeline pipeline, final Configuration configuration,
            final ClassLoader userCodeClassloader) throws Exception {

        // 获取客户端超时配置
        final Duration timeout = configuration.get(ClientOptions.CLIENT_TIMEOUT);

        // 将 Pipeline（DataStream API 构建的逻辑图）转换为 StreamGraph
        final StreamGraph streamGraph = PipelineExecutorUtils.getStreamGraph(pipeline, configuration);

        // • 将 JobID 添加到 submittedJobIds 集合
        // • 关键作用：在 HA 模式下，如果 JobManager 重启，可以识别这是已提交的作业，避免重复提交
        final JobID actualJobId = streamGraph.getJobID();

        this.submittedJobIds.add(actualJobId);
        LOG.info("Job {} is submitted.", actualJobId);

        if (LOG.isDebugEnabled()) {
            LOG.debug("Effective Configuration: {}", configuration);
        }

        // 提交作业到 Dispatcher
        final CompletableFuture<JobID> jobSubmissionFuture = submitJob(configuration, dispatcherGateway, streamGraph, timeout);

        // 等待作业初始化完成
        return jobSubmissionFuture
                .thenApplyAsync(
                        FunctionUtils.uncheckedFunction(
                                jobId -> {
                                    // • 等待作业从 INITIALIZING 状态变为 RUNNING 或其他状态
                                    // • 初始化阶段包括：创建 ExecutionGraph、分配资源、部署 Task 等
                                    // • 如果初始化失败，立即抛出异常（包含详细错误信息）
                                    org.apache.flink.client.ClientUtils.waitUntilJobInitializationFinished(
                                                    () -> dispatcherGateway.requestJobStatus(jobId, timeout).get(),
                                                    () -> dispatcherGateway.requestJobResult(jobId, timeout).get(),
                                                    userCodeClassloader);
                                    return jobId;
                                })
                )
                .thenApplyAsync(
                        // 创建 JobClient, JobClient 是用户与作业交互的接口，提供：
                        //   -> getJobID(): 获取作业 ID
                        //   -> getJobStatus(): 查询作业状态
                        //   -> cancel(): 取消作业
                        //   -> getJobExecutionResult(): 获取执行结果
                        jobID -> jobClientCreator.getJobClient(actualJobId, userCodeClassloader)
                )
                .whenCompleteAsync(
                        // • 如果提交成功，通知所有 JobStatusChangedListener
                        // • 监听器可以用于：记录作业提交事件, 发送通知（如 Webhook、邮件）, 集成监控系统
                        (jobClient, throwable) -> {
                            if (throwable == null) {
                                PipelineExecutorUtils.notifyJobStatusListeners(pipeline, streamGraph, jobStatusChangedListeners);
                            } else {
                                LOG.error("Failed to submit job graph to application cluster", throwable);
                            }
                        }
                );
    }

    // 上传作业依赖资源文件， 并运行作业
    private static CompletableFuture<JobID> submitJob(
            final Configuration configuration,
            final DispatcherGateway dispatcherGateway,
            final StreamGraph streamGraph,
            final Duration rpcTimeout) {
        checkNotNull(streamGraph);

        LOG.info("Submitting Job with JobId={}.", streamGraph.getJobID());

        return dispatcherGateway
                .getBlobServerPort(rpcTimeout)       // 1. 获取 BlobServer 地址, BlobServer 是 Flink 的大对象存储服务
                .thenCombine(
                        dispatcherGateway.getBlobServerAddress(rpcTimeout),
                        (blobServerPort, blobServerAddress) ->
                                new InetSocketAddress(blobServerAddress.getHostName(), blobServerPort))
                .thenCompose(
                        // 2. 上传依赖文件到 BlobServer
                        blobServerAddress -> {
                            try {
                                // 提取 StreamGraph 中引用的所有文件（JAR、资源文件等）
                                // 通过 BlobClient 上传到 BlobServer
                                ClientUtils.extractAndUploadExecutionPlanFiles(streamGraph, () -> new BlobClient(blobServerAddress, configuration));
                                streamGraph.serializeUserDefinedInstances();     // 3. 序列化用户自定义对象
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }

                            // • 调用 Dispatcher 的 submitJob() 方法
                            // • Dispatcher 会创建 JobManager 来管理这个作业
                            return dispatcherGateway.submitJob(streamGraph, rpcTimeout);
                        })
                .thenApply(ack -> streamGraph.getJobID());
    }
}
