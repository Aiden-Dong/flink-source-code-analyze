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

package org.apache.flink.runtime.resourcemanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.blob.BlobServer;
import org.apache.flink.runtime.blob.TransientBlobKey;
import org.apache.flink.runtime.blocklist.BlocklistListener;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.io.network.partition.ClusterPartitionManager;
import org.apache.flink.runtime.jobmaster.JobMaster;
import org.apache.flink.runtime.jobmaster.JobMasterId;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.dump.MetricQueryService;
import org.apache.flink.runtime.registration.RegistrationResponse;
import org.apache.flink.runtime.rest.messages.LogInfo;
import org.apache.flink.runtime.rest.messages.ProfilingInfo;
import org.apache.flink.runtime.rest.messages.ProfilingInfo.ProfilingMode;
import org.apache.flink.runtime.rest.messages.ThreadDumpInfo;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerInfo;
import org.apache.flink.runtime.rpc.FencedRpcGateway;
import org.apache.flink.runtime.rpc.RpcTimeout;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.FileType;
import org.apache.flink.runtime.taskexecutor.SlotReport;
import org.apache.flink.runtime.taskexecutor.TaskExecutor;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TaskExecutorHeartbeatPayload;
import org.apache.flink.runtime.taskexecutor.TaskExecutorThreadInfoGateway;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;

/**
 * ResourceManagerGateway 是  {@link ResourceManager} 的 RPC 接口
 * 作用:
 * - 定义其他组件与 ResourceManager 交互的所有 RPC 方法
 * - JobMaster、TaskExecutor、Web UI 都通过这个接口与 ResourceManager 通信
 * */
public interface ResourceManagerGateway
        extends FencedRpcGateway<ResourceManagerId>, ClusterPartitionManager, BlocklistListener {


    /// /////////////    JobMaster      //////////////////

    /**
     * {@link JobMaster} 注册.
     *  调用时机:
     *   - JobMaster 启动后立即调用
     *   - JobMaster 重启后重新注册
     * @param jobMasterId JobMaster 的 fencing token
     * @param jobMasterResourceId JobMaster 的资源 ID
     * @param jobMasterAddress JobMaster 的 RPC 地址
     * @param jobId Job ID
     * @param timeout 超时时间
     */
    CompletableFuture<RegistrationResponse> registerJobMaster(JobMasterId jobMasterId, ResourceID jobMasterResourceId, String jobMasterAddress, JobID jobId, @RpcTimeout Duration timeout);


    /***
     * 作用: JobMaster 声明作业的资源需求, 这是资源管理的核心接口！
     * 调用时机:
     * - Job 启动时
     * - 资源需求变化时 (动态扩缩容)
     * - Job 完成时 (清空需求)
     *
     * 处理流程:
     * 1. 验证 JobMasterId
     * 2. 调用 SlotManager.processResourceRequirements()
     * 3. SlotManager 计算资源缺口
     * 4. 分配已有 Slot 或申请新 TaskManager
     * 5. 返回 Acknowledge
     */
    CompletableFuture<Acknowledge> declareRequiredResources(JobMasterId jobMasterId, ResourceRequirements resourceRequirements, @RpcTimeout Duration timeout);

    /**
     * 作用: JobManager 向 ResourceManager 发送心跳
     *
     * 调用时机:
     *   - 定期调用 (默认每 10 秒)
     *
     * 处理流程:
     *   1. 更新最后心跳时间
     *   2. 返回心跳响应
     *
     * 超时处理:
     *   - 如果 50 秒内没有收到心跳
     *   - ResourceManager 断开 JobMaster 连接
     *   - 清理资源需求
     *   - 释放分配的 Slot
     */
    CompletableFuture<Void> heartbeatFromJobManager(final ResourceID heartbeatOrigin);

    /**
     * 作用: 断开与 JobMaster 的连接
     */
    void disconnectJobManager(JobID jobId, JobStatus jobStatus, Exception cause);

    /// ////////////////////   TaskExecutor     ////////////////////

    /**
     * 作用: {@link TaskExecutor} 向 {@link ResourceManager} 注册
     *   TaskExecutorRegistration 包含:
     *         - ResourceID                  : TaskExecutor 的唯一标识
     *         - dataPort                    : 数据传输端口
     *         - jmxPort                     : JMX 监控端口
     *         - hardwareDescription         : 硬件描述信息
     *         - totalResourceProfile        : 总资源
     *         - defaultSlotResourceProfile  : 默认 Slot 资源
     *         - taskExecutorAddress         : RPC 地址
     *  调用时机:
     *   - TaskExecutor 启动后
     *   - 连接到 ResourceManager 后
     */
    CompletableFuture<RegistrationResponse> registerTaskExecutor(TaskExecutorRegistration taskExecutorRegistration, @RpcTimeout Duration timeout);

    /**
     * 作用 : 作用: TaskExecutor 向 ResourceManager 报告 Slot 状态
     * SlotReport 包含所有 Slot 的状态:
     * [
     *   {SlotID: slot-1, State: FREE, ResourceProfile: 1核2G},
     *   {SlotID: slot-2, State: ALLOCATED, JobID: job-123, AllocationID: alloc-1},
     *   {SlotID: slot-3, State: FREE, ResourceProfile: 2核4G}
     * ]
     * 调用时机:
     *   - TaskExecutor 注册成功后 (初始报告)
     *   - Slot 状态变化时 (分配、释放)
     *   - 定期报告 (心跳携带)
     * 处理流程:
     *   1. 验证 InstanceID
     *   2. 调用 SlotManager.reportSlotStatus()
     *   3. 更新 Slot 信息
     *   4. 触发资源需求检查
     *   5. 可能触发 Slot 分配
     */
    CompletableFuture<Acknowledge> sendSlotReport(ResourceID taskManagerResourceId, InstanceID taskManagerRegistrationId, SlotReport slotReport, @RpcTimeout Duration timeout);


    // 通知 Slot 变为空闲可用状态
    void notifySlotAvailable(InstanceID instanceId, SlotID slotID, AllocationID oldAllocationId);

    /**
     * 作用: TaskManager 向 ResourceManager 发送心跳.
     *
     * TaskExecutorHeartbeatPayload 包含:
     *    - SlotReport: 当前 Slot 状态
     *    - ClusterPartitionReport: 集群分区报告
     *
     * 调用时机:
     *    - 定期调用 (默认每 10 秒)
     *    - 由 TaskExecutor 的心跳管理器触发
     *
     * 处理流程:
     *    1. 更新最后心跳时间
     *    2. 处理 SlotReport (如果有变化)
     *    3. 处理 ClusterPartitionReport
     *    4. 返回心跳响应
     */
    CompletableFuture<Void> heartbeatFromTaskManager(final ResourceID heartbeatOrigin, final TaskExecutorHeartbeatPayload heartbeatPayload);

    //  获取已注册的TaskManager的数量
    CompletableFuture<Integer> getNumberOfRegisteredTaskManagers();

    //  作用: 获取所有 TaskManager 的信息
    CompletableFuture<Collection<TaskManagerInfo>> requestTaskManagerInfo(@RpcTimeout Duration timeout);

    //  作用: 获取指定 TaskManager 的详细信息
    CompletableFuture<TaskManagerInfoWithSlots> requestTaskManagerDetailsInfo(ResourceID taskManagerId, @RpcTimeout Duration timeout);

    /**
     * 作用: 获取集群资源概览
     *
     * ResourceOverview 包含:
     * - NumberOfTaskManagers: TaskManager 数量
     * - NumberOfSlots: 总 Slot 数量
     * - NumberOfAvailableSlots: 可用 Slot 数量
     * - TotalCpu: 总 CPU
     * - TotalMemory: 总内存
     * - AvailableCpu: 可用 CPU
     * - AvailableMemory: 可用内存
     *
     * 调用者: Web UI (概览页)
     */
    CompletableFuture<ResourceOverview> requestResourceOverview(@RpcTimeout Duration timeout);

    /**
     * 作用: 获取 TaskManager 的线程转储信息
     *
     * 用途: 调试、性能分析
     */
    CompletableFuture<ThreadDumpInfo> requestThreadDump(ResourceID taskManagerId, @RpcTimeout Duration timeout);

    // 请求 TaskManager 的日志列表
    CompletableFuture<Collection<LogInfo>> requestTaskManagerLogList(ResourceID taskManagerId, @RpcTimeout Duration timeout);

    /**
     * 请求 TaskManager 上传文件到  {@link BlobServer}
     */
    CompletableFuture<TransientBlobKey> requestTaskManagerFileUploadByType(ResourceID taskManagerId, FileType fileType, @RpcTimeout Duration timeout);

    /**
     * 作用: 对 TaskManager 进行性能分析
     *
     * ProfilingMode: CPU: CPU 性能分析, HEAP: 堆内存分析, LOCK: 锁分析
     */
    CompletableFuture<ProfilingInfo> requestProfiling(ResourceID taskManagerId, int duration, ProfilingInfo.ProfilingMode mode, @RpcTimeout Duration timeout);

    /**
     * 作用: 断开与 TaskManager 的连接
     * 调用时机:
     *   - TaskManager 心跳超时, TaskManager 主动关闭, TaskManager 崩溃, 检测到异常行为
     */
    void disconnectTaskManager(ResourceID resourceID, Exception cause);

    /**
     * 作用: 从外部资源系统注销 Flink 应用
     *
     * 处理流程 (YARN 模式):
     *   1. 调用 AMRMClient.unregisterApplicationMaster()
     *   2. YARN 回收所有 Container
     *   3. 关闭 ResourceManager
     *
     * 处理流程 (K8s 模式):
     *   1. 删除所有 TaskManager Pod
     *   2. 删除 JobManager Pod
     * @param finalStatus SUCCEEDED: 应用成功完成, FAILED: 应用失败, CANCELED: 应用被取消, UNKNOWN: 未知状态
     *
     */
    CompletableFuture<Acknowledge> deregisterApplication(final ApplicationStatus finalStatus, @Nullable final String diagnostics);


    /**
     * Requests the paths for the TaskManager's {@link MetricQueryService} to query.
     *
     * @param timeout for the asynchronous operation
     * @return Future containing the collection of resource ids and the corresponding metric query
     *     service path
     */
    CompletableFuture<Collection<Tuple2<ResourceID, String>>> requestTaskManagerMetricQueryServiceAddresses(@RpcTimeout Duration timeout);


    /**
     * Request the file upload from the given {@link TaskExecutor} to the cluster's {@link
     * BlobServer}. The corresponding {@link TransientBlobKey} is returned.
     *
     * @param taskManagerId identifying the {@link TaskExecutor} to upload the specified file
     * @param fileName name of the file to upload
     * @param fileType type of the file to upload
     * @param timeout for the asynchronous operation
     * @return Future which is completed with the {@link TransientBlobKey} after uploading the file
     *     to the {@link BlobServer}.
     */
    CompletableFuture<TransientBlobKey> requestTaskManagerFileUploadByNameAndType(ResourceID taskManagerId, String fileName, FileType fileType, @RpcTimeout Duration timeout);


    /**
     * Requests the {@link TaskExecutorGateway}.
     *
     * @param taskManagerId identifying the {@link TaskExecutor}.
     * @return Future containing the task executor gateway.
     */
    CompletableFuture<TaskExecutorThreadInfoGateway> requestTaskExecutorThreadInfoGateway(ResourceID taskManagerId, @RpcTimeout Duration timeout);

    /**
     * Request profiling list from the given {@link TaskExecutor}.
     *
     * @param taskManagerId identifying the {@link TaskExecutor} to get profiling list from
     * @param timeout for the asynchronous operation
     * @return Future which is completed with the historical profiling list
     */
    CompletableFuture<Collection<ProfilingInfo>> requestTaskManagerProfilingList(ResourceID taskManagerId, @RpcTimeout Duration timeout);

}
