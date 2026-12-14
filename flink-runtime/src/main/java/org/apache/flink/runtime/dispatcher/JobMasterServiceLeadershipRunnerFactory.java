/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.dispatcher;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.SchedulerExecutionMode;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.runtime.execution.librarycache.LibraryCacheManager;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.highavailability.JobResultStore;
import org.apache.flink.runtime.jobmaster.DefaultSlotPoolServiceSchedulerFactory;
import org.apache.flink.runtime.jobmaster.JobManagerRunner;
import org.apache.flink.runtime.jobmaster.JobManagerSharedServices;
import org.apache.flink.runtime.jobmaster.JobMasterConfiguration;
import org.apache.flink.runtime.jobmaster.JobMasterServiceLeadershipRunner;
import org.apache.flink.runtime.jobmaster.SlotPoolServiceSchedulerFactory;
import org.apache.flink.runtime.jobmaster.factories.DefaultJobMasterServiceFactory;
import org.apache.flink.runtime.jobmaster.factories.DefaultJobMasterServiceProcessFactory;
import org.apache.flink.runtime.jobmaster.factories.JobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.leaderelection.LeaderElection;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.Preconditions;

import java.util.Collection;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Factory which creates a {@link JobMasterServiceLeadershipRunner}. */
public enum JobMasterServiceLeadershipRunnerFactory implements JobManagerRunnerFactory {
    INSTANCE;

    @Override
    public JobManagerRunner createJobManagerRunner(
            ExecutionPlan executionPlan,
            Configuration configuration,
            RpcService rpcService,
            HighAvailabilityServices highAvailabilityServices,
            HeartbeatServices heartbeatServices,
            JobManagerSharedServices jobManagerServices,
            JobManagerJobMetricGroupFactory jobManagerJobMetricGroupFactory,
            FatalErrorHandler fatalErrorHandler,
            Collection<FailureEnricher> failureEnrichers,
            long initializationTimestamp)
            throws Exception {

        checkArgument(!executionPlan.isEmpty(), "The given job is empty");

        // 从全局配置中提取 JobMaster 专用配置, 创建 JobMasterConfiguration
        final JobMasterConfiguration jobMasterConfiguration = JobMasterConfiguration.fromConfiguration(configuration);

        // 获取作业结果存储服务（HA 组件）
        final JobResultStore jobResultStore = highAvailabilityServices.getJobResultStore();

        // 为该作业创建专用的 Leader 选举服务
        final LeaderElection jobManagerLeaderElection = highAvailabilityServices.getJobManagerLeaderElection(executionPlan.getJobID());

        // 创建 Slot 池和调度器的工厂
        final SlotPoolServiceSchedulerFactory slotPoolServiceSchedulerFactory = DefaultSlotPoolServiceSchedulerFactory.fromConfiguration(
                        configuration, executionPlan.getJobType(), executionPlan.isDynamic());

        if (jobMasterConfiguration.getConfiguration().get(JobManagerOptions.SCHEDULER_MODE) == SchedulerExecutionMode.REACTIVE) {
            Preconditions.checkState(slotPoolServiceSchedulerFactory.getSchedulerType() == JobManagerOptions.SchedulerType.Adaptive,
                    "Adaptive Scheduler is required for reactive mode");
        }

        // 为作业注册类加载器租约，管理用户 JAR 的生命周期
        final LibraryCacheManager.ClassLoaderLease classLoaderLease = jobManagerServices.getLibraryCacheManager().registerClassLoaderLease(executionPlan.getJobID());

        // 解析用户代码类加载器
        final ClassLoader userCodeClassLoader =
                classLoaderLease.getOrResolveClassLoader(executionPlan.getUserJarBlobKeys(), executionPlan.getClasspaths()).asClassLoader();

        // 使用用户类加载器反序列化 StreamGraph 中的用户对象: 用户定义函数, 自定义分区器, 自定义序列化器, 输出格式
        // • 客户端提交时，用户对象被序列化到 StreamGraph
        // • JobMaster 需要用户类加载器才能反序列化这些对象
        // • 反序列化后才能创建 ExecutionGraph
        if (executionPlan instanceof StreamGraph) {
            ((StreamGraph) executionPlan).deserializeUserDefinedInstances(userCodeClassLoader, jobManagerServices.getFutureExecutor());
        }

        // 创建 JobMaster 服务工厂 • 不直接创建 JobMaster, 提供工厂方法，延迟创建, 支持 Leader 选举后再创建
        final DefaultJobMasterServiceFactory jobMasterServiceFactory =
                new DefaultJobMasterServiceFactory(
                        MdcUtils.scopeToJob(executionPlan.getJobID(), jobManagerServices.getIoExecutor()),
                        rpcService,
                        jobMasterConfiguration,
                        executionPlan,
                        highAvailabilityServices,
                        slotPoolServiceSchedulerFactory,
                        jobManagerServices,
                        heartbeatServices,
                        jobManagerJobMetricGroupFactory,
                        fatalErrorHandler,
                        userCodeClassLoader,
                        failureEnrichers,
                        initializationTimestamp);

        // 创建 JobMaster 服务进程工厂, 封装 JobMaster 的创建和生命周期
        final DefaultJobMasterServiceProcessFactory jobMasterServiceProcessFactory =
                new DefaultJobMasterServiceProcessFactory(executionPlan.getJobID(), executionPlan.getName(), executionPlan.getJobType(),
                        executionPlan.getCheckpointingSettings(), initializationTimestamp, jobMasterServiceFactory);

        return new JobMasterServiceLeadershipRunner(jobMasterServiceProcessFactory,
                jobManagerLeaderElection, jobResultStore, classLoaderLease, fatalErrorHandler);
    }
}
