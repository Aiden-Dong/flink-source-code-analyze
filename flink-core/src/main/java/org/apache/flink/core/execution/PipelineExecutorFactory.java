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

package org.apache.flink.core.execution;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;

/**
 *
 * 负责执行 Pipeline（即用户作业）的实体;
 * 作业提交的抽象层，根据不同的部署模式将作业提交到不同的执行环境
 *
 * 具体实现 :
 *    -> {@link org.apache.flink.client.deployment.executors.LocalExecutorFactory}
 *      配置: execution.target: local
 *
 *      作用：
 *          • 在本地 JVM 中启动 MiniCluster
 *          • 用于开发和单元测试
 *          • 不需要外部集群
 *
 *      使用场景：
 *           {@code
 *              StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();  // IDE 中直接运行
 *              env.execute();  // 自动使用 LocalExecutor
 *          }
 *
 *      特点：
 *          • 单 JVM 进程
 *          • 所有组件（JobManager、TaskManager）在同一进程
 *          • 适合调试和快速验证
 *
 *    -> {@link org.apache.flink.client.deployment.executors.RemoteExecutorFactory}
 *      配置:
 *          execution.target: remote
 *          rest.address: <jobmanager-host>
 *          rest.port: 8081
 *      作用：
 *          • 连接到已运行的 Standalone 集群
 *          • 通过 REST API 提交作业
 *          • 用于生产环境
 *      场景 :
 *          {@code
 *              # 先启动 Standalone 集群
 *              ./bin/start-cluster.sh
 *
 *              # 提交作业
 *              ./bin/flink run -t remote -Djobmanager.rpc.address=localhost my-job.jar
 *          }
 *      特点：
 *          • 连接到独立的 Flink 集群
 *          • 支持多个作业共享集群资源
 *          • 通过 REST API 通信
 *    -> {@link org.apache.flink.client.deployment.application.executors.EmbeddedExecutorFactory}
 *    配置: execution.target: embedded
 *
 *    作用：
 *      • Application 模式专用
 *      • 直接调用 DispatcherGateway，不通过 REST API
 *      • 用户代码在 JobManager 中运行
 *
 *    使用场景 :
 *      {@code
 *          ./bin/standalone-job.sh start --job-classname com.example.MyJob
 *      }
 *
 *     特点：
 *          • 用户 main() 方法在集群中执行
 *          • 每个应用独立的 JobManager
 *          • 资源隔离性好
 *
 *    -> {@link org.apache.flink.client.deployment.application.executors.WebSubmissionExecutorFactory}
 *    配置: execution.target: embedded
 *
 *    作用：
 *      • 通过 Web UI 提交作业时使用
 *      • 与 EmbeddedExecutor 共享相同的名称
 *      • 内部实现略有不同
 *
 *    使用场景：
 *      • 用户通过 Flink Web UI 上传 JAR 并提交作业
 *
 * 特点：
 * • Web UI 专用
 * • 处理文件上传和作业提交
 * • 用户体验友好
 *    -> {@link org.apache.flink.yarn.executors.YarnSessionClusterExecutorFactory}
 *    NAME: "yarn-session"
 *       配置: execution.target: yarn-session
 *
 *      作用：
 *          • 连接到已启动的 YARN Session 集群
 *          • 多个作业共享 YARN 资源
 *          • 适合交互式作业
 *
 *      使用场景：
 *          {@code
 *              # 1. 启动 YARN Session
 *              ./bin/yarn-session.sh -nm my-session -jm 1024 -tm 2048
 *              # 2. 提交作业到 Session
 *               ./bin/flink run -t yarn-session -Dyarn.application.id=application_xxx my-job.jar
 *          }
 *      特点：
 *          • 预先分配 YARN 资源
 *          • 多作业共享集群
 *          • 快速作业提交（无需启动新容器）
 *    -> {@link org.apache.flink.kubernetes.executors.KubernetesSessionClusterExecutorFactory}
 *      配置: execution.target: kubernetes-session
 *
 *      作用：
 *          • 连接到已启动的 Kubernetes Session 集群
 *          • 多个作业共享 K8s 资源
 *          • 云原生部署
 *
 *      使用场景：
 *          {@code
 *              # 1. 启动 K8s Session
 *              ./bin/kubernetes-session.sh -Dkubernetes.cluster-id=my-cluster -Dkubernetes.container.image=flink:latest
 *              # 2. 提交作业到 Session
 *               ./bin/flink run -t kubernetes-session -Dkubernetes.cluster-id=my-cluster my-job.jar
 *            }
 *
 *      特点：
 *          • 运行在 Kubernetes 上
 *          • 支持动态资源分配
 *          • 容器化部署
 *
 *      配置示例：
 *          execution.target: kubernetes-session
 *          kubernetes.cluster-id: my-flink-cluster
 *          kubernetes.namespace: default
 */
@Internal
public interface PipelineExecutorFactory {

    /** Returns the name of the executor that this factory creates. */
    String getName();

    /**
     * Returns {@code true} if this factory is compatible with the options in the provided
     * configuration, {@code false} otherwise.
     */
    boolean isCompatibleWith(final Configuration configuration);

    /**
     * Instantiates an {@link PipelineExecutor} compatible with the provided configuration.
     *
     * @return the executor instance.
     */
    PipelineExecutor getExecutor(final Configuration configuration);
}
