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

package org.apache.flink.streaming.api.graph;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.jobgraph.JobType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobgraph.tasks.JobCheckpointingSettings;
import org.apache.flink.util.SerializedValue;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.util.List;
import java.util.Map;

/**
 * 表示通用执行计划的接口，可以由不同类型的图实现，例如 JobGraph 和 StreamGraph。
 *
 * 此接口提供访问执行计划通用属性的方法，例如作业 ID 和作业名称。
 */
@Internal
public interface ExecutionPlan extends Serializable {

    /**
     * 获取作业的唯一标识符。
     * @return 作业 ID
     */
    JobID getJobID();

    /**
     * 获取作业的名称。
     * @return 作业名称
     */
    String getName();

    /**
     * 获取作业的类型。
     * @return 作业类型（STREAMING 或 BATCH）
     */
    JobType getJobType();

    /**
     * 检查执行计划是否是动态的。
     * @return 如果执行计划是动态的则返回 true；否则返回 false
     */
    boolean isDynamic();

    /**
     * 获取作业的 Checkpoint 设置。
     * @return Checkpoint 设置
     */
    JobCheckpointingSettings getCheckpointingSettings();

    /**
     * 检查执行计划是否为空。
     * @return 如果计划为空则返回 true；否则返回 false
     */
    boolean isEmpty();

    /**
     * 获取初始客户端心跳超时时间。
     * @return 超时时长（毫秒）
     */
    long getInitialClientHeartbeatTimeout();

    /**
     * 检查是否指定了部分资源配置。
     * @return 如果设置了部分资源配置则返回 true；否则返回 false
     */
    boolean isPartialResourceConfigured();

    /**
     * 获取作业的最大并行度级别。
     * @return 最大并行度
     */
    int getMaximumParallelism();

    /**
     * 获取作业配置。
     * @return 作业配置对象
     */
    Configuration getJobConfiguration();

    /**
     * 获取作业所需的用户定义 JAR 文件。
     * @return 用户 JAR 文件路径列表
     */
    List<Path> getUserJars();

    /**
     * 获取与 JAR 文件对应的用户定义 Blob 键。
     * @return 用户 JAR 的永久 Blob 键列表
     */
    List<PermanentBlobKey> getUserJarBlobKeys();

    /**
     * 获取作业所需的类路径。
     * @return 类路径 URL 列表
     */
    List<URL> getClasspaths();

    /**
     * 获取与作业关联的用户工件（artifacts）。
     * @return 用户工件的映射表
     */
    Map<String, DistributedCache.DistributedCacheEntry> getUserArtifacts();

    /**
     * 添加与用户 JAR 对应的 Blob 键。
     * @param permanentBlobKey 要添加的 Blob 键
     */
    void addUserJarBlobKey(PermanentBlobKey permanentBlobKey);

    /**
     * 为指定的用户工件设置 Blob 键。
     *
     * @param artifactName 用户工件的名称
     * @param blobKey 与用户工件对应的 Blob 键
     * @throws IOException 如果操作期间发生错误
     */
    void setUserArtifactBlobKey(String artifactName, PermanentBlobKey blobKey) throws IOException;

    /** 将用户工件条目写入作业配置*/
    void writeUserArtifactEntriesToConfiguration();

    /**
     * 获取从 Savepoint 恢复的设置。
     * @return Savepoint 恢复设置
     */
    SavepointRestoreSettings getSavepointRestoreSettings();

    /**
     * 设置从 Savepoint 恢复的设置。
     * @param savepointRestoreSettings Savepoint 恢复的设置
     */
    void setSavepointRestoreSettings(SavepointRestoreSettings savepointRestoreSettings);

    /**
     * 检查是否启用了 Checkpoint。
     * @return 如果启用了 Checkpoint 则返回 true
     */
    default boolean isCheckpointingEnabled() {
        JobCheckpointingSettings checkpointingSettings = getCheckpointingSettings();
        if (checkpointingSettings == null) {
            return false;
        }

        return checkpointingSettings
                .getCheckpointCoordinatorConfiguration()
                .isCheckpointingEnabled();
    }

    /**
     * 获取序列化的执行配置。
     * @return 序列化的执行配置对象
     */
    SerializedValue<ExecutionConfig> getSerializedExecutionConfig();
}
