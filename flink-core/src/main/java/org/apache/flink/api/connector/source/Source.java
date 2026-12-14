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
import org.apache.flink.api.common.watermark.WatermarkDeclaration;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.util.Collections;
import java.util.Set;

/**
 * The interface for Source. It acts like a factory class that helps construct the {@link
 * SplitEnumerator} and {@link SourceReader} and corresponding serializers.
 *
 * <h1>Source 的核心设计思路 </h1>
 *
 *   JobManager (1个)                  TaskManager (多个并行实例)
 * ┌─────────────────────┐             ┌──────────────────────┐
 * │  SplitEnumerator    │             │   SourceReader #1    │
 * │  ┌───────────────┐  │             │   ┌──────────────┐   │
 * │  │ Split Queue   │  │◄──请求分片── │   │ Split Queue  │   │
 * │  │ [S1,S2,S3,S4] │  │             │   │ [S1]         │   │
 * │  └───────────────┘  │──分配S1───►  │   └──────────────┘   │
 * │                     │             │   读取数据并输出       │
 * └─────────────────────┘             └──────────────────────┘
 *                                    ┌──────────────────────┐
 *                                    │   SourceReader #2    │
 *                                    │   ┌──────────────┐   │
 *                                    │   │ Split Queue  │   │
 *                                    │   │ [S2]         │   │
 *                                    │   └──────────────┘   │
 *                                    └──────────────────────┘
 *
 * <p>Source 采用了职责分离的设计模式，将数据源的功能拆分成两个独立组件：</p>
 *
 * <h2>SplitEnumerator（分片枚举器）</h2>
 *  - 运行位置 : JobManager
 *  - 职责 : 集中式的分片发现和分配
 *  - 核心方法 :
 *    - start() - 启动时发现所有数据分片
 *    - handleSplitRequest() - 响应 Reader 的分片请求
 *    - addSplitsBack() - 处理失败的分片重新分配
 *    - snapshotState() - checkpoint 时保存分片分配状态
 *
 * <h2>SourceReader（数据读取器）</h2>
 *  - 运行位置 : TaskManager（每个并行度一个实例）
 *  - 职责 : 分布式的数据读取
 *  - 核心方法 :
 *    - start() - 启动后向 Enumerator 请求分片
 *    - pollNext() - 从分配的分片中读取数据
 *    - addSplits() - 接收 Enumerator 分配的分片
 *    - snapshotState() - checkpoint 时保存当前读取位置
 *
 * @param <T> The type of records produced by the source.
 * @param <SplitT> The type of splits handled by the source.
 * @param <EnumChkT> The type of the enumerator checkpoints.
 */
@Public
public interface Source<T, SplitT extends SourceSplit, EnumChkT>
        extends SourceReaderFactory<T, SplitT> {

    /**
     * 声明数据源的边界性
     *   • 返回 Boundedness.BOUNDED - 有界数据源（批处理），数据有明确的结束点
     *   • 返回 Boundedness.CONTINUOUS_UNBOUNDED - 无界数据源（流处理），数据持续不断
     * 用途: Flink 根据此判断使用批处理还是流处理模式
     */
    Boundedness getBoundedness();

    /**
     * 作用： 创建全新的分片枚举器（首次启动作业时调用）
     * • 职责： 发现数据分片（如 Kafka 分区、文件列表）并分配给 SourceReader
     * • 参数： enumContext 提供与 JobManager 通信的上下文
     * • 返回： 新的 SplitEnumerator 实例
     * • 运行位置：  JobManager 端
     */
    SplitEnumerator<SplitT, EnumChkT> createEnumerator(SplitEnumeratorContext<SplitT> enumContext) throws Exception;

    /**
     * 从检查点恢复枚举器（故障恢复或从保存点重启时调用）
     * • 职责 ：  恢复之前的分片分配状态，确保不丢失、不重复
     * • 参数 ：
     *   • enumContext - 上下文对象
     *   • checkpoint - 之前保存的检查点数据
     * • 返回： 恢复后的 SplitEnumerator 实例
     * • 用途： 实现精确一次（exactly-once）语义
     */
    SplitEnumerator<SplitT, EnumChkT> restoreEnumerator(
            SplitEnumeratorContext<SplitT> enumContext, EnumChkT checkpoint) throws Exception;

    // ------------------------------------------------------------------------
    //  serializers for the metadata
    // ------------------------------------------------------------------------

    /**
     * 作用： 提供分片的序列化器
     • 使用场景:
     •    - 枚举器向读取器发送分片时（跨网络传输）
     •    - 读取器做检查点时保存当前分片状态
     • 返回: 支持版本化的序列化器，便于升级兼容
     • 示例: 将 KafkaPartitionSplit 对象序列化为字节数组
     */
    SimpleVersionedSerializer<SplitT> getSplitSerializer();

    /**
     * 作用： 提供枚举器检查点的序列化器
     * • 使用场景： 序列化 SplitEnumerator.snapshotState() 返回的检查点对象
     * • 返回：    支持版本化的序列化器
     * • 用途：    将枚举器状态持久化到状态后端（如 HDFS、S3）
     */
    SimpleVersionedSerializer<EnumChkT> getEnumeratorCheckpointSerializer();

    /**
     * 作用： 显式声明数据源使用的水印
     * • 职责： 在使用水印前必须先声明（用于事件时间处理）
     * • 返回： 水印声明的集合，默认为空集
     * • 用途： 支持多水印、自定义水印策略
     * • 可选： 如果不需要水印（如处理时间），使用默认实现即可
     */
    default Set<? extends WatermarkDeclaration> declareWatermarks() {
        return Collections.emptySet();
    }
}
