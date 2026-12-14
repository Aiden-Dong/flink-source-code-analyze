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

package org.apache.flink.runtime.io.network.partition;

/**
 * **********************************************
 * 定义上游 Task 产生的数据分区的行为特征，决定：
 *   1. 下游何时可以开始消费（流水线 vs 阻塞）
 *   2. 数据能否被重复消费（容错恢复）
 *   3. 分区何时释放（谁来管理生命周期）
 *   4. buffer 是否有上限（背压控制）
 *
 *   ----------------------------------------------------------------------------------------
 *   |         类型           | 下游启动时机 | 可重复消费 | buffer限制 | 释放方  |      典型场景   |
 *   |-----------------------|------------|-----------|-----------|--------|----------------|
 *   |       BLOCKING        |  上游全完成  |     ✓     |     无    | 调度器  |   批处理标准     |
 *   | BLOCKING_PERSISTENT   |  上游全完成  |     ✓     |     无    | 调度器  |   跨Job共享数据   |
 *   |       PIPELINED       |  上游开始    |     ✗     |     无    | 上游   |      无界流      |
 *   |   PIPELINED_BOUNDED   |  上游开始    |     ✗     |     有    |  上游  |    流处理默认     |
 *   | PIPELINED_APPROXIMATE |  上游开始    |     ✗     |     有    |  上游  |  近似本地恢复     |
 *   |      HYBRID_FULL      |  上游开始    |     ✓     |     无    | 调度器  | 流批一体（可重跑） |
 *   |   HYBRID_SELECTIVE    |  上游开始    |     ✗     |     无    | 调度器  | 流批一体（省内存） |
 *   -----------------------------------------------------------------------------------------
 ************************************************/
public enum ResultPartitionType {

    /**
     * 批处理的标准模式
     * • 上游算子全部跑完，数据落盘，下游再启动
     * • 可重复消费支持 failover 重跑
     * • 调度器在确认不再需要时才释放
     */
    BLOCKING(true, false, false, ConsumingConstraint.BLOCKING, ReleaseBy.SCHEDULER),

    /**
     * 跨 Job 共享的中间结果（Cluster Dataset）
     * • 数据在 Job 结束后仍然保留
     * • 需要显式 API 调用才能删除
     */
    BLOCKING_PERSISTENT(true, false, true, ConsumingConstraint.BLOCKING, ReleaseBy.SCHEDULER),

    /**
     * 流处理，无界流
     * • 数据边产生边消费，延迟最低
     * • buffer 无上限（可能积压大量数据）
     * • 消费完立即释放，内存友好
     */
    PIPELINED(false, false, false, ConsumingConstraint.MUST_BE_PIPELINED, ReleaseBy.UPSTREAM),

    /**
     * 流处理的默认选择（最常用）
     * • 与 PIPELINED 相比，增加了 buffer 上限
     * • 防止 checkpoint barrier 被大量数据延迟
     * • 通过背压机制控制上游生产速度
     */
    PIPELINED_BOUNDED(false, true, false, ConsumingConstraint.MUST_BE_PIPELINED, ReleaseBy.UPSTREAM),

    /**
     * Approximate Local-Recovery（近似本地恢复）
     * • 下游 Task 失败后可以重连，继续消费剩余数据
     * • 不需要从头重跑，只恢复失败的部分
     */
    PIPELINED_APPROXIMATE(false, true, false, ConsumingConstraint.CAN_BE_PIPELINED, ReleaseBy.UPSTREAM),

    /**
     * 流批一体的混合模式（FLIP-235）
     * • 上游开始生产后下游就可以消费（不用等全部完成）
     * • 同时支持重复消费（failover 不需要重跑上游）
     * • 兼顾流处理的低延迟和批处理的容错性
     */
    HYBRID_FULL(true, false, false, ConsumingConstraint.CAN_BE_PIPELINED, ReleaseBy.SCHEDULER),

    /**
     * 混合模式，但内存更节省
     * • 与 HYBRID_FULL 相比，不保留已消费数据
     * • 内存占用更小，但 failover 时需要重跑上游
     */
    HYBRID_SELECTIVE(false, false, false, ConsumingConstraint.CAN_BE_PIPELINED, ReleaseBy.SCHEDULER);

    // 能否被重复消费（容错重跑）
    private final boolean isReconsumable;

    // buffer 是否有上限（背压）
    private final boolean isBounded;

    // 是否持久化（不随 Job 结束释放）
    private final boolean isPersistent;

    // 下游何时可以消费
    private final ConsumingConstraint consumingConstraint;

    // 谁负责释放
    private final ReleaseBy releaseBy;

    /** ConsumingConstraint indicates when can the downstream consume the upstream. */
    private enum ConsumingConstraint {
        /** Upstream must be finished before downstream consume. */
        BLOCKING,
        /** Downstream can consume while upstream is running. */
        CAN_BE_PIPELINED,
        /** Downstream must consume while upstream is running. */
        MUST_BE_PIPELINED
    }

    /**
     * ReleaseBy indicates who is responsible for releasing the result partition.
     *
     * <p>Attention: This may only be a short-term solution to deal with the partition release
     * logic. We can discuss the issue of unifying the partition release logic in FLINK-27948. Once
     * the ticket is resolved, we can remove the enumeration here.
     */
    private enum ReleaseBy {
        UPSTREAM,
        SCHEDULER
    }

    /** Specifies the behaviour of an intermediate result partition at runtime. */
    ResultPartitionType(
            boolean isReconsumable,
            boolean isBounded,
            boolean isPersistent,
            ConsumingConstraint consumingConstraint,
            ReleaseBy releaseBy) {
        this.isReconsumable = isReconsumable;
        this.isBounded = isBounded;
        this.isPersistent = isPersistent;
        this.consumingConstraint = consumingConstraint;
        this.releaseBy = releaseBy;
    }

    /** return if this partition's upstream and downstream must be scheduled in the same time. */
    public boolean mustBePipelinedConsumed() {
        return consumingConstraint == ConsumingConstraint.MUST_BE_PIPELINED;
    }

    /** return if this partition's upstream and downstream support scheduling in the same time. */
    public boolean canBePipelinedConsumed() {
        return consumingConstraint == ConsumingConstraint.CAN_BE_PIPELINED
                || consumingConstraint == ConsumingConstraint.MUST_BE_PIPELINED;
    }

    public boolean isReleaseByScheduler() {
        return releaseBy == ReleaseBy.SCHEDULER;
    }

    public boolean isReleaseByUpstream() {
        return releaseBy == ReleaseBy.UPSTREAM;
    }

    /**
     * {@link #isBlockingOrBlockingPersistentResultPartition()} is used to judge whether it is the
     * specified {@link #BLOCKING} or {@link #BLOCKING_PERSISTENT} resultPartitionType.
     *
     * <p>this method suitable for judgment conditions related to the specific implementation of
     * {@link ResultPartitionType}.
     *
     * <p>this method not related to data consumption and partition release. As for the logic
     * related to partition release, use {@link #isReleaseByScheduler()} instead, and as consume
     * type, use {@link #mustBePipelinedConsumed()} or {@link #canBePipelinedConsumed()} instead.
     */
    public boolean isBlockingOrBlockingPersistentResultPartition() {
        return this == BLOCKING || this == BLOCKING_PERSISTENT;
    }

    /**
     * {@link #isHybridResultPartition()} is used to judge whether it is the specified {@link
     * #HYBRID_FULL} or {@link #HYBRID_SELECTIVE} resultPartitionType.
     *
     * <p>this method suitable for judgment conditions related to the specific implementation of
     * {@link ResultPartitionType}.
     *
     * <p>this method not related to data consumption and partition release. As for the logic
     * related to partition release, use {@link #isReleaseByScheduler()} instead, and as consume
     * type, use {@link #mustBePipelinedConsumed()} or {@link #canBePipelinedConsumed()} instead.
     */
    public boolean isHybridResultPartition() {
        return this == HYBRID_FULL || this == HYBRID_SELECTIVE;
    }

    /**
     * {@link #isPipelinedOrPipelinedBoundedResultPartition()} is used to judge whether it is the
     * specified {@link #PIPELINED} or {@link #PIPELINED_BOUNDED} resultPartitionType.
     *
     * <p>This method suitable for judgment conditions related to the specific implementation of
     * {@link ResultPartitionType}.
     *
     * <p>This method not related to data consumption and partition release. As for the logic
     * related to partition release, use {@link #isReleaseByScheduler()} instead, and as consume
     * type, use {@link #mustBePipelinedConsumed()} or {@link #canBePipelinedConsumed()} instead.
     */
    public boolean isPipelinedOrPipelinedBoundedResultPartition() {
        return this == PIPELINED || this == PIPELINED_BOUNDED;
    }

    /**
     * Whether this partition uses a limited number of (network) buffers or not.
     *
     * @return <tt>true</tt> if the number of buffers should be bound to some limit
     */
    public boolean isBounded() {
        return isBounded;
    }

    public boolean isPersistent() {
        return isPersistent;
    }

    public boolean supportCompression() {
        return isBlockingOrBlockingPersistentResultPartition()
                || this == HYBRID_FULL
                || this == HYBRID_SELECTIVE;
    }

    public boolean isReconsumable() {
        return isReconsumable;
    }
}
