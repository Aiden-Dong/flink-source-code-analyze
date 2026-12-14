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

package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.checkpoint.SnapshotType;
import org.apache.flink.runtime.execution.CancelTaskException;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.io.network.api.StopMode;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.streaming.api.checkpoint.ExternallyInducedSource;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxDefaultAction;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FatalExitExceptionHandler;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 用于执行 {@link StreamSource} 的 {@link StreamTask}。
 *
 * 关键约定：checkpointing和元素发射不能同时发生，必须串行执行
 * 通过SourceFunction在同一个synchronized(lock)块中修改状态和发射元素来实现
 *
 * <p>一个重要的方面是 checkpoint 和元素发射不能同时发生。执行必须是串行的。
 * 这是通过与 {@link SourceFunction} 的约定来实现的：它只能在使用锁对象加锁的同步块中修改其状态或发射元素。
 * 此外，状态修改和元素发射必须发生在受同步块保护的同一代码块中。
 *
 * @param <OUT> 此数据源的输出元素类型。
 * @param <SRC> 流数据源算子的源函数类型
 * @param <OP> 流数据源算子的类型
 * @deprecated 此类基于 {@link SourceFunction} API，该 API 即将被移除。
 *     请改用新的 {@link org.apache.flink.api.connector.source.Source} API。
 */
@Deprecated
@Internal
public class SourceStreamTask<OUT, SRC extends SourceFunction<OUT>, OP extends StreamSource<OUT, SRC>>
        extends StreamTask<OUT, OP> {

    // 独立线程，用于执行source的run()方法（阻塞式循环）
    private final LegacySourceFunctionThread sourceThread;

    // 同步锁，用于协调checkpoint和数据发射
    private final Object lock;

    // 标识是否由source自己触发checkpoint（如Kafka Consumer）
    // 而不是由JobManager的CheckpointCoordinator触发
    private volatile boolean externallyInducedCheckpoints;

    // 标识source是否已停止
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    private enum FinishingReason {
        END_OF_DATA(StopMode.DRAIN),                       // 正常结束：drain模式（发送MAX_WATERMARK，等待下游处理完）
        STOP_WITH_SAVEPOINT_DRAIN(StopMode.DRAIN),         // drain：先排空数据再做savepoint
        STOP_WITH_SAVEPOINT_NO_DRAIN(StopMode.NO_DRAIN);   // 直接做savepoint，不等待下游

        private final StopMode stopMode;

        FinishingReason(StopMode stopMode) {
            this.stopMode = stopMode;
        }

        StopMode toStopMode() {
            return this.stopMode;
        }
    }

    /**
     * Indicates whether this Task was purposefully finished, in this case we want to ignore
     * exceptions thrown after finishing, to ensure shutdown works smoothly.
     *
     * <p>Moreover we differentiate drain and no drain cases to see if we need to call finish() on
     * the operators.
     */
    private volatile FinishingReason finishingReason = FinishingReason.END_OF_DATA;

    public SourceStreamTask(Environment env) throws Exception {
        this(env, new Object());
    }

    private SourceStreamTask(Environment env, Object lock) throws Exception {
        super(env,
                null,
                FatalExitExceptionHandler.INSTANCE,
                StreamTaskActionExecutor.synchronizedExecutor(lock)); // 所有mailbox中的动作都会获取lock锁, 确保checkpoint与source的数据发射互斥

        this.lock = Preconditions.checkNotNull(lock);

        this.sourceThread = new LegacySourceFunctionThread();

        // 禁用busy time指标（source在独立线程中运行，不适用）
        getEnvironment().getMetricGroup().getIOMetricGroup().setEnableBusyTime(false);
    }

    @Override
    protected void init() {
        // 检查source是否自己触发checkpoint
        SourceFunction<?> source = mainOperator.getUserFunction();


        if (source instanceof ExternallyInducedSource) {

            // ExternallyInducedSource：source自己决定checkpoint时机
            // 例如Kafka Consumer在消费到特定offset时触发checkpoint
            externallyInducedCheckpoints = true;

            ExternallyInducedSource.CheckpointTrigger triggerHook =
                    new ExternallyInducedSource.CheckpointTrigger() {

                        @Override
                        public void triggerCheckpoint(long checkpointId) throws FlinkException {
                            // source调用此方法主动触发checkpoint
                            // 构造CheckpointOptions（从job配置读取）
                            Configuration jobConf = getJobConfiguration();

                            final CheckpointOptions checkpointOptions = CheckpointOptions.forConfig(CheckpointType.CHECKPOINT,
                                            CheckpointStorageLocationReference.getDefault(),
                                            CheckpointingOptions.getCheckpointingMode(jobConf) == CheckpointingMode.EXACTLY_ONCE,
                                            CheckpointingOptions.isUnalignedCheckpointEnabled(jobConf),
                                            jobConf.get(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT).toMillis());

                            final long timestamp = System.currentTimeMillis();
                            final CheckpointMetaData checkpointMetaData = new CheckpointMetaData(checkpointId, timestamp, timestamp);

                            try {
                                // 调用 checkpoint 并同步等待checkpoint完成
                                SourceStreamTask.super.triggerCheckpointAsync(checkpointMetaData, checkpointOptions).get();
                            } catch (RuntimeException e) {
                                throw e;
                            } catch (Exception e) {
                                throw new FlinkException(e.getMessage(), e);
                            }
                        }
                    };

            // 将trigger hook注入source，source可以调用它触发checkpoint
            ((ExternallyInducedSource<?, ?>) source).setCheckpointTrigger(triggerHook);
        }

        // 注册checkpoint延迟指标
        getEnvironment()
                .getMetricGroup()
                .getIOMetricGroup()
                .gauge(MetricNames.CHECKPOINT_START_DELAY_TIME, this::getAsyncCheckpointStartDelayNanos);


        // 禁用overdraft buffers（source不受反压影响）
        recordWriter.setMaxOverdraftBuffersPerGate(0);
    }

    @Override
    protected void advanceToEndOfEventTime() throws Exception {
        operatorChain.getMainOperatorOutput().emitWatermark(Watermark.MAX_WATERMARK);
    }

    @Override
    protected void cleanUpInternal() {
        // does not hold any resources, so no cleanup needed
    }

    // 核心：processInput - 启动source线程
    @Override
    protected void processInput(MailboxDefaultAction.Controller controller) throws Exception {

        // 立即暂停默认动作（processInput不会被再次调用）
        // 因为source在独立线程中运行，不需要mailbox循环驱动
        controller.suspendDefaultAction();

        // 启动独立线程，在其中调用 mainOperator.run(lock, operatorChain)
        sourceThread.setTaskDescription(getName());
        sourceThread.start();

        sourceThread.getCompletionFuture()       // 等待线程执行完成收尾
                .whenComplete(
                        (Void ignore, Throwable sourceThreadThrowable) -> {
                            if (sourceThreadThrowable != null) {
                                mailboxProcessor.reportThrowable(sourceThreadThrowable);
                            } else {
                                notifyEndOfData();
                                mailboxProcessor.suspend();
                            }
                        }
                );
    }

    @Override
    protected void cancelTask() {
        if (stopped.compareAndSet(false, true)) {
            cancelOperator();
        }
    }

    private void cancelOperator() {
        try {
            if (mainOperator != null) {
                mainOperator.cancel();
            }
        } finally {
            if (sourceThread.isAlive()) {
                interruptSourceThread();
            } else if (!sourceThread.getCompletionFuture().isDone()) {
                // sourceThread not alive and completion future not done means source thread
                // didn't start and we need to manually complete the future
                sourceThread.getCompletionFuture().complete(null);
            }
        }
    }

    @Override
    public void maybeInterruptOnCancel(
            Thread toInterrupt, @Nullable String taskName, @Nullable Long timeout) {
        super.maybeInterruptOnCancel(toInterrupt, taskName, timeout);
        interruptSourceThread();
    }

    private void interruptSourceThread() {
        // Nothing need to do if the source is finished on restore
        if (operatorChain != null && operatorChain.isTaskDeployedAsFinished()) {
            return;
        }

        if (sourceThread.isAlive()) {
            sourceThread.interrupt();
        }
    }

    @Override
    protected CompletableFuture<Void> getCompletionFuture() {
        return sourceThread.getCompletionFuture();
    }

    // ------------------------------------------------------------------------
    //  Checkpointing
    // ------------------------------------------------------------------------

    @Override
    public CompletableFuture<Boolean> triggerCheckpointAsync(
            CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) {
        if (!externallyInducedCheckpoints) {
            if (isSynchronousSavepoint(checkpointOptions.getCheckpointType())) {
                return triggerStopWithSavepointAsync(checkpointMetaData, checkpointOptions);
            } else {
                return super.triggerCheckpointAsync(checkpointMetaData, checkpointOptions);
            }
        } else if (checkpointOptions.getCheckpointType().equals(CheckpointType.FULL_CHECKPOINT)) {
            // see FLINK-25256
            throw new IllegalStateException(
                    "Using externally induced sources, we can not enforce taking a full checkpoint."
                            + "If you are restoring from a snapshot in NO_CLAIM mode, please use"
                            + " CLAIM mode.");
        } else {
            // we do not trigger checkpoints here, we simply state whether we can trigger them
            synchronized (lock) {
                return CompletableFuture.completedFuture(isRunning());
            }
        }
    }

    private boolean isSynchronousSavepoint(SnapshotType snapshotType) {
        return snapshotType.isSavepoint() && ((SavepointType) snapshotType).isSynchronous();
    }

    private CompletableFuture<Boolean> triggerStopWithSavepointAsync(
            CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) {
        mainMailboxExecutor.execute(
                () ->
                        stopOperatorForStopWithSavepoint(
                                checkpointMetaData.getCheckpointId(),
                                ((SavepointType) checkpointOptions.getCheckpointType())
                                        .shouldDrain()),
                "stop legacy source for stop-with-savepoint --drain");
        return sourceThread
                .getCompletionFuture()
                .thenCompose(
                        ignore ->
                                super.triggerCheckpointAsync(
                                        checkpointMetaData, checkpointOptions));
    }

    private void stopOperatorForStopWithSavepoint(long checkpointId, boolean drain) {
        setSynchronousSavepoint(checkpointId);
        finishingReason =
                drain
                        ? FinishingReason.STOP_WITH_SAVEPOINT_DRAIN
                        : FinishingReason.STOP_WITH_SAVEPOINT_NO_DRAIN;
        if (mainOperator != null) {
            mainOperator.stop();
        }
    }

    @Override
    protected void declineCheckpoint(long checkpointId) {
        if (!externallyInducedCheckpoints) {
            super.declineCheckpoint(checkpointId);
        }
    }

    /** Runnable that executes the source function in the head operator. */
    private class LegacySourceFunctionThread extends Thread {

        private final CompletableFuture<Void> completionFuture;

        LegacySourceFunctionThread() {
            this.completionFuture = new CompletableFuture<>();
        }

        @Override
        public void run() {
            try {
                if (!operatorChain.isTaskDeployedAsFinished()) {
                    LOG.debug("Legacy source {} skip execution since the task is finished on restore", getTaskNameWithSubtaskAndId());

                    /** 核心调用执行 {@link StreamSource#run(Object, OperatorChain) } */
                    // SourceContext包装了lock，发射数据时会synchronized(lock)
                    mainOperator.run(lock, operatorChain);
                }

                // 完成处理：调用endData等收尾逻辑
                completeProcessing();

                // 正常完成
                completionFuture.complete(null);
            } catch (Throwable t) {
                // Note, t can be also an InterruptedException
                if (isCanceled() && ExceptionUtils.findThrowable(t, InterruptedException.class).isPresent()) {
                    // 如果是取消导致的中断 → 包装为CancelTaskException
                    completionFuture.completeExceptionally(new CancelTaskException(t));
                } else {
                    // 其他异常直接传播
                    completionFuture.completeExceptionally(t);
                }
            }
        }

        private void completeProcessing() throws InterruptedException, ExecutionException {
            if (!isCanceled() && !isFailing()) {
                mainMailboxExecutor
                        .submit(
                                () -> {
                                    // theoretically the StreamSource can implement BoundedOneInput,
                                    // so we need to call it here
                                    final StopMode stopMode = finishingReason.toStopMode();
                                    if (stopMode == StopMode.DRAIN) {
                                        operatorChain.endInput(1);
                                    }
                                    endData(stopMode);
                                },
                                "SourceStreamTask finished processing data.")
                        .get();
            }
        }

        public void setTaskDescription(final String taskDescription) {
            setName("Legacy Source Thread - " + taskDescription);
        }

        /**
         * @return future that is completed once this thread completes. If this task {@link
         *     #isFailing()} and this thread is not alive (e.g. not started) returns a normally
         *     completed future.
         */
        CompletableFuture<Void> getCompletionFuture() {
            return isFailing() && !isAlive()
                    ? CompletableFuture.completedFuture(null)
                    : completionFuture;
        }
    }
}
