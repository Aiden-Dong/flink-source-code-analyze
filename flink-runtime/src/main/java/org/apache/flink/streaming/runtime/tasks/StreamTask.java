/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.operators.ProcessingTimeService.ProcessingTimeCallback;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.fs.AutoCloseableRegistry;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.security.FlinkSecurityManager;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointFailureReason;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointMetricsBuilder;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.checkpoint.InitializationStatus;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.checkpoint.SnapshotType;
import org.apache.flink.runtime.checkpoint.SubTaskInitializationMetricsBuilder;
import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriter;
import org.apache.flink.runtime.checkpoint.channel.InputChannelInfo;
import org.apache.flink.runtime.checkpoint.channel.SequentialChannelStateReader;
import org.apache.flink.runtime.checkpoint.filemerging.FileMergingSnapshotManager;
import org.apache.flink.runtime.execution.CancelTaskException;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.io.AvailabilityProvider;
import org.apache.flink.runtime.io.network.api.CancelCheckpointMarker;
import org.apache.flink.runtime.io.network.api.CheckpointBarrier;
import org.apache.flink.runtime.io.network.api.StopMode;
import org.apache.flink.runtime.io.network.api.writer.MultipleRecordWriters;
import org.apache.flink.runtime.io.network.api.writer.NonRecordWriter;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.api.writer.RecordWriterBuilder;
import org.apache.flink.runtime.io.network.api.writer.RecordWriterDelegate;
import org.apache.flink.runtime.io.network.api.writer.ResultPartitionWriter;
import org.apache.flink.runtime.io.network.api.writer.SingleRecordWriter;
import org.apache.flink.runtime.io.network.partition.ChannelStateHolder;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.io.network.partition.consumer.IndexedInputGate;
import org.apache.flink.runtime.io.network.partition.consumer.InputGate;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointableTask;
import org.apache.flink.runtime.jobgraph.tasks.CoordinatedTask;
import org.apache.flink.runtime.jobgraph.tasks.TaskInvokable;
import org.apache.flink.runtime.metrics.groups.TaskIOMetricGroup;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.CheckpointStorageAccess;
import org.apache.flink.runtime.state.CheckpointStorageLoader;
import org.apache.flink.runtime.state.CheckpointStorageWorkerView;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.StateBackendLoader;
import org.apache.flink.runtime.state.filesystem.FsMergingCheckpointStorageAccess;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.runtime.taskmanager.AsyncExceptionHandler;
import org.apache.flink.runtime.taskmanager.AsynchronousException;
import org.apache.flink.runtime.taskmanager.DispatcherThreadFactory;
import org.apache.flink.runtime.taskmanager.Task;
import org.apache.flink.streaming.api.graph.NonChainedOutput;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.InternalTimeServiceManager;
import org.apache.flink.streaming.api.operators.InternalTimeServiceManagerImpl;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializerImpl;
import org.apache.flink.streaming.runtime.io.DataInputStatus;
import org.apache.flink.streaming.runtime.io.RecordWriterOutput;
import org.apache.flink.streaming.runtime.io.StreamInputProcessor;
import org.apache.flink.streaming.runtime.io.checkpointing.BarrierAlignmentUtil;
import org.apache.flink.streaming.runtime.io.checkpointing.CheckpointBarrierHandler;
import org.apache.flink.streaming.runtime.partitioner.ConfigurableStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.RebalancePartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.GaugePeriodTimer;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxDefaultAction;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxDefaultAction.Suspension;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorFactory;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxMetricsController;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxProcessor;
import org.apache.flink.streaming.runtime.tasks.mailbox.PeriodTimer;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailbox;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FatalExitExceptionHandler;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.clock.SystemClock;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.function.RunnableWithException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.configuration.TaskManagerOptions.BUFFER_DEBLOAT_PERIOD;
import static org.apache.flink.runtime.metrics.MetricNames.GATE_RESTORE_DURATION;
import static org.apache.flink.runtime.metrics.MetricNames.INITIALIZE_STATE_DURATION;
import static org.apache.flink.runtime.metrics.MetricNames.MAILBOX_START_DURATION;
import static org.apache.flink.runtime.metrics.MetricNames.READ_OUTPUT_DATA_DURATION;
import static org.apache.flink.streaming.runtime.tasks.SubtaskCheckpointCoordinatorImpl.openChannelStateWriter;
import static org.apache.flink.util.ExceptionUtils.firstOrSuppressed;
import static org.apache.flink.util.Preconditions.checkState;
import static org.apache.flink.util.concurrent.FutureUtils.assertNoException;

/**
 * 所有流式任务的基类。
 * 任务是由 TaskManager 部署和执行的本地处理单元。
 * 每个任务运行一个或多个 {@link StreamOperator}，它们组成任务的算子链。
 * 链接在一起的算子在同一线程中同步执行，因此处理同一流分区。这些链的常见情况是连续的 map/flatmap/filter 任务。
 *
 * {@link org.apache.flink.streaming.runtime.tasks.OneInputStreamTask}         : 单输入任务
 * {@link org.apache.flink.streaming.runtime.tasks.TwoInputStreamTask}         : 双输入任务
 * {@link org.apache.flink.streaming.runtime.tasks.MultipleInputStreamTask}    : 执行多输入算子（N路输入，N≥2）
 * {@link org.apache.flink.streaming.runtime.tasks.SourceOperatorStreamTask}   : 新版 Source 任务
 * ({@link org.apache.flink.streaming.runtime.tasks.SourceStreamTask}          : 旧版 Source 任务)
 *
 * ┌─────────────────────────────────────────────────────────────┐
 * │                    StreamTask 架构                           │
 * ├─────────────────────────────────────────────────────────────┤
 * │                                                             │
 * │  [网络层]  InputGate                                         │
 * │              ↓ pollNext()                                   │
 * │              ↓ BufferOrEvent                                │
 * │                                                             │
 * │  [Checkpoint层]  CheckpointedInputGate                      │
 * │              ↓ 拦截 CheckpointBarrier                        │
 * │              ↓ 触发 checkpoint                               │
 * │              ↓ 返回 BufferOrEvent                            │
 * │                                                             │
 * │  [转换层]  StreamTaskNetworkInput                            │
 * │              ↓ 反序列化 Buffer → StreamRecord                │
 * │              ↓ 处理 Watermark/WatermarkStatus                │
 * │              ↓ emitNext(DataOutput)                         │
 * │                                                             │
 * │  [接口层]  DataOutput                                        │
 * │              ↓ emitRecord(StreamRecord)                     │
 * │              ↓ 统一推送接口                                   │
 * │                                                             │
 * │  [业务层]  Operator                                          │
 * │              ↓ processElement(StreamRecord)                 │
 * │              ↓ 执行业务逻辑                                   │
 * │              ↓ output.collect(result)                       │
 * │                                                             │
 * └─────────────────────────────────────────────────────────────┘
 *
 * <p>任务链包含一个"头部"算子和多个链接的算子。
 * StreamTask 针对头部算子的类型进行特化：单输入和双输入任务，以及数据源、迭代头和迭代尾。
 *
 * <p>Task 类处理头部算子读取的流的设置，以及算子链末端的算子产生的流。注意，链可能会分叉， 因此有多个末端。
 *
 * <p>任务的生命周期设置如下：
 *
 * <pre>{@code
 * -- setInitialState -> 提供链中所有算子的状态
 *
 * -- invoke()
 *       |
 *       +----> 创建基础工具（配置等）并加载算子链
 *       +--------> operators.setup()
 *       +----> 任务特定的 init()
 *       +--------> initialize-operator-states() 初始化算子状态
 *       +----> open-operators() 打开算子
 *       +----> run() 运行
 *       +----> finish-operators() 完成算子
 *       +----> close-operators() 关闭算子
 *       +----> 通用清理
 *       +----> 任务特定的 cleanup()
 * }</pre>
 *
 * <p>{@code StreamTask} 有一个名为 {@code lock} 的锁对象。
 *    对 {@code StreamOperator} 方法的所有调用都必须在此锁对象上同步，以确保不会并发调用方法。
 */
@Internal
public abstract class StreamTask<OUT, OP extends StreamOperator<OUT>>
        implements TaskInvokable,
                CheckpointableTask,
                CoordinatedTask,
                AsyncExceptionHandler,
                ContainingTaskDetails {

    /** The thread group that holds all trigger timer threads. */
    public static final ThreadGroup TRIGGER_THREAD_GROUP = new ThreadGroup("Triggers");

    /** The logger used by the StreamTask and its subclasses. */
    protected static final Logger LOG = LoggerFactory.getLogger(StreamTask.class);

    // ============================================================
    // 算子相关
    // ============================================================
    protected OP mainOperator;                                      // 主算子 - 消费输入流的算子
    protected OperatorChain<OUT, OP> operatorChain;                 // 算子链 - 所有链在一起的算子

    // StreamTask 的输入数据处理器，负责从网络读取数据并推送到算子链进行处理。
    //
    //存在意义:
    //• **数据读取抽象层**: 统一封装从InputGate读取数据的逻辑
    //• **解耦IO和计算**:
    //  • StreamTaskInput: 负责从网络读取、反序列化
    //  • DataOutput: 负责将数据推送到算子链
    //  • StreamInputProcessor: 协调两者
    //• **支持不同输入类型**:
    //  • 单输入（StreamOneInputProcessor）
    //  • 多输入（StreamMultipleInputProcessor）
    //  • 网络输入（StreamTaskNetworkInput）
    //  • Chained source输入（StreamTaskSourceInput）
    //• **Checkpoint协调**: 处理checkpoint barrier，协调快照
    //
    //在整体架构中的位置:
    //InputGate (网络层)
    //    ↓
    //StreamTaskInput (读取+反序列化)
    //    ↓
    //StreamInputProcessor (协调)
    //    ↓
    //DataOutput (推送数据)
    //    ↓
    //OperatorChain (算子链处理)
    @Nullable protected StreamInputProcessor inputProcessor;        // 输入处理器 - 处理输入数据流

    // ============================================================
    // 配置
    // ============================================================
    protected final StreamConfig configuration;                              // 包含算子配置、序列化器、分区器等所有配置信息


    // ============================================================
    // Mailbox 机制 (核心!)
    // ============================================================

    protected final MailboxProcessor mailboxProcessor;         // Mailbox 处理器 - 管理任务的主循环
    final MailboxExecutor mainMailboxExecutor;                 // 主 Mailbox 执行器
    private final StreamTaskActionExecutor actionExecutor;     // Action 执行器

    // ============================================================
    // 定时器服务
    // ============================================================

    protected final TimerService timerService;                // 定时器服务 - 处理用户定时器
    protected final TimerService systemTimerService;          // 系统定时器服务 - 处理系统级定时器


    // ============================================================
    // 线程池
    // ============================================================

    private final ExecutorService asyncOperationsThreadPool;   // 异步操作线程池
    private final ExecutorService channelIOExecutor;           // Channel IO 线程池

    // ============================================================
    // 输出
    // ============================================================

    protected final RecordWriterDelegate<SerializationDelegate<StreamRecord<OUT>>> recordWriter;    // Record Writer - 写出数据记录

    // ============================================================
    // 资源管理
    // ============================================================

    private final CloseableRegistry cancelables = new CloseableRegistry();         // 可取消的资源注册表
    private final AutoCloseableRegistry resourceCloser;                            // 自动关闭资源注册表

    // ============================================================
    // 运行状态
    // ============================================================

    private volatile boolean isRunning;          // 任务是否正在运行
    private volatile boolean isRestoring;        // 任务是否正在恢复状态
    private volatile boolean canceled;           // 任务是否被取消
    private volatile boolean failing;            // 任务是否失败
    private boolean finishedOperators;           // 算子的 finish 方法是否已调用
    private boolean closedOperators;             // 算子是否已关闭

    // ============================================================
    // Checkpoint 相关
    // ============================================================

    protected final StateBackend stateBackend;                               // 管理 Keyed State，如 ValueState, ListState
    protected final CheckpointStorage checkpointStorage;                     // 存储 Checkpoint 数据
    private final SubtaskCheckpointCoordinator subtaskCheckpointCoordinator; // 协调单个 Subtask 的 Checkpoint 执行

    private Long syncSavepoint = null;                 // 同步 Savepoint ID
    private Long finalCheckpointMinId = null;          //  最终 Checkpoint 的最小 ID
    private final CompletableFuture<Void> finalCheckpointCompleted = new CompletableFuture<>();     // 最终 Checkpoint 完成的 Future
    private long latestReportCheckpointId = -1;           // 最近报告的 Checkpoint ID
    private long latestAsyncCheckpointStartDelayNanos;    // 最近异步 Checkpoint 启动延迟
    private volatile boolean endOfDataReceived = false;   // 是否收到 EndOfData 标记

    // ============================================================
    // 其他
    // ============================================================

    private final long bufferDebloatPeriod;              // Buffer 自动调整的周期
    private final Environment environment;               // Task 的运行环境
    private final StreamTaskAsyncExceptionHandler asyncExceptionHandler;     // 处理异步线程的异常
    @Nullable private final AvailabilityProvider changelogWriterAvailabilityProvider;   // 检查 Changelog Writer 是否可用
    private long initializeStateEndTs;                     // 记录状态初始化完成的时间

    private final Object shouldInterruptOnCancelLock = new Object();

    @GuardedBy("shouldInterruptOnCancelLock")
    private boolean shouldInterruptOnCancel = true;

    /**
     * Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
     *
     * @param env The task environment for this task.
     */
    protected StreamTask(Environment env) throws Exception {
        this(env, null);
    }

    /**
     * Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
     *
     * @param env The task environment for this task.
     * @param timerService Optionally, a specific timer service to use.
     */
    protected StreamTask(Environment env, @Nullable TimerService timerService) throws Exception {
        this(env, timerService, FatalExitExceptionHandler.INSTANCE);
    }

    protected StreamTask(Environment environment, @Nullable TimerService timerService, Thread.UncaughtExceptionHandler uncaughtExceptionHandler) throws Exception {
        this(environment, timerService, uncaughtExceptionHandler, StreamTaskActionExecutor.IMMEDIATE);
    }

    /**
     * Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
     *
     * <p>This constructor accepts a special {@link TimerService}. By default (and if null is passes
     * for the timer service) a {@link SystemProcessingTimeService DefaultTimerService} will be
     * used.
     *
     * @param environment The task environment for this task.
     * @param timerService Optionally, a specific timer service to use.
     * @param uncaughtExceptionHandler to handle uncaught exceptions in the async operations thread
     *     pool
     * @param actionExecutor a mean to wrap all actions performed by this task thread. Currently,
     *     only SynchronizedActionExecutor can be used to preserve locking semantics.
     */
    protected StreamTask(Environment environment, @Nullable TimerService timerService, Thread.UncaughtExceptionHandler uncaughtExceptionHandler,
                         StreamTaskActionExecutor actionExecutor) throws Exception {

        this(environment, timerService, uncaughtExceptionHandler, actionExecutor, new TaskMailboxImpl(Thread.currentThread()));
    }

    protected StreamTask(
            Environment environment,
            @Nullable TimerService timerService,
            Thread.UncaughtExceptionHandler uncaughtExceptionHandler,
            StreamTaskActionExecutor actionExecutor,
            TaskMailbox mailbox)
            throws Exception {
        // 创建资源关闭器 - 非常重要！
        // 1. 注册所有需要清理的资源 (按注册顺序的逆序关闭)
        // 2. 确保异常情况下也能正确清理资源
        // 3. 避免资源泄漏
        resourceCloser = new AutoCloseableRegistry();

        try {
            // 保存 Task 运行环境 :
            //     - TaskManager 的连接信息
            //     - InputGate (输入数据通道)
            //     - ResultPartition (输出数据通道)
            //     - TaskManagerInfo
            //     - MetricGroup
            //     - CheckpointStorage
            this.environment = environment;

            // 创建流任务配置
            // StreamConfig 解析 TaskConfiguration，包含:
            // - 算子配置 (序列化的)
            // - 序列化器配置
            // - 分区器配置
            // - Chain 信息
            // - StateBackend 配置
            this.configuration = new StreamConfig(environment.getTaskConfiguration());

            // 初始化 Mailbox 指标控制器
            MailboxMetricsController mailboxMetricsControl = new MailboxMetricsController(
                            environment.getMetricGroup().getIOMetricGroup().getMailboxLatency(),
                            environment.getMetricGroup().getIOMetricGroup().getNumMailsProcessedCounter()
            );

            // 注册 Mailbox 大小指标
            environment.getMetricGroup().getIOMetricGroup().registerMailboxSizeSupplier(() -> mailbox.size());

            // 创建 Mailbox 处理器 (核心!)
            // - 主循环不断执行 processInput() 读取和处理数据
            // - 其他线程可以往 Mailbox 中投递任务 (如 Checkpoint 请求)
            // - 主循环会在适当时机处理这些任务
            this.mailboxProcessor = new MailboxProcessor(this::processInput, mailbox, actionExecutor, mailboxMetricsControl);

            resourceCloser.registerCloseable(mailboxProcessor);                // 注册到资源关闭器

            // 创建 Channel 状态读写线程池 : 处理 Unaligned Checkpoint 的 Channel 状态持久化
            this.channelIOExecutor = MdcUtils.scopeToJob(environment.getJobID(), Executors.newSingleThreadExecutor(new ExecutorThreadFactory("channel-state-unspilling")));

            resourceCloser.registerCloseable(channelIOExecutor::shutdown);       // 注册到资源关闭器

            // 创建 Record Writer (输出)
            // 作用:
            //     - 将处理后的数据写到下游
            //     - 包含序列化、分区、发送逻辑
            //     - 支持多个输出 (如 Side Output)
            this.recordWriter = createRecordWriterDelegate(configuration, environment);    // 注册释放输出资源的动作

            resourceCloser.registerCloseable(this::releaseOutputResources);                // 注册释放输出资源的动作
            resourceCloser.registerCloseable(this::closeAllOperators);                     // 注册关闭算子的动作 (如果没有显式关闭)
            resourceCloser.registerCloseable(this::cleanUpInternal);                       // 注册内部清理动作

            this.actionExecutor = Preconditions.checkNotNull(actionExecutor);                // actionExecutor      作用: 执行外部线程发起的动作, 确保在 Task 主线程中执行, 提供线程安全保证
            this.mainMailboxExecutor = mailboxProcessor.getMainMailboxExecutor();            // mainMailboxExecutor 作用:  在 Mailbox 中执行任务
            this.asyncExceptionHandler = new StreamTaskAsyncExceptionHandler(environment);   // 处理异步线程的异常

            // 创建异步操作线程池 (Checkpoint 使用)
            this.asyncOperationsThreadPool = MdcUtils.scopeToJob(
                getEnvironment().getJobID(),
                new ThreadPoolExecutor(0,
                        getJobConfiguration().get(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS) + 1,
                        60L,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>(),
                        new ExecutorThreadFactory("AsyncOperations", uncaughtExceptionHandler)
                )
            );

            // 注册关闭动作.
            resourceCloser.registerCloseable(this::shutdownAsyncThreads);
            resourceCloser.registerCloseable(cancelables);

            // 将执行器设置到 Environment 中
            environment.setMainMailboxExecutor(mainMailboxExecutor);               // 作用: 让 Environment 可以访问 Mailbox 执行器
            environment.setAsyncOperationsThreadPool(asyncOperationsThreadPool);   // 作用: 让 Environment 可以访问异步线程池

            this.stateBackend = createStateBackend();                              // 创建状态后端 (Memory, Fs, RocksDB)
            this.checkpointStorage = createCheckpointStorage(stateBackend);        // 创建 Checkpoint 存储

            // 获取 Changelog Writer 可用性提供者
            this.changelogWriterAvailabilityProvider = environment.getTaskStateManager().getStateChangelogStorage() == null
                            ? null
                            : environment.getTaskStateManager().getStateChangelogStorage().getAvailabilityProvider();

            // 创建 CheckpointStorageAccess
            CheckpointStorageAccess checkpointStorageAccess = checkpointStorage.createCheckpointStorage(getEnvironment().getJobID());// 提供 Checkpoint 存储的访问接口

            // 尝试应用文件合并 Checkpoint
            checkpointStorageAccess = tryApplyFileMergingCheckpoint( checkpointStorageAccess, environment.getTaskStateManager().getFileMergingSnapshotManager());

            environment.setCheckpointStorageAccess(checkpointStorageAccess);   // checkpoint 设置到  Environment

            // 创建用户定时器服务
            if (timerService == null) {     // 如果没有提供，创建默认的
                this.timerService = createTimerService("Time Trigger for " + getName());
            } else {                        // 使用提供的 (主要用于测试)
                this.timerService = timerService;
            }

            // 创建系统定时器服务
            this.systemTimerService = createTimerService("System Time Trigger for " + getName());
            final CheckpointStorageAccess finalCheckpointStorageAccess = checkpointStorageAccess;

            // 创建 Channel 状态写入器 (Unaligned Checkpoint) : Unaligned Checkpoint 需要保存 in-flight 数据
            ChannelStateWriter channelStateWriter = CheckpointingOptions.isUnalignedCheckpointEnabled(getJobConfiguration())
                            ? openChannelStateWriter(
                                    getName(),
                                    () -> {
                                        if (finalCheckpointStorageAccess instanceof FsMergingCheckpointStorageAccess) {
                                            return finalCheckpointStorageAccess;
                                        } else {
                                            return checkpointStorage.createCheckpointStorage(getEnvironment().getJobID());
                                        }
                                    },
                                    environment,
                                    getJobConfiguration().get(CheckpointingOptions.UNALIGNED_MAX_SUBTASKS_PER_CHANNEL_STATE_FILE)
                    ) : ChannelStateWriter.NO_OP;

            // 创建 Subtask Checkpoint 协调器 : 协调单个 Subtask 的 Checkpoint 执行
            this.subtaskCheckpointCoordinator = new SubtaskCheckpointCoordinatorImpl(
                            checkpointStorageAccess,            // Checkpoint 存储
                            getName(),                          // Task 名称
                            actionExecutor,                     // Action 执行器
                            getAsyncOperationsThreadPool(),     // 异步线程池
                            environment,                        // 环境
                            this,
                            this::prepareInputSnapshot,
                            getJobConfiguration().get(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS),
                            channelStateWriter,
                            configuration.getConfiguration().get(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH),
                            BarrierAlignmentUtil.createRegisterTimerCallback(mainMailboxExecutor, systemTimerService),
                            environment.getTaskStateManager().getFileMergingSnapshotManager()
            );

            resourceCloser.registerCloseable(subtaskCheckpointCoordinator::close);
            resourceCloser.registerCloseable(this::tryShutdownTimerService);

            // 注册定时器服务关闭 : 让 InputGate 和 ResultPartition 知道 ChannelStateWriter
            injectChannelStateWriterIntoChannels();

            // 监控 Task 实际处理数据的时间 (vs 等待数据的时间)
            environment.getMetricGroup().getIOMetricGroup().setEnableBusyTime(true);

            // Buffer 自动调整周期，减少延迟
            Configuration taskManagerConf = environment.getTaskManagerInfo().getConfiguration();
            this.bufferDebloatPeriod = taskManagerConf.get(BUFFER_DEBLOAT_PERIOD).toMillis();
            mailboxMetricsControl.setupLatencyMeasurement(systemTimerService, mainMailboxExecutor);
        } catch (Exception ex) {
            try {
                resourceCloser.close();
            } catch (Throwable throwable) {
                ex.addSuppressed(throwable);
            }
            throw ex;
        }
    }

    private CheckpointStorageAccess tryApplyFileMergingCheckpoint(
            CheckpointStorageAccess checkpointStorageAccess,
            @Nullable FileMergingSnapshotManager fileMergingSnapshotManager) {

        if (fileMergingSnapshotManager == null) {
            return checkpointStorageAccess;
        }
        try {
            CheckpointStorageAccess mergingCheckpointStorageAccess = (CheckpointStorageAccess)
                            checkpointStorageAccess.toFileMergingStorage(fileMergingSnapshotManager, environment);

            mergingCheckpointStorageAccess.initializeBaseLocationsForCheckpoint();

            if (mergingCheckpointStorageAccess instanceof FsMergingCheckpointStorageAccess) {
                resourceCloser.registerCloseable(() -> ((FsMergingCheckpointStorageAccess) mergingCheckpointStorageAccess).close());
            }
            return mergingCheckpointStorageAccess;
        } catch (IOException e) {
            LOG.warn(
                    "Initiating FsMergingCheckpointStorageAccess failed "
                            + "with exception: {}, falling back to original checkpoint storage access {}.",
                    e.getMessage(),
                    checkpointStorageAccess.getClass(),
                    e);
            return checkpointStorageAccess;
        }
    }

    private TimerService createTimerService(String timerThreadName) {
        ThreadFactory timerThreadFactory =
                new DispatcherThreadFactory(TRIGGER_THREAD_GROUP, timerThreadName);
        return new SystemProcessingTimeService(this::handleTimerException, timerThreadFactory);
    }

    private void injectChannelStateWriterIntoChannels() {
        final Environment env = getEnvironment();
        final ChannelStateWriter channelStateWriter =
                subtaskCheckpointCoordinator.getChannelStateWriter();
        for (final InputGate gate : env.getAllInputGates()) {
            gate.setChannelStateWriter(channelStateWriter);
        }
        for (ResultPartitionWriter writer : env.getAllWriters()) {
            if (writer instanceof ChannelStateHolder) {
                ((ChannelStateHolder) writer).setChannelStateWriter(channelStateWriter);
            }
        }
    }

    private CompletableFuture<Void> prepareInputSnapshot(
            ChannelStateWriter channelStateWriter, long checkpointId) throws CheckpointException {
        if (inputProcessor == null) {
            return FutureUtils.completedVoidFuture();
        }
        return inputProcessor.prepareSnapshot(channelStateWriter, checkpointId);
    }

    SubtaskCheckpointCoordinator getCheckpointCoordinator() {
        return subtaskCheckpointCoordinator;
    }

    // ------------------------------------------------------------------------
    //  Life cycle methods for specific implementations
    // ------------------------------------------------------------------------

    protected abstract void init() throws Exception;

    protected void cancelTask() throws Exception {}

    /**
     * This method implements the default action of the task (e.g. processing one event from the
     * input). Implementations should (in general) be non-blocking.
     *
     * @param controller controller object for collaborative interaction between the action and the
     *     stream task.
     * @throws Exception on any problems in the action.
     */
    protected void processInput(MailboxDefaultAction.Controller controller) throws Exception {

        // 调用InputProcessor处理一批输入数据
        DataInputStatus status = inputProcessor.processInput();


        switch (status) {
            case MORE_AVAILABLE:                // 如果还有更多数据，继续下一轮循环
                if (taskIsAvailable()) {
                    return;
                }
                break;
            case NOTHING_AVAILABLE:             // 暂时没数据，可以处理mail或等待
                break;
            case END_OF_RECOVERY:
                throw new IllegalStateException("We should not receive this event here.");
            case STOPPED:
                endData(StopMode.NO_DRAIN);
                return;
            case END_OF_DATA:                  // 数据结束，触发finish逻辑
                endData(StopMode.DRAIN);
                notifyEndOfData();
                return;
            case END_OF_INPUT:
                controller.suspendDefaultAction();
                mailboxProcessor.suspend();
                return;
        }

        TaskIOMetricGroup ioMetrics = getEnvironment().getMetricGroup().getIOMetricGroup();
        PeriodTimer timer;
        CompletableFuture<?> resumeFuture;

        if (!recordWriter.isAvailable()) {
            timer = new GaugePeriodTimer(ioMetrics.getSoftBackPressuredTimePerSecond());
            resumeFuture = recordWriter.getAvailableFuture();
        } else if (!inputProcessor.isAvailable()) {
            timer = new GaugePeriodTimer(ioMetrics.getIdleTimeMsPerSecond());
            resumeFuture = inputProcessor.getAvailableFuture();
        } else if (changelogWriterAvailabilityProvider != null && !changelogWriterAvailabilityProvider.isAvailable()) {
            // waiting for changelog availability is reported as busy
            timer = new GaugePeriodTimer(ioMetrics.getChangelogBusyTimeMsPerSecond());
            resumeFuture = changelogWriterAvailabilityProvider.getAvailableFuture();
        } else {
            // data availability has changed in the meantime; retry immediately
            return;
        }

        assertNoException(resumeFuture.thenRun(new ResumeWrapper(controller.suspendDefaultAction(timer), timer)));
    }

    protected void endData(StopMode mode) throws Exception {

        if (mode == StopMode.DRAIN) {
            advanceToEndOfEventTime();
        }
        // finish all operators in a chain effect way
        operatorChain.finishOperators(actionExecutor, mode);
        this.finishedOperators = true;

        for (ResultPartitionWriter partitionWriter : getEnvironment().getAllWriters()) {
            partitionWriter.notifyEndOfData(mode);
        }

        this.endOfDataReceived = true;
    }

    protected void notifyEndOfData() {
        environment.getTaskManagerActions().notifyEndOfData(environment.getExecutionId());
    }

    protected void setSynchronousSavepoint(long checkpointId) {
        checkState(
                syncSavepoint == null || syncSavepoint == checkpointId,
                "at most one stop-with-savepoint checkpoint at a time is allowed");
        syncSavepoint = checkpointId;
    }

    @VisibleForTesting
    OptionalLong getSynchronousSavepointId() {
        if (syncSavepoint != null) {
            return OptionalLong.of(syncSavepoint);
        } else {
            return OptionalLong.empty();
        }
    }

    private boolean isCurrentSyncSavepoint(long checkpointId) {
        return syncSavepoint != null && syncSavepoint == checkpointId;
    }

    /**
     * Emits the {@link org.apache.flink.streaming.api.watermark.Watermark#MAX_WATERMARK
     * MAX_WATERMARK} so that all registered timers are fired.
     *
     * <p>This is used by the source task when the job is {@code TERMINATED}. In the case, we want
     * all the timers registered throughout the pipeline to fire and the related state (e.g.
     * windows) to be flushed.
     *
     * <p>For tasks other than the source task, this method does nothing.
     */
    protected void advanceToEndOfEventTime() throws Exception {}

    // ------------------------------------------------------------------------
    //  Core work methods of the Stream Task
    // ------------------------------------------------------------------------

    /***
     * 作用: 创建一个状态初始化器对象，用于为operator chain中的每个operator创建状态上下文（state context）。
     *
     * 存在意义:
     * • Operator需要各种状态相关的组件：state backend、timer service、checkpoint元数据等
     * • 不同operator的状态需求不同（有的需要keyed state，有的只需operator state）
     * • 需要一个统一的工厂来按需创建这些组件
     * • 这个初始化器封装了状态恢复的所有信息（checkpoint数据、state backend配置等）
     * • 后续每个operator调用 initializeState() 时，都通过这个初始化器获取自己的状态上下文
     */
    public StreamTaskStateInitializer createStreamTaskStateInitializer(SubTaskInitializationMetricsBuilder initializationMetrics) {

        InternalTimeServiceManager.Provider timerServiceProvider = configuration.getTimerServiceProvider(getUserCodeClassLoader());

        return new StreamTaskStateInitializerImpl(
                getEnvironment(),
                stateBackend,
                initializationMetrics,
                TtlTimeProvider.DEFAULT,
                timerServiceProvider != null ? timerServiceProvider : InternalTimeServiceManagerImpl::create,
                () -> canceled
        );
    }

    protected Counter setupNumRecordsInCounter(StreamOperator streamOperator) {
        try {
            return streamOperator.getMetricGroup().getIOMetricGroup().getNumRecordsInCounter();
        } catch (Exception e) {
            LOG.warn("An exception occurred during the metrics setup.", e);
            return new SimpleCounter();
        }
    }

    @Override
    public final void restore() throws Exception {
        restoreInternal();
    }

    /****************************************************
     * restoreInternal() 负责初始化和恢复任务状态
     *
     * 作用:
     *   1. 创建算子链
     *   2. 恢复状态
     *   3. 初始化输入处理器
     *   4. 打开所有算子
     *****************************************************/
    void restoreInternal() throws Exception {
        // 防止重复性恢复
        if (isRunning) {
            LOG.debug("Re-restore attempt rejected.");
            return;
        }

        isRestoring = true;
        closedOperators = false;

        // 标记任务初始化开始，记录指标
        getEnvironment().getMetricGroup().getIOMetricGroup().markTaskInitializationStarted();
        LOG.debug("Initializing {}.", getName());   // 记录日志

        // 创建初始化指标构建器
        SubTaskInitializationMetricsBuilder initializationMetrics = new SubTaskInitializationMetricsBuilder(SystemClock.getInstance().absoluteTimeMillis());

        try {
            // 创建算子链 (OperatorChain)
            // RegularOperatorChain 构造函数做什么?
            //   1. 读取 StreamConfig，获取算子配置
            //   2. 创建算子链中的所有算子 (head + chained operators)
            //   3. 创建 RecordWriter (输出数据到下游)
            //   4. 建立算子之间的连接关系
            //   5. 设置状态后端
            operatorChain = getEnvironment().getTaskStateManager().isTaskDeployedAsFinished()
                            ? new FinishedOperatorChain<>(this, recordWriter)
                            : new RegularOperatorChain<>(this, recordWriter);

            // 获取主算子(算子链的 head 算子)
            mainOperator = operatorChain.getMainOperator();

            // 记录恢复的 Checkpoint ID
            getEnvironment().getTaskStateManager().getRestoreCheckpointId()
                    .ifPresent(restoreId -> latestReportCheckpointId = restoreId);

            // 调用子类的 init() 方法
            init();

            configuration.clearInitialConfigs();

            // 在开始恢复状态前检查
            ensureNotCanceled();

            // -------- Invoke --------
            LOG.debug("Invoking {}", getName());

            // 关键步骤！恢复状态和输入门 :
            // 1. 从 Checkpoint 恢复算子状态
            // 2. 恢复输入门 (InputGate) 的状态
            // 3. 打开所有算子 (调用 operator.open())
            // 4. 初始化 Timer 服务
            CompletableFuture<Void> allGatesRecoveredFuture = actionExecutor.call(() -> restoreStateAndGates(initializationMetrics));

            // 运行 Mailbox 循环处理恢复任务.
            mailboxProcessor.runMailboxLoop();

            // 记录耗时
            initializationMetrics.addDurationMetric(GATE_RESTORE_DURATION, SystemClock.getInstance().absoluteTimeMillis() - initializeStateEndTs);

            // 再次检查任务是否被取消
            ensureNotCanceled();

            // 确保恢复已完成
            checkState(allGatesRecoveredFuture.isDone(), "Mailbox loop interrupted before recovery was finished.");

            // 关闭 Channel IO Executor
            channelIOExecutor.shutdown();

            // 标记任务为运行状态

            isRunning = true;
            isRestoring = false;
            initializationMetrics.setStatus(InitializationStatus.COMPLETED);
        } finally {
            environment.getTaskStateManager().reportInitializationMetrics(initializationMetrics.build());
        }
    }

    /***
     * 在StreamTask启动时恢复状态并准备好所有输入输出通道，是Task从checkpoint恢复或冷启动的关键初始化步骤
     * 存在意义:
     *   • Flink的容错机制依赖checkpoint来保存和恢复状态
     *   • 除了算子的业务状态（keyed state、operator state），还需要恢复**通道状态**（in-flight数据）
     *   • Unaligned Checkpoint会保存buffer中的数据，恢复时需要将这些数据重新放入对应的InputGate和ResultPartition
     *   • 这个方法协调三个关键步骤：
     *     1. 恢复输出通道状态（ResultPartition的buffer数据）
     *     2. 恢复算子状态并打开算子（initializeStateAndOpenOperators）
     *     3. 恢复输入通道状态（InputGate的buffer数据）
     *   • 所有InputGate恢复完成后才能开始正常处理数据和做checkpoint
     */
    private CompletableFuture<Void> restoreStateAndGates(SubTaskInitializationMetricsBuilder initializationMetrics) throws Exception {

        //  记录mailbox启动时间
        long mailboxStartTs = SystemClock.getInstance().absoluteTimeMillis();

        // 记录从初始化开始到mailbox启动的耗时
        initializationMetrics.addDurationMetric(MAILBOX_START_DURATION, mailboxStartTs - initializationMetrics.getInitializationStartTs());

        // 获取通道状态服务器
        // ┌─────────────────────────────────────────────────────────┐
        // │            Checkpoint 存储 (HDFS/S3/RocksDB)             │
        // ├─────────────────────────────────────────────────────────┤
        // │  checkpoint-12345/                                      │
        // │  ├─ _metadata                   (checkpoint元数据)       │
        // │  ├─ operator-state-xxx          (算子状态文件)            │
        // │  ├─ input-channel-state-xxx     (输入通道状态文件)         │
        // │  └─ output-channel-state-xxx    (输出通道状态文件)         │
        // └─────────────────────────────────────────────────────────┘
        // SequentialChannelStateReader: 负责读取checkpoint中保存的通道数据（in-flight数据）
        // 这些数据是Unaligned Checkpoint保存的buffer内容
        // 作用: 恢复在做checkpoint时还在传输中的数据，保证exactly-once语义
        SequentialChannelStateReader reader = getEnvironment().getTaskStateManager().getSequentialChannelStateReader();

        // TODO-1 : 恢复输出通道数据
        // 获取所有ResultPartitionWriter（输出通道）: 恢复输出端 in-flight 数据，确保下游能正确接收
        // 恢复时这些数据会重新放入 buffer，等待发送给下游
        reader.readOutputData(getEnvironment().getAllWriters(), !configuration.isGraphContainingLoops());

        // 记录读取输出数据的耗时
        long readOutputDataTs = SystemClock.getInstance().absoluteTimeMillis();
        initializationMetrics.addDurationMetric(READ_OUTPUT_DATA_DURATION, readOutputDataTs - mailboxStartTs);

        // TODO-2 : 初始化算子状态并打开所有算子
        // 1. 从checkpoint恢复每个operator的状态（keyed state、operator state）
        // 2. 调用所有operator的open()方法（初始化算子）
        // 3. 按照operator chain的顺序执行（firstOperatorWrapper遍历到tailOperatorWrapper）
        operatorChain.initializeStateAndOpenOperators(createStreamTaskStateInitializer(initializationMetrics));

        // 记录算子状态初始化和打开的耗时
        initializeStateEndTs = SystemClock.getInstance().absoluteTimeMillis();
        initializationMetrics.addDurationMetric(INITIALIZE_STATE_DURATION, initializeStateEndTs - readOutputDataTs);

        // TODO-3 : 异步恢复输入通道数据
        IndexedInputGate[] inputGates = getEnvironment().getAllInputGates();

        channelIOExecutor.execute(() -> {
                try {
                    reader.readInputData(inputGates);
                } catch (Exception e) {
                    asyncExceptionHandler.handleAsyncException("Unable to read channel state", e);
                }
        });


        // 等待所有InputGate恢复完成
        List<CompletableFuture<?>> recoveredFutures = new ArrayList<>(inputGates.length);
        for (InputGate inputGate : inputGates) {
            recoveredFutures.add(inputGate.getStateConsumedFuture());
            inputGate.getStateConsumedFuture()
                    .thenRun(() -> mainMailboxExecutor.execute(inputGate::requestPartitions,"Input gate request partitions"));
        }

        return CompletableFuture.allOf(recoveredFutures.toArray(new CompletableFuture[0]))   // 合并所有InputGate的恢复Future，当全部完成时触发
                .thenRun(mailboxProcessor::suspend);   // 所有InputGate恢复完成后，暂停mailbox处理
    }

    private void ensureNotCanceled() {
        if (canceled) {
            throw new CancelTaskException();
        }
    }

    /****
     * 任务执行的主入口
     */
    @Override
    public final void invoke() throws Exception {

        // 如果状态还没有恢复，则进入恢复状态
        if (!isRunning) {
            LOG.debug("Restoring during invoke will be called.");
            // 进入恢复过程 :
            //    1. 创建 OperatorChain (算子链)
            //    2. 调用子类的 init() 方法 (初始化输入处理器等)
            //    3. 恢复算子状态 (从 Checkpoint 恢复)
            //    4. 打开所有算子 (调用 operator.open())
            //    5. 设置 isRunning = true
            restoreInternal();
        }

        // 在开始执行前最后检查一次任务是否被取消
        ensureNotCanceled();

        // 调度 Buffer Debloater (网络缓冲区动态调整)
        //   - 动态调整网络缓冲区大小
        //   - 根据吞吐量自动优化 buffer 大小
        //   - 减少延迟，提高性能
        scheduleBufferDebloater();

        // 标记任务开始，记录指标
        getEnvironment().getMetricGroup().getIOMetricGroup().markTaskStart();

        // 运行 Mailbox 循环 (核心处理逻辑!!!)
        //
        // Mailbox 模式:
        //     - Flink 使用 Mailbox 模式处理事件和数据
        //     - Mailbox 是一个消息队列，包含各种动作 (Action)
        //     - 单线程处理，保证线程安全
        runMailboxLoop();

        // 再次检查任务是否被取消
        ensureNotCanceled();

        // 执行任务完成后的清理工作 :
        //   1. 等待所有异步操作完成
        //      - getCompletionFuture().join()
        //      - 等待所有后台任务结束
        //
        //   2. 如果启用了 Checkpoint，等待下游处理完所有数据
        //      - 确保数据不丢失
        //      - 等待最终 Checkpoint 完成
        //      - 保证端到端的一致性
        //
        //   3. 完成所有算子
        //      - operatorChain.finishOperators()
        //      - 调用每个算子的 finish() 方法
        //      - 让算子有机会输出最后的数据 (如窗口的最后一批)
        //
        //   4. 关闭算子
        //      - operatorChain.closeOperators()
        //      - 调用每个算子的 close() 方法
        //      - 释放算子资源
        afterInvoke();
    }

    private void scheduleBufferDebloater() {
        // Hybrid shuffle currently can't adjust buffer size.
        final boolean isHybridShuffle =
                Arrays.stream(getEnvironment().getAllInputGates())
                        .map(IndexedInputGate::getConsumedPartitionType)
                        .anyMatch(ResultPartitionType::isHybridResultPartition);

        // See https://issues.apache.org/jira/browse/FLINK-23560
        // If there are no input gates, there is no point of calculating the throughput and running
        // the debloater. At the same time, for SourceStreamTask using legacy sources and checkpoint
        // lock, enqueuing even a single mailbox action can cause performance regression. This is
        // especially visible in batch, with disabled checkpointing and no processing time timers.
        if (getEnvironment().getAllInputGates().length == 0
                || isHybridShuffle
                || !environment
                        .getTaskManagerInfo()
                        .getConfiguration()
                        .get(TaskManagerOptions.BUFFER_DEBLOAT_ENABLED)) {
            return;
        }
        systemTimerService.registerTimer(
                systemTimerService.getCurrentProcessingTime() + bufferDebloatPeriod,
                timestamp ->
                        mainMailboxExecutor.execute(
                                () -> {
                                    debloat();
                                    scheduleBufferDebloater();
                                },
                                "Buffer size recalculation"));
    }

    @VisibleForTesting
    void debloat() {
        for (IndexedInputGate inputGate : environment.getAllInputGates()) {
            inputGate.triggerDebloating();
        }
    }

    @VisibleForTesting
    public boolean runSingleMailboxLoop() throws Exception {
        return mailboxProcessor.runSingleMailboxLoop();
    }

    @VisibleForTesting
    public boolean runMailboxStep() throws Exception {
        return mailboxProcessor.runMailboxStep();
    }

    @VisibleForTesting
    public boolean isMailboxLoopRunning() {
        return mailboxProcessor.isMailboxLoopRunning();
    }

    public void runMailboxLoop() throws Exception {
        mailboxProcessor.runMailboxLoop();
    }

    protected void afterInvoke() throws Exception {
        LOG.debug("Finished task {}", getName());
        getCompletionFuture().exceptionally(unused -> null).join();

        Set<CompletableFuture<Void>> terminationConditions = new HashSet<>();
        // If checkpoints are enabled, waits for all the records get processed by the downstream
        // tasks. During this process, this task could coordinate with its downstream tasks to
        // continue perform checkpoints.
        if (endOfDataReceived && areCheckpointsWithFinishedTasksEnabled()) {
            LOG.debug("Waiting for all the records processed by the downstream tasks.");

            for (ResultPartitionWriter partitionWriter : getEnvironment().getAllWriters()) {
                terminationConditions.add(partitionWriter.getAllDataProcessedFuture());
            }

            terminationConditions.add(finalCheckpointCompleted);
        }

        if (syncSavepoint != null) {
            terminationConditions.add(finalCheckpointCompleted);
        }

        FutureUtils.waitForAll(terminationConditions)
                .thenRun(mailboxProcessor::allActionsCompleted);

        // Resumes the mailbox processor. The mailbox processor would be completed
        // after all records are processed by the downstream tasks.
        mailboxProcessor.runMailboxLoop();

        // make sure no further checkpoint and notification actions happen.
        // at the same time, this makes sure that during any "regular" exit where still
        actionExecutor.runThrowing(
                () -> {
                    // make sure no new timers can come
                    timerService.quiesce().get();
                    systemTimerService.quiesce().get();

                    // let mailbox execution reject all new letters from this point
                    mailboxProcessor.prepareClose();
                });

        // processes the remaining mails; no new mails can be enqueued
        mailboxProcessor.drain();

        // Set isRunning to false after all the mails are drained so that
        // the queued checkpoint requirements could be triggered normally.
        actionExecutor.runThrowing(
                () -> {
                    // only set the StreamTask to not running after all operators have been
                    // finished!
                    // See FLINK-7430
                    isRunning = false;
                });

        LOG.debug("Finished operators for task {}", getName());

        // make sure all buffered data is flushed
        operatorChain.flushOutputs();

        if (areCheckpointsWithFinishedTasksEnabled()) {
            // No new checkpoints could be triggered since mailbox has been drained.
            subtaskCheckpointCoordinator.waitForPendingCheckpoints();
            LOG.debug("All pending checkpoints are finished");
        }

        disableInterruptOnCancel();

        // make an attempt to dispose the operators such that failures in the dispose call
        // still let the computation fail
        closeAllOperators();
    }

    private boolean areCheckpointsWithFinishedTasksEnabled() {
        return configuration.getConfiguration().get(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH)
                && CheckpointingOptions.isCheckpointingEnabled(getJobConfiguration());
    }

    @Override
    public final void cleanUp(Throwable throwable) throws Exception {
        LOG.debug(String.format("Cleanup StreamTask (operators closed: %b, cancelled: %b)", closedOperators, canceled), throwable);

        failing = !canceled && throwable != null;

        Exception cancelException = null;
        if (throwable != null) {
            try {
                cancelTask();
            } catch (Throwable t) {
                cancelException = t instanceof Exception ? (Exception) t : new Exception(t);
            }
        }

        disableInterruptOnCancel();

        // note: This `.join()` is already uninterruptible, so it doesn't matter if we have already
        // disabled the interruptions or not.
        getCompletionFuture().exceptionally(unused -> null).join();
        // clean up everything we initialized
        isRunning = false;

        // clear any previously issued interrupt for a more graceful shutdown
        Thread.interrupted();

        try {
            resourceCloser.close();
        } catch (Throwable t) {
            Exception e = t instanceof Exception ? (Exception) t : new Exception(t);
            throw firstOrSuppressed(e, cancelException);
        }
    }

    protected void cleanUpInternal() throws Exception {
        if (inputProcessor != null) {
            inputProcessor.close();
        }
    }

    protected CompletableFuture<Void> getCompletionFuture() {
        return FutureUtils.completedVoidFuture();
    }

    @Override
    public final void cancel() throws Exception {
        isRunning = false;
        canceled = true;

        FlinkSecurityManager.monitorUserSystemExitForCurrentThread();
        // the "cancel task" call must come first, but the cancelables must be
        // closed no matter what
        try {
            cancelTask();
        } finally {
            FlinkSecurityManager.unmonitorUserSystemExitForCurrentThread();
            getCompletionFuture()
                    .whenComplete(
                            (unusedResult, unusedError) -> {
                                // WARN: the method is called from the task thread but the callback
                                // can be invoked from a different thread
                                mailboxProcessor.allActionsCompleted();
                                try {
                                    subtaskCheckpointCoordinator.cancel();
                                    cancelables.close();
                                } catch (IOException e) {
                                    throw new CompletionException(e);
                                }
                            });
        }
    }

    public MailboxExecutorFactory getMailboxExecutorFactory() {
        return this.mailboxProcessor::getMailboxExecutor;
    }

    public boolean hasMail() {
        return mailboxProcessor.hasMail();
    }

    private boolean taskIsAvailable() {
        return recordWriter.isAvailable() && (changelogWriterAvailabilityProvider == null || changelogWriterAvailabilityProvider.isAvailable());
    }

    public CanEmitBatchOfRecordsChecker getCanEmitBatchOfRecords() {
        return () -> !this.mailboxProcessor.hasMail() && taskIsAvailable();
    }

    public final boolean isRunning() {
        return isRunning;
    }

    public final boolean isCanceled() {
        return canceled;
    }

    public final boolean isFailing() {
        return failing;
    }

    private void shutdownAsyncThreads() throws Exception {
        if (!asyncOperationsThreadPool.isShutdown()) {
            asyncOperationsThreadPool.shutdownNow();
        }
    }

    private void releaseOutputResources() throws Exception {
        if (operatorChain != null) {
            actionExecutor.run(() -> operatorChain.close());
        } else {
            recordWriter.close();
        }
    }

    /** Closes all the operators if not closed before. */
    private void closeAllOperators() throws Exception {
        if (operatorChain != null && !closedOperators) {
            closedOperators = true;
            operatorChain.closeAllOperators();
        }
    }

    /**
     * The finalize method shuts down the timer. This is a fail-safe shutdown, in case the original
     * shutdown method was never called.
     *
     * <p>This should not be relied upon! It will cause shutdown to happen much later than if manual
     * shutdown is attempted, and cause threads to linger for longer than needed.
     */
    @Override
    protected void finalize() throws Throwable {
        super.finalize();

        if (!timerService.isTerminated()) {
            LOG.info("Timer service is shutting down.");
            timerService.shutdownService();
        }

        if (!systemTimerService.isTerminated()) {
            LOG.info("System timer service is shutting down.");
            systemTimerService.shutdownService();
        }

        cancelables.close();
    }

    boolean isSerializingTimestamps() {
        // Only used in StreamIterationHead and will soon be removed
        return true;
    }

    // ------------------------------------------------------------------------
    //  Access to properties and utilities
    // ------------------------------------------------------------------------

    /**
     * Gets the name of the task, in the form "taskname (2/5)".
     *
     * @return The name of the task.
     */
    public final String getName() {
        return getEnvironment().getTaskInfo().getTaskNameWithSubtasks();
    }

    /**
     * Gets the name of the task, appended with the subtask indicator and execution id.
     *
     * @return The name of the task, with subtask indicator and execution id.
     */
    String getTaskNameWithSubtaskAndId() {
        return getEnvironment().getTaskInfo().getTaskNameWithSubtasks() + " (" + getEnvironment().getExecutionId() + ')';
    }

    public CheckpointStorageWorkerView getCheckpointStorage() {
        return subtaskCheckpointCoordinator.getCheckpointStorage();
    }

    public StreamConfig getConfiguration() {
        return configuration;
    }

    RecordWriterOutput<?>[] getStreamOutputs() {
        return operatorChain.getStreamOutputs();
    }

    // ------------------------------------------------------------------------
    //  Checkpoint and Restore
    // ------------------------------------------------------------------------

    /************************************************************
     * 异步触发 Checkpoint
     *    - 作用   : 触发 Checkpoint 的入口方法
     *    - 调用者 : CheckpointCoordinator (JobManager 端)
     * 执行流程:
     *     1. 将 Checkpoint 请求放入 Mailbox
     *     2. 在 Mailbox 线程中执行实际的 Checkpoint
     *     3. 保存算子状态
     *     4. 通知 Checkpoint 完成
     *************************************************************/
    @Override
    public CompletableFuture<Boolean> triggerCheckpointAsync(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) {

        checkForcedFullSnapshotSupport(checkpointOptions);

        MailboxExecutor.MailOptions mailOptions = CheckpointOptions.AlignmentType.UNALIGNED == checkpointOptions.getAlignment() ? MailboxExecutor.MailOptions.urgent()
                        : MailboxExecutor.MailOptions.options();

        CompletableFuture<Boolean> result = new CompletableFuture<>();

        mainMailboxExecutor.execute(
                mailOptions,
                () -> {
                    try {
                        boolean noUnfinishedInputGates = Arrays.stream(getEnvironment().getAllInputGates()).allMatch(InputGate::isFinished);

                        if (noUnfinishedInputGates) {
                            result.complete(triggerCheckpointAsyncInMailbox(checkpointMetaData, checkpointOptions));
                        } else {
                            result.complete(triggerUnfinishedChannelsCheckpoint(checkpointMetaData, checkpointOptions));
                        }
                    } catch (Exception ex) {
                        // Report the failure both via the Future result but also to the mailbox
                        result.completeExceptionally(ex);
                        throw ex;
                    }
                },
                "checkpoint %s with %s",
                checkpointMetaData,
                checkpointOptions);
        return result;
    }

    private boolean triggerCheckpointAsyncInMailbox(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) throws Exception {
        FlinkSecurityManager.monitorUserSystemExitForCurrentThread();
        try {
            latestAsyncCheckpointStartDelayNanos =
                    1_000_000
                            * Math.max(
                                    0,
                                    System.currentTimeMillis() - checkpointMetaData.getTimestamp());

            // No alignment if we inject a checkpoint
            CheckpointMetricsBuilder checkpointMetrics =
                    new CheckpointMetricsBuilder()
                            .setAlignmentDurationNanos(0L)
                            .setBytesProcessedDuringAlignment(0L)
                            .setCheckpointStartDelayNanos(latestAsyncCheckpointStartDelayNanos);

            subtaskCheckpointCoordinator.initInputsCheckpoint(
                    checkpointMetaData.getCheckpointId(), checkpointOptions);

            boolean success =
                    performCheckpoint(checkpointMetaData, checkpointOptions, checkpointMetrics);
            if (!success) {
                declineCheckpoint(checkpointMetaData.getCheckpointId());
            }
            return success;
        } catch (Exception e) {
            // propagate exceptions only if the task is still in "running" state
            if (isRunning) {
                throw new Exception(
                        "Could not perform checkpoint "
                                + checkpointMetaData.getCheckpointId()
                                + " for operator "
                                + getName()
                                + '.',
                        e);
            } else {
                LOG.debug(
                        "Could not perform checkpoint {} for operator {} while the "
                                + "invokable was not in state running.",
                        checkpointMetaData.getCheckpointId(),
                        getName(),
                        e);
                return false;
            }
        } finally {
            FlinkSecurityManager.unmonitorUserSystemExitForCurrentThread();
        }
    }

    private boolean triggerUnfinishedChannelsCheckpoint(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) throws Exception {
        Optional<CheckpointBarrierHandler> checkpointBarrierHandler = getCheckpointBarrierHandler();
        checkState(
                checkpointBarrierHandler.isPresent(),
                "CheckpointBarrier should exist for tasks with network inputs.");

        CheckpointBarrier barrier =
                new CheckpointBarrier(
                        checkpointMetaData.getCheckpointId(),
                        checkpointMetaData.getTimestamp(),
                        checkpointOptions);

        for (IndexedInputGate inputGate : getEnvironment().getAllInputGates()) {
            if (!inputGate.isFinished()) {
                for (InputChannelInfo channelInfo : inputGate.getUnfinishedChannels()) {
                    checkpointBarrierHandler.get().processBarrier(barrier, channelInfo, true);
                }
            }
        }

        return true;
    }

    /**
     * Acquires the optional {@link CheckpointBarrierHandler} associated with this stream task. The
     * {@code CheckpointBarrierHandler} should exist if the task has data inputs and requires to
     * align the barriers.
     */
    protected Optional<CheckpointBarrierHandler> getCheckpointBarrierHandler() {
        return Optional.empty();
    }

    @Override
    public void triggerCheckpointOnBarrier(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions, CheckpointMetricsBuilder checkpointMetrics)
            throws IOException {

        FlinkSecurityManager.monitorUserSystemExitForCurrentThread();
        try {
            performCheckpoint(checkpointMetaData, checkpointOptions, checkpointMetrics);
        } catch (CancelTaskException e) {
            LOG.info(
                    "Operator {} was cancelled while performing checkpoint {}.",
                    getName(),
                    checkpointMetaData.getCheckpointId());
            throw e;
        } catch (Exception e) {
            throw new IOException(
                    "Could not perform checkpoint "
                            + checkpointMetaData.getCheckpointId()
                            + " for operator "
                            + getName()
                            + '.',
                    e);
        } finally {
            FlinkSecurityManager.unmonitorUserSystemExitForCurrentThread();
        }
    }

    /**************************************************************
     * 中止 Checkpoint
     * 作用    : 中止正在进行的 Checkpoint
     * 调用时机 : 收到 CancelCheckpointMarker 时
     *************************************************************/
    @Override
    public void abortCheckpointOnBarrier(long checkpointId, CheckpointException cause) throws IOException {
        if (isCurrentSyncSavepoint(checkpointId)) {
            throw new FlinkRuntimeException("Stop-with-savepoint failed.");
        }
        subtaskCheckpointCoordinator.abortCheckpointOnBarrier(checkpointId, cause, operatorChain);
    }

    private boolean performCheckpoint(CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions, CheckpointMetricsBuilder checkpointMetrics) throws Exception {

        final SnapshotType checkpointType = checkpointOptions.getCheckpointType();
        LOG.debug(
                "Starting checkpoint {} {} on task {}",
                checkpointMetaData.getCheckpointId(),
                checkpointType,
                getName());

        if (isRunning) {
            actionExecutor.runThrowing(
                    () -> {
                        if (isSynchronous(checkpointType)) {
                            setSynchronousSavepoint(checkpointMetaData.getCheckpointId());
                        }

                        if (areCheckpointsWithFinishedTasksEnabled()
                                && endOfDataReceived
                                && this.finalCheckpointMinId == null) {
                            this.finalCheckpointMinId = checkpointMetaData.getCheckpointId();
                        }

                        subtaskCheckpointCoordinator.checkpointState(
                                checkpointMetaData,
                                checkpointOptions,
                                checkpointMetrics,
                                operatorChain,
                                finishedOperators,
                                this::isRunning);
                    });

            return true;
        } else {
            actionExecutor.runThrowing(
                    () -> {
                        // we cannot perform our checkpoint - let the downstream operators know that
                        // they
                        // should not wait for any input from this operator

                        // we cannot broadcast the cancellation markers on the 'operator chain',
                        // because it may not
                        // yet be created
                        final CancelCheckpointMarker message =
                                new CancelCheckpointMarker(checkpointMetaData.getCheckpointId());
                        recordWriter.broadcastEvent(message);
                    });

            return false;
        }
    }

    private boolean isSynchronous(SnapshotType checkpointType) {
        return checkpointType.isSavepoint() && ((SavepointType) checkpointType).isSynchronous();
    }

    private void checkForcedFullSnapshotSupport(CheckpointOptions checkpointOptions) {
        if (checkpointOptions.getCheckpointType().equals(CheckpointType.FULL_CHECKPOINT) && !stateBackend.supportsNoClaimRestoreMode()) {
            throw new IllegalStateException(
                    String.format(
                            "Configured state backend (%s) does not support enforcing a full"
                                    + " snapshot. If you are restoring in %s mode, please"
                                    + " consider choosing %s mode.",
                            stateBackend, RecoveryClaimMode.NO_CLAIM, RecoveryClaimMode.CLAIM));
        } else if (checkpointOptions.getCheckpointType().isSavepoint()) {
            SavepointType savepointType = (SavepointType) checkpointOptions.getCheckpointType();
            if (!stateBackend.supportsSavepointFormat(savepointType.getFormatType())) {
                throw new IllegalStateException(
                        String.format(
                                "Configured state backend (%s) does not support %s savepoints",
                                stateBackend, savepointType.getFormatType()));
            }
        }
    }

    protected void declineCheckpoint(long checkpointId) {
        getEnvironment()
                .declineCheckpoint(checkpointId, new CheckpointException("Task Name" + getName(), CheckpointFailureReason.CHECKPOINT_DECLINED_TASK_NOT_READY));
    }

    public final ExecutorService getAsyncOperationsThreadPool() {
        return asyncOperationsThreadPool;
    }

    @Override
    public Future<Void> notifyCheckpointCompleteAsync(long checkpointId) {
        return notifyCheckpointOperation(
                () -> notifyCheckpointComplete(checkpointId),
                String.format("checkpoint %d complete", checkpointId));
    }

    @Override
    public Future<Void> notifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId) {
        return notifyCheckpointOperation(
                () -> {
                    if (latestCompletedCheckpointId > 0) {
                        notifyCheckpointComplete(latestCompletedCheckpointId);
                    }

                    if (isCurrentSyncSavepoint(checkpointId)) {
                        throw new FlinkRuntimeException("Stop-with-savepoint failed.");
                    }
                    subtaskCheckpointCoordinator.notifyCheckpointAborted(checkpointId, operatorChain, this::isRunning);
                },

                String.format("checkpoint %d aborted", checkpointId)
        );
    }

    @Override
    public Future<Void> notifyCheckpointSubsumedAsync(long checkpointId) {
        return notifyCheckpointOperation(
                () -> subtaskCheckpointCoordinator.notifyCheckpointSubsumed(checkpointId, operatorChain, this::isRunning),
                String.format("checkpoint %d subsumed", checkpointId)
        );
    }

    private Future<Void> notifyCheckpointOperation(RunnableWithException runnable, String description) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        mailboxProcessor.getMailboxExecutor(TaskMailbox.MAX_PRIORITY)
                .execute(
                        () -> {
                            try {
                                runnable.run();
                            } catch (Exception ex) {
                                result.completeExceptionally(ex);
                                throw ex;
                            }
                            result.complete(null);
                        },
                        description);
        return result;
    }

    private void notifyCheckpointComplete(long checkpointId) throws Exception {

        LOG.debug("Notify checkpoint {} complete on task {}", checkpointId, getName());

        if (checkpointId <= latestReportCheckpointId) {
            return;
        }

        latestReportCheckpointId = checkpointId;

        subtaskCheckpointCoordinator.notifyCheckpointComplete(checkpointId, operatorChain, this::isRunning);

        if (isRunning) {
            if (isCurrentSyncSavepoint(checkpointId)) {
                finalCheckpointCompleted.complete(null);
            } else if (syncSavepoint == null && finalCheckpointMinId != null && checkpointId >= finalCheckpointMinId) {
                finalCheckpointCompleted.complete(null);
            }
        }
    }

    private void tryShutdownTimerService() {
        final long timeoutMs = getEnvironment().getTaskManagerInfo().getConfiguration()
                        .get(TaskManagerOptions.TASK_CANCELLATION_TIMEOUT_TIMERS).toMillis();
        tryShutdownTimerService(timeoutMs, timerService);
        tryShutdownTimerService(timeoutMs, systemTimerService);
    }

    private void tryShutdownTimerService(long timeoutMs, TimerService timerService) {
        if (!timerService.isTerminated()) {
            if (!timerService.shutdownServiceUninterruptible(timeoutMs)) {
                LOG.warn(
                        "Timer service shutdown exceeded time limit of {} ms while waiting for pending "
                                + "timers. Will continue with shutdown procedure.",
                        timeoutMs);
            }
        }
    }

    // ------------------------------------------------------------------------
    //  Operator Events
    // ------------------------------------------------------------------------

    @Override
    public void dispatchOperatorEvent(OperatorID operator, SerializedValue<OperatorEvent> event)
            throws FlinkException {
        try {
            mainMailboxExecutor.execute(
                    () -> operatorChain.dispatchOperatorEvent(operator, event),
                    "dispatch operator event");
        } catch (RejectedExecutionException e) {
            // this happens during shutdown, we can swallow this
        }
    }

    // ------------------------------------------------------------------------
    //  State backend
    // ------------------------------------------------------------------------

    private StateBackend createStateBackend() throws Exception {
        final StateBackend fromApplication =
                configuration.getStateBackend(getUserCodeClassLoader());

        return StateBackendLoader.fromApplicationOrConfigOrDefault(
                fromApplication,
                getJobConfiguration(),
                getEnvironment().getTaskManagerInfo().getConfiguration(),
                getUserCodeClassLoader(),
                LOG);
    }

    private CheckpointStorage createCheckpointStorage(StateBackend backend) throws Exception {
        final CheckpointStorage fromApplication =
                configuration.getCheckpointStorage(getUserCodeClassLoader());
        return CheckpointStorageLoader.load(
                fromApplication,
                backend,
                getJobConfiguration(),
                getEnvironment().getTaskManagerInfo().getConfiguration(),
                getUserCodeClassLoader(),
                LOG);
    }

    /**
     * Returns the {@link TimerService} responsible for telling the current processing time and
     * registering actual timers.
     */
    @VisibleForTesting
    TimerService getTimerService() {
        return timerService;
    }

    @VisibleForTesting
    OP getMainOperator() {
        return this.mainOperator;
    }

    @VisibleForTesting
    StreamTaskActionExecutor getActionExecutor() {
        return actionExecutor;
    }

    public ProcessingTimeServiceFactory getProcessingTimeServiceFactory() {
        return mailboxExecutor ->
                new ProcessingTimeServiceImpl(
                        timerService,
                        callback -> deferCallbackToMailbox(mailboxExecutor, callback));
    }

    /**
     * Handles an exception thrown by another thread (e.g. a TriggerTask), other than the one
     * executing the main task by failing the task entirely.
     *
     * <p>In more detail, it marks task execution failed for an external reason (a reason other than
     * the task code itself throwing an exception). If the task is already in a terminal state (such
     * as FINISHED, CANCELED, FAILED), or if the task is already canceling this does nothing.
     * Otherwise it sets the state to FAILED, and, if the invokable code is running, starts an
     * asynchronous thread that aborts that code.
     *
     * <p>This method never blocks.
     */
    @Override
    public void handleAsyncException(String message, Throwable exception) {
        if (isRestoring || isRunning) {
            // only fail if the task is still in restoring or running
            asyncExceptionHandler.handleAsyncException(message, exception);
        }
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    @Override
    public String toString() {
        return getName();
    }

    // ------------------------------------------------------------------------

    /** Utility class to encapsulate the handling of asynchronous exceptions. */
    static class StreamTaskAsyncExceptionHandler implements AsyncExceptionHandler {
        private final Environment environment;

        StreamTaskAsyncExceptionHandler(Environment environment) {
            this.environment = environment;
        }

        @Override
        public void handleAsyncException(String message, Throwable exception) {
            environment.failExternally(new AsynchronousException(message, exception));
        }
    }

    public final CloseableRegistry getCancelables() {
        return cancelables;
    }

    // ------------------------------------------------------------------------

    @VisibleForTesting
    public static <OUT> RecordWriterDelegate<SerializationDelegate<StreamRecord<OUT>>> createRecordWriterDelegate(StreamConfig configuration, Environment environment) {

        List<RecordWriter<SerializationDelegate<StreamRecord<OUT>>>> recordWrites = createRecordWriters(configuration, environment);
        if (recordWrites.size() == 1) {
            return new SingleRecordWriter<>(recordWrites.get(0));
        } else if (recordWrites.size() == 0) {
            return new NonRecordWriter<>();
        } else {
            return new MultipleRecordWriters<>(recordWrites);
        }
    }

    private static <OUT> List<RecordWriter<SerializationDelegate<StreamRecord<OUT>>>> createRecordWriters(
                    StreamConfig configuration, Environment environment) {
        List<RecordWriter<SerializationDelegate<StreamRecord<OUT>>>> recordWriters =
                new ArrayList<>();
        List<NonChainedOutput> outputsInOrder =
                configuration.getVertexNonChainedOutputs(
                        environment.getUserCodeClassLoader().asClassLoader());

        int index = 0;

        for (NonChainedOutput streamOutput : outputsInOrder) {

            replaceForwardPartitionerIfConsumerParallelismDoesNotMatch(environment, streamOutput, index);

            recordWriters.add(
                    createRecordWriter(
                            streamOutput,
                            index++,
                            environment,
                            environment.getTaskInfo().getTaskNameWithSubtasks(),
                            streamOutput.getBufferTimeout()));
        }
        return recordWriters;
    }

    private static void replaceForwardPartitionerIfConsumerParallelismDoesNotMatch(
            Environment environment, NonChainedOutput streamOutput, int outputIndex) {
        if (streamOutput.getPartitioner() instanceof ForwardPartitioner
                && environment.getWriter(outputIndex).getNumberOfSubpartitions()
                        != environment.getTaskInfo().getNumberOfParallelSubtasks()) {
            LOG.debug(
                    "Replacing forward partitioner with rebalance for {}",
                    environment.getTaskInfo().getTaskNameWithSubtasks());
            streamOutput.setPartitioner(new RebalancePartitioner<>());
        }
    }

    @SuppressWarnings("unchecked")
    private static <OUT> RecordWriter<SerializationDelegate<StreamRecord<OUT>>> createRecordWriter(
            NonChainedOutput streamOutput,
            int outputIndex,
            Environment environment,
            String taskNameWithSubtask,
            long bufferTimeout) {

        StreamPartitioner<OUT> outputPartitioner = null;

        // Clones the partition to avoid multiple stream edges sharing the same stream partitioner,
        // like the case of https://issues.apache.org/jira/browse/FLINK-14087.
        try {
            outputPartitioner =
                    InstantiationUtil.clone(
                            (StreamPartitioner<OUT>) streamOutput.getPartitioner(),
                            environment.getUserCodeClassLoader().asClassLoader());
        } catch (Exception e) {
            ExceptionUtils.rethrow(e);
        }

        LOG.debug(
                "Using partitioner {} for output {} of task {}",
                outputPartitioner,
                outputIndex,
                taskNameWithSubtask);

        ResultPartitionWriter bufferWriter = environment.getWriter(outputIndex);

        // we initialize the partitioner here with the number of key groups (aka max. parallelism)
        if (outputPartitioner instanceof ConfigurableStreamPartitioner) {
            int numKeyGroups = bufferWriter.getNumTargetKeyGroups();
            if (0 < numKeyGroups) {
                ((ConfigurableStreamPartitioner) outputPartitioner).configure(numKeyGroups);
            }
        }

        RecordWriter<SerializationDelegate<StreamRecord<OUT>>> output =
                new RecordWriterBuilder<SerializationDelegate<StreamRecord<OUT>>>()
                        .setChannelSelector(outputPartitioner)
                        .setTimeout(bufferTimeout)
                        .setTaskName(taskNameWithSubtask)
                        .build(bufferWriter);

        output.setMetricGroup(environment.getMetricGroup().getIOMetricGroup());
        return output;
    }

    private void handleTimerException(Exception ex) {
        handleAsyncException("Caught exception while processing timer.", new TimerException(ex));
    }

    @VisibleForTesting
    ProcessingTimeCallback deferCallbackToMailbox(
            MailboxExecutor mailboxExecutor, ProcessingTimeCallback callback) {
        return timestamp -> {
            mailboxExecutor.execute(
                    () -> invokeProcessingTimeCallback(callback, timestamp),
                    "Timer callback for %s @ %d",
                    callback,
                    timestamp);
        };
    }

    private void invokeProcessingTimeCallback(ProcessingTimeCallback callback, long timestamp) {
        try {
            callback.onProcessingTime(timestamp);
        } catch (Throwable t) {
            handleAsyncException("Caught exception while processing timer.", new TimerException(t));
        }
    }

    protected long getAsyncCheckpointStartDelayNanos() {
        return latestAsyncCheckpointStartDelayNanos;
    }

    private static class ResumeWrapper implements Runnable {
        private final Suspension suspendedDefaultAction;
        @Nullable private final PeriodTimer timer;

        public ResumeWrapper(Suspension suspendedDefaultAction, @Nullable PeriodTimer timer) {
            this.suspendedDefaultAction = suspendedDefaultAction;
            if (timer != null) {
                timer.markStart();
            }
            this.timer = timer;
        }

        @Override
        public void run() {
            if (timer != null) {
                timer.markEnd();
            }
            suspendedDefaultAction.resume();
        }
    }

    @Override
    public boolean isUsingNonBlockingInput() {
        return true;
    }

    /**
     * While we are outside the user code, we do not want to be interrupted further upon
     * cancellation. The shutdown logic below needs to make sure it does not issue calls that block
     * and stall shutdown. Additionally, the cancellation watch dog will issue a hard-cancel (kill
     * the TaskManager process) as a backup in case some shutdown procedure blocks outside our
     * control.
     */
    private void disableInterruptOnCancel() {
        synchronized (shouldInterruptOnCancelLock) {
            shouldInterruptOnCancel = false;
        }
    }

    @Override
    public void maybeInterruptOnCancel(
            Thread toInterrupt, @Nullable String taskName, @Nullable Long timeout) {
        synchronized (shouldInterruptOnCancelLock) {
            if (shouldInterruptOnCancel) {
                if (taskName != null && timeout != null) {
                    Task.logTaskThreadStackTrace(toInterrupt, taskName, timeout, "interrupting");
                }

                toInterrupt.interrupt();
            }
        }
    }

    @Override
    public final Environment getEnvironment() {
        return environment;
    }

    /** Check whether records can be emitted in batch. */
    @FunctionalInterface
    public interface CanEmitBatchOfRecordsChecker {

        boolean check();
    }
}
