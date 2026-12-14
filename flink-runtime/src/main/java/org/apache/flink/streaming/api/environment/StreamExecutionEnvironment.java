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

package org.apache.flink.streaming.api.environment;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.InvalidProgramException;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.InvalidTypesException;
import org.apache.flink.api.common.io.FileInputFormat;
import org.apache.flink.api.common.io.FilePathFilter;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.operators.util.SlotSharingGroupUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.MissingTypeInfo;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.StateChangelogOptions;
import org.apache.flink.connector.datagen.functions.FromElementsGeneratorFunction;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.CacheSupportedPipelineExecutor;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.DefaultExecutorServiceLoader;
import org.apache.flink.core.execution.DetachedJobExecutionResult;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.JobListener;
import org.apache.flink.core.execution.PipelineExecutor;
import org.apache.flink.core.execution.PipelineExecutorFactory;
import org.apache.flink.core.execution.PipelineExecutorServiceLoader;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.scheduler.ClusterDatasetCorruptedException;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.source.ContinuousFileReaderOperatorFactory;
import org.apache.flink.streaming.api.functions.source.FileProcessingMode;
import org.apache.flink.streaming.api.functions.source.TimestampedFileInputSplit;
import org.apache.flink.streaming.api.functions.source.legacy.ContinuousFileMonitoringFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FileMonitoringFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FileReadFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FromElementsFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FromIteratorFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FromSplittableIteratorFunction;
import org.apache.flink.streaming.api.functions.source.legacy.InputFormatSourceFunction;
import org.apache.flink.streaming.api.functions.source.legacy.ParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.legacy.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SocketTextStreamFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.functions.source.legacy.StatefulSequenceSource;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamGraphGenerator;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.api.operators.collect.CollectResultIterator;
import org.apache.flink.streaming.api.transformations.CacheTransformation;
import org.apache.flink.util.AbstractID;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SplittableIterator;
import org.apache.flink.util.StringUtils;
import org.apache.flink.util.TernaryBoolean;
import org.apache.flink.util.Utils;
import org.apache.flink.util.WrappingRuntimeException;

import javax.annotation.Nullable;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * StreamExecutionEnvironment 是流式程序执行的上下文环境 :
 *    - {@link LocalStreamEnvironment} 会在当前 JVM 中执行，
 *    - {@link RemoteStreamEnvironment} 会在远程环境中执行。
 *
 * 该环境提供了控制作业执行的方法（例如设置并行度或容错/checkpoint参数），以及与外部世界交互的方法（数据访问）。
 */
@Public
public class StreamExecutionEnvironment implements AutoCloseable {

    private final List<CollectResultIterator<?>> collectIterators = new ArrayList<>();

    @Internal
    public void registerCollectIterator(CollectResultIterator<?> iterator) {
        collectIterators.add(iterator);
    }

    /** 上下文环境（默认为本地环境，如果通过命令行调用则为集群环境）。*/
    private static StreamExecutionEnvironmentFactory contextEnvironmentFactory = null;

    /** 用于存储 {@link StreamExecutionEnvironmentFactory} 的 ThreadLocal 变量 */
    private static final ThreadLocal<StreamExecutionEnvironmentFactory> threadLocalContextEnvironmentFactory = new ThreadLocal<>();

    /** 创建本地环境时使用的默认并行度 */
    private static int defaultLocalParallelism = Runtime.getRuntime().availableProcessors();  // 用于获取JVM可用处理器的核心数

    // ------------------------------------------------------------------------

    /** 此环境的执行配置. */
    protected final ExecutionConfig config;

    /** 控制 checkpoint 行为的设置。. */
    protected final CheckpointConfig checkpointCfg;

    /**
     * 目前，配置分散在多个成员变量和类中，例如 {@link ExecutionConfig} 或 {@link CheckpointConfig}。
     * 这种架构使得在其他 API 中处理/合并/丰富配置或限制访问变得相当困难。
     *
     * 从长远来看，这个 {@link Configuration} 对象应该成为与 DataStream API 相关的新增 {@link ConfigOption} 的真实来源。
     * 请确保同时更新 {@link #configure(ReadableConfig, ClassLoader)}。
     */
    protected final Configuration configuration;


    // 已注册的算子转换列表
    protected final List<Transformation<?>> transformations = new ArrayList<>();

    // 缓存的中间结果
    private final Map<AbstractID, CacheTransformation<?>> cachedTransformations = new HashMap<>();

    /** 目前我们无法将此字段迁移到配置中。因为此对象字段通过 getter 方法暴露给用户，可以直接访问和修改，允许外部修改。*/
    protected final List<Tuple2<String, DistributedCache.DistributedCacheEntry>> cacheFile = new ArrayList<>();

    private final PipelineExecutorServiceLoader executorServiceLoader;

    private final ClassLoader userClassloader;    // 用户类加载器

    private final List<JobListener> jobListeners = new ArrayList<>();

    // 记录 slot共享组 及其对应的细粒度 ResourceProfile
    private final Map<String, ResourceProfile> slotSharingGroupResources = new HashMap<>();

    // --------------------------------------------------------------------------------------------
    // 构造器
    // --------------------------------------------------------------------------------------------

    public StreamExecutionEnvironment() {
        this(new Configuration());
        // 不幸的是，StreamExecutionEnvironment 总是（隐式）有一个公共构造函数。
        // 这个构造函数没有用，因为执行环境不能用于执行。我们保留它是为了满足二进制兼容性检查的需要。
    }

    /**
     * 创建一个新的 {@link StreamExecutionEnvironment}，它将使用给定的 {@link Configuration} 来配置 {@link PipelineExecutor}。
     */
    @PublicEvolving
    public StreamExecutionEnvironment(final Configuration configuration) {
        this(configuration, null);
    }

    /**
     * 创建一个新的 {@link StreamExecutionEnvironment}，它将使用给定的 {@link Configuration}
     * 来配置 {@link PipelineExecutor}。
     *
     *  此外，此构造函数允许指定用户代码的 {@link ClassLoader}。
     */
    @PublicEvolving
    public StreamExecutionEnvironment(
            final Configuration configuration, final ClassLoader userClassloader) {
        this(new DefaultExecutorServiceLoader(), configuration, userClassloader);
    }

    /**
     * 创建一个新的 {@link StreamExecutionEnvironment}，它将使用给定的 {@link Configuration}
     * 来配置 {@link PipelineExecutor}。
     *
     * 此外，此构造函数允许指定 {@link PipelineExecutorServiceLoader} 和用户代码的 {@link ClassLoader}。
     */
    @PublicEvolving
    public StreamExecutionEnvironment(
            final PipelineExecutorServiceLoader executorServiceLoader,
            final Configuration configuration,
            final ClassLoader userClassloader) {
        this.executorServiceLoader = checkNotNull(executorServiceLoader);
        this.configuration = new Configuration(checkNotNull(configuration));
        this.config = new ExecutionConfig(this.configuration);
        this.checkpointCfg = new CheckpointConfig(this.configuration);
        this.userClassloader =
                userClassloader == null ? getClass().getClassLoader() : userClassloader;

        // 作业或算子的配置可以在以下位置指定：
        //     i) 在算子级别，例如通过 SingleOutputStreamOperator.setParallelism() 设置并行度
        //     ii) 通过编程方式，例如使用 env.setRestartStrategy() 方法
        //     iii) 在此处传递的配置中
        //
        // 如果在多个位置指定，优先级顺序如上所述。
        //
        // 因此，在此处覆盖执行配置的默认值是安全的，因为所有其他方式都假定环境已经实例化，
        // 所以它们会覆盖此处传递的值。
        this.configure(this.configuration, this.userClassloader);
    }

    protected ClassLoader getUserClassloader() {
        return userClassloader;
    }

    /** Gets the config object. */
    public ExecutionConfig getConfig() {
        return config;
    }

    /**
     * Get the list of cached files that were registered for distribution among the task managers.
     */
    public List<Tuple2<String, DistributedCache.DistributedCacheEntry>> getCachedFiles() {
        return cacheFile;
    }

    /** Gets the config JobListeners. */
    @PublicEvolving
    public List<JobListener> getJobListeners() {
        return jobListeners;
    }

    /**
     * 设置通过此环境执行的操作的并行度。在此处设置并行度为 x 将导致所有算子（如 map、batchReduce）以 x 个并行实例运行。
     * 此方法会覆盖此环境的默认并行度。
     * {@link LocalStreamEnvironment} 默认使用等于硬件上下文数量（CPU 核心/线程）的值。当通过命令行客户端从 JAR 文件执行程序时，默认并行度是为该设置配置的值。
     *
     * @param parallelism The parallelism
     */
    public StreamExecutionEnvironment setParallelism(int parallelism) {
        config.setParallelism(parallelism);
        return this;
    }

    /**
     * 设置应用程序的运行时执行模式（参见 {@link RuntimeExecutionMode}）。
     * 这等同于在应用程序的配置文件中设置 {@code execution.runtime-mode}。
     *
     * 我们建议用户不要使用此方法，而是在提交应用程序时使用命令行设置 {@code execution.runtime-mode},
     * 保持应用程序代码无配置可以提供更大的灵活性，因为同一应用程序将能够在任何执行模式下执行。
     *
     * @param executionMode the desired execution mode.
     * @return The execution environment of your application.
     */
    @PublicEvolving
    public StreamExecutionEnvironment setRuntimeMode(final RuntimeExecutionMode executionMode) {
        checkNotNull(executionMode);
        configuration.set(ExecutionOptions.RUNTIME_MODE, executionMode);
        return this;
    }

    /**
     * 【中文】设置程序定义的最大并行度。上限（包含）是 Short.MAX_VALUE + 1。
     * 最大并行度指定了动态扩展的上限。它还定义了用于分区状态的键组数量。
     *
     * @param maxParallelism Maximum degree of parallelism to be used for the program., with {@code
     *     0 < maxParallelism <= 2^15}.
     */
    public StreamExecutionEnvironment setMaxParallelism(int maxParallelism) {
        Preconditions.checkArgument(maxParallelism > 0
                        && maxParallelism <= KeyGroupRangeAssignment.UPPER_BOUND_MAX_PARALLELISM,
                "maxParallelism is out of bounds 0 < maxParallelism <= "
                        + KeyGroupRangeAssignment.UPPER_BOUND_MAX_PARALLELISM + ". Found: "
                        + maxParallelism);

        config.setMaxParallelism(maxParallelism);
        return this;
    }

    /**
     * 注册一个槽位共享组及其资源规格。
     *
     * 请注意，槽位共享组向调度器提示分组的算子可以部署到共享槽位中。
     * 但不能保证调度器总是将分组的算子部署在一起。
     * 如果分组的算子被部署到单独的槽位中，槽位资源将从指定的组要求中派生。
     *
     * @param slotSharingGroup which contains name and its resource spec.
     */
    @PublicEvolving
    public StreamExecutionEnvironment registerSlotSharingGroup(SlotSharingGroup slotSharingGroup) {
        final ResourceSpec resourceSpec =
                SlotSharingGroupUtils.extractResourceSpec(slotSharingGroup);
        if (!resourceSpec.equals(ResourceSpec.UNKNOWN)) {
            this.slotSharingGroupResources.put(
                    slotSharingGroup.getName(),
                    ResourceProfile.fromResourceSpec(resourceSpec, MemorySize.ZERO));
        }
        return this;
    }

    /**
     * 获取操作默认执行的并行度。操作可以单独覆盖此值以使用特定的并行度。
     * @return The parallelism used by operations, unless they override that value.
     */
    public int getParallelism() {
        return config.getParallelism();
    }

    /**
     * 【中文】获取为程序定义的最大并行度。
     * 最大并行度指定了动态扩展的上限。它还定义了用于分区状态的键组数量。
     *
     * @return Maximum degree of parallelism
     */
    public int getMaxParallelism() {
        return config.getMaxParallelism();
    }

    /**
     * 【中文】设置输出缓冲区刷新的最大时间频率（毫秒）。
     * 默认情况下，输出缓冲区会频繁刷新以提供低延迟并帮助提供流畅的开发体验。
     * 设置此参数可以产生三种逻辑模式：
     *
     * <ul>
     *   <li>正整数会按该整数周期性触发刷新
     *   <li>0 会在每条记录后触发刷新，从而最小化延迟
     *   <li>-1 仅在输出缓冲区满时触发刷新，从而最大化吞吐量
     * </ul>
     *
     * @param timeoutMillis The maximum time between two output flushes.
     */
    public StreamExecutionEnvironment setBufferTimeout(long timeoutMillis) {
        if (timeoutMillis < ExecutionOptions.DISABLED_NETWORK_BUFFER_TIMEOUT) {
            throw new IllegalArgumentException("Timeout of buffer must be non-negative or -1");
        }

        if (timeoutMillis == ExecutionOptions.DISABLED_NETWORK_BUFFER_TIMEOUT) {
            this.configuration.set(ExecutionOptions.BUFFER_TIMEOUT_ENABLED, false);
        } else {
            this.configuration.set(ExecutionOptions.BUFFER_TIMEOUT, Duration.ofMillis(timeoutMillis));
        }
        return this;
    }

    /**
     * 【中文】获取输出缓冲区刷新的最大时间频率（毫秒）。
     * 有关极值的说明，请参见 {@link #setBufferTimeout(long)}。
     *
     * @return The timeout of the buffer.
     */
    public long getBufferTimeout() {
        return this.configuration.get(ExecutionOptions.BUFFER_TIMEOUT_ENABLED)
                ? this.configuration.get(ExecutionOptions.BUFFER_TIMEOUT).toMillis()
                : ExecutionOptions.DISABLED_NETWORK_BUFFER_TIMEOUT;
    }

    /**
     * 【中文】禁用流式算子的算子链。算子链允许非 shuffle 操作位于同一线程中，完全避免序列化和反序列化。
     *
     * @return StreamExecutionEnvironment with chaining disabled.
     */
    @PublicEvolving
    public StreamExecutionEnvironment disableOperatorChaining() {
        this.configuration.set(PipelineOptions.OPERATOR_CHAINING, false);
        return this;
    }

    /**
     * 【中文】返回是否启用了算子链。
     * @return {@code true} if chaining is enabled, false otherwise.
     */
    @PublicEvolving
    public boolean isChainingEnabled() {
        return this.configuration.get(PipelineOptions.OPERATOR_CHAINING);
    }

    @PublicEvolving
    public boolean isChainingOfOperatorsWithDifferentMaxParallelismEnabled() {
        return this.configuration.get(
                PipelineOptions.OPERATOR_CHAINING_CHAIN_OPERATORS_WITH_DIFFERENT_MAX_PARALLELISM);
    }

    // ------------------------------------------------------------------------
    //  Checkpointing Settings
    // ------------------------------------------------------------------------

    /**
     * 【中文】获取检查点配置，它定义了检查点间隔、检查点之间的延迟等值。
     *
     * @return The checkpoint config.
     */
    public CheckpointConfig getCheckpointConfig() {
        return checkpointCfg;
    }

    /**
     * 【中文】为流式作业启用检查点。流式数据流的分布式状态将定期快照。
     * 如果发生故障，流式数据流将从最新完成的检查点重新启动。此方法选择 {@link CheckpointingMode#EXACTLY_ONCE} 保证。
     *
     * 作业会在给定的时间间隔内定期绘制检查点。状态将存储在配置的状态后端中。
     *
     * 注意：目前不完全支持对迭代流式数据流进行检查点。因此，如果启用检查点，迭代作业将不会启动。
     *
     * @param interval Time interval between state checkpoints in milliseconds.
     */
    public StreamExecutionEnvironment enableCheckpointing(long interval) {
        checkpointCfg.setCheckpointInterval(interval);
        return this;
    }

    /**
     * 为流式作业启用检查点。流式数据流的分布式状态将定期快照。
     * 如果发生故障，流式数据流将从最新完成的检查点重新启动。
     *
     * <p>作业会在给定的时间间隔内定期绘制检查点。系统使用给定的 {@link CheckpointingMode}
     * 进行检查点（"精确一次" vs "至少一次"）。状态将存储在配置的状态后端中。
     *
     * <p>注意：目前不完全支持对迭代流式数据流进行检查点。因此，如果启用检查点，迭代作业将不会启动。
     *
     * @param interval 状态检查点之间的时间间隔（毫秒）。
     * @param mode 检查点模式，在"精确一次"和"至少一次"保证之间选择。
     */
    @Deprecated
    public StreamExecutionEnvironment enableCheckpointing(
            long interval, org.apache.flink.streaming.api.CheckpointingMode mode) {
        checkpointCfg.setCheckpointingMode(mode);
        checkpointCfg.setCheckpointInterval(interval);
        return this;
    }

    public StreamExecutionEnvironment enableCheckpointing(long interval, CheckpointingMode mode) {
        checkpointCfg.setCheckpointingConsistencyMode(mode);
        checkpointCfg.setCheckpointInterval(interval);
        return this;
    }

    /**
     * 返回检查点间隔，如果禁用检查点则返回 -1。
     *
     * @return The checkpointing interval or -1
     */
    public long getCheckpointInterval() {
        return checkpointCfg.getCheckpointInterval();
    }

    /** Returns whether unaligned checkpoints are enabled. */
    @PublicEvolving
    public boolean isUnalignedCheckpointsEnabled() {
        return checkpointCfg.isUnalignedCheckpointsEnabled();
    }

    /** 返回是否启用了非对齐检查点。. */
    @PublicEvolving
    public boolean isForceUnalignedCheckpoints() {
        return checkpointCfg.isForceUnalignedCheckpoints();
    }

    /**
     * 【中文】返回检查点一致性模式（精确一次 vs. 至少一次）。
     *
     * @return The checkpoint mode
     * @deprecated Use {@link #getCheckpointingConsistencyMode()} instead.
     */
    @Deprecated
    public org.apache.flink.streaming.api.CheckpointingMode getCheckpointingMode() {
        return checkpointCfg.getCheckpointingMode();
    }

    /**
     * 【中文】返回检查点一致性模式（精确一次 vs. 至少一次）。
     *
     * @return The checkpoint mode
     */
    public CheckpointingMode getCheckpointingConsistencyMode() {
        return checkpointCfg.getCheckpointingConsistencyMode();
    }

    /**
     * 为当前状态后端启用changeloge。
     * 此changelog允许算子以非常细粒度的方式持久化状态变更。
     *
     * 目前，changelog仅适用于keyed state，因此non-keyed operator state和channel state照常持久化。
     *
     *  这里的"state"指的是"keyed state"。详细信息如下：
     *
     * <p> 有状态算子将状态变更写入该日志（记录状态），同时将它们应用到 RocksDB 或内存哈希表中的状态表。
     * <p> 一旦日志中的变更到达持久checkpoint存储，算子就可以确认checkpoint。
     * <p> 状态表会定期持久化，独立于checkpoint。我们称之为checkpoint存储上的状态物化。
     * <p> 一旦状态在检查点存储上物化，状态变更日志就可以截断到相应的点。
     *
     * <p>它建立了一种方法，可以大幅减少跨状态后端的流式应用程序的检查点间隔。
     * 有关更多详细信息，请查看 FLIP-158。
     *
     * <p>如果未显式调用此方法，则表示对启用变更日志没有偏好。
     * 变更日志启用的配置将在不同的配置级别（作业/本地/集群）中覆盖。
     *
     * @param enabled 如果为 true，则显式启用状态后端的变更日志，否则禁用变更日志。
     * @return StreamExecutionEnvironment 本身，以允许链式调用函数。
     * @see #isChangelogStateBackendEnabled()
     */
    @PublicEvolving
    public StreamExecutionEnvironment enableChangelogStateBackend(boolean enabled) {
        configuration.set(StateChangelogOptions.ENABLE_STATE_CHANGE_LOG, enabled);
        return this;
    }

    /**
     * 获取状态后端变更日志的启用状态
     * @see #enableChangelogStateBackend(boolean)
     */
    @PublicEvolving
    public TernaryBoolean isChangelogStateBackendEnabled() {
        return this.configuration
                .getOptional(StateChangelogOptions.ENABLE_STATE_CHANGE_LOG)
                .map(TernaryBoolean::fromBoolean)
                .orElse(TernaryBoolean.UNDEFINED);
    }

    /**
     * 设置默认保存点目录，如果触发时未明确提供，保存点将写入该目录。
     *
     * @return This StreamExecutionEnvironment itself, to allow chaining of function calls.
     * @see #getDefaultSavepointDirectory()
     */
    @PublicEvolving
    public StreamExecutionEnvironment setDefaultSavepointDirectory(String savepointDirectory) {
        this.configuration.set(
                CheckpointingOptions.SAVEPOINT_DIRECTORY,
                Preconditions.checkNotNull(savepointDirectory));
        return this;
    }

    @PublicEvolving
    public StreamExecutionEnvironment setDefaultSavepointDirectory(URI savepointDirectory) {
        Preconditions.checkNotNull(savepointDirectory);
        return setDefaultSavepointDirectory(savepointDirectory.getPath());
    }

    @PublicEvolving
    public StreamExecutionEnvironment setDefaultSavepointDirectory(Path savepointDirectory) {
        Preconditions.checkNotNull(savepointDirectory);
        setDefaultSavepointDirectory(savepointDirectory.getPath());
        return this;
    }

    /**
     * 获取此作业的默认保存点目录.
     */
    @Nullable
    @PublicEvolving
    public Path getDefaultSavepointDirectory() {
        String path = this.configuration.get(CheckpointingOptions.SAVEPOINT_DIRECTORY);
        return path == null ? null : new Path(path);
    }

    // --------------------------------------------------------------------------------------------
    //  Time characteristic
    // --------------------------------------------------------------------------------------------

    /**
     * 设置 {@link ReadableConfig} 中包含的所有相关选项。
     * 它将重新配置 {@link StreamExecutionEnvironment}、{@link ExecutionConfig} 和 {@link CheckpointConfig}。
     *
     * 仅当在 {@code configuration} 中设置了相应选项时，它才会更改设置的值。如果键不存在，字段的当前值将保持不变。
     *
     * @param configuration a configuration to read the values from
     */
    @PublicEvolving
    public void configure(ReadableConfig configuration) {
        configure(configuration, userClassloader);
    }

    /**
     * 【中文】设置 {@link ReadableConfig} 中包含的所有相关选项。
     * 它将重新配置 {@link StreamExecutionEnvironment}、{@link ExecutionConfig} 和 {@link CheckpointConfig}。
     *
     * 仅当在 {@code configuration} 中设置了相应选项时，它才会更改设置的值。
     * 如果键不存在，字段的当前值将保持不变。
     * @param configuration a configuration to read the values from
     * @param classLoader a class loader to use when loading classes
     */
    @PublicEvolving
    public void configure(ReadableConfig configuration, ClassLoader classLoader) {
        this.configuration.addAll(Configuration.fromMap(configuration.toMap()));

        configuration.getOptional(DeploymentOptions.JOB_LISTENERS)
                .ifPresent(listeners -> registerCustomListeners(classLoader, listeners));

        configuration.getOptional(PipelineOptions.CACHED_FILES)
                .ifPresent(
                        f -> {
                            this.cacheFile.clear();
                            this.cacheFile.addAll(DistributedCache.parseCachedFilesFromString(f));
                        });

        config.configure(configuration, classLoader);
        checkpointCfg.configure(configuration);
    }

    private void registerCustomListeners(
            final ClassLoader classLoader, final List<String> listeners) {
        for (String listener : listeners) {
            try {
                final JobListener jobListener =
                        InstantiationUtil.instantiate(listener, JobListener.class, classLoader);
                jobListeners.add(jobListener);
            } catch (FlinkException e) {
                throw new WrappingRuntimeException("Could not load JobListener : " + listener, e);
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    // Data stream creations
    // --------------------------------------------------------------------------------------------

    /**
     * 【中文】创建一个包含给定元素的新数据流。元素必须都是相同类型，例如，都是 {@link String} 或 {@link Integer}。
     *
     * 框架将尝试从元素中确定确切的类型。对于泛型元素，可能需要通过
     * {@link #fromData(org.apache.flink.api.common.typeinfo.TypeInformation, OUT...)} 手动提供类型信息。
     *
     * 注意：默认情况下，这会创建一个非并行数据流源（并行度为 1）。可以通过结果上的 {@code setParallelism()} 调整并行度。
     *
     * @param data The array of elements to create the data stream from.
     * @param <OUT> The type of the returned data stream
     * @return The data stream representing the given array of elements
     */
    @SafeVarargs
    public final <OUT> DataStreamSource<OUT> fromData(OUT... data) {
        if (data.length == 0) {
            throw new IllegalArgumentException(
                    "fromElements needs at least one element as argument");
        }

        TypeInformation<OUT> typeInfo;  // 当前类的类型系统
        try {
            typeInfo = TypeExtractor.getForObject(data[0]);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Could not create TypeInformation for type "
                            + data[0].getClass().getName()
                            + "; please specify the TypeInformation manually via "
                            + "StreamExecutionEnvironment#fromData(Collection, TypeInformation)",
                    e);
        }
        return fromData(Arrays.asList(data), typeInfo);
    }

    /**
     * 创建一个包含给定元素的新数据流。元素应该与 {@code typeInfo} 类型相同或是其子类。
     * 元素序列不能为空。
     *
     * <p>注意：默认情况下，这会创建一个非并行数据流源（并行度为 1）。
     * 可以通过结果上的 {@code setParallelism()} 调整并行度。
     *
     * @param typeInfo 元素的类型信息。
     * @param data 用于创建数据流的元素数组。
     * @param <OUT> 返回的数据流的类型
     * @return 表示给定元素数组的数据流
     */
    @SafeVarargs
    public final <OUT> DataStreamSource<OUT> fromData(TypeInformation<OUT> typeInfo, OUT... data) {
        if (data.length == 0) {
            throw new IllegalArgumentException("fromElements needs at least one element as argument");
        }
        return fromData(Arrays.asList(data), typeInfo);
    }

    /**
     * 创建一个包含给定元素的新数据流。框架将根据用户提供的基础类型确定类型。
     * 元素应该与基础类型相同或是基础类型的子类。元素序列不能为空。
     *
     * 注意：默认情况下，这会创建一个非并行数据流源（并行度为 1）。
     * 可以通过结果上的 {@code setParallelism()} 调整并行度。
     *
     */
    public <OUT> DataStreamSource<OUT> fromData(Collection<OUT> data, TypeInformation<OUT> typeInfo) {

        Preconditions.checkNotNull(data, "Collection must not be null");

        FromElementsGeneratorFunction<OUT> generatorFunction = new FromElementsGeneratorFunction<>(typeInfo, getConfig(), data);

        DataGeneratorSource<OUT> generatorSource = new DataGeneratorSource<>(generatorFunction, data.size(), typeInfo);

        return fromSource(generatorSource, WatermarkStrategy.forMonotonousTimestamps(), "Collection Source")
                .setParallelism(1);
    }

    @SafeVarargs
    public final <OUT> DataStreamSource<OUT> fromData(Class<OUT> type, OUT... data) {
        if (data.length == 0) {
            throw new IllegalArgumentException(
                    "fromElements needs at least one element as argument");
        }

        TypeInformation<OUT> typeInfo;
        try {
            typeInfo = TypeExtractor.getForClass(type);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Could not create TypeInformation for type "
                            + type.getName()
                            + "; please specify the TypeInformation manually via "
                            + "StreamExecutionEnvironment#fromData(Collection, TypeInformation)",
                    e);
        }
        return fromData(Arrays.asList(data), typeInfo);
    }

    public <OUT> DataStreamSource<OUT> fromData(Collection<OUT> data) {
        TypeInformation<OUT> typeInfo = extractTypeInfoFromCollection(data);
        return fromData(data, typeInfo);
    }

    @SafeVarargs
    @Deprecated
    public final <OUT> DataStreamSource<OUT> fromElements(OUT... data) {
        if (data.length == 0) {
            throw new IllegalArgumentException(
                    "fromElements needs at least one element as argument");
        }

        TypeInformation<OUT> typeInfo;
        try {
            typeInfo = TypeExtractor.getForObject(data[0]);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Could not create TypeInformation for type "
                            + data[0].getClass().getName()
                            + "; please specify the TypeInformation manually via "
                            + "StreamExecutionEnvironment#fromElements(Collection, TypeInformation)",
                    e);
        }
        return fromCollection(Arrays.asList(data), typeInfo);
    }

    @SafeVarargs
    @Deprecated
    public final <OUT> DataStreamSource<OUT> fromElements(Class<OUT> type, OUT... data) {
        if (data.length == 0) {
            throw new IllegalArgumentException(
                    "fromElements needs at least one element as argument");
        }

        TypeInformation<OUT> typeInfo;
        try {
            typeInfo = TypeExtractor.getForClass(type);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Could not create TypeInformation for type "
                            + type.getName()
                            + "; please specify the TypeInformation manually via "
                            + "StreamExecutionEnvironment#fromElements(Collection, TypeInformation)",
                    e);
        }
        return fromCollection(Arrays.asList(data), typeInfo);
    }

    public <OUT> DataStreamSource<OUT> fromCollection(Collection<OUT> data) {
        TypeInformation<OUT> typeInfo = extractTypeInfoFromCollection(data);
        return fromCollection(data, typeInfo);
    }

    public <OUT> DataStreamSource<OUT> fromCollection(
            Collection<OUT> data, TypeInformation<OUT> typeInfo) {
        Preconditions.checkNotNull(data, "Collection must not be null");

        // must not have null elements and mixed elements
        FromElementsFunction.checkCollection(data, typeInfo.getTypeClass());

        SourceFunction<OUT> function = new FromElementsFunction<>(data);
        return addSource(function, "Collection Source", typeInfo, Boundedness.BOUNDED)
                .setParallelism(1);
    }


    public <OUT> DataStreamSource<OUT> fromCollection(Iterator<OUT> data, Class<OUT> type) {
        return fromCollection(data, TypeExtractor.getForClass(type));
    }

    private static <OUT> TypeInformation<OUT> extractTypeInfoFromCollection(Collection<OUT> data) {
        Preconditions.checkNotNull(data, "Collection must not be null");
        if (data.isEmpty()) {
            throw new IllegalArgumentException("Collection must not be empty");
        }

        OUT first = data.iterator().next();
        if (first == null) {
            throw new IllegalArgumentException("Collection must not contain null elements");
        }

        TypeInformation<OUT> typeInfo;
        try {
            typeInfo = TypeExtractor.getForObject(first);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Could not create TypeInformation for type "
                            + first.getClass()
                            + "; please specify the TypeInformation manually via the version of the "
                            + "method that explicitly accepts it as an argument.",
                    e);
        }
        return typeInfo;
    }

    /**
     * 创建一个包含数字序列的新数据流。这是一个并行源，如果手动将并行度设置为 {@code 1}
     * （使用 {@link org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator#setParallelism(int)}），
     * 生成的元素序列将是有序的。
     *
     * @param from 起始数字（包含）
     * @param to 结束数字（包含）
     * @return 一个数据流，包含 [from, to] 区间内的所有数字
     * @deprecated 请使用 {@link #fromSequence(long, long)} 代替，以创建包含
     *     {@link org.apache.flink.api.connector.source.lib.NumberSequenceSource} 的新数据流。
     */
    @Deprecated
    public DataStreamSource<Long> generateSequence(long from, long to) {
        if (from > to) {
            throw new IllegalArgumentException(
                    "Start of sequence must not be greater than the end");
        }
        return addSource(new StatefulSequenceSource(from, to), "Sequence Source (Deprecated)");
    }

    /**
     * 创建一个包含数字序列（long 类型）的新数据流，对于测试和只需要任意类型的 N 个事件流的情况很有用。
     *
     * 生成的源将序列拆分为与并行源读取器数量相同的并行子序列。每个子序列将按顺序生成。
     * 如果并行度限制为 1，源将按顺序生成一个序列。
     *
     * 此源始终是有界的。对于非常长的序列（例如覆盖整个 long 整数值域），您可能需要考虑以流式方式执行应用程序，因为结束边界相当遥远。
     *
     * 如果需要对创建的源进行更多控制，请将 {@link #fromSource(Source, WatermarkStrategy, String)}与 {@link NumberSequenceSource} 一起使用。
     * 例如，如果您想设置 {@link WatermarkStrategy}。
     *
     * @param from The number to start at (inclusive)
     * @param to The number to stop at (inclusive)
     */
    public DataStreamSource<Long> fromSequence(long from, long to) {
        if (from > to) {
            throw new IllegalArgumentException(
                    "Start of sequence must not be greater than the end");
        }
        return fromSource(
                new NumberSequenceSource(from, to),
                WatermarkStrategy.noWatermarks(),
                "Sequence Source");
    }



    public <OUT> DataStreamSource<OUT> fromCollection(
            Iterator<OUT> data, TypeInformation<OUT> typeInfo) {
        Preconditions.checkNotNull(data, "The iterator must not be null");

        SourceFunction<OUT> function = new FromIteratorFunction<>(data);
        return addSource(function, "Collection Source", typeInfo, Boundedness.BOUNDED);
    }

    public <OUT> DataStreamSource<OUT> fromParallelCollection(
            SplittableIterator<OUT> iterator, Class<OUT> type) {
        return fromParallelCollection(iterator, TypeExtractor.getForClass(type));
    }

    public <OUT> DataStreamSource<OUT> fromParallelCollection(
            SplittableIterator<OUT> iterator, TypeInformation<OUT> typeInfo) {
        return fromParallelCollection(iterator, typeInfo, "Parallel Collection Source");
    }

    // private helper for passing different names
    private <OUT> DataStreamSource<OUT> fromParallelCollection(
            SplittableIterator<OUT> iterator, TypeInformation<OUT> typeInfo, String operatorName) {
        return addSource(
                new FromSplittableIteratorFunction<>(iterator),
                operatorName,
                typeInfo,
                Boundedness.BOUNDED);
    }

    /**
     * 根据给定的 {@link FileInputFormat} 读取用户指定的 {@code filePath} 的内容。
     *
     * <p>由于所有数据流都需要关于其类型的特定信息，此方法需要确定输入格式生成的数据类型。
     *
     * 它将尝试通过反射来确定数据类型，除非输入格式实现了 {@link org.apache.flink.api.java.typeutils.ResultTypeQueryable} 接口。
     * 在后一种情况下，此方法将调用 {@link org.apache.flink.api.java.typeutils.ResultTypeQueryable#getProducedType()} 方法来确定输入格式生成的数据类型。
     *
     * <p><b>关于检查点的说明：</b>数据源监控路径，创建要处理的
     * {@link org.apache.flink.core.fs.FileInputSplit FileInputSplits}，将它们转发给下游读取器以读取实际数据，然后退出，而不等待读取器完成读取。
     * 这意味着在数据源退出后不会再转发检查点屏障，因此在那之后不会有检查点。
     *
     * @param filePath 文件的路径，作为 URI（例如，"file:///some/local/file" 或 "hdfs://host:port/file/path"）
     * @param inputFormat 用于创建数据流的输入格式
     * @param <OUT> 返回的数据流的类型
     * @return 表示从给定文件读取的数据的数据流
     * @deprecated 请使用 {@code
     *     FileSource#forRecordStreamFormat()/forBulkFileFormat()/forRecordFileFormat()}。
     *     使用简单的 {@code TextLineInputFormat} 读取文件的示例：
     *     <pre>{@code
     *           FileSource<String> source =
     *                  FileSource.forRecordStreamFormat(
     *                     new TextLineInputFormat(), new Path("/foo/bar")).build();
     *     }</pre>
     */
    @Deprecated
    public <OUT> DataStreamSource<OUT> readFile(FileInputFormat<OUT> inputFormat, String filePath) {
        return readFile(inputFormat, filePath, FileProcessingMode.PROCESS_ONCE, -1);
    }

    /**
     * 根据给定的 {@link FileInputFormat} 读取用户指定的 {@code filePath} 的内容。
     * 取决于提供的 {@link FileProcessingMode}。
     *
     * <p>参见 {@link #readFile(FileInputFormat, String, FileProcessingMode, long)}
     *
     * @param inputFormat 用于创建数据流的输入格式
     * @param filePath 文件的路径，作为 URI（例如，"file:///some/local/file" 或 "hdfs://host:port/file/path"）
     * @param watchType 数据源应该操作的模式，即监控路径并响应新数据，或处理一次后退出
     * @param interval 在定期路径监控的情况下，指定连续路径扫描之间的间隔（以毫秒为单位）
     * @param filter 要从处理中排除的文件
     * @param <OUT> 返回的数据流的类型
     * @return 表示从给定文件读取的数据的数据流
     * @deprecated 使用 {@link FileInputFormat#setFilesFilter(FilePathFilter)} 设置过滤器，
     *     并使用 {@link StreamExecutionEnvironment#readFile(FileInputFormat, String, FileProcessingMode, long)}
     */
    @PublicEvolving
    @Deprecated
    public <OUT> DataStreamSource<OUT> readFile(
            FileInputFormat<OUT> inputFormat,
            String filePath,
            FileProcessingMode watchType,
            long interval,
            FilePathFilter filter) {
        inputFormat.setFilesFilter(filter);

        TypeInformation<OUT> typeInformation;
        try {
            typeInformation = TypeExtractor.getInputFormatTypes(inputFormat);
        } catch (Exception e) {
            throw new InvalidProgramException(
                    "The type returned by the input format could not be "
                            + "automatically determined. Please specify the TypeInformation of the produced type "
                            + "explicitly by using the 'createInput(InputFormat, TypeInformation)' method instead.");
        }
        return readFile(inputFormat, filePath, watchType, interval, typeInformation);
    }

    /**
     * 根据给定的 {@link FileInputFormat} 读取用户指定的 {@code filePath} 的内容
     * 。
     * 根据提供的 {@link FileProcessingMode}:
     *   - 数据源可能会定期监控（每 {@code interval} 毫秒）路径以获取新数据（{@link FileProcessingMode#PROCESS_CONTINUOUSLY}）
     *   或者处理一次路径中当前的数据然后退出（{@link FileProcessingMode#PROCESS_ONCE}）。
     *
     *   此外，如果路径包含不需要处理的文件，用户可以指定自定义的 {@link FilePathFilter}。
     *   作为默认实现，你可以使用 {@link FilePathFilter#createDefaultFilter()}。
     *
     * <p>由于所有数据流都需要关于其类型的特定信息，此方法需要确定输入格式生成的数据类型。
     * 它将尝试通过反射来确定数据类型，除非输入格式实现了 {@link org.apache.flink.api.java.typeutils.ResultTypeQueryable} 接口。
     * 在后一种情况下，此方法将调用 {@link org.apache.flink.api.java.typeutils.ResultTypeQueryable#getProducedType()}
     * 方法来确定输入格式生成的数据类型。
     *
     * <p><b>关于检查点的说明：
     *  </b>如果 {@code watchType} 设置为 {@link FileProcessingMode#PROCESS_ONCE}，数据源会监控路径<b>一次</b>，
     *  创建要处理的 {@link org.apache.flink.core.fs.FileInputSplit FileInputSplits}，将它们转发给下游读取器以读取实际数据，然后退出，而不等待读取器完成读取。
     *  这意味着在数据源退出后不会再转发检查点屏障，因此在那之后不会有检查点。
     *
     * @param inputFormat 用于创建数据流的输入格式
     * @param filePath 文件的路径，作为 URI（例如，"file:///some/local/file" 或 "hdfs://host:port/file/path"）
     * @param watchType 数据源应该操作的模式，即监控路径并响应新数据，或处理一次后退出
     * @param interval 在定期路径监控的情况下，指定连续路径扫描之间的间隔（以毫秒为单位）
     * @param <OUT> 返回的数据流的类型
     * @return 表示从给定文件读取的数据的数据流
     * @deprecated 请使用 {@code
     *     FileSource#forRecordStreamFormat()/forBulkFileFormat()/forRecordFileFormat()}。
     *     使用简单的 {@code TextLineInputFormat} 读取文件的示例：
     *     <pre>{@code
     * FileSource<String> source =
     *        FileSource.forRecordStreamFormat(
     *           new TextLineInputFormat(), new Path("/foo/bar"))
     *        .monitorContinuously(Duration.of(10, SECONDS))
     *        .build();
     * }</pre>
     */
    @Deprecated
    @PublicEvolving
    public <OUT> DataStreamSource<OUT> readFile(
            FileInputFormat<OUT> inputFormat,
            String filePath,
            FileProcessingMode watchType,
            long interval) {

        TypeInformation<OUT> typeInformation;
        try {
            typeInformation = TypeExtractor.getInputFormatTypes(inputFormat);
        } catch (Exception e) {
            throw new InvalidProgramException(
                    "The type returned by the input format could not be "
                            + "automatically determined. Please specify the TypeInformation of the produced type "
                            + "explicitly by using the 'createInput(InputFormat, TypeInformation)' method instead.");
        }
        return readFile(inputFormat, filePath, watchType, interval, typeInformation);
    }

    /**
     * 创建一个数据流，包含系统监控给定路径时创建的文件内容。文件将使用系统的默认字符集读取。
     *
     * @param filePath 文件的路径，作为 URI（例如，"file:///some/local/file" 或 "hdfs://host:port/file/path/"）
     * @param intervalMillis 文件监控的间隔（以毫秒为单位）
     * @param watchType 文件流的监控类型。
     *     当 watchType 为 {@link FileMonitoringFunction.WatchType#ONLY_NEW_FILES} 时，系统仅处理新文件。
     *                    {@link FileMonitoringFunction.WatchType#REPROCESS_WITH_APPENDED} 表示系统 重新处理追加文件的所有内容。
     *                    {@link FileMonitoringFunction.WatchType#PROCESS_ONLY_APPENDED} 表示系统仅处理文件的追加内容。
     * @return 包含给定目录的 DataStream。
     * @deprecated 请使用 {@link #readFile(FileInputFormat, String, FileProcessingMode, long)}。
     */
    @Deprecated
    @SuppressWarnings("deprecation")
    public DataStream<String> readFileStream(String filePath, long intervalMillis, FileMonitoringFunction.WatchType watchType) {

        DataStream<Tuple3<String, Long, Long>> source =
                addSource(new FileMonitoringFunction(filePath, intervalMillis, watchType), "Read File Stream source");

        return source.flatMap(new FileReadFunction());
    }

    /**
     * 根据给定的 {@link FileInputFormat} 读取用户指定的 {@code filePath} 的内容。
     * 根据提供的 {@link FileProcessingMode}，数据源可以定期监控（每 {@code interval} 毫秒）路径中的新数据（{@link FileProcessingMode#PROCESS_CONTINUOUSLY}），
     * 或者处理一次路径中当前的数据然后退出（{@link FileProcessingMode#PROCESS_ONCE}）。此外，如果路径包含不需要处理的文件，用户可以指定自定义的 {@link FilePathFilter}。
     * 作为默认实现，你可以使用 {@link FilePathFilter#createDefaultFilter()}。
     *
     * <p><b>关于检查点的说明：</b>如果 {@code watchType} 设置为 {@link
     * FileProcessingMode#PROCESS_ONCE}，数据源会监控路径<b>一次</b>，创建要处理的
     * {@link org.apache.flink.core.fs.FileInputSplit FileInputSplits}，将它们转发给
     * 下游读取器以读取实际数据，然后退出，而不等待读取器完成读取。这意味着在数据源退出后
     * 不会再转发检查点屏障，因此在那之后不会有检查点。
     *
     * @param inputFormat 用于创建数据流的输入格式
     * @param filePath 文件的路径，作为 URI（例如，"file:///some/local/file" 或
     *     "hdfs://host:port/file/path"）
     * @param watchType 数据源应该运行的模式，即监控路径并响应新数据，或处理一次后退出
     * @param typeInformation 输出流中元素类型的信息
     * @param interval 在定期路径监控的情况下，指定连续路径扫描之间的间隔（毫秒）
     * @param <OUT> 返回的数据流的类型
     * @return 表示从给定文件读取的数据的数据流
     * @deprecated 请使用 {@code
     *     FileSource#forRecordStreamFormat()/forBulkFileFormat()/forRecordFileFormat()}。
     *     使用简单的 {@code TextLineInputFormat} 读取文件的示例：
     *     <pre>{@code
     * FileSource<String> source =
     *        FileSource.forRecordStreamFormat(
     *           new TextLineInputFormat(), new Path("/foo/bar"))
     *        .monitorContinuously(Duration.of(10, SECONDS))
     *        .build();
     * }</pre>
     */
    @Deprecated
    @PublicEvolving
    public <OUT> DataStreamSource<OUT> readFile(
            FileInputFormat<OUT> inputFormat,
            String filePath,
            FileProcessingMode watchType,
            long interval,
            TypeInformation<OUT> typeInformation) {

        Preconditions.checkNotNull(inputFormat, "InputFormat must not be null.");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(filePath),
                "The file path must not be null or blank.");

        inputFormat.setFilePath(filePath);
        return createFileInput(
                inputFormat, typeInformation, "Custom File Source", watchType, interval);
    }

    /**
     * 创建一个新的数据流，包含从套接字无限接收的字符串。
     * 接收的字符串使用系统默认字符集解码。在套接字服务器连接终止时可以启动重试。
     *
     * <p>请注意，套接字本身不会报告中止，因此只有在套接字正常终止时才会启动重试。
     *
     * @param hostname 服务器套接字绑定的主机名
     * @param port 服务器套接字绑定的端口号。端口号为 0 表示端口号自动分配。
     * @param delimiter 将接收的字符串分割成记录的字符
     * @param maxRetry 程序等待临时断开的套接字时的最大重试间隔（秒）。每秒启动一次重连。
     *     数字 0 表示读取器立即终止，负值表示永远重试。
     * @return 包含从套接字接收的字符串的数据流
     * @deprecated 请使用 {@link #socketTextStream(String, int, String, long)} 代替。
     */
    @Deprecated
    public DataStreamSource<String> socketTextStream(
            String hostname, int port, char delimiter, long maxRetry) {
        return socketTextStream(hostname, port, String.valueOf(delimiter), maxRetry);
    }

    @PublicEvolving
    public DataStreamSource<String> socketTextStream(
            String hostname, int port, String delimiter, long maxRetry) {
        return addSource(
                new SocketTextStreamFunction(hostname, port, delimiter, maxRetry), "Socket Stream");
    }

    @Deprecated
    @SuppressWarnings("deprecation")
    public DataStreamSource<String> socketTextStream(String hostname, int port, char delimiter) {
        return socketTextStream(hostname, port, delimiter, 0);
    }

    @PublicEvolving
    public DataStreamSource<String> socketTextStream(String hostname, int port, String delimiter) {
        return socketTextStream(hostname, port, delimiter, 0);
    }

    @PublicEvolving
    public DataStreamSource<String> socketTextStream(String hostname, int port) {
        return socketTextStream(hostname, port, "\n");
    }

    /**
     * 使用 {@link org.apache.flink.api.common.io.InputFormat} 创建输入数据流的通用方法。
     *
     * <p>由于所有数据流都需要关于其类型的特定信息，此方法需要确定输入格式生成的数据类型。
     * 它将尝试通过反射确定数据类型，除非输入格式实现了 {@link
     * org.apache.flink.api.java.typeutils.ResultTypeQueryable} 接口。在后一种情况下，
     * 此方法将调用 {@link org.apache.flink.api.java.typeutils.ResultTypeQueryable#getProducedType()}
     * 方法来确定输入格式生成的数据类型。
     *
     * <p><b>关于检查点的说明：</b>在 {@link FileInputFormat} 的情况下，数据源
     * （执行 {@link ContinuousFileMonitoringFunction}）监控路径，创建要处理的
     * {@link org.apache.flink.core.fs.FileInputSplit FileInputSplits}，将它们转发给
     * 下游读取器以读取实际数据，然后退出，而不等待读取器完成读取。这意味着在数据源退出后
     * 不会再转发检查点屏障，因此没有检查点。
     *
     * @param inputFormat 用于创建数据流的输入格式
     * @param <OUT> 返回的数据流的类型
     * @return 表示由输入格式创建的数据的数据流
     */
    @PublicEvolving
    public <OUT> DataStreamSource<OUT> createInput(InputFormat<OUT, ?> inputFormat) {
        return createInput(inputFormat, TypeExtractor.getInputFormatTypes(inputFormat));
    }

    @PublicEvolving
    public <OUT> DataStreamSource<OUT> createInput(
            InputFormat<OUT, ?> inputFormat, TypeInformation<OUT> typeInfo) {
        DataStreamSource<OUT> source;

        if (inputFormat instanceof FileInputFormat) {
            @SuppressWarnings("unchecked")
            FileInputFormat<OUT> format = (FileInputFormat<OUT>) inputFormat;

            source =
                    createFileInput(
                            format,
                            typeInfo,
                            "Custom File source",
                            FileProcessingMode.PROCESS_ONCE,
                            -1);
        } else {
            source = createInput(inputFormat, typeInfo, "Custom Source");
        }
        return source;
    }

    private <OUT> DataStreamSource<OUT> createInput(
            InputFormat<OUT, ?> inputFormat, TypeInformation<OUT> typeInfo, String sourceName) {

        InputFormatSourceFunction<OUT> function =
                new InputFormatSourceFunction<>(inputFormat, typeInfo);
        return addSource(function, sourceName, typeInfo);
    }

    private <OUT> DataStreamSource<OUT> createFileInput(FileInputFormat<OUT> inputFormat, TypeInformation<OUT> typeInfo,
            String sourceName, FileProcessingMode monitoringMode, long interval) {

        Preconditions.checkNotNull(inputFormat, "Unspecified file input format.");
        Preconditions.checkNotNull(typeInfo, "Unspecified output type information.");
        Preconditions.checkNotNull(sourceName, "Unspecified name for the source.");
        Preconditions.checkNotNull(monitoringMode, "Unspecified monitoring mode.");

        Preconditions.checkArgument(
                monitoringMode.equals(FileProcessingMode.PROCESS_ONCE)
                        || interval >= ContinuousFileMonitoringFunction.MIN_MONITORING_INTERVAL,
                "The path monitoring interval cannot be less than "
                        + ContinuousFileMonitoringFunction.MIN_MONITORING_INTERVAL
                        + " ms.");

        ContinuousFileMonitoringFunction<OUT> monitoringFunction =
                new ContinuousFileMonitoringFunction<>(
                        inputFormat, monitoringMode, getParallelism(), interval);

        ContinuousFileReaderOperatorFactory<OUT, TimestampedFileInputSplit> factory =
                new ContinuousFileReaderOperatorFactory<>(inputFormat);

        final Boundedness boundedness =
                monitoringMode == FileProcessingMode.PROCESS_ONCE
                        ? Boundedness.BOUNDED
                        : Boundedness.CONTINUOUS_UNBOUNDED;

        SingleOutputStreamOperator<OUT> source =
                addSource(monitoringFunction, sourceName, null, boundedness)
                        .forceNonParallel()
                        .transform("Split Reader: " + sourceName, typeInfo, factory);

        return new DataStreamSource<>(source);
    }

    /**
     * 向流式拓扑添加数据源。
     *
     * <p>默认情况下，数据源的并行度为 1。
     *   要启用并行执行，用户定义的数据源应该实现 {@link ParallelSourceFunction} 或继承 {@link RichParallelSourceFunction}。
     *    在这些情况下，生成的数据源将具有环境的并行度。
     *    要在之后更改此设置，请调用 {@link org.apache.flink.streaming.api.datastream.DataStreamSource#setParallelism(int)}
     *
     * @param function 用户定义的函数
     * @param <OUT> 返回流的类型
     * @return 构造的数据流
     * @deprecated 此方法依赖于 {@link SourceFunction} API，该 API 即将被移除。
     *     请使用基于新的 {@link org.apache.flink.api.connector.source.Source} API 的
     *     {@link #fromSource(Source, WatermarkStrategy, String)} 方法代替。
     */
    @Deprecated
    public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function) {
        return addSource(function, "Custom Source");
    }

    /**
     * 添加带有自定义类型信息的数据源，从而打开一个 {@link DataStream}。
     * 只有在非常特殊的情况下，用户才需要支持类型信息。否则请使用 {@link #addSource(SourceFunction)}
     *
     * @param function   用户定义的函数
     * @param sourceName 数据源的名称
     * @param <OUT>      返回流的类型
     * @return           构造的数据流
     * @deprecated       此方法依赖于 {@link SourceFunction} API，该 API 即将被移除。
     *     请使用基于新的 {@link org.apache.flink.api.connector.source.Source} API 的 {@link #fromSource(Source, WatermarkStrategy, String)} 方法代替。
     */
    @Internal
    public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function, String sourceName) {
        return addSource(function, sourceName, null);
    }


    @Internal
    public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function, TypeInformation<OUT> typeInfo) {
        return addSource(function, "Custom Source", typeInfo);
    }


    @Internal
    public <OUT> DataStreamSource<OUT> addSource(SourceFunction<OUT> function, String sourceName, TypeInformation<OUT> typeInfo) {
        return addSource(function, sourceName, typeInfo, Boundedness.CONTINUOUS_UNBOUNDED);
    }

    private <OUT> DataStreamSource<OUT> addSource(final SourceFunction<OUT> function, final String sourceName,
            @Nullable final TypeInformation<OUT> typeInfo,
            final Boundedness boundedness) {
        checkNotNull(function);
        checkNotNull(sourceName);
        checkNotNull(boundedness);

        TypeInformation<OUT> resolvedTypeInfo =
                getTypeInfo(function, sourceName, SourceFunction.class, typeInfo);

        boolean isParallel = function instanceof ParallelSourceFunction;

        clean(function);

        final StreamSource<OUT, ?> sourceOperator = new StreamSource<>(function);


        return new DataStreamSource<>(this, resolvedTypeInfo, sourceOperator, isParallel, sourceName, boundedness);
    }

    /**
     * 向环境添加数据 {@link Source} 以获取 {@link DataStream}。
     *
     * <p>结果将是有界数据流（可以以批处理方式处理）或无界数据流（必须以流式方式处理），这取决于数据源的有界性属性，由 {@link Source#getBoundedness()} 定义。
     *
     * <p>结果类型（用于为生成的数据事件创建序列化器）将自动提取。
     * 这对于已经在其配置中描述生成类型的数据源很有用，可以避免多次声明类型。
     * 例如，文件源和 Kafka 源已经通过其解析器/序列化器/格式定义了生成的字节，并且可以转发该信息。
     *
     * @param source 用户定义的数据源
     * @param sourceName 数据源的名称
     * @param <OUT> 返回流的类型
     * @return 构造的数据流
     */
    @PublicEvolving
    public <OUT> DataStreamSource<OUT> fromSource(
            Source<OUT, ?, ?> source,
            WatermarkStrategy<OUT> timestampsAndWatermarks,
            String sourceName) {
        return fromSource(source, timestampsAndWatermarks, sourceName, null);
    }

    /**
     * 向环境添加数据 {@link Source} 以获取 {@link DataStream}。
     *
     * <p>结果将是有界数据流（可以以批处理方式处理）或无界数据流（必须以流式方式处理）， 这取决于数据源的有界性属性，由 {@link Source#getBoundedness()} 定义。
     *
     * <p>此方法为生成的数据流接受显式类型信息，以便调用者可以直接定义将用于生成流的类型/序列化器。
     * 对于描述其生成类型的数据源，可以使用 {@link #fromSource(Source, WatermarkStrategy, String)} 方法来避免冗余地指定生成的类型。
     *
     * @param source     用户定义的数据源
     * @param sourceName 数据源的名称
     * @param <OUT>      返回流的类型
     * @param typeInfo   用户定义的流的类型信息
     * @return           构造的数据流
     */
    @Experimental
    public <OUT> DataStreamSource<OUT> fromSource(
            Source<OUT, ?, ?> source,
            WatermarkStrategy<OUT> timestampsAndWatermarks,
            String sourceName,
            TypeInformation<OUT> typeInfo) {

        final TypeInformation<OUT> resolvedTypeInfo = getTypeInfo(source, sourceName, Source.class, typeInfo);

        return new DataStreamSource<>(
                this,
                checkNotNull(source, "source"),
                checkNotNull(timestampsAndWatermarks, "timestampsAndWatermarks"),
                checkNotNull(resolvedTypeInfo),
                checkNotNull(sourceName));
    }



    /**
     * 触发程序执行。环境将执行程序中所有导致"接收器"操作的部分。 接收器操作例如打印结果或将结果转发到消息队列。
     * <p>程序执行将使用生成的默认名称进行记录和显示。
     *
     * @return 作业执行的结果，包含运行时间和累加器。
     * @throws Exception 作业执行期间发生的异常。
     */

    public JobExecutionResult execute() throws Exception {
        return execute((String) null);
    }

    /**
     * 触发程序执行。
     * 环境将执行程序中所有导致"接收器"操作的部分。
     * 接收器操作例如打印结果或将结果转发到消息队列。
     *
     * <p>程序执行将使用提供的名称进行记录和显示
     *
     * @param jobName 作业的期望名称
     * @return 作业执行的结果，包含运行时间和累加器。
     * @throws Exception 作业执行期间发生的异常。
     */

    public JobExecutionResult execute(String jobName) throws Exception {
        final List<Transformation<?>> originalTransformations = new ArrayList<>(transformations);
        StreamGraph streamGraph = getStreamGraph();
        if (jobName != null) {
            streamGraph.setJobName(jobName);
        }

        try {
            return execute(streamGraph);
        } catch (Throwable t) {
            Optional<ClusterDatasetCorruptedException> clusterDatasetCorruptedException =
                    ExceptionUtils.findThrowable(t, ClusterDatasetCorruptedException.class);
            if (!clusterDatasetCorruptedException.isPresent()) {
                throw t;
            }

            // Retry without cache if it is caused by corrupted cluster dataset.
            invalidateCacheTransformations(originalTransformations);
            streamGraph = getStreamGraph(originalTransformations);
            return execute(streamGraph);
        }
    }

    /**
     * 触发程序执行。
     * 环境将执行程序中所有导致"接收器"操作的部分。接收器操作例如打印结果或将结果转发到消息队列。
     *
     * @param streamGraph 表示转换的流图
     * @return            作业执行的结果，包含运行时间和累加器。
     * @throws Exception  作业执行期间发生的异常。
     */
    @Internal
    public JobExecutionResult execute(StreamGraph streamGraph) throws Exception {
        final JobClient jobClient = executeAsync(streamGraph);

        try {
            final JobExecutionResult jobExecutionResult;

            if (configuration.get(DeploymentOptions.ATTACHED)) {
                jobExecutionResult = jobClient.getJobExecutionResult().get();
            } else {
                jobExecutionResult = new DetachedJobExecutionResult(jobClient.getJobID());
            }

            jobListeners.forEach(jobListener -> jobListener.onJobExecuted(jobExecutionResult, null));

            return jobExecutionResult;
        } catch (Throwable t) {
            // get() on the JobExecutionResult Future will throw an ExecutionException. This
            // behaviour was largely not there in Flink versions before the PipelineExecutor
            // refactoring so we should strip that exception.
            Throwable strippedException = ExceptionUtils.stripExecutionException(t);

            jobListeners.forEach(
                    jobListener -> {
                        jobListener.onJobExecuted(null, strippedException);
                    });
            ExceptionUtils.rethrowException(strippedException);

            // never reached, only make javac happy
            return null;
        }
    }

    private void invalidateCacheTransformations(List<Transformation<?>> transformations)
            throws Exception {
        for (Transformation<?> transformation : transformations) {
            if (transformation == null) {
                continue;
            }
            if (transformation instanceof CacheTransformation) {
                invalidateClusterDataset(((CacheTransformation<?>) transformation).getDatasetId());
            }
            invalidateCacheTransformations(transformation.getInputs());
        }
    }

    /**
     * 在此环境中注册一个 {@link JobListener}。
     * {@link JobListener} 将在特定作业状态更改时收到通知。
     */
    @PublicEvolving
    public void registerJobListener(JobListener jobListener) {
        checkNotNull(jobListener, "JobListener cannot be null");
        List<String> listeners = this.configuration
                        .getOptional(DeploymentOptions.JOB_LISTENERS)
                        .orElse(new ArrayList<>());
        listeners.add(jobListener.getClass().getName());
        this.configuration.set(DeploymentOptions.JOB_LISTENERS, listeners);
        jobListeners.add(jobListener);
    }

    @PublicEvolving
    public void clearJobListeners() {
        this.jobListeners.clear();
        this.configuration.removeConfig(DeploymentOptions.JOB_LISTENERS);
    }

    /**
     * 异步触发程序执行。
     * 环境将执行程序中所有导致"接收器"操作的部分。 接收器操作例如打印结果或将结果转发到消息队列。
     *
     * <p>程序执行将使用生成的默认名称进行记录和显示。
     *
     * @return 一个 {@link JobClient}，可用于与已提交的作业通信，在提交成功时完成。
     * @throws Exception 作业执行期间发生的异常。
     */
    @PublicEvolving
    public final JobClient executeAsync() throws Exception {
        return executeAsync(getStreamGraph());
    }

    @PublicEvolving
    public JobClient executeAsync(String jobName) throws Exception {
        final StreamGraph streamGraph = getStreamGraph();
        if (jobName != null) {
            streamGraph.setJobName(jobName);
        }
        return executeAsync(streamGraph);
    }

    // 异步执行函数
    @Internal
    public JobClient executeAsync(StreamGraph streamGraph) throws Exception {
        checkNotNull(streamGraph, "StreamGraph cannot be null.");
        final PipelineExecutor executor = getPipelineExecutor();

        CompletableFuture<JobClient> jobClientFuture =
                executor.execute(streamGraph, configuration, userClassloader);

        try {
            JobClient jobClient = jobClientFuture.get();
            jobListeners.forEach(jobListener -> jobListener.onJobSubmitted(jobClient, null));
            collectIterators.forEach(iterator -> iterator.setJobClient(jobClient));
            collectIterators.clear();
            return jobClient;
        } catch (ExecutionException executionException) {
            final Throwable strippedException =
                    ExceptionUtils.stripExecutionException(executionException);
            jobListeners.forEach(
                    jobListener -> jobListener.onJobSubmitted(null, strippedException));

            throw new FlinkException(
                    String.format("Failed to execute job '%s'.", streamGraph.getJobName()),
                    strippedException);
        }
    }

    /**
     * 获取流式作业的 {@link StreamGraph}。
     * 此调用会清除先前注册的 {@link Transformation transformations}。
     *
     * @return 表示转换的流图
     */
    @Internal
    public StreamGraph getStreamGraph() {
        return getStreamGraph(true);
    }

    /**
     * 获取流式作业的 {@link StreamGraph}，可选择是否清除先前注册的 {@link Transformation transformations}。
     * 清除转换可以避免在多次调用 {@link #execute()} 时重复执行相同的操作。
     *
     * @param clearTransformations 是否清除先前注册的转换
     * @return 表示转换的流图
     */
    @Internal
    public StreamGraph getStreamGraph(boolean clearTransformations) {
        final StreamGraph streamGraph = getStreamGraph(transformations);
        if (clearTransformations) {
            transformations.clear();
        }
        return streamGraph;
    }

    private StreamGraph getStreamGraph(List<Transformation<?>> transformations) {
        synchronizeClusterDatasetStatus();
        return getStreamGraphGenerator(transformations).generate();
    }

    private void synchronizeClusterDatasetStatus() {
        if (cachedTransformations.isEmpty()) {
            return;
        }
        Set<AbstractID> completedClusterDatasets =
                listCompletedClusterDatasets().stream()
                        .map(AbstractID::new)
                        .collect(Collectors.toSet());
        cachedTransformations.forEach(
                (id, transformation) -> {
                    transformation.setCached(completedClusterDatasets.contains(id));
                });
    }

    /**
     * 生成一个由给定的 {@link Transformation transformations} 组成的 {@link StreamGraph}，并使用此环境的配置进行配置。
     * <p>此方法不会访问或清除先前注册的转换。
     *
     * @param transformations 图应包含的转换列表
     * @return                表示转换的流图
     */
    @Internal
    public StreamGraph generateStreamGraph(List<Transformation<?>> transformations) {
        return getStreamGraphGenerator(transformations).generate();
    }

    private StreamGraphGenerator getStreamGraphGenerator(List<Transformation<?>> transformations) {
        if (transformations.size() <= 0) {
            throw new IllegalStateException(
                    "No operators defined in streaming topology. Cannot execute.");
        }

        // 将缓存文件同步到配置选项 PipelineOptions.CACHED_FILES，因为字段 cachedFile 尚未迁移到配置中。
        if (!getCachedFiles().isEmpty()) {
            configuration.set(
                    PipelineOptions.CACHED_FILES,
                    DistributedCache.parseStringFromCachedFiles(getCachedFiles()));
        }

        // We copy the transformation so that newly added transformations cannot intervene with the
        // stream graph generation.
        return new StreamGraphGenerator(
                new ArrayList<>(transformations),         // 拷贝 transformaions 列表
                config,
                checkpointCfg,
                configuration
        ).setSlotSharingGroupResource(slotSharingGroupResources);
    }

    /**
     * 创建系统执行程序的计划，并以 JSON 格式返回执行数据流图的字符串表示。
     * 注意：此方法需要在计划执行之前调用。
     *
     * @return 程序的执行计划，以 JSON 字符串形式返回。
     */
    public String getExecutionPlan() {
        return getStreamGraph(false).getStreamingPlanAsJSON();
    }

    /**
     * 返回给定函数的"闭包清理"版本。仅在 {@link org.apache.flink.api.common.ExecutionConfig}
     *
     * 把闭包中没有实际使用的外部类引用（this$0）置为 null
     * 中未禁用闭包清理时才执行清理。
     */
    @Internal
    public <F> F clean(F f) {
        if (getConfig().isClosureCleanerEnabled()) {                                              // 步骤1: 检查是否启用闭包清理
            ClosureCleaner.clean(f, getConfig().getClosureCleanerLevel(), true);   // 步骤2: 执行闭包清理
        }

        // 执行一个序列化操作， 检查是否可以序列化改类
        ClosureCleaner.ensureSerializable(f);                                                     // 步骤3: 确保可序列化
        return f;                                                                                 // 步骤4: 返回清理后的函数
    }

    /**
     * 将一个算子添加到在调用 {@link #execute} 时应执行的算子列表中。
     * <p>当调用 {@link #execute()} 时，只有之前添加到列表中的算子会被执行。
     *
     * <p>此方法不适用于用户直接使用。创建算子的 API 方法必须调用此方法。
     */
    @Internal
    public void addOperator(Transformation<?> transformation) {
        Preconditions.checkNotNull(transformation, "transformation must not be null.");
        this.transformations.add(transformation);
    }


    /**
     * 提供对此环境底层配置的只读访问。
     *
     * <p>注意：返回的配置可能不完整。它仅包含通过 {@link #StreamExecutionEnvironment(Configuration)}
     * 初始化环境的选项，或者不在专用配置类（如 {@link ExecutionConfig} 或 {@link CheckpointConfig}）
     * 中表示的选项。
     *
     * <p>使用 {@link #configure(ReadableConfig, ClassLoader)} 来设置特定于此环境的选项。
     */
    @Internal
    public ReadableConfig getConfiguration() {
        // 实现者注意：
        // 理论上，你可以将此方法的返回值强制转换为 Configuration 并执行修改操作。
        // 但实际上，这可能会导致副作用。更好的方法是实现 ReadableConfig 接口并创建分层配置。
        // 例如：
        //   TableConfig implements ReadableConfig {
        //     underlyingLayer ReadableConfig
        //     thisConfigLayer Configuration
        //
        //     get(configOption) {
        //        return thisConfigLayer
        //          .getOptional(configOption)
        //          .orElseGet(underlyingLayer.get(configOption))
        //     }
        //   }
        return configuration;
    }

    // --------------------------------------------------------------------------------------------
    //  Factory methods for ExecutionEnvironments
    // --------------------------------------------------------------------------------------------


    /**
     * 创建一个代表程序当前执行上下文的执行环境。如果程序是独立调用的，
     * 此方法返回一个本地执行环境，与 {@link #createLocalEnvironment()} 返回的相同。
     *
     * @return 程序执行上下文的执行环境。
     */
    public static StreamExecutionEnvironment getExecutionEnvironment() {
        return getExecutionEnvironment(new Configuration());
    }

    /**
     * 创建一个代表程序当前执行上下文的执行环境。如果程序是独立调用的，
     * 此方法返回一个本地执行环境，与 {@link #createLocalEnvironment(Configuration)} 返回的相同。
     *
     * <p>当从命令行执行时，给定的配置会叠加在来自 {@code config.yaml} 的全局配置之上，可能会覆盖重复的选项。
     *
     * @param configuration 用于实例化环境的配置。
     * @return 程序执行上下文的执行环境。
     */
    public static StreamExecutionEnvironment getExecutionEnvironment(Configuration configuration) {
        return Utils.resolveFactory(threadLocalContextEnvironmentFactory, contextEnvironmentFactory)
                .map(factory -> factory.createExecutionEnvironment(configuration))
                .orElseGet(() -> StreamExecutionEnvironment.createLocalEnvironment(configuration));
    }

    /**
     * 创建一个 {@link LocalStreamEnvironment}。本地执行环境将在创建环境的同一个 JVM 中 以多线程方式运行程序。本地环境的默认并行度是硬件上下文数量（CPU 核心数/线程数），
     * 除非通过 {@link #setParallelism(int)} 指定了不同的值。
     *
     * @return 一个本地执行环境。
     */
    public static LocalStreamEnvironment createLocalEnvironment() {
        return createLocalEnvironment(defaultLocalParallelism);
    }

    public static LocalStreamEnvironment createLocalEnvironment(int parallelism) {
        return createLocalEnvironment(
                new Configuration().set(CoreOptions.DEFAULT_PARALLELISM, parallelism));
    }

    public static LocalStreamEnvironment createLocalEnvironment(
            int parallelism, Configuration configuration) {
        Configuration copyOfConfiguration = new Configuration();
        copyOfConfiguration.addAll(configuration);
        copyOfConfiguration.set(CoreOptions.DEFAULT_PARALLELISM, parallelism);
        return createLocalEnvironment(copyOfConfiguration);
    }

    public static LocalStreamEnvironment createLocalEnvironment(Configuration configuration) {
        if (configuration.getOptional(CoreOptions.DEFAULT_PARALLELISM).isPresent()) {
            return new LocalStreamEnvironment(configuration);
        } else {
            Configuration copyOfConfiguration = new Configuration();
            copyOfConfiguration.addAll(configuration);
            copyOfConfiguration.set(CoreOptions.DEFAULT_PARALLELISM, defaultLocalParallelism);
            return new LocalStreamEnvironment(copyOfConfiguration);
        }
    }

    @PublicEvolving
    public static StreamExecutionEnvironment createLocalEnvironmentWithWebUI(Configuration conf) {
        checkNotNull(conf, "conf");

        if (!conf.contains(RestOptions.PORT)) {
            // explicitly set this option so that it's not set to 0 later
            conf.set(RestOptions.PORT, RestOptions.PORT.defaultValue());
        }

        return createLocalEnvironment(conf);
    }


    /**
     * 创建一个 {@link RemoteStreamEnvironment}。远程环境将程序的（部分）发送到集群执行。
     * 注意：程序中使用的所有文件路径必须能从集群访问。除非通过 {@link #setParallelism} 显式设置并行度，否则执行将不使用并行。
     *
     * @param host 主节点（JobManager）的主机名或地址，程序将在此执行。
     * @param port 主节点（JobManager）的端口，程序将在此执行。
     * @param jarFiles 包含需要发送到集群的代码的 JAR 文件。如果程序使用用户自定义函数、用户自定义输入格式或任何库，这些必须在 JAR 文件中提供。
     * @return 在集群上执行程序的远程环境。
     */
    public static StreamExecutionEnvironment createRemoteEnvironment(
            String host, int port, String... jarFiles) {
        return new RemoteStreamEnvironment(host, port, jarFiles);
    }

    public static StreamExecutionEnvironment createRemoteEnvironment(
            String host, int port, int parallelism, String... jarFiles) {
        RemoteStreamEnvironment env = new RemoteStreamEnvironment(host, port, jarFiles);
        env.setParallelism(parallelism);
        return env;
    }


    public static StreamExecutionEnvironment createRemoteEnvironment(
            String host, int port, Configuration clientConfig, String... jarFiles) {
        return new RemoteStreamEnvironment(host, port, clientConfig, jarFiles);
    }

    /**
     * 获取由 {@link #createLocalEnvironment()} 创建的本地执行环境将使用的默认并行度。
     *
     * @return 默认的本地并行度
     */
    @PublicEvolving
    public static int getDefaultLocalParallelism() {
        return defaultLocalParallelism;
    }

    /**
     * 设置由 {@link #createLocalEnvironment()} 创建的本地执行环境将使用的默认并行度。
     *
     * @param parallelism 用作默认本地并行度的并行度值。
     */
    @PublicEvolving
    public static void setDefaultLocalParallelism(int parallelism) {
        defaultLocalParallelism = parallelism;
    }

    // --------------------------------------------------------------------------------------------
    //  Methods to control the context and local environments for execution from packaged programs
    // --------------------------------------------------------------------------------------------

    protected static void initializeContextEnvironment(StreamExecutionEnvironmentFactory ctx) {
        contextEnvironmentFactory = ctx;
        threadLocalContextEnvironmentFactory.set(ctx);
    }

    protected static void resetContextEnvironment() {
        contextEnvironmentFactory = null;
        threadLocalContextEnvironmentFactory.remove();
    }

    /**
     * 在分布式缓存中以给定名称注册一个文件。该文件可以在（分布式）运行时中通过本地路径从任何用户自定义函数访问。
     * 文件可以是本地文件（将通过 BlobServer 分发），或分布式文件系统中的文件。
     * 如果需要，运行时会将文件临时复制到本地缓存。
     *
     * <p>
     *     可以在 UDF 中通过 {@link org.apache.flink.api.common.functions.RichFunction#getRuntimeContext()}
     *     获取 {@link org.apache.flink.api.common.functions.RuntimeContext}，
     *     并通过 {@link org.apache.flink.api.common.functions.RuntimeContext#getDistributedCache()}
     *     访问 {@link org.apache.flink.api.common.cache.DistributedCache}。
     *
     * @param filePath 文件的路径，以 URI 形式表示（例如 "file:///some/path" 或 "hdfs://host:port/and/path"）
     * @param name 文件注册时使用的名称。
     */
    public void registerCachedFile(String filePath, String name) {
        registerCachedFile(filePath, name, false);
    }

    public void registerCachedFile(String filePath, String name, boolean executable) {
        this.cacheFile.add(
                new Tuple2<>(
                        name, new DistributedCache.DistributedCacheEntry(filePath, executable)));
    }

    /**
     * 检查当前是否允许显式实例化 LocalEnvironment 或 RemoteEnvironment。
     *
     * @return 如果可以显式实例化 LocalEnvironment 或 RemoteEnvironment，则返回 true， 否则返回 false。
     */
    @Internal
    public static boolean areExplicitEnvironmentsAllowed() {
        return contextEnvironmentFactory == null
                && threadLocalContextEnvironmentFactory.get() == null;
    }

    // Private helpers.
    @SuppressWarnings("unchecked")
    private <OUT, T extends TypeInformation<OUT>> T getTypeInfo(
            Object source,
            String sourceName,
            Class<?> baseSourceClass,
            TypeInformation<OUT> typeInfo) {
        TypeInformation<OUT> resolvedTypeInfo = typeInfo;
        if (resolvedTypeInfo == null && source instanceof ResultTypeQueryable) {
            resolvedTypeInfo = ((ResultTypeQueryable<OUT>) source).getProducedType();
        }
        if (resolvedTypeInfo == null) {
            try {
                resolvedTypeInfo =
                        TypeExtractor.createTypeInfo(
                                baseSourceClass, source.getClass(), 0, null, null);
            } catch (final InvalidTypesException e) {
                resolvedTypeInfo = (TypeInformation<OUT>) new MissingTypeInfo(sourceName, e);
            }
        }
        return (T) resolvedTypeInfo;
    }

    @Internal
    public List<Transformation<?>> getTransformations() {
        return transformations;
    }

    @Internal
    public <T> void registerCacheTransformation(
            AbstractID intermediateDataSetID, CacheTransformation<T> t) {
        cachedTransformations.put(intermediateDataSetID, t);
    }

    @Internal
    public void invalidateClusterDataset(AbstractID datasetId) throws Exception {
        if (!cachedTransformations.containsKey(datasetId)) {
            throw new RuntimeException(
                    String.format("IntermediateDataset %s is not found", datasetId));
        }
        final PipelineExecutor executor = getPipelineExecutor();

        if (!(executor instanceof CacheSupportedPipelineExecutor)) {
            return;
        }

        ((CacheSupportedPipelineExecutor) executor)
                .invalidateClusterDataset(datasetId, configuration, userClassloader)
                .get();
        cachedTransformations.get(datasetId).setCached(false);
    }

    protected Set<AbstractID> listCompletedClusterDatasets() {
        try {
            final PipelineExecutor executor = getPipelineExecutor();
            if (!(executor instanceof CacheSupportedPipelineExecutor)) {
                return Collections.emptySet();
            }
            return ((CacheSupportedPipelineExecutor) executor).listCompletedClusterDatasetIds(configuration, userClassloader)
                    .get();
        } catch (Throwable e) {
            return Collections.emptySet();
        }
    }

    /**
     * 关闭并清理执行环境。所有缓存的中间结果将被物理释放。
     */
    @Override
    public void close() throws Exception {
        for (AbstractID id : cachedTransformations.keySet()) {
            invalidateClusterDataset(id);
        }
    }

    private PipelineExecutor getPipelineExecutor() throws Exception {
        checkNotNull(configuration.get(DeploymentOptions.TARGET), "No execution.target specified in your configuration file.");

        final PipelineExecutorFactory executorFactory = executorServiceLoader.getExecutorFactory(configuration);

        checkNotNull(
                executorFactory,
                "Cannot find compatible factory for specified execution.target (=%s)",
                configuration.get(DeploymentOptions.TARGET));

        return executorFactory.getExecutor(configuration);
    }
}
