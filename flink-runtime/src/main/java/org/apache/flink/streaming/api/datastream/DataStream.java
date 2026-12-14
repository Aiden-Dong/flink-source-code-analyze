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

package org.apache.flink.streaming.api.datastream;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.io.OutputFormat;
import org.apache.flink.api.common.operators.Keys;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple;
import org.apache.flink.api.java.typeutils.InputTypeConfigurable;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RpcOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.OutputFormatSinkFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SocketClientSink;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamFilter;
import org.apache.flink.streaming.api.operators.StreamFlatMap;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.collect.ClientAndIterator;
import org.apache.flink.streaming.api.operators.collect.CollectResultIterator;
import org.apache.flink.streaming.api.operators.collect.CollectSinkOperatorFactory;
import org.apache.flink.streaming.api.operators.collect.CollectStreamSink;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.TimestampsAndWatermarksTransformation;
import org.apache.flink.streaming.api.transformations.UnionTransformation;
import org.apache.flink.streaming.api.windowing.assigners.GlobalWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.evictors.CountEvictor;
import org.apache.flink.streaming.api.windowing.triggers.CountTrigger;
import org.apache.flink.streaming.api.windowing.triggers.PurgingTrigger;
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow;
import org.apache.flink.streaming.api.windowing.windows.Window;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.streaming.runtime.partitioner.CustomPartitionerWrapper;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.partitioner.RebalancePartitioner;
import org.apache.flink.streaming.runtime.partitioner.RescalePartitioner;
import org.apache.flink.streaming.runtime.partitioner.ShufflePartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.util.keys.KeySelectorUtil;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.Utils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * DataStream 表示相同类型元素的流。DataStream 可以通过应用转换操作转换为另一个 DataStream
 *
 * <ul>
 *   <li>{@link DataStream#map}
 *   <li>{@link DataStream#filter}
 * </ul>
 *
 * @param <T>此流中元素的类型。
 */
@Public
public class DataStream<T> {

    protected final StreamExecutionEnvironment environment;

    protected final Transformation<T> transformation;

    /**
     * 在给定的执行环境中创建一个新的 {@link DataStream}，默认分区方式设置为 forward。
     *
     * @param environment StreamExecutionEnvironment
     */
    public DataStream(StreamExecutionEnvironment environment, Transformation<T> transformation) {
        this.environment = Preconditions.checkNotNull(environment, "Execution Environment must not be null.");
        this.transformation = Preconditions.checkNotNull(transformation, "Stream Transformation must not be null.");
    }

    /**
     * 返回当前 {@link StreamExecutionEnvironment} 中 {@link DataStream} 的 ID。
     *
     * @return DataStream 的 ID
     */
    @Internal
    public int getId() {
        return transformation.getId();
    }

    /**
     * 获取此算子的并行度。
     *
     * @return 为此算子设置的并行度。
     */
    public int getParallelism() {
        return transformation.getParallelism();
    }

    /**
     * 获取此算子的最小资源。
     *
     * @return 为此算子设置的最小资源。
     */
    @PublicEvolving
    public ResourceSpec getMinResources() {
        return transformation.getMinResources();
    }

    /**
     * 获取此算子的首选资源。
     *
     * @return 为此算子设置的首选资源。
     */
    @PublicEvolving
    public ResourceSpec getPreferredResources() {
        return transformation.getPreferredResources();
    }

    /**
     * 获取流的类型。
     * @return 数据流的类型。
     */
    public TypeInformation<T> getType() {
        return transformation.getOutputType();
    }

    /**
     * 如果在 {@link ExecutionConfig} 中启用了闭包清理，则对给定函数调用 {@link org.apache.flink.api.java.ClosureCleaner}。
     * 清理
     * @return 清理后的函数
     */
    protected <F> F clean(F f) {
        return getExecutionEnvironment().clean(f);
    }

    /**
     * 返回用于创建此 {@link DataStream} 的 {@link StreamExecutionEnvironment}。
     * @return 执行环境
     */
    public StreamExecutionEnvironment getExecutionEnvironment() {
        return environment;
    }

    public ExecutionConfig getExecutionConfig() {
        return environment.getConfig();
    }

    /**
     * 通过合并相同类型的 {@link DataStream} 输出来创建一个新的 {@link DataStream}。 使用此算子合并的 DataStream 将同时进行转换。
     *
     * @param streams 要与之合并输出的 DataStream。
     * @return {@link DataStream}。
     */
    @SafeVarargs
    public final DataStream<T> union(DataStream<T>... streams) {
        List<Transformation<T>> unionedTransforms = new ArrayList<>();
        unionedTransforms.add(this.transformation);

        for (DataStream<T> newStream : streams) {
            if (!getType().equals(newStream.getType())) {
                throw new IllegalArgumentException(
                        "Cannot union streams of different types: "
                                + getType()
                                + " and "
                                + newStream.getType());
            }

            unionedTransforms.add(newStream.getTransformation());
        }
        return new DataStream<>(this.environment, new UnionTransformation<>(unionedTransforms));
    }

    /**
     * 通过连接（可能）不同类型的 {@link DataStream} 输出来创建一个新的 {@link ConnectedStreams}。
     * 使用此算子连接的 DataStream 可以与 CoFunction 一起使用以应用联合转换。
     *
     * @param dataStream 将与此流连接的 DataStream。
     * @return {@link ConnectedStreams}。
     */
    public <R> ConnectedStreams<T, R> connect(DataStream<R> dataStream) {
        return new ConnectedStreams<>(environment, this, dataStream);
    }


    /**
     * 通过将当前 {@link DataStream} 或 {@link KeyedStream} 与 {@link BroadcastStream} 连接来创建一个新的 {@link BroadcastConnectedStream}。
     *
     * <p>后者可以使用 {@link #broadcast(MapStateDescriptor[])} 方法创建。
     *
     * <p>生成的流可以使用 {@code BroadcastConnectedStream.process(MyFunction)} 方法进^[[O一步处理，
     * 其中 {@code MyFunction} 可以是 {@link org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction
     * KeyedBroadcastProcessFunction} 或 {@link org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
     * BroadcastProcessFunction}，具体取决于当前流是否为 {@link KeyedStream}。
     *
     * @param broadcastStream 包含要与此流连接的广播状态的广播流。
     * @return {@link BroadcastConnectedStream}。
     */
    @PublicEvolving
    public <R> BroadcastConnectedStream<T, R> connect(BroadcastStream<R> broadcastStream) {
        return new BroadcastConnectedStream<>(
                environment,
                this,
                Preconditions.checkNotNull(broadcastStream),
                broadcastStream.getBroadcastStateDescriptors());
    }

    /**
     * 创建一个新的 {@link KeyedStream}，使用提供的键来分区其算子状态。
     *
     * @param key 用于提取分区键的 KeySelector
     * @return 具有分区状态的 {@link DataStream}（即 KeyedStream）
     */
    public <K> KeyedStream<T, K> keyBy(KeySelector<T, K> key) {
        Preconditions.checkNotNull(key);
        return new KeyedStream<>(this, clean(key));
    }

    /**
     * 创建一个新的 {@link KeyedStream}，使用提供的键和显式类型信息来分区其算子状态。
     *
     * @param key 用于提取分区键的 KeySelector。
     * @param keyType 描述键类型的类型信息。
     * @return 具有分区状态的 {@link DataStream}（即 Key^[[IedStream）
     */
    public <K> KeyedStream<T, K> keyBy(KeySelector<T, K> key, TypeInformation<K> keyType) {
        Preconditions.checkNotNull(key);
        Preconditions.checkNotNull(keyType);
        return new KeyedStream<>(this, clean(key), keyType);
    }

    protected KeyedStream<T, Tuple> keyBy(Keys<T> keys) {
        return new KeyedStream<>(
                this,
                clean(KeySelectorUtil.getSelectorForKeys(keys, getType(), getExecutionConfig())));
    }

    /**
     * 使用自定义分区器根据选择器返回的键对 DataStream 进行分区。
     * 此方法接受键选择器以获取分区键，以及接受键类型的分区器。
     *
     * <p>注意：此方法仅适用于单字段键，即选择器不能返回字段元组。
     *
     * @param partitioner 用于将分区分配给键的分区器。
     * @param keySelector 用于对 DataStream 进行分区的 KeySelector。
     * @return            分区后的 DataStream。
     * @see KeySelector
     */
    public <K> DataStream<T> partitionCustom(Partitioner<K> partitioner, KeySelector<T, K> keySelector) {
        return setConnectionType(new CustomPartitionerWrapper<>(clean(partitioner), clean(keySelector)));
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素广播到下一个操作的每个并行实例。
     *
     * @return 设置了广播分区的 DataStream。
     */
    public DataStream<T> broadcast() {
        return setConnectionType(new BroadcastPartitioner<T>());
    }


    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素广播到下一个操作的每个并行实例。此外，
     * 它隐式创建与指定描述符数量相同的 {@link org.apache.flink.api.common.state.BroadcastState 广播状态}，可用于存储流的元素。
     *
     * @param broadcastStateDescriptors 要创建的广播状态的描述符。
     * @return 一个 {@link BroadcastStream}，可在 {@link #connect(BroadcastStream)} 中使用
     *     以创建 {@link BroadcastConnectedStream} 来进一步处理元素。
     */
    @PublicEvolving
    public BroadcastStream<T> broadcast(final MapStateDescriptor<?, ?>... broadcastStateDescriptors) {

        Preconditions.checkNotNull(broadcastStateDescriptors);
        final DataStream<T> broadcastStream = setConnectionType(new BroadcastPartitioner<>());
        return new BroadcastStream<>(environment, broadcastStream, broadcastStateDescriptors);
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素均匀随机地洗牌到下一个操作。
     *
     * @return 设置了洗牌分区的 DataStream。
     */
    @PublicEvolving
    public DataStream<T> shuffle() {
        return setConnectionType(new ShufflePartitioner<T>());
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素转发到下一个操作的本地子任务。
     *
     * @return 设置了转发分区的 DataStream。
     */
    public DataStream<T> forward() {
        return setConnectionType(new ForwardPartitioner<T>());
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素以轮询方式均匀分配到下一个操作的实例。
     *
     * @return 设置了重平衡分区的 DataStream。
     */
    public DataStream<T> rebalance() {
        return setConnectionType(new RebalancePartitioner<T>());
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使输出元素以轮询方式均匀分配到下一个操作的实例子集。
     *
     * <p>上游操作向其发送元素的下游操作子集取决于上游和下游操作的并行度。
     * 例如，如果上游操作的并行度为 2，下游操作的并行度为 4，则一个上游操作会将元素分配给两个下游操作，而另一个上游操作会分配给另外两个下游操作。
     * 另一方面，如果下游操作的并行度为 2，而上游操作的并行度为 4，则两个上游操作会分配给一个下游操作，而另外两个上游操作会分配给另一个下游操作。
     *
     * <p>在不同并行度不是彼此倍数的情况下，一个或多个下游操作将从上游操作接收不同数量的输入。
     *
     * @return 设置了重缩放分区的 DataStream。
     */
    @PublicEvolving
    public DataStream<T> rescale() {
        return setConnectionType(new RescalePartitioner<T>());
    }

    /**
     * 设置 {@link DataStream} 的分区方式，使所有输出值都发送到下一个处理算子的第一个实例。请谨慎使用此设置，因为它可能会在应用程序中造成严重的性能瓶颈。
     *
     * @return 设置了洗牌分区的 DataStream。
     */
    @PublicEvolving
    public DataStream<T> global() {
        return setConnectionType(new GlobalPartitioner<T>());
    }

    /**
     * 在 {@link DataStream} 上应用 Map 转换。
     * 该转换为 DataStream 的每个元素调用 {@link MapFunction}。
     * 每次 MapFunction 调用恰好返回一个元素。
     * 用户还可以扩展 {@link RichMapFunction} 以访问 {@link org.apache.flink.api.common.functions.RichFunction} 接口提供的其他功能。
     *
     * @param mapper 为 DataStream 的每个元素调用的 MapFunction。
     * @param <R> 输出类型
     * @return 转换后的 {@link DataStream}。
     */
    public <R> SingleOutputStreamOperator<R> map(MapFunction<T, R> mapper) {

        TypeInformation<R> outType = TypeExtractor.getMapReturnTypes(
                        clean(mapper), getType(), Utils.getCallLocationName(), true);

        return map(mapper, outType);
    }

    /**
     * 在 {@link DataStream} 上应用 Map 转换。该转换为 DataStream 的每个元素调用 {@link MapFunction}。
     * 每次 MapFunction 调用恰好返回一个元素。
     * 用户还可以扩展 {@link RichMapFunction} 以访问 {@link org.apache.flink.api.common.functions.RichFunction} 接口提供的其他功能。
     *
     * @param mapper 为 DataStream 的每个元素调用的 MapFunction。
     * @param outputType 函数结果类型的 {@link TypeInformation}。
     * @param <R> 输出类型
     * @return 转换后的 {@link DataStream}。
     */
    public <R> SingleOutputStreamOperator<R> map(MapFunction<T, R> mapper, TypeInformation<R> outputType) {
        return transform("Map", outputType, new StreamMap<>(clean(mapper)));
    }

    /**
     * 在 {@link DataStream} 上应用 FlatMap 转换。
     * 该转换为 DataStream 的每个元素调用 {@link FlatMapFunction}。每次 FlatMapFunction 调用可以返回任意数量的元素，包括零个。
     * 用户还可以扩展 {@link RichFlatMapFunction} 以访问 {@link org.apache.flink.api.common.functions.RichFunction} 接口提供的其他功能。
     *
     * @param flatMapper 为 DataStream 的每个元素调用的 FlatMapFunction
     * @param <R> 输出类型
     * @return 转换后的 {@link DataStream}。
     */
    public <R> SingleOutputStreamOperator<R> flatMap(FlatMapFunction<T, R> flatMapper) {

        TypeInformation<R> outType = TypeExtractor.getFlatMapReturnTypes(
                clean(flatMapper), getType(),
                Utils.getCallLocationName(), true);

        return flatMap(flatMapper, outType);
    }

    /**
     * 在 {@link DataStream} 上应用 FlatMap 转换。
     * 该转换为 DataStream 的每个元素调用 {@link FlatMapFunction}。每次 FlatMapFunction 调用可以返回任意数量的元素，包括零个。
     * 用户还可以扩展 {@link RichFlatMapFunction} 以访问 {@link org.apache.flink.api.common.functions.RichFunction} 接口提供的其他功能。
     *
     * @param flatMapper 为 DataStream 的每个元素调用的 FlatMapFunction
     * @param <R> 输出类型
     * @return 转换后的 {@link DataStream}。
     */
    public <R> SingleOutputStreamOperator<R> flatMap(FlatMapFunction<T, R> flatMapper, TypeInformation<R> outputType) {
        return transform("Flat Map", outputType, new StreamFlatMap<>(clean(flatMapper)));
    }

    /**
     * 在输入流上应用给定的 {@link ProcessFunction}，从而创建转换后的输出流。
     *
     * <p>该函数将为输入流中的每个元素调用，并可以产生零个或多个输出元素。
     *
     * @param processFunction 为流中每个元素调用的 {@link ProcessFunction}。
     * @param <R> {@code ProcessFunction} 发出的元素类型。
     * @return 转换后的 {@link DataStream}。
     */
    @PublicEvolving
    public <R> SingleOutputStreamOperator<R> process(ProcessFunction<T, R> processFunction) {

        // 获取输出类型
        TypeInformation<R> outType = TypeExtractor.getUnaryOperatorReturnType(
                        processFunction,
                        ProcessFunction.class,
                        0,
                        1,
                        TypeExtractor.NO_INDEX,
                        getType(),
                        Utils.getCallLocationName(),
                        true);

        return process(processFunction, outType);
    }

    @Internal
    public <R> SingleOutputStreamOperator<R> process(
            ProcessFunction<T, R> processFunction, TypeInformation<R> outputType) {

        ProcessOperator<T, R> operator = new ProcessOperator<>(clean(processFunction));

        return transform("Process", outputType, operator);
    }

    /**
     * 在 {@link DataStream} 上应用 Filter 转换。该转换为 DataStream 的每个元素调用{@link FilterFunction}，并仅保留函数返回 true 的元素。
     * 函数返回 false 的元素将被过滤掉。
     * 用户还可以扩展 {@link RichFilterFunction} 以访问 {@link org.apache.flink.api.common.functions.RichFunction} 接口提供的其他功能。
     *
     * @param filter 为 DataStream 的每个元素调用的 FilterFunction。
     * @return 过滤后的 DataStream。
     */

    public SingleOutputStreamOperator<T> filter(FilterFunction<T> filter) {
        return transform("Filter", getType(), new StreamFilter<>(clean(filter)));
    }

    /**
     * 在 {@link Tuple} {@link DataStream} 上启动 Project 转换。<br>
     * <b>注意：只有 Tuple DataStream 可以被投影。</b>
     * <p>该转换将 DataSet 的每个 Tuple 投影到字段的（子）集上。
     *
     * @param fieldIndexes 保留的输入元组的字段索引。输出元组中字段的顺序对应于字段索引的顺序。
     * @return 投影后的 DataStream
     * @see Tuple
     * @see DataStream
     */
    @PublicEvolving
    public <R extends Tuple> SingleOutputStreamOperator<R> project(int... fieldIndexes) {
        return new StreamProjection<>(this, fieldIndexes).projectTupleX();
    }


    /**
     * 创建一个连接操作。有关如何指定键和窗口的示例，请参见 {@link CoGroupedStreams}。
     */
    public <T2> CoGroupedStreams<T, T2> coGroup(DataStream<T2> otherStream) {
        return new CoGroupedStreams<>(this, otherStream);
    }

    /**
     * 创建一个连接操作。有关如何指定键和窗口的示例，请参见 {@link JoinedStreams}。
     */
    public <T2> JoinedStreams<T, T2> join(DataStream<T2> otherStream) {
        return new JoinedStreams<>(this, otherStream);
    }

    /**
     * 将此 {@code DataStream} 划分为滚动计数窗口。
     * <p>注意：此操作本质上是非并行的，因为所有元素必须通过同一个算子实例。
     *
     * @param size 窗口的大小（元素数量）。
     */
    public AllWindowedStream<T, GlobalWindow> countWindowAll(long size) {
        return windowAll(GlobalWindows.create()).trigger(PurgingTrigger.of(CountTrigger.of(size)));
    }

    /**
     * 将此 {@code DataStream} 划分为滑动计数窗口。
     * <p>注意：此操作本质上是非并行的，因为所有元素必须通过同一个算子实例。
     *
     * @param size 窗口的大小（元素数量）。
     * @param slide 滑动间隔（元素数量）。
     */
    public AllWindowedStream<T, GlobalWindow> countWindowAll(long size, long slide) {
        return windowAll(GlobalWindows.create())
                .evictor(CountEvictor.of(size))
                .trigger(CountTrigger.of(slide));
    }

    /**
     * 将此数据流窗口化为 {@code AllWindowedStream}，用于在非键分组流上评估窗口。
     * 元素通过 {@link org.apache.flink.streaming.api.windowing.assigners.WindowAssigner} 放入窗口。
     * 元素的分组是按窗口完成的。
     *
     * <p>可以定义 {@link org.apache.flink.streaming.api.windowing.triggers.Trigger}来指定何时评估窗口。
     * 但是，{@code WindowAssigner} 有一个默认的 {@code Trigger}， 如果未指定 {@code Trigger}，则使用该默认触发器。
     *
     * <p>注意：此操作本质上是非并行的，因为所有元素必须通过同一个算子实例。
     *
     * @param assigner 将元素分配到窗口的 {@code WindowAssigner}。
     * @return 触发器窗口数据流。
     */
    @PublicEvolving
    public <W extends Window> AllWindowedStream<T, W> windowAll(
            WindowAssigner<? super T, W> assigner) {
        return new AllWindowedStream<>(this, assigner);
    }

    // ------------------------------------------------------------------------
    //  时间戳和水位线
    // ------------------------------------------------------------------------

    /**
     * 为数据流中的元素分配时间戳，并生成水位线以标识事件时间进度。给定的 {@link WatermarkStrategy}
     * 用于创建 {@link TimestampAssigner} 和 {@link WatermarkGenerator}。
     *
     * <p>对于数据流中的每个元素，将调用 {@link TimestampAssigner#extractTimestamp(Object, long)}
     * 方法来分配事件时间戳。
     *
     * <p>对于数据流中的每个事件，将调用 {@link WatermarkGenerator#onEvent(Object, long, WatermarkOutput)}。
     *
     * <p>定期（由 {@link ExecutionConfig#getAutoWatermarkInterval()} 定义），
     * 将调用 {@link WatermarkGenerator#onPeriodicEmit(WatermarkOutput)} 方法。
     *
     * <p>常见的水位线生成模式可以在 {@link org.apache.flink.api.common.eventtime.WatermarkStrategy}
     * 类的静态方法中找到。
     *
     * @param watermarkStrategy 基于事件时间戳生成水位线的策略。
     * @return 转换后的流，已分配时间戳和水位线。
     */

    public SingleOutputStreamOperator<T> assignTimestampsAndWatermarks(
            WatermarkStrategy<T> watermarkStrategy) {
        final WatermarkStrategy<T> cleanedStrategy = clean(watermarkStrategy);
        // match parallelism to input, to have a 1:1 source -> timestamps/watermarks relationship
        // and chain
        final int inputParallelism = getTransformation().getParallelism();
        final TimestampsAndWatermarksTransformation<T> transformation =
                new TimestampsAndWatermarksTransformation<>(
                        "Timestamps/Watermarks",
                        inputParallelism,
                        getTransformation(),
                        cleanedStrategy,
                        false);
        getExecutionEnvironment().addOperator(transformation);
        return new SingleOutputStreamOperator<>(getExecutionEnvironment(), transformation);
    }

    // ------------------------------------------------------------------------
    //  数据接收器
    // ------------------------------------------------------------------------

    /**
     * 将 DataStream 写入标准输出流（stdout）。
     *
     * <p>对于 DataStream 的每个元素，将写入 {@link Object#toString()} 的结果。
     * <p>注意：这将在执行代码的机器上打印到 stdout，即 Flink worker。
     *
     * @return 关闭的 DataStream。
     */
    @PublicEvolving
    public DataStreamSink<T> print() {
        PrintSinkFunction<T> printFunction = new PrintSinkFunction<>();
        return addSink(printFunction).name("Print to Std. Out");
    }


    /**
     * 将 DataStream 写入标准错误流（stderr）。
     *
     * <p>对于 DataStream 的每个元素，将写入 {@link Object#toString()} 的结果。
     *
     * <p>注意：这将在执行代码的机器上打印到 stderr，即 Flink worker。
     *
     * @return 关闭的 DataStream。
     */
    @PublicEvolving
    public DataStreamSink<T> printToErr() {
        PrintSinkFunction<T> printFunction = new PrintSinkFunction<>(true);
        return addSink(printFunction).name("Print to Std. Err");
    }

    /**
     * 将 DataStream 写入标准输出流（stdout）。
     * <p>对于 DataStream 的每个元素，将写入 {@link Object#toString()} 的结果。
     *
     * <p>注意：这将在执行代码的机器上打印到 stdout，即 Flink worker。
     *
     * @param sinkIdentifier 输出的前缀字符串。
     * @return 关闭的 DataStream。
     */
    @PublicEvolving
    public DataStreamSink<T> print(String sinkIdentifier) {
        PrintSinkFunction<T> printFunction = new PrintSinkFunction<>(sinkIdentifier, false);
        return addSink(printFunction).name("Print to Std. Out");
    }

    /**
     * 将 DataStream 写入标准错误流（stderr）。
     * <p>对于 DataStream 的每个元素，将写入 {@link Object#toString()} 的结果。
     *
     * <p>注意：这将在执行代码的机器上打印到 stderr，即 Flink worker。
     *
     * @param sinkIdentifier 输出的前缀字符串。
     * @return 关闭的 DataStream。
     */
    @PublicEvolving
    public DataStreamSink<T> printToErr(String sinkIdentifier) {
        PrintSinkFunction<T> printFunction = new PrintSinkFunction<>(sinkIdentifier, true);
        return addSink(printFunction).name("Print to Std. Err");
    }

    /**
     * 将 DataStream 作为字节数组写入套接字。输出格式由 {@link SerializationSchema} 指定。
     *
     * @param hostName 套接字的主机名
     * @param port 套接字的端口
     * @param schema 序列化模式
     * @return 关闭的 DataStream
     */
    @PublicEvolving
    public DataStreamSink<T> writeToSocket(
            String hostName, int port, SerializationSchema<T> schema) {
        DataStreamSink<T> returnStream = addSink(new SocketClientSink<>(hostName, port, schema, 0));
        returnStream.setParallelism(1); // It would not work if multiple instances would connect to the same port
        return returnStream;
    }

    /**
     * 将 dataStream 写入由 OutputFormat 描述的输出。
     * <p>该输出不参与 Flink 的检查点机制！
     *
     * <p>对于定期写入文件系统，建议使用 {@link org.apache.flink.streaming.api.functions.sink.filesystem.legacy.StreamingFileSink}。
     *
     * @param format 输出格式
     * @return 关闭的 DataStream
     * @deprecated 请使用 {@link #addSink(SinkFunction)} 方法显式使用 {@link org.apache.flink.streaming.api.functions.sink.filesystem.legacy.StreamingFileSink}。
     */
    @Deprecated
    @PublicEvolving
    public DataStreamSink<T> writeUsingOutputFormat(OutputFormat<T> format) {
        return addSink(new OutputFormatSinkFunction<>(format));
    }

    /**
     * 用于传递用户自定义算子及其类型信息以转换 DataStream 的方法。
     *
     * @param operatorName 算子的名称，用于日志记录
     * @param outTypeInfo 算子的输出类型
     * @param operator 包含转换逻辑的对象
     * @param <R> 返回流的类型
     * @return 构造的数据流
     * @see #transform(String, TypeInformation, OneInputStreamOperatorFactory)
     */
    @PublicEvolving
    public <R> SingleOutputStreamOperator<R> transform(String operatorName, TypeInformation<R> outTypeInfo,
            OneInputStreamOperator<T, R> operator) {

        return doTransform(operatorName, outTypeInfo, SimpleOperatorFactory.of(operator));
    }

    /**
     * 用于传递由给定工厂创建的用户自定义算子及其类型信息以转换 DataStream 的方法。
     *
     * <p>此方法使用较新的算子工厂，仅在需要自定义工厂时使用。
     *
     * @param operatorName 算子的名称，用于日志记录
     * @param outTypeInfo 算子的输出类型
     * @param operatorFactory 算子的工厂。
     * @param <R> 返回流的类型
     * @return 构造的数据流。
     */
    @PublicEvolving
    public <R> SingleOutputStreamOperator<R> transform(String operatorName, TypeInformation<R> outTypeInfo,
            OneInputStreamOperatorFactory<T, R> operatorFactory) {

        return doTransform(operatorName, outTypeInfo, operatorFactory);
    }

    protected <R> SingleOutputStreamOperator<R> doTransform(String operatorName, TypeInformation<R> outTypeInfo,
            StreamOperatorFactory<R> operatorFactory) {

        // 读取输入 Transform 的输出类型以诱发关于 MissingTypeInfo 的错误
        transformation.getOutputType();

        OneInputTransformation<T, R> resultTransform = new OneInputTransformation<>(
                this.transformation, operatorName, operatorFactory,
                outTypeInfo, environment.getParallelism(), false);

        @SuppressWarnings({"unchecked", "rawtypes"})
        SingleOutputStreamOperator<R> returnStream = new SingleOutputStreamOperator(environment, resultTransform);

        // 将一个算子添加到在调用 {@link #execute} 时应执行的算子列表中
        getExecutionEnvironment().addOperator(resultTransform);

        return returnStream;
    }

    /**
     * 用于为 DataStream 设置分区器的内部函数。
     *
     * @param partitioner 要设置的分区器。
     * @return 修改后的 DataStream。
     */
    protected DataStream<T> setConnectionType(StreamPartitioner<T> partitioner) {
        return new DataStream<>(
                this.getExecutionEnvironment(),
                new PartitionTransformation<>(this.getTransformation(), partitioner));
    }

    /**
     * 将给定的接收器添加到此 DataStream。
     * 只有添加了接收器的流才会在调用{@link StreamExecutionEnvironment#execute()} 方法时执行。
     *
     * @param sinkFunction 包含接收器 invoke 函数的对象。
     * @return 关闭的 DataStream。
     */
    public DataStreamSink<T> addSink(SinkFunction<T> sinkFunction) {

        // read the output type of the input Transform to coax out errors about MissingTypeInfo
        transformation.getOutputType();

        // configure the type if needed
        if (sinkFunction instanceof InputTypeConfigurable) {
            ((InputTypeConfigurable) sinkFunction).setInputType(getType(), getExecutionConfig());
        }

        return DataStreamSink.forSinkFunction(this, clean(sinkFunction));
    }

    /**
     * 将给定的 {@link Sink} 添加到此 DataStream。
     * 只有添加了接收器的流才会在调用 {@link StreamExecutionEnvironment#execute()} 方法时执行。
     *
     * @param sink 用户定义的接收器。
     * @return 关闭的 DataStream。
     */
    @PublicEvolving
    public DataStreamSink<T> sinkTo(Sink<T> sink) {
        return this.sinkTo(sink, CustomSinkOperatorUidHashes.DEFAULT);
    }

    /**
     * 将给定的 {@link Sink} 添加到此 DataStream。
     * 只有添加了接收器的流才会在调用 {@link StreamExecutionEnvironment#execute()} 方法时执行。
     *
     * <p>此方法仅用于恢复在拍摄快照之前未设置 uid 的快照。
     *
     * @param customSinkOperatorUidHashes 用于支持状态绑定的算子哈希值
     * @param sink 用户定义的接收器。
     * @return 关闭的 DataStream。
     */

    @PublicEvolving
    public DataStreamSink<T> sinkTo(Sink<T> sink, CustomSinkOperatorUidHashes customSinkOperatorUidHashes) {
        transformation.getOutputType();

        return DataStreamSink.forSink(this, sink, customSinkOperatorUidHashes);
    }

    /**
     * 触发流数据流的分布式执行，并返回给定 DataStream 元素的迭代器。
     *
     * <p>DataStream 应用程序以常规分布式方式在目标环境上执行，流中的事件通过 Flink 的 REST API
     * 轮询回此应用程序进程和线程。
     *
     * <p><b>重要</b> 必须关闭返回的迭代器以释放所有集群资源。
     */
    public CloseableIterator<T> executeAndCollect() throws Exception {
        return executeAndCollect("DataStream Collect");
    }

    /**
     * 触发流数据流的分布式执行，并返回给定 DataStream 元素的迭代器。
     *
     * <p>DataStream 应用程序以常规分布式方式在目标环境上执行，流中的事件通过 Flink 的 REST API 轮询回此应用程序进程和线程。
     *
     * <p><b>重要</b> 必须关闭返回的迭代器以释放所有集群资源。
     */
    public CloseableIterator<T> executeAndCollect(String jobExecutionName) throws Exception {
        return executeAndCollectWithClient(jobExecutionName).iterator;
    }

    /**
     * 触发流数据流的分布式执行，并返回给定 DataStream 元素的迭代器。
     *
     * <p>DataStream 应用程序以常规分布式方式在目标环境上执行，流中的事件通过 Flink 的 REST API
     * 轮询回此应用程序进程和线程。
     */
    public List<T> executeAndCollect(int limit) throws Exception {
        return executeAndCollect("DataStream Collect", limit);
    }

    /**
     * 触发流数据流的分布式执行，并返回给定 DataStream 元素的迭代器。
     *
     * <p>DataStream 应用程序以常规分布式方式在目标环境上执行，流中的事件通过 Flink 的 REST API
     * 轮询回此应用程序进程和线程。
     */
    public List<T> executeAndCollect(String jobExecutionName, int limit) throws Exception {
        Preconditions.checkState(limit > 0, "Limit must be greater than 0");

        try (ClientAndIterator<T> clientAndIterator = executeAndCollectWithClient(jobExecutionName)) {
            List<T> results = new ArrayList<>(limit);
            while (limit > 0 && clientAndIterator.iterator.hasNext()) {
                results.add(clientAndIterator.iterator.next());
                limit--;
            }

            return results;
        }
    }

    /**
     * 设置此 {@link DataStream} 中元素的收集，并返回一个迭代器，用于在作业执行开始后检索收集的元素。
     *
     * <p>注意：当收集多个流时，建议并行消费所有流，以避免对作业产生反压。
     * <p>注意：关闭返回的迭代器会取消作业！建议在不再对任何收集的流感兴趣时关闭所有迭代器。
     * <p>此方法在功能上等同于 {@link #collectAsync(Collector)}。
     *
     * @return 包含元素的迭代器
     */
    @Experimental
    public CloseableIterator<T> collectAsync() {
        final Collector<T> collector = new Collector<>();
        collectAsync(collector);
        return collector.getOutput();
    }

    /**
     * 设置此 {@link DataStream} 中元素的收集，稍后可以通过给定的 {@link Collector} 检索这些元素。
     *
     * <p>注意：当收集多个流时，建议并行消费所有流，以避免对作业产生反压。
     * <p>注意：关闭收集器的迭代器会取消作业！建议在不再对任何收集的流感兴趣时关闭所有迭代器。
     * <p>此方法在功能上等同于 {@link #collectAsync()}。
     *
     * <p>此方法旨在支持通过 {@code Consumer<DataStream<T>>} 应用接收器的用例，
     * 在这种情况下返回迭代器可能不可行（或不方便）。
     *
     * @param collector 可用于检索元素的收集器
     */
    @Experimental
    public void collectAsync(Collector<T> collector) {
        TypeSerializer<T> serializer = getType().createSerializer(
                                getExecutionEnvironment().getConfig().getSerializerConfig());
        String accumulatorName = "dataStreamCollect_" + UUID.randomUUID().toString();

        StreamExecutionEnvironment env = getExecutionEnvironment();
        MemorySize maxBatchSize =
                env.getConfiguration().get(CollectSinkOperatorFactory.MAX_BATCH_SIZE);
        Duration socketTimeout =
                env.getConfiguration().get(CollectSinkOperatorFactory.SOCKET_TIMEOUT);
        CollectSinkOperatorFactory<T> factory =
                new CollectSinkOperatorFactory<>(
                        serializer, accumulatorName, maxBatchSize, socketTimeout);
        CollectStreamSink<T> sink = new CollectStreamSink<>(this, factory);
        sink.name("Data stream collect sink");

        String operatorUid = "dataStreamCollect_" + sink.getTransformation().getId();
        sink.uid(operatorUid);

        long resultFetchTimeout =
                env.getConfiguration().get(RpcOptions.ASK_TIMEOUT_DURATION).toMillis();
        CollectResultIterator<T> iterator =
                new CollectResultIterator<>(
                        operatorUid,
                        serializer,
                        accumulatorName,
                        env.getCheckpointConfig(),
                        resultFetchTimeout);
        env.addOperator(sink.getTransformation());

        env.registerCollectIterator(iterator);
        collector.setIterator(iterator);
    }

    /**
     * 将每个分区的记录收集到一个单独的完整窗口中。窗口的触发将在输入结束时发生。
     * 对于这种非键控数据流（每条记录没有键），一个分区包含一个子任务的所有记录。
     *
     * @return 分区上的完整窗口化数据流。
     */
    @PublicEvolving
    public PartitionWindowedStream<T> fullWindowPartition() {
        return new NonKeyedPartitionWindowedStream<>(environment, this);
    }

    /**
     * 此类充当通过 {@link #collectAsync(Collector)} 收集的元素的访问器。
     *
     * @param <T> 元素类型
     */
    @Experimental
    public static class Collector<T> {
        private CloseableIterator<T> iterator;

        @Internal
        void setIterator(CloseableIterator<T> iterator) {
            this.iterator = iterator;
        }

        /**
         * 返回已收集元素的迭代器。返回的迭代器只能在作业执行被触发后使用。
         *
         * <p>此方法将始终返回相同的迭代器实例。
         *
         * @return 已收集元素的迭代器
         */
        public CloseableIterator<T> getOutput() {
            // we intentionally fail here instead of waiting, because it indicates a
            // misunderstanding on the user and would usually just block the application
            Preconditions.checkNotNull(iterator, "The job execution was not yet started.");
            return iterator;
        }
    }

    ClientAndIterator<T> executeAndCollectWithClient(String jobExecutionName) throws Exception {
        final CloseableIterator<T> iterator = collectAsync();

        final JobClient jobClient = getExecutionEnvironment().executeAsync(jobExecutionName);

        return new ClientAndIterator<>(jobClient, iterator);
    }

    /**
     * Returns the {@link Transformation} that represents the operation that logically creates this
     * {@link DataStream}.
     *
     * @return The Transformation
     */
    @Internal
    public Transformation<T> getTransformation() {
        return transformation;
    }
}
