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

package org.apache.flink.streaming.examples.dsv2.wordcount;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.StateDeclaration;
import org.apache.flink.api.common.state.StateDeclarations;
import org.apache.flink.api.common.state.ValueStateDeclaration;
import org.apache.flink.api.common.typeinfo.TypeDescriptors;
import org.apache.flink.api.connector.dsv2.DataStreamV2SourceUtils;
import org.apache.flink.api.connector.dsv2.WrappedSink;
import org.apache.flink.api.connector.dsv2.WrappedSource;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.datastream.api.ExecutionEnvironment;
import org.apache.flink.datastream.api.common.Collector;
import org.apache.flink.datastream.api.context.PartitionedContext;
import org.apache.flink.datastream.api.function.OneInputStreamProcessFunction;
import org.apache.flink.datastream.api.stream.KeyedPartitionStream;
import org.apache.flink.datastream.api.stream.NonKeyedPartitionStream;
import org.apache.flink.streaming.api.functions.sink.PrintSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.examples.wordcount.util.WordCountData;
import org.apache.flink.util.ParameterTool;
import org.apache.flink.util.TimeUtils;

import java.time.Duration;
import java.util.Arrays;
import java.util.Set;

/**
 * 通过 DataStream API V2 实现 "WordCount" 程序，用于计算文本文件中简单的单词出现频率直方图。
 * 该作业目前将以流模式执行，未来将支持批处理模式执行。
 *
 * <p>输入是一个或多个纯文本文件，每行由换行符分隔。
 *
 * <p>用法:
 *
 * <ul>
 *   <li><code>--input <path></code>要读取的输入文件和/或目录列表。如果未提供输入, 程序将使用 {@link WordCountData} 中的默认数据运行。
 *   <li><code>--discovery-interval <duration></code>将文件读取器转换为连续源， 每隔指定时间间隔监控提供的输入目录并读取任何新文件。
 *   <li><code>--output <path></code>作业将结果写入的输出目录。如果未提供输出路径，作业将把结果打印到 <code>stdout</code>。
 * </ul>
 *
 * <p>此示例展示了如何:
 *
 * <ul>
 *   <li>通过 DataStream API V2 编写简单的 Flink 程序
 *   <li>使用元组数据类型
 *   <li>编写和使用自定义处理函数
 * </ul>
 *
 * <p>请注意，如果你打算在 IDE 中运行此示例，必须首先添加以下 VM 选项：
 * "--add-opens=java.base/java.util=ALL-UNNAMED"。这是必需的，因为 JDK 17+ 中的模块系统限制了某些反射操作。
 *           // 允许反射访问java.base 模块中 java.util 包的**非公开成员**（private/protected 字段和方法）
 *
 * <p>请注意，DataStream API V2 是一组新的 API，旨在逐步替代原始的 DataStream API。
 * 它目前处于实验阶段，尚未完全可用于生产环境。
 */
public class WordCount {

    // *************************************************************************
    // PROGRAM
    // *************************************************************************

    public static void main(String[] args) throws Exception {
        // parse the parameters
        final ParameterTool params = ParameterTool.fromArgs(args);

        // 获取执行环境实例。这是构建 Flink 应用程序的主要入口点。
        final ExecutionEnvironment env = ExecutionEnvironment.getInstance();

        // Apache Flink 对流处理和批处理的统一方法意味着，在有界输入上执行的 DataStream 应用程序无论配置何种执行模式，都会产生相同的最终结果。
        // 重要的是要注意这里"最终"的含义：
        // 以 STREAMING 模式执行的作业可能会产生增量更新（类似数据库中的 upsert 操作），
        // 而在 BATCH 模式下，它只会在最后产生一个最终结果。
        // 如果正确解释，最终结果将是相同的，但达到结果的过程可能不同。
        //
        // DataStream API 的"经典"执行行为称为 STREAMING 执行模式。应用程序应该对需要持续 增量处理且预期无限期在线运行的无界作业使用流式执行。
        //
        // 通过启用 BATCH 执行，我们允许 Flink 应用额外的优化，这些优化只有在我们知道输入
        // 是有界的情况下才能进行。
        // 例如，可以使用不同的连接/聚合策略，以及不同的 shuffle 实现，从而实现更高效的任务调度和故障恢复行为。
        //
        // 通过将运行时模式设置为 AUTOMATIC，如果所有数据源都是有界的，Flink 将选择 BATCH， 否则选择 STREAMING。
        //
        // 此作业目前将以流模式执行，未来将支持批处理模式执行。
        // TODO 在 FLINK-37290 问题完成后支持批处理模式执行。
        env.setExecutionMode(RuntimeExecutionMode.STREAMING);   // 开启流式执行模式

        NonKeyedPartitionStream<String> text;

        if (params.has("input")) {
            // 创建一个新的文件源，它将从给定的目录集中读取文件。
            // 每个文件将被处理为纯文本并基于换行符进行分割。
            FileSource.FileSourceBuilder<String> builder =
                    FileSource.forRecordStreamFormat(
                            new TextLineInputFormat(), new Path(params.get("input")));

            // If a discovery interval is provided, the source will
            // continuously watch the given directories for new files.
            if (params.has("discovery-interval")) {
                Duration discoveryInterval =
                        TimeUtils.parseDuration(params.get("discovery-interval"));
                builder.monitorContinuously(discoveryInterval);
            }

            text = env.fromSource(new WrappedSource<>(builder.build()), "file-input");
        } else {
            // Create a new from data source with default data {@code WordCountData}.
            text = env.fromSource(DataStreamV2SourceUtils.fromData(Arrays.asList(WordCountData.WORDS)),
                            "in-memory-input");
        }

        // 从源读取的文本行使用自定义处理函数分割成单词。
        // 下面实现的分词器将把每个单词输出为一个包含 (单词, 1) 的二元组
        KeyedPartitionStream<String, Tuple2<String, Integer>> keyedStream = text.process(new Tokenizer())
                        .withName("tokenizer")
                        // keyBy groups tuples based on the first field, the word.
                        // Using a keyBy allows performing aggregations and other
                        // stateful transformations over data on a per-key basis.
                        // This is similar to a GROUP BY clause in a SQL query.
                        .keyBy(value -> value.f0);

        // 对于每个键，我们通过自定义的 Counter 处理函数对第二个字段（计数）执行简单求和。
        // 每次在流中看到每个单词的新实例时，它将持续输出更新。
        // Flink 未来将提供更方便的内置函数，例如聚合。这将使用户无需在此应用程序中编写自己的 Counter 处理函数。
        NonKeyedPartitionStream<Tuple2<String, Integer>> counts = keyedStream.process(new Counter());

        if (params.has("output")) {
            // Given an output directory, Flink will write the results to a file
            // using a simple string encoding. In a production environment, this might
            // be something more structured like CSV, Avro, JSON, or Parquet.
            counts.toSink(
                            new WrappedSink<>(
                                    FileSink.<Tuple2<String, Integer>>forRowFormat(
                                                    new Path(params.get("output")),
                                                    new SimpleStringEncoder<>())
                                            .withRollingPolicy(
                                                    DefaultRollingPolicy.builder()
                                                            .withMaxPartSize(
                                                                    MemorySize.ofMebiBytes(1))
                                                            .withRolloverInterval(
                                                                    Duration.ofSeconds(10))
                                                            .build())
                                            .build()))
                    .withName("file-sink");
        } else {
            // Print the results to the STDOUT.
            counts.toSink(new WrappedSink<>(new PrintSink<>())).withName("print-sink");
        }

        // Apache Flink applications are composed lazily. Calling execute
        // submits the Job and begins processing.
        env.execute("WordCount");
    }

    // *************************************************************************
    // USER PROCESS FUNCTIONS
    // *************************************************************************

    /**
     * Implements the string tokenizer that splits sentences into words as a user-defined
     * ProcessFunction. The process function takes a line (String) and splits it into multiple pairs
     * in the form of "(word,1)" ({@code Tuple2<String, Integer>}).
     */
    public static final class Tokenizer
            implements OneInputStreamProcessFunction<String, Tuple2<String, Integer>> {

        @Override
        public void processRecord(
                String record,
                Collector<Tuple2<String, Integer>> output,
                PartitionedContext<Tuple2<String, Integer>> ctx)
                throws Exception {
            // normalize and split the line
            String[] tokens = record.toLowerCase().split("\\W+");

            // emit the pairs
            for (String token : tokens) {
                if (!token.isEmpty()) {
                    output.collect(new Tuple2<>(token, 1));
                }
            }
        }
    }

    /**
     * 实现一个单词计数器，作为自定义 ProcessFunction 在流模式下统计接收到的单词。
     * 该函数使用 ValueState 存储每个单词的计数，当接收到记录 "(单词,1)" 时，
     * 它将更新单词的计数并输出结果。
     *
     * <p>请注意，这只是如何使用 DataStream API V2 编写流式作业的示例。
     * 它目前涉及一些复杂性。未来，我们将提供更友好的 API 和扩展来简化这个过程。
     */
    public static final class Counter
            implements OneInputStreamProcessFunction<
                    Tuple2<String, Integer>, Tuple2<String, Integer>> {

        // uses a ValueState to store the count of each word
        private final ValueStateDeclaration<Integer> countStateDeclaration =
                StateDeclarations.valueState("count", TypeDescriptors.INT);

        @Override
        public Set<StateDeclaration> usesStates() {
            // declare a ValueState to store the count of each word
            return Set.of(countStateDeclaration);
        }

        @Override
        public void processRecord(
                Tuple2<String, Integer> record,
                Collector<Tuple2<String, Integer>> output,
                PartitionedContext<Tuple2<String, Integer>> ctx)
                throws Exception {
            // calculate the new count of the word
            String word = record.f0;
            Integer count = record.f1;
            Integer previousCount = ctx.getStateManager().getState(countStateDeclaration).value();
            Integer newlyCount = previousCount == null ? count : previousCount + count;

            // update the count of the word
            ctx.getStateManager().getState(countStateDeclaration).update(newlyCount);

            // output the result
            output.collect(Tuple2.of(word, newlyCount));
        }
    }
}
