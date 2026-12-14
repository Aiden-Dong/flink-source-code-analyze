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

package org.apache.flink.streaming.examples.dsv2.eventtime;

import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.ListStateDeclaration;
import org.apache.flink.api.common.state.StateDeclaration;
import org.apache.flink.api.common.state.StateDeclarations;
import org.apache.flink.api.common.state.ValueStateDeclaration;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.typeinfo.TypeDescriptors;
import org.apache.flink.api.connector.dsv2.WrappedSink;
import org.apache.flink.api.connector.dsv2.WrappedSource;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.core.fs.Path;
import org.apache.flink.datastream.api.ExecutionEnvironment;
import org.apache.flink.datastream.api.common.Collector;
import org.apache.flink.datastream.api.context.PartitionedContext;
import org.apache.flink.datastream.api.context.StateManager;
import org.apache.flink.datastream.api.extension.eventtime.EventTimeExtension;
import org.apache.flink.datastream.api.extension.eventtime.function.OneInputEventTimeStreamProcessFunction;
import org.apache.flink.datastream.api.extension.eventtime.timer.EventTimeManager;
import org.apache.flink.datastream.api.stream.NonKeyedPartitionStream;
import org.apache.flink.formats.csv.CsvReaderFormat;
import org.apache.flink.streaming.api.functions.sink.PrintSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.util.ParameterTool;

import java.time.Duration;
import java.util.Objects;
import java.util.Set;

/**
 * 此示例演示如何统计新闻发布后1小时内每条新闻的点击次数。
 *
 * <p>输入由一系列 {@link NewsEvent} 组成，分为两类：新闻发布和新闻点击。每个 {@link NewsEvent} 包含三个组成部分：事件类型、新闻ID和时间戳。
 * 值得注意的是，每条新闻只有一个类型为 {@link NewsEventType#PUBLISH} 的事件。
 *
 * <p>用法：
 *
 * <ul>
 *   <li> --output : 作业将结果写入的输出目录。如果未提供输出路径，作业将把结果打印到 stdout。
 * </ul>
 *
 * <p>此示例展示了如何： 在 DataStream API V2 中使用事件时间扩展
 *
 *
 * <p>请注意，如果您打算在 IDE 中运行此示例，必须首先添加以下 VM 选项： "--add-opens=java.base/java.util=ALL-UNNAMED"。
 * 这是必要的，因为 JDK 17+ 中的模块系统限制了某些反射操作。
 *
 * <p>请注意，DataStream API V2 是一组新的 API，旨在逐步替代原有的 DataStream API。 它目前处于实验阶段，尚未完全可用于生产环境。
 */
public class CountNewsClicks {


    /**
     * {@link NewsEvent} 的类型，注意每条新闻只有一个类型为 {@link NewsEventType#PUBLISH} 的事件。
     */
    public enum NewsEventType {
        PUBLISH,   // 新闻发布
        CLICK      // 新闻点击
    }

    /**
     * {@link NewsEvent} 表示新闻上的一个事件，包含事件类型、新闻ID和时间戳。
     */
    public static class NewsEvent {
        public long newsId;           // 新闻 ID
        public long timestamp;        // 时间戳
        public NewsEventType type;    // 新闻类型
    }

    /**
     * {@link NewsClicks} 表示新闻发布后一小时内的点击次数。
     */
    public static class NewsClicks {
        public long newsId;
        public long clicks;

        public NewsClicks(long newsId, long clicks) {
            this.newsId = newsId;
            this.clicks = clicks;
        }

        @Override
        public String toString() {
            return String.format("%d,%d", this.newsId, this.clicks);
        }
    }

    public static void main(String[] args) throws Exception {
        // 参数解析
        final ParameterTool params = ParameterTool.fromArgs(args);
        final boolean fileOutput = params.has("output");

        // 获取执行环境
        ExecutionEnvironment env = ExecutionEnvironment.getInstance();

        // 构建读取 CSV 文件 Source

        String inputFilePath = Objects.requireNonNull(   // CSV 文件加载路径: {新闻ID}, {时间戳}, {新闻类型}
                CountNewsClicks.class.getClassLoader().getResource("datas/dsv2/eventtime/CountNewsClicksEvents.csv"))
                        .getPath();
        CsvReaderFormat<NewsEvent> csvFormat = CsvReaderFormat.forPojo(NewsEvent.class);
        FileSource<NewsEvent> fileSource = FileSource.forRecordStreamFormat(csvFormat, new Path(inputFilePath)).build();  // File-Source
        NonKeyedPartitionStream<NewsEvent> source =
                env.fromSource(new WrappedSource<>(fileSource), "news source");

        NonKeyedPartitionStream<NewsClicks> clicksStream =
                source.process( // 输入的时间戳字段被视为事件时间
                                EventTimeExtension.<NewsEvent>newWatermarkGeneratorBuilder(event -> event.timestamp)
                                        .periodicWatermark(Duration.ofMillis(200))      // 每 200 毫秒生成一次事件时间水位线
                                        .withIdleness(Duration.ofSeconds(30))           //  如果输入空闲超过 30 秒，在事件时间水位线
                                        .withMaxOutOfOrderTime(Duration.ofSeconds(10))  // 将事件的最大乱序时间设置为 10 秒，这意味着如果在 12:00:00 收到一个事件，那么不应再收到早于 11:59:30 的事件
                                        .buildAsProcessFunction())                     // 将事件时间水位线生成器构建为 ProcessFunction
                        .keyBy(event -> event.newsId)   // 按照新闻ID 进行分组
                        .process(EventTimeExtension.wrapProcessFunction(
                                new CountNewsClicksProcessFunction())
                        );

        if (fileOutput) {
            // write results to file
            clicksStream.toSink(
                            new WrappedSink<>(
                                    FileSink.<NewsClicks>forRowFormat(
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
                    .withName("output");
        } else {
            // Print the results to the STDOUT.
            clicksStream.toSink(new WrappedSink<>(new PrintSink<>())).withName("print-sink");
        }

        env.execute("CountNewsClicks");
    }


    /**
     * 此处理函数将消费 {@link NewsEvent} 并统计新闻发布后1小时内的点击次数，  然后将结果 {@link NewsClicks} 发送到输出。
     *
     * <p>为了实现这个目标，我们将为每条新闻注册一个事件定时器，该定时器将在 新闻发布时间 + 1小时时触发，并记录每条新闻的点击次数。
     * 在定时器回调 {@code onEventTimer} 中，我们将输出点击次数。
     *
     * <p>为了处理新闻发布事件和点击事件之间可能出现的乱序情况，我们将使用 ListState 来存储在相应发布事件之前发生的点击事件的时间戳。
     *
     * <p>为了处理可能缺失的新闻发布事件，我们将为点击事件注册一个事件定时器，并将定时器设置为点击事件的时间戳加上一小时。
     */
    public static class CountNewsClicksProcessFunction
            implements OneInputEventTimeStreamProcessFunction<NewsEvent, NewsClicks> {

        private static final long ONE_HOUR_IN_MS = Duration.ofHours(1).toMillis();

        private EventTimeManager eventTimeManager;

        // 使用 ValueState 存储每条新闻的发布时间
        private final ValueStateDeclaration<Long> publishTimeStateDeclaration =
                StateDeclarations.valueState("publish_time", TypeDescriptors.LONG);

        // 使用 ValueState 存储每条新闻的点击次数
        private final ValueStateDeclaration<Long> clickCountStateDeclaration =
                StateDeclarations.valueState("click_count", TypeDescriptors.LONG);

        // 使用 ListState 存储每条新闻的待处理点击事件的时间戳。
        // 如果点击 {@code NewsEvent} 发生在相应的发布 {@link NewsEvent} 之前， 我们无法处理此点击事件，因为我们不知道新闻的发布时间。
        // 因此，我们将这个待处理的 {@code NewsEvent} 点击的时间戳存储在列表状态中。一旦发布 {@link NewsEvent} 到达，我们就可以继续处理待处理的点击事件。
        private final ListStateDeclaration<Long> pendingClicksStateDeclaration =
                StateDeclarations.listState("pending_clicks", TypeDescriptors.LONG);

        @Override
        public void initEventTimeProcessFunction(EventTimeManager eventTimeManager) {
            this.eventTimeManager = eventTimeManager;
        }

        @Override
        public Set<StateDeclaration> usesStates() {
            return Set.of(
                    publishTimeStateDeclaration,
                    clickCountStateDeclaration,
                    pendingClicksStateDeclaration);
        }

        @Override
        public void processRecord(
                NewsEvent record, Collector<NewsClicks> output, PartitionedContext<NewsClicks> ctx)
                throws Exception {

            if (record.type == NewsEventType.PUBLISH) {
                // 新闻发布事件到达
                long publishTime = record.timestamp;
                if (eventTimeManager.currentTime() > publishTime + ONE_HOUR_IN_MS) {
                    // 如果当前事件时间超过发布时间一小时以上，
                    // 则表明发布事件延迟到达；因此，应忽略此新闻。
                    return;
                }

                // 1. 记录新闻发布时间
                ctx.getStateManager().getState(publishTimeStateDeclaration).update(publishTime);

                // 2. 获取阻塞中的新闻点击事件
                Iterable<Long> pendingClicks = ctx.getStateManager().getState(pendingClicksStateDeclaration).get();
                if (pendingClicks != null) {
                    long addition = 0;
                    for (Long clickTime : pendingClicks) {
                        if (clickTime <= publishTime + ONE_HOUR_IN_MS) {
                            addition++;
                        }
                    }
                    addClickCount(ctx.getStateManager(), addition);   // 更新新闻点击事件
                }

                // 3. 记录新闻发布时效时间
                eventTimeManager.registerTimer(publishTime + ONE_HOUR_IN_MS);
            } else {
                // 获取新闻发布时间
                Long publishTime = ctx.getStateManager().getState(publishTimeStateDeclaration).value();
                if (publishTime == null) {
                    // If the news publication event has not yet arrived
                    // 1. record the click timestamp in the pending clicks list.
                    ctx.getStateManager()
                            .getState(pendingClicksStateDeclaration)
                            .add(record.timestamp);
                    // 2. to avoid the news not being processed for a long time when there is no
                    // publish event, register timer with the click timestamp + 1 hour.
                    eventTimeManager.registerTimer(record.timestamp + ONE_HOUR_IN_MS);
                } else if (record.timestamp <= publishTime + ONE_HOUR_IN_MS) {
                    // If the click event occurs within one hour of the news publication, update the
                    // click count.
                    addClickCount(ctx.getStateManager(), 1);
                }
            }
        }

        @Override
        public void onEventTimer(
                long timestamp, Collector<NewsClicks> output, PartitionedContext<NewsClicks> ctx)
                throws Exception {

            Long publishTime = ctx.getStateManager().getState(publishTimeStateDeclaration).value();

            if (publishTime == null) {
                // If the publishing time is null, it indicates that there is no publishing event
                // for
                // this news, or the news has already been processed; therefore, it should be
                // ignored.
                clearAllState(ctx.getStateManager());
                return;
            }

            // get the news that the current event timer belongs to
            long newsId = ctx.getStateManager().getCurrentKey();
            // get the click count of the news
            Long clickCount = ctx.getStateManager().getState(clickCountStateDeclaration).value();
            clickCount = clickCount == null ? 0 : clickCount;

            // send the result to output
            output.collect(new NewsClicks(newsId, clickCount));

            // clear the state and mark the news as processed
            clearAllState(ctx.getStateManager());
        }

        private void addClickCount(StateManager stateManager, long addition) throws Exception {
            ValueState<Long> clickCountState = stateManager.getState(clickCountStateDeclaration);
            Long previousCount = clickCountState.value();
            long newlyCount = previousCount == null ? addition : previousCount + addition;
            clickCountState.update(newlyCount);
        }

        private void clearAllState(StateManager stateManager) throws Exception {
            stateManager.getState(publishTimeStateDeclaration).clear();
            stateManager.getState(clickCountStateDeclaration).clear();
            stateManager.getState(pendingClicksStateDeclaration).clear();
        }
    }
}
