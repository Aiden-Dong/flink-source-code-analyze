package org.apache.flink.streaming.examples.test;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDeclaration;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import javax.xml.crypto.Data;

import java.time.Duration;
import java.util.List;

/**************************************************************************************************
 * <pre>                                                                                          *
 *  .....                                                                                         *
 * </pre>                                                                                         *
 *                                                                                                *
 * @auth : 20012523                                                                                *
 * @date : 2026/5/11                                                                                *
 * ============================================================================================== */
public class FlinkApplicationExample {
    public static void main(String[] args) throws Exception {



        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(3);

        // source(1)  ==[Reblance]=> map(3)   ===[Hash]=> Reduce(3)   ==[Forward]=> Sink(3)

        DataStreamSource<String> socketStream = env.socketTextStream("localhost", 9999);

        DataStream<Tuple2<String, Integer>> stream = socketStream.map(
                new MapFunction<String, Tuple2<String, Integer>>() {
                    @Override
                    public Tuple2<String, Integer> map(String value) throws Exception {
                        String[] items = value.split(" ");
                        if (items.length != 2) {
                            throw new RuntimeException("错误的数据格式");
                        }

                        String groupName = items[0];
                        int metric = Integer.valueOf(items[1]);

                        return Tuple2.<String, Integer>of(groupName, metric);
                    }
                });

        SingleOutputStreamOperator<Tuple2<String, Integer>> reduce = stream
                .keyBy(tuple -> tuple.f0)
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
                .process(new ProcessWindowFunction<Tuple2<String, Integer>, Tuple2<String, Integer>, String, TimeWindow>() {
                    @Override
                    public void process(String key,
                            ProcessWindowFunction<Tuple2<String, Integer>, Tuple2<String, Integer>, String, TimeWindow>.Context context,
                            Iterable<Tuple2<String, Integer>> elements,
                            Collector<Tuple2<String, Integer>> out) throws Exception {

                        ValueStateDescriptor<Integer> valueStateDescriptor = new ValueStateDescriptor("value-collect",
                                TypeInformation.of(Integer.class));

                        KeyedStateStore keyedStateStore = context.globalState();
                        ValueState<Integer> valueState = keyedStateStore.getState(valueStateDescriptor);
                        Integer sum = valueState.value();

                        if (sum == null){
                            sum = 0;
                        }

                        for (Tuple2<String, Integer> ele : elements){
                            sum = sum + ele.f1;
                            valueState.update(sum);
                        }
                        out.collect(Tuple2.of(key, sum));
                    }
                });

        reduce.print();

//        StreamGraph streamGraph = env.getStreamGraph();
//
//        JobGraph jobGraph = streamGraph.getJobGraph();
//
//        System.out.println(streamGraph.getStreamingPlanAsJSON());
//
//
//        for (JobVertex vertex : jobGraph.getVertices()){
//            System.out.println(vertex.getName());
//        }

        env.execute();
    }
}
