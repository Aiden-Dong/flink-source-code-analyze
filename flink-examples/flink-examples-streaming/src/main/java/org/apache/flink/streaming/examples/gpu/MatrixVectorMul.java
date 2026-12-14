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

package org.apache.flink.streaming.examples.gpu;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.externalresource.ExternalResourceInfo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import org.apache.flink.util.Preconditions;

import jcuda.Pointer;
import jcuda.Sizeof;
import jcuda.jcublas.JCublas;
import jcuda.runtime.JCuda;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * 实现矩阵-向量乘法程序，演示如何在 Flink 中使用 GPU 资源。
 *
 * <p>输入是一个向量流，它将生成指定维度的随机向量。向量流的数据大小可以由用户指定。
 * 每个向量将在 {@link Multiplier} 中与一个随机的 dimension * dimension 矩阵相乘，
 * 结果将被发送到输出。
 *
 * <p>用法: MatrixVectorMul [--output <path>] [--dimension <dimension> --data-size
 * <data_size>]
 *
 * <p>如果未提供参数，程序将使用默认的向量维度 10 和数据大小 100 运行。
 *
 * <p>此示例展示了如何:
 *
 * <ul>
 *   <li>在算子中利用外部资源,
 *   <li>使用 GPU 资源加速复杂计算。
 * </ul>
 *
 * <p>注意，你需要通过以下步骤在 Flink 发行版中添加 JCuda 本地库:
 *
 * <ul>
 *   <li>从 http://www.jcuda.org/downloads/ 下载适合你的 CUDA 版本的 JCuda 本地库包
 *   <li>将适合你的 CUDA 版本、操作系统和架构的本地库 jcuda-natives 和 jcublas-natives 复制到 Flink 发行版的 "lib/" 文件夹中
 * </ul>
 */
public class MatrixVectorMul {

    private static final int DEFAULT_DIM = 10;
    private static final int DEFAULT_DATA_SIZE = 100;
    private static final String DEFAULT_RESOURCE_NAME = "gpu";

    public static void main(String[] args) throws Exception {

        // Checking input parameters
        final ParameterTool params = ParameterTool.fromArgs(args);
        System.out.println(
                "Usage: MatrixVectorMul [--output <path>] [--dimension <dimension> --data-size <data_size>] [--resource-name <resource_name>]");

        // Set up the execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        final int dimension = params.getInt("dimension", DEFAULT_DIM);
        final int dataSize = params.getInt("data-size", DEFAULT_DATA_SIZE);
        final String resourceName = params.get("resource-name", DEFAULT_RESOURCE_NAME);

        GeneratorFunction<Long, List<Float>> generatorFunction =
                index -> {
                    List<Float> randomRecord = new ArrayList<>();
                    for (int i = 0; i < dimension; ++i) {
                        randomRecord.add((float) Math.random());
                    }
                    return randomRecord;
                };

        // Generates random vectors with specified dimension
        DataGeneratorSource<List<Float>> generatorSource =
                new DataGeneratorSource<>(generatorFunction, dataSize, Types.LIST(Types.FLOAT));

        DataStream<List<Float>> result =
                env.fromSource(generatorSource, WatermarkStrategy.noWatermarks(), "Vectors Source")
                        .map(new Multiplier(dimension, resourceName));

        // Emit result
        if (params.has("output")) {
            result.sinkTo(
                    FileSink.forRowFormat(
                                    new Path(params.get("output")),
                                    new SimpleStringEncoder<List<Float>>())
                            .build());
        } else {
            System.out.println("Printing result to stdout. Use --output to specify output path.");
            result.print();
        }
        // Execute program
        env.execute("Matrix-Vector Multiplication");
    }

    // *************************************************************************
    // USER FUNCTIONS
    // *************************************************************************

    /** 使用 CUBLAS 库的矩阵-向量乘法器. */
    private static final class Multiplier extends RichMapFunction<List<Float>, List<Float>> {
        private final int dimension;
        private final String resourceName;
        private Pointer matrixPointer;

        Multiplier(int dimension, String resourceName) {
            this.dimension = dimension;
            this.resourceName = resourceName;
        }

        @Override
        public void open(OpenContext openContext) {
            final String originTempDir = System.getProperty("java.io.tmpdir");
            final String newTempDir = originTempDir + "/jcuda-" + UUID.randomUUID();
            System.setProperty("java.io.tmpdir", newTempDir);

            final Set<ExternalResourceInfo> externalResourceInfos = getRuntimeContext().getExternalResourceInfos(resourceName);
            Preconditions.checkState(!externalResourceInfos.isEmpty(),
                    "The MatrixVectorMul needs at least one GPU device while finding 0 GPU.");

            final Optional<String> firstIndexOptional = externalResourceInfos.iterator().next().getProperty("index");

            Preconditions.checkState(firstIndexOptional.isPresent());

            matrixPointer = new Pointer();
            final float[] matrix = new float[dimension * dimension];
            // 矩阵初始化
            for (int i = 0; i < dimension * dimension; ++i) {
                matrix[i] = (float) Math.random();
            }

            JCuda.cudaSetDevice(Integer.parseInt(firstIndexOptional.get()));
            JCublas.cublasInit();
            JCublas.cublasAlloc(dimension * dimension, Sizeof.FLOAT, matrixPointer);
            JCublas.cublasSetVector(
                    dimension * dimension, Sizeof.FLOAT, Pointer.to(matrix), 1, matrixPointer, 1);

            System.setProperty("java.io.tmpdir", originTempDir);
        }

        @Override
        public List<Float> map(List<Float> value) {
            final float[] input = new float[dimension];
            final float[] output = new float[dimension];
            final Pointer inputPointer = new Pointer();
            final Pointer outputPointer = new Pointer();

            // Fill the input and output vector
            for (int i = 0; i < dimension; i++) {
                input[i] = value.get(i);
                output[i] = 0;
            }

            // 为输入和输出分配设备内存
            JCublas.cublasAlloc(dimension, Sizeof.FLOAT, inputPointer);
            JCublas.cublasAlloc(dimension, Sizeof.FLOAT, outputPointer);

            // 初始化设备矩阵
            JCublas.cublasSetVector(dimension, Sizeof.FLOAT, Pointer.to(input), 1, inputPointer, 1);
            JCublas.cublasSetVector(dimension, Sizeof.FLOAT, Pointer.to(output), 1, outputPointer, 1);

            // 矩阵乘法器 : output = alpha * matrix * input + beta * y
            JCublas.cublasSgemv(
                    'n',
                    dimension,
                    dimension,
                    1.0f,
                    matrixPointer,
                    dimension,
                    inputPointer,
                    1,
                    0.0f,
                    outputPointer,
                    1);

            // 获取计算结果
            JCublas.cublasGetVector(
                    dimension, Sizeof.FLOAT, outputPointer, 1, Pointer.to(output), 1);

            // 清理内存
            JCublas.cublasFree(inputPointer);
            JCublas.cublasFree(outputPointer);

            List<Float> outputList = new ArrayList<>();
            for (int i = 0; i < dimension; ++i) {
                outputList.add(output[i]);
            }

            return outputList;
        }

        @Override
        public void close() {
            // Memory clean up
            JCublas.cublasFree(matrixPointer);

            // Shutdown cublas
            JCublas.cublasShutdown();
        }
    }
}
