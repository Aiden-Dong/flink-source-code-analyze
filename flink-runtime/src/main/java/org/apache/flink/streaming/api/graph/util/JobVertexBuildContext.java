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

package org.apache.flink.streaming.api.graph.util;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.util.SerializedValue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Helper class encapsulates all necessary information and configurations required during the
 * construction of job vertices.
 */
@Internal
public class JobVertexBuildContext {

    private final JobGraph jobGraph;              // 要构建 的 JobGraph 目标图
    private final StreamGraph streamGraph;        // 已知的 StreamGraph 逻辑图

    /**
     * key: chain的起始节点ID（startNodeId）
     * value: OperatorChainInfo（该chain的完整信息）
     * 使用LinkedHashMap保持插入顺序
     */
    private final Map<Integer, OperatorChainInfo> chainInfosInOrder;     // 按顺序存储的Chain信息

    /**
     * • 存储chain内每个算子的**StreamConfig**配置
     * • 用于运行时创建operator实例
     * 外层key: chain的起始节点ID
     * 内层key: chain内算子的节点ID
     * value: 该算子的StreamConfig
     */
    private final Map<Integer, Map<Integer, StreamConfig>> chainedConfigs;

    /**
     * key: chain的起始节点ID
     * value: 对应的JobVertex
     * 使用LinkedHashMap保持创建顺序
     */
    private final Map<Integer, JobVertex> jobVerticesInOrder;        // 创建的JobVertex（按顺序）

    // Coordinator序列化Future
    // 存储异步序列化的Coordinator Provider
    private final Map<JobVertexID,
                    List<CompletableFuture<SerializedValue<OperatorCoordinator.Provider>>>> coordinatorSerializationFuturesPerJobVertex;


    private final List<StreamEdge> physicalEdgesInOrder;           // 存储StreamEdge（跨JobVertex的物理边）, 保持添加顺序
    private final AtomicBoolean hasHybridResultPartition;          // 是否有混合分区
    private final Map<Integer, byte[]> hashes;                      // 节点Hash值

    private final List<Map<Integer, byte[]>> legacyHashes;

    private final SlotSharingGroup defaultSlotSharingGroup;      // 默认Slot共享组

    public JobVertexBuildContext(
            JobGraph jobGraph,
            StreamGraph streamGraph,
            AtomicBoolean hasHybridResultPartition,
            Map<Integer, byte[]> hashes,
            List<Map<Integer, byte[]>> legacyHashes,
            SlotSharingGroup defaultSlotSharingGroup) {
        this.jobGraph = jobGraph;
        this.streamGraph = streamGraph;
        this.hashes = hashes;
        this.legacyHashes = legacyHashes;
        this.chainInfosInOrder = new LinkedHashMap<>();
        this.jobVerticesInOrder = new LinkedHashMap<>();
        this.physicalEdgesInOrder = new ArrayList<>();
        this.hasHybridResultPartition = hasHybridResultPartition;
        this.coordinatorSerializationFuturesPerJobVertex = new HashMap<>();
        this.chainedConfigs = new HashMap<>();
        this.defaultSlotSharingGroup = defaultSlotSharingGroup;
    }

    public void addChainInfo(Integer startNodeId, OperatorChainInfo chainInfo) {
        chainInfosInOrder.put(startNodeId, chainInfo);
    }

    public OperatorChainInfo getChainInfo(Integer startNodeId) {
        return chainInfosInOrder.get(startNodeId);
    }

    public Map<Integer, OperatorChainInfo> getChainInfosInOrder() {
        return chainInfosInOrder;
    }

    public StreamGraph getStreamGraph() {
        return streamGraph;
    }

    public boolean hasHybridResultPartition() {
        return hasHybridResultPartition.get();
    }

    public void setHasHybridResultPartition(boolean hasHybridResultPartition) {
        this.hasHybridResultPartition.set(hasHybridResultPartition);
    }

    public void addPhysicalEdgesInOrder(StreamEdge edge) {
        physicalEdgesInOrder.add(edge);
    }

    public List<StreamEdge> getPhysicalEdgesInOrder() {
        return physicalEdgesInOrder;
    }

    public void addJobVertex(Integer startNodeId, JobVertex jobVertex) {
        jobVerticesInOrder.put(startNodeId, jobVertex);
    }

    public Map<Integer, JobVertex> getJobVerticesInOrder() {
        return jobVerticesInOrder;
    }

    public JobVertex getJobVertex(Integer startNodeId) {
        return jobVerticesInOrder.get(startNodeId);
    }

    public void putCoordinatorSerializationFutures(
            JobVertexID vertexId,
            List<CompletableFuture<SerializedValue<OperatorCoordinator.Provider>>>
                    serializationFutures) {
        coordinatorSerializationFuturesPerJobVertex.put(vertexId, serializationFutures);
    }

    public Map<JobVertexID, List<CompletableFuture<SerializedValue<OperatorCoordinator.Provider>>>>
            getCoordinatorSerializationFuturesPerJobVertex() {
        return coordinatorSerializationFuturesPerJobVertex;
    }

    public Map<Integer, Map<Integer, StreamConfig>> getChainedConfigs() {
        return chainedConfigs;
    }

    public Map<Integer, StreamConfig> getOrCreateChainedConfig(Integer streamNodeId) {
        return chainedConfigs.computeIfAbsent(streamNodeId, key -> new HashMap<>());
    }

    public byte[] getHash(Integer streamNodeId) {
        return hashes.get(streamNodeId);
    }

    public List<byte[]> getLegacyHashes(Integer streamNodeId) {
        List<byte[]> hashes = new ArrayList<>();
        for (Map<Integer, byte[]> legacyHash : legacyHashes) {
            hashes.add(legacyHash.get(streamNodeId));
        }
        return hashes;
    }

    public JobGraph getJobGraph() {
        return jobGraph;
    }

    public SlotSharingGroup getDefaultSlotSharingGroup() {
        return defaultSlotSharingGroup;
    }
}
