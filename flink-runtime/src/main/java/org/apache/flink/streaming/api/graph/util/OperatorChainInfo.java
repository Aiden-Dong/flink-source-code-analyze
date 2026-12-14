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
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.runtime.jobgraph.InputOutputFormatContainer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 维护一个operator chain的信息的辅助类
 */
@Internal
public class OperatorChainInfo {

    // Chain 的起始ID, 对应JobVertex 的主算子
    // 接收网络输入的节点 或者是Source节点
    private final Integer startNodeId;

    // 存储chain中所有算子的hash信息, 生成 OperatorID（确保跨作业重启的一致性）
    private final Map<Integer, List<ChainedOperatorHashInfo>> chainedOperatorHashes;

    private final Map<Integer, ChainedSourceInfo> chainedSources;    // 存储chain到当前算子的source信息
    private final Map<Integer, ResourceSpec> chainedMinResources;         // 每个算子的最小资源需求
    private final Map<Integer, ResourceSpec> chainedPreferredResources;   // 每个算子的首选资源配置
    private final Map<Integer, String> chainedNames;                      // 每个算子的chained名称

    private final Map<Integer, OperatorInfo> chainedOperatorInfos;       // 每个算子的详细信息

    private final List<OperatorCoordinator.Provider> coordinatorProviders;   // 所有需要Coordinator的算子的Provider列表

    private final List<StreamNode> chainedNodes;                    // chain中所有节点的列表（按添加顺序）

    private final List<StreamEdge> transitiveOutEdges;             // chain的传递输出边（跨chain的输出）

    private final List<StreamEdge> transitiveInEdges;              // chain的传递输入边（跨chain的输入）

    private InputOutputFormatContainer inputOutputFormatContainer = null;

    public OperatorChainInfo(int startNodeId) {
        this.startNodeId = startNodeId;
        this.chainedOperatorHashes = new HashMap<>();
        this.coordinatorProviders = new ArrayList<>();
        this.chainedSources = new HashMap<>();
        this.chainedMinResources = new HashMap<>();
        this.chainedPreferredResources = new HashMap<>();
        this.chainedNames = new HashMap<>();
        this.chainedNodes = new ArrayList<>();
        this.transitiveOutEdges = new ArrayList<>();
        this.transitiveInEdges = new ArrayList<>();
        this.chainedOperatorInfos = new HashMap<>();
    }

    public Integer getStartNodeId() {
        return startNodeId;
    }

    public List<ChainedOperatorHashInfo> getChainedOperatorHashes(int startNodeId) {
        return chainedOperatorHashes.get(startNodeId);
    }

    public void addCoordinatorProvider(OperatorCoordinator.Provider coordinator) {
        coordinatorProviders.add(coordinator);
    }

    public List<OperatorCoordinator.Provider> getCoordinatorProviders() {
        return coordinatorProviders;
    }

    public Map<Integer, ChainedSourceInfo> getChainedSources() {
        return chainedSources;
    }

    // 将一个 StreamNode（算子）添加到当前的算子链中
    public OperatorID addNodeToChain(int currentNodeId, String operatorName, JobVertexBuildContext jobVertexBuildContext) {

        StreamGraph streamGraph = jobVertexBuildContext.getStreamGraph();    // 获取执行图
        StreamNode streamNode = streamGraph.getStreamNode(currentNodeId);    // 获取当前执行节点

        recordChainedNode(streamNode);      // 将这个节点添加到算子链中

        List<ChainedOperatorHashInfo> operatorHashes = chainedOperatorHashes.computeIfAbsent(startNodeId, k -> new ArrayList<>());

        byte[] primaryHashBytes = jobVertexBuildContext.getHash(currentNodeId);   // 生成并保存算子的 Hash（用于识别算子）

        for (byte[] legacyHash : jobVertexBuildContext.getLegacyHashes(currentNodeId)) {
            operatorHashes.add(
                    new ChainedOperatorHashInfo(primaryHashBytes, legacyHash, streamNode));
        }

        // 处理算子协调器(如果有)
        streamNode
                .getCoordinatorProvider(operatorName, new OperatorID(primaryHashBytes))
                .map(coordinatorProviders::add);

        return new OperatorID(primaryHashBytes);
    }

    public void setTransitiveOutEdges(final List<StreamEdge> transitiveOutEdges) {
        this.transitiveOutEdges.addAll(transitiveOutEdges);
    }

    public List<StreamEdge> getTransitiveOutEdges() {
        return transitiveOutEdges;
    }

    public void recordChainedNode(StreamNode streamNode) {
        chainedNodes.add(streamNode);
    }

    public OperatorChainInfo newChain(Integer startNodeId) {
        return new OperatorChainInfo(startNodeId);
    }

    public List<StreamNode> getAllChainedNodes() {
        return chainedNodes;
    }

    public boolean hasFormatContainer() {
        return inputOutputFormatContainer != null;
    }

    public InputOutputFormatContainer getOrCreateFormatContainer() {
        if (inputOutputFormatContainer == null) {
            inputOutputFormatContainer =
                    new InputOutputFormatContainer(Thread.currentThread().getContextClassLoader());
        }
        return inputOutputFormatContainer;
    }

    public void addChainedSource(StreamNode sourceNode, ChainedSourceInfo chainedSourceInfo) {
        recordChainedNode(sourceNode);
        chainedSources.put(sourceNode.getId(), chainedSourceInfo);
    }

    public void addChainedMinResources(Integer sourceNodeId, ResourceSpec resourceSpec) {
        chainedMinResources.put(sourceNodeId, resourceSpec);
    }

    public ResourceSpec getChainedMinResources(Integer sourceNodeId) {
        return chainedMinResources.get(sourceNodeId);
    }

    public void addChainedPreferredResources(Integer sourceNodeId, ResourceSpec resourceSpec) {
        chainedPreferredResources.put(sourceNodeId, resourceSpec);
    }

    public ResourceSpec getChainedPreferredResources(Integer sourceNodeId) {
        return chainedPreferredResources.get(sourceNodeId);
    }

    public String getChainedName(Integer streamNodeId) {
        return chainedNames.get(streamNodeId);
    }

    public Map<Integer, String> getChainedNames() {
        return chainedNames;
    }

    public void addChainedName(Integer streamNodeId, String chainedName) {
        this.chainedNames.put(streamNodeId, chainedName);
    }

    public void addTransitiveInEdge(StreamEdge streamEdge) {
        transitiveInEdges.add(streamEdge);
    }

    public List<StreamEdge> getTransitiveInEdges() {
        return transitiveInEdges;
    }

    public OperatorInfo getOperatorInfo(Integer nodeId) {
        return chainedOperatorInfos.get(nodeId);
    }

    public OperatorInfo createAndGetOperatorInfo(Integer nodeId, OperatorID operatorId) {
        OperatorInfo operatorInfo = new OperatorInfo(operatorId);
        chainedOperatorInfos.put(nodeId, operatorInfo);
        return operatorInfo;
    }

    public Map<Integer, OperatorInfo> getOperatorInfos() {
        return Collections.unmodifiableMap(chainedOperatorInfos);
    }
}
