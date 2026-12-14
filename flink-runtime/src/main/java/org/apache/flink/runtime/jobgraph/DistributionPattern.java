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

package org.apache.flink.runtime.jobgraph;

import org.apache.flink.runtime.executiongraph.EdgeManagerBuildUtil;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.IntermediateResultPartition;

/**
 * A distribution pattern determines, which sub tasks of a producing task are connected to which
 * consuming sub tasks.
 *
 * <p>It affects how {@link ExecutionVertex} and {@link IntermediateResultPartition} are connected
 * in {@link EdgeManagerBuildUtil}
 */
public enum DistributionPattern {

    // 每个上游子任务连接到所有下游子任务。
    // 例如 : 上游并行度=4，下游并行度=4
    //  upstream[0] → downstream[0,1,2,3]
    //  upstream[1] → downstream[0,1,2,3]
    //  upstream[2] → downstream[0,1,2,3]
    //  upstream[3] → downstream[0,1,2,3]
    ALL_TO_ALL,


    // 每个上游子任务只连接到下游的一个或少数几个子任务。
    //
    //上游并行度=4，下游并行度=4（1:1）
    //upstream[0] → downstream[0]
    //upstream[1] → downstream[1]
    //upstream[2] → downstream[2]
    //upstream[3] → downstream[3]
    //
    //上游并行度=4，下游并行度=2（N:1）
    //upstream[0,1] → downstream[0]
    //upstream[2,3] → downstream[1]
    POINTWISE
}
