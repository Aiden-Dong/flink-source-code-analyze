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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.runtime.clusterframework.types.ResourceID;

import java.util.Collection;

/** Resource related actions which the {@link SlotManager} can perform. */
public interface ResourceAllocator {

    /** 告诉 SlotManager 当前环境是否支持动态资源管理. */
    boolean isSupported();

    /** 清理已断开连接的 TaskManager */
    void cleaningUpDisconnectedResource(ResourceID resourceID);

    /** 声明式地告诉外部系统需要什么资源 */
    void declareResourceNeeded(Collection<ResourceDeclaration> resourceDeclarations);
}
