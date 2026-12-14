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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Default {@link ResourceTracker} implementation. */
public class DefaultResourceTracker implements ResourceTracker {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultResourceTracker.class);

    // 内部资源跟踪结构
    private final Map<JobID, JobScopedResourceTracker> trackers = new HashMap<>();

    /****
     * 1. 记录需求：记录当前JOB 所需要的总的资源需求
     * 2. 识别多余资源：当需求减少时，标记多余的 Slot
     * 3. 重用多余资源：当需求增加时，优先使用已有的多余 Slot
     * 4. 计算缺口：为后续的资源分配提供依据 (通过 getMissingResources())
     *
     * 这个方法实现了 智能的资源跟踪，避免了资源浪费，提高了资源利用率。
     */
    @Override
    public void notifyResourceRequirements(JobID jobId, Collection<ResourceRequirement> resourceRequirements) {

        // 参数校验
        Preconditions.checkNotNull(jobId);
        Preconditions.checkNotNull(resourceRequirements);

        LOG.trace("Received notification for job {} having new resource requirements {}.", jobId, resourceRequirements);

        // 步骤3: 获取或创建该 Job 的 Tracker
        getOrCreateTracker(jobId).notifyResourceRequirements(resourceRequirements);

        // 步骤4: 检查是否可以移除 Tracker (如果需求为空)
        if (resourceRequirements.isEmpty()) {
            checkWhetherTrackerCanBeRemoved(jobId, trackers.get(jobId));
        }
    }

    private void checkWhetherTrackerCanBeRemoved(JobID jobId, JobScopedResourceTracker tracker) {
        if (tracker.isEmpty()) {
            LOG.debug("Stopping tracking of resources for job {}.", jobId);
            trackers.remove(jobId);
        }
    }

    @Override
    public void notifyAcquiredResource(JobID jobId, ResourceProfile resourceProfile) {
        Preconditions.checkNotNull(jobId);
        Preconditions.checkNotNull(resourceProfile);

        LOG.trace("Received notification for job {} having acquired resource {}.", jobId, resourceProfile);

        getOrCreateTracker(jobId).notifyAcquiredResource(resourceProfile);
    }

    private JobScopedResourceTracker getOrCreateTracker(JobID jobId) {

        return trackers.computeIfAbsent(
                jobId, ignored -> {
                    LOG.debug("Initiating tracking of resources for job {}.", jobId);
                    return new JobScopedResourceTracker(jobId);
                });
    }

    @Override
    public void notifyLostResource(JobID jobId, ResourceProfile resourceProfile) {
        Preconditions.checkNotNull(jobId);
        Preconditions.checkNotNull(resourceProfile);
        JobScopedResourceTracker tracker = trackers.get(jobId);

        if (tracker != null) {
            LOG.trace("Received notification for job {} having lost resource {}.", jobId, resourceProfile);

            tracker.notifyLostResource(resourceProfile);

            checkWhetherTrackerCanBeRemoved(jobId, tracker);
        } else {
            LOG.trace("Received notification for job {} having lost resource {}, but no such job was tracked.", jobId, resourceProfile);
        }
    }

    @Override
    public void clear() {
        trackers.clear();
    }

    // 获取所有作业的资源缺失清单
    @Override
    public Map<JobID, Collection<ResourceRequirement>> getMissingResources() {

        Map<JobID, Collection<ResourceRequirement>> allMissingResources = new HashMap<>();

        for (Map.Entry<JobID, JobScopedResourceTracker> tracker : trackers.entrySet()) {   // 遍历所有的作业

            Collection<ResourceRequirement> missingResources = tracker.getValue().getMissingResources();  // 计算每个作业的资源缺口

            if (!missingResources.isEmpty()) {
                allMissingResources.put(tracker.getKey(), missingResources);
            }
        }
        return allMissingResources;
    }

    @Override
    public Collection<ResourceRequirement> getAcquiredResources(JobID jobId) {
        Preconditions.checkNotNull(jobId);
        JobScopedResourceTracker tracker = trackers.get(jobId);
        return tracker == null ? Collections.emptyList() : tracker.getAcquiredResources();
    }

    @Override
    public boolean isRequirementEmpty(JobID jobId) {
        return Optional.ofNullable(trackers.get(jobId))
                .map(JobScopedResourceTracker::isRequirementEmpty)
                .orElse(true);
    }

    @VisibleForTesting
    boolean isEmpty() {
        return trackers.isEmpty();
    }
}
