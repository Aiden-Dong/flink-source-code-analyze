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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.slots.DefaultRequirementMatcher;
import org.apache.flink.runtime.slots.RequirementMatcher;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;


// JobScopedResourceTracker 就是针对单个 Job 的具体实现。
// 到作业级别的资源需求管理，并没有到算子级别
class JobScopedResourceTracker {

    private static final Logger LOG = LoggerFactory.getLogger(JobScopedResourceTracker.class);

    // only for logging purposes
    private final JobID jobId;


    private ResourceCounter resourceRequirements = ResourceCounter.empty();       // JobMaster 总的资源需求清单

    // 记录所有已满足的资源情况， 维护"已获得的资源"与"需求"之间的双向映射关系**
    private final BiDirectionalResourceToRequirementMapping resourceToRequirementMapping = new BiDirectionalResourceToRequirementMapping();

    // 多余资源：resourceToRequirementMapping 中已满的资源清单超过了最新的 resourceRequirements 请求资源清单 (需要被下线)
    private ResourceCounter excessResources = ResourceCounter.empty();

    // 需求匹配器：判断一个实际资源能否满足某个需求
    private final RequirementMatcher requirementMatcher = new DefaultRequirementMatcher();

    JobScopedResourceTracker(JobID jobId) {
        this.jobId = Preconditions.checkNotNull(jobId);
    }

    // 每次提交该作业总的资源需求
    public void notifyResourceRequirements(Collection<ResourceRequirement> newResourceRequirements) {

        Preconditions.checkNotNull(newResourceRequirements);

        //  TODO -1 : 清空需求资源
        resourceRequirements = ResourceCounter.empty();

        // TODO-2 : 添加新的资源需求清单
        for (ResourceRequirement newResourceRequirement : newResourceRequirements) {
            resourceRequirements = resourceRequirements.add(newResourceRequirement.getResourceProfile(), newResourceRequirement.getNumberOfRequiredSlots());
        }

        // 步骤3: 查找多余的 Slot (需求减少的情况)
        // 1. 遍历所有已分配的资源
        // 2. 对比新的需求
        // 3. 将多余的资源从 resourceToRequirementMapping 移到 excessResources
        findExcessSlots();

        // 1. 遍历 excessResources 中的多余资源
        // 2. 尝试匹配新的需求
        // 3. 如果匹配成功，将资源从 excessResources 移到 resourceToRequirementMapping
        tryAssigningExcessSlots();
    }

    public void notifyAcquiredResource(ResourceProfile resourceProfile) {
        Preconditions.checkNotNull(resourceProfile);
        final Optional<ResourceProfile> matchingRequirement =
                findMatchingRequirement(resourceProfile);
        if (matchingRequirement.isPresent()) {
            resourceToRequirementMapping.incrementCount(matchingRequirement.get(), resourceProfile, 1);
        } else {
            LOG.debug("Job {} acquired excess resource {}.", resourceProfile, jobId);
            excessResources = excessResources.add(resourceProfile, 1);
        }
    }

    private Optional<ResourceProfile> findMatchingRequirement(ResourceProfile resourceProfile) {
        return requirementMatcher.match(
                resourceProfile,
                resourceRequirements,
                resourceToRequirementMapping::getNumFulfillingResources);
    }

    public void notifyLostResource(ResourceProfile resourceProfile) {
        Preconditions.checkNotNull(resourceProfile);
        if (excessResources.getResourceCount(resourceProfile) > 0) {
            LOG.trace("Job {} lost excess resource {}.", jobId, resourceProfile);
            excessResources = excessResources.subtract(resourceProfile, 1);
            return;
        }

        Set<ResourceProfile> fulfilledRequirements =
                resourceToRequirementMapping
                        .getRequirementsFulfilledBy(resourceProfile)
                        .getResources();

        if (!fulfilledRequirements.isEmpty()) {
            // deduct the resource from any requirement
            // from a correctness standpoint the choice is arbitrary
            // from a resource utilization standpoint it could make sense to search for the
            // requirement with the largest
            // distance to the resource profile (i.e., the smallest requirement), but it may not
            // matter since we are
            // likely to get back a similarly-sized resource later on
            ResourceProfile assignedRequirement = fulfilledRequirements.iterator().next();

            resourceToRequirementMapping.decrementCount(assignedRequirement, resourceProfile, 1);

            tryAssigningExcessSlots();
        } else {
            throw new IllegalStateException(
                    String.format(
                            "Job %s lost a resource %s but no such resource was tracked.",
                            jobId, resourceProfile));
        }
    }

    public Collection<ResourceRequirement> getMissingResources() {
        final Collection<ResourceRequirement> missingResources = new ArrayList<>();

        for (Map.Entry<ResourceProfile, Integer> requirement : resourceRequirements.getResourcesWithCount()) {   // 遍历每一种资源需求规格

            ResourceProfile requirementProfile = requirement.getKey();   // 每个资源得到规格
            int numRequiredResources = requirement.getValue();           // 所需求的数量

            // 当前该规格已经具有的数量
            int numAcquiredResources = resourceToRequirementMapping.getNumFulfillingResources(requirementProfile);

            if (numAcquiredResources < numRequiredResources) {     // 表示改资源未得到满足
                missingResources.add(ResourceRequirement.create(requirementProfile, numRequiredResources - numAcquiredResources));
            }
        }
        return missingResources;
    }

    public Collection<ResourceRequirement> getAcquiredResources() {
        final Set<ResourceProfile> knownResourceProfiles = new HashSet<>();
        knownResourceProfiles.addAll(resourceToRequirementMapping.getAllResourceProfiles());
        knownResourceProfiles.addAll(excessResources.getResources());

        final List<ResourceRequirement> acquiredResources = new ArrayList<>();
        for (ResourceProfile knownResourceProfile : knownResourceProfiles) {
            int numTotalAcquiredResources =
                    resourceToRequirementMapping.getNumFulfilledRequirements(knownResourceProfile)
                            + excessResources.getResourceCount(knownResourceProfile);
            ResourceRequirement resourceRequirement =
                    ResourceRequirement.create(knownResourceProfile, numTotalAcquiredResources);
            acquiredResources.add(resourceRequirement);
        }

        return acquiredResources;
    }

    public boolean isEmpty() {
        return resourceRequirements.isEmpty() && excessResources.isEmpty();
    }

    public boolean isRequirementEmpty() {
        return resourceRequirements.isEmpty();
    }

    private void findExcessSlots() {

        final Collection<ExcessResource> excessResources = new ArrayList<>();

        for (ResourceProfile requirementProfile : resourceToRequirementMapping.getAllRequirementProfiles()) {  // 获取

            int numTotalRequiredResources = resourceRequirements.getResourceCount(requirementProfile);                    // 获取当前 该资源最新需求的数量
            int numTotalAcquiredResources = resourceToRequirementMapping.getNumFulfillingResources(requirementProfile);   // 获取已经获得改资源的数量

            if (numTotalAcquiredResources > numTotalRequiredResources) {
                // TODO-1 : 如果已满足的需求清单超过了最新需求清单， 则需要从已满足清单中拿走几个资源

                int numExcessResources = numTotalAcquiredResources - numTotalRequiredResources;  // 计算需要被排除的资源数量

                // 遍历当前需求已满足的资源清单列表
                for (Map.Entry<ResourceProfile, Integer> acquiredResource : resourceToRequirementMapping.getResourcesFulfilling(requirementProfile).getResourcesWithCount()) {

                    ResourceProfile acquiredResourceProfile = acquiredResource.getKey();  // 资源种类
                    int numAcquiredResources = acquiredResource.getValue();               // 该种类的资源数量

                    if (numAcquiredResources <= numExcessResources) {  // 标识当前类型不足以满足
                        excessResources.add(new ExcessResource(requirementProfile, acquiredResourceProfile, numAcquiredResources));
                        numExcessResources -= numAcquiredResources;
                    } else {
                        excessResources.add(new ExcessResource(requirementProfile, acquiredResourceProfile, numExcessResources));
                        break;
                    }
                }
            }
        }

        if (!excessResources.isEmpty()) {
            LOG.debug("Detected excess resources for job {}: {}", jobId, excessResources);
            for (ExcessResource excessResource : excessResources) {
                // 从最新资源映射清单中移除
                resourceToRequirementMapping.decrementCount(excessResource.requirementProfile, excessResource.resourceProfile, excessResource.numExcessResources);

                // 记录当前的移除资源清单
                this.excessResources = this.excessResources.add(excessResource.resourceProfile, excessResource.numExcessResources);
            }
        }
    }

    private void tryAssigningExcessSlots() {

        if (LOG.isTraceEnabled()) {
            LOG.trace("There are {} excess resources for job {} before re-assignment.", excessResources.getTotalResourceCount(), jobId);
        }

        ResourceCounter assignedResources = ResourceCounter.empty();
        // 遍历傣衣厨的资源清单
        for (Map.Entry<ResourceProfile, Integer> excessResource : excessResources.getResourcesWithCount()) {

            for (int i = 0; i < excessResource.getValue(); i++) {
                final ResourceProfile resourceProfile = excessResource.getKey();
                // 尝试使用该资源清单去匹配一个需求
                final Optional<ResourceProfile> matchingRequirement = findMatchingRequirement(resourceProfile);

                if (matchingRequirement.isPresent()) {
                    resourceToRequirementMapping.incrementCount(matchingRequirement.get(), resourceProfile, 1);
                    assignedResources = assignedResources.add(resourceProfile, 1);
                } else {
                    break;
                }
            }
        }

        for (Map.Entry<ResourceProfile, Integer> assignedResource : assignedResources.getResourcesWithCount()) {
            excessResources = excessResources.subtract(assignedResource.getKey(), assignedResource.getValue());
        }

        if (LOG.isTraceEnabled()) {
            LOG.trace("There are {} excess resources for job {} after re-assignment.", excessResources.getTotalResourceCount(), jobId);
        }
    }

    private static class ExcessResource {
        private final ResourceProfile requirementProfile;
        private final ResourceProfile resourceProfile;
        private final int numExcessResources;

        private ExcessResource(
                ResourceProfile requirementProfile,
                ResourceProfile resourceProfile,
                int numExcessResources) {
            this.requirementProfile = requirementProfile;
            this.resourceProfile = resourceProfile;
            this.numExcessResources = numExcessResources;
        }

        @Override
        public String toString() {
            return "ExcessResource{"
                    + "numExcessResources="
                    + numExcessResources
                    + ", requirementProfile="
                    + requirementProfile
                    + ", resourceProfile="
                    + resourceProfile
                    + '}';
        }
    }
}
