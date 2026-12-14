/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.api.dag;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.attribute.Attribute;
import org.apache.flink.api.common.functions.InvalidTypesException;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.operators.util.OperatorValidationUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.MissingTypeInfo;
import org.apache.flink.core.memory.ManagedMemoryUseCase;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * {@code Transformation} 表示创建 DataStream 的操作。每个 DataStream 都有一个底层的 {@code Transformation}，它是该 DataStream 的来源。
 *
 * <p> 诸如 DataStream#map 之类的 API 操作会在底层创建一棵 {@code Transformation} 树。
 * 当流程序要执行时，该图会使用 {@code StreamGraphGenerator} 转换为 {@code StreamGraph}。
 *
 * <p>{@code Transformation} 不一定对应于运行时的物理操作。
 * 某些操作只是逻辑概念。 例如：union、split/select 数据流、分区。
 *
 * <p>以下 {@code Transformation} 图：
 *
 * <pre>{@code
 *   Source              Source
 *      +                   +
 *      |                   |
 *      v                   v
 *  Rebalance          HashPartition
 *      +                   +
 *      |                   |
 *      |                   |
 *      +------>Union<------+
 *                +
 *                |
 *                v
 *              Split
 *                +
 *                |
 *                v
 *              Select
 *                +
 *                v
 *               Map
 *                +
 *                |
 *                v
 *              Sink
 * }</pre>
 *
 * <p>在运行时会产生以下操作图：
 *
 * <pre>{@code
 * Source              Source
 *   +                   +
 *   |                   |
 *   |                   |
 *   +------->Map<-------+
 *             +
 *             |
 *             v
 *            Sink
 * }</pre>
 *
 * <p>关于分区、union、split/select 的信息最终会被编码在连接 source 到 map 操作的边中。
 *
 * @param <T> 此 {@code Transformation} 产生的元素类型
 */
@Internal
public abstract class Transformation<T> {

    // 必须等于 StreamGraphGenerator.UPPER_BOUND_MAX_PARALLELISM
    public static final int UPPER_BOUND_MAX_PARALLELISM = 1 << 15;

    // 用于为每个 Transformation 分配唯一 ID
    private static final AtomicInteger ID_COUNTER = new AtomicInteger(0);

    // 如果为 true，则 transformation 的并行度已被显式设置且应被遵守。
    // 否则并行度可以在运行时更改。
    private boolean parallelismConfigured;
    private @Nullable Map<String, String> additionalMetricVariables;

    public static int getNewNodeId() {
        return ID_COUNTER.incrementAndGet();
    }

    protected final int id;

    protected String name;

    protected String description;

    protected TypeInformation<T> outputType;

    // 用于处理 MissingTypeInfo。只要 outputType 尚未被查询，仍然可以使用 setOutputType() 更改它。
    // 之后尝试更改输出类型时会抛出异常。
    protected boolean typeUsed;

    private int parallelism;

    /**
     * 此流转换的最大并行度。它定义了动态扩展的上限以及用于分区状态的键组数量。
     */
    private int maxParallelism = -1;

    /**
     * 此流转换的最小资源。它定义了未来计划中动态资源调整的下限。
     */
    private ResourceSpec minResources = ResourceSpec.DEFAULT;

    /**
     * 此流转换的首选资源。它定义了未来计划中动态资源调整的上限。
     */
    private ResourceSpec preferredResources = ResourceSpec.DEFAULT;


    /**
     * 此Map中的每个entry表示此转换需要托管内存的算子作用域用例。
     * 键表示用例，而值是此转换针对该用例的特定权重。
     * 为某个用例预留的托管内存将根据此权重在一个槽位内的所有声明转换之间共享。
     */
    private final Map<ManagedMemoryUseCase, Integer> managedMemoryOperatorScopeUseCaseWeights = new EnumMap<>(ManagedMemoryUseCase.class);

    /**
     * 此映射是一个缓存，用于存储传递前驱节点，并在 {@code getTransitivePredecessors()} 中使用。
     */
    private final Map<Transformation<T>, List<Transformation<?>>> predecessorsCache = new HashMap<>();

    /** 此转换需要托管内存的槽位作用域用例。 */
    private final Set<ManagedMemoryUseCase> managedMemorySlotScopeUseCases = new HashSet<>();

    /**
     * 用户为此转换指定的 ID。用于在作业重启时分配相同的算子 ID。
     * 还有自动生成的 {@link #id}，它从静态计数器分配。该字段与此独立。
     */
    private String uid;

    private String userProvidedNodeHash;

    protected long bufferTimeout = -1;

    private Optional<SlotSharingGroup> slotSharingGroup;    // Slot共享资源组

    @Nullable private String coLocationGroupKey;

    private Attribute attribute = new Attribute.Builder().build();


    /**
     * 使用给定的名称、输出类型和并行度创建一个新的 {@code Transformation}。
     *
     * @param name {@code Transformation} 的名称，将显示在可视化和日志中
     * @param outputType 此 {@code Transformation} 的输出类型
     * @param parallelism 此 {@code Transformation} 的并行度
     */
    public Transformation(String name, TypeInformation<T> outputType, int parallelism) {
        this(name, outputType, parallelism, true);
    }

    /**
     * 使用给定的名称、输出类型和并行度创建一个新的 {@code Transformation}。
     *
     * @param name {@code Transformation} 的名称，将显示在可视化和日志中
     * @param outputType 此 {@code Transformation} 的输出类型
     * @param parallelism 此 {@code Transformation} 的并行度
     * @param parallelismConfigured 如果为 true，则 transformation 的并行度已被显式设置且应被遵守。 否则并行度可以在运行时更改。
     */
    public Transformation(String name, TypeInformation<T> outputType, int parallelism, boolean parallelismConfigured) {
        this.id = getNewNodeId();
        this.name = checkNotNull(name);
        this.outputType = outputType;
        this.parallelism = parallelism;
        this.slotSharingGroup = Optional.empty();
        this.parallelismConfigured = parallelismConfigured && parallelism != ExecutionConfig.PARALLELISM_DEFAULT;
    }

    /** 返回此 {@code Transformation} 的唯一 ID。 */
    public int getId() {
        return id;
    }

    /** 更改此 {@code Transformation} 的名称。 */
    public void setName(String name) {
        this.name = name;
    }

    /** 返回此 {@code Transformation} 的名称。 */
    public String getName() {
        return name;
    }

    /** 返回此 {@code Transformation} 的前驱节点缓存。 */
    @VisibleForTesting
    Map<Transformation<T>, List<Transformation<?>>> getPredecessorsCache() {
        return predecessorsCache;
    }

    /** 更改此 {@code Transformation} 的描述。 */
    public void setDescription(String description) {
        this.description = checkNotNull(description);
    }

    /** 返回此 {@code Transformation} 的描述。 */
    public String getDescription() {
        return description;
    }

    /** 返回此 {@code Transformation} 的并行度。 */
    public int getParallelism() {
        return parallelism;
    }

    /**
     * 设置此 {@code Transformation} 的并行度。
     *
     * @param parallelism 要在此 {@code Transformation} 上设置的新并行度。
     */
    public void setParallelism(int parallelism) {
        setParallelism(parallelism, true);
    }

    public void setParallelism(int parallelism, boolean parallelismConfigured) {
        OperatorValidationUtils.validateParallelism(parallelism);
        this.parallelism = parallelism;
        this.parallelismConfigured = parallelismConfigured && parallelism != ExecutionConfig.PARALLELISM_DEFAULT;
    }

    public boolean isParallelismConfigured() {
        return parallelismConfigured;
    }

    /**
     * 获取此流转换的最大并行度。
     * @return 此转换的最大并行度。
     */
    public int getMaxParallelism() {
        return maxParallelism;
    }

    /**
     * 设置此流转换的最大并行度。
     * @param maxParallelism 此流转换的最大并行度。
     */
    public void setMaxParallelism(int maxParallelism) {
        OperatorValidationUtils.validateMaxParallelism(maxParallelism, UPPER_BOUND_MAX_PARALLELISM);
        this.maxParallelism = maxParallelism;
    }

    /**
     * 设置此流转换的最小资源和首选资源。
     *
     * @param minResources 此转换的最小资源。
     * @param preferredResources 此转换的首选资源。
     */
    public void setResources(ResourceSpec minResources, ResourceSpec preferredResources) {
        OperatorValidationUtils.validateMinAndPreferredResources(minResources, preferredResources);
        this.minResources = minResources;
        this.preferredResources = preferredResources;
    }

    /**
     * 获取此流转换的最小资源。
     *
     * @return 此转换的最小资源。
     */
    public ResourceSpec getMinResources() {
        return minResources;
    }

    /**
     * 获取此流转换的首选资源。
     *
     * @return 此转换的首选资源。
     */
    public ResourceSpec getPreferredResources() {
        return preferredResources;
    }

    /**
     * 声明此 transfomer 包含特定的算子作用域托管内存用例。
     *
     * @param managedMemoryUseCase 此转换声明需要托管内存的用例。
     * @param weight 此转换的用例特定权重。用于在 OPERATOR 作用域用例中跨转换共享托管内存。查看各个 {@link ManagedMemoryUseCase} 以了解具体的权重定义。
     * @return 如果存在，返回之前的权重。
     */
    public Optional<Integer> declareManagedMemoryUseCaseAtOperatorScope(
            ManagedMemoryUseCase managedMemoryUseCase, int weight) {
        checkNotNull(managedMemoryUseCase);
        checkArgument(
                managedMemoryUseCase.scope == ManagedMemoryUseCase.Scope.OPERATOR,
                "Use case is not operator scope.");
        checkArgument(weight > 0, "Weights for operator scope use cases must be greater than 0.");

        return Optional.ofNullable(
                managedMemoryOperatorScopeUseCaseWeights.put(managedMemoryUseCase, weight));
    }

    /**
     * 声明此转换包含特定的槽位作用域托管内存用例。
     *
     * @param managedMemoryUseCase 此转换声明需要托管内存的用例。
     */

    public void declareManagedMemoryUseCaseAtSlotScope(ManagedMemoryUseCase managedMemoryUseCase) {
        checkNotNull(managedMemoryUseCase);
        checkArgument(managedMemoryUseCase.scope == ManagedMemoryUseCase.Scope.SLOT);

        managedMemorySlotScopeUseCases.add(managedMemoryUseCase);
    }

    protected void updateManagedMemoryStateBackendUseCase(boolean hasStateBackend) {
        if (hasStateBackend) {
            managedMemorySlotScopeUseCases.add(ManagedMemoryUseCase.STATE_BACKEND);
        } else {
            managedMemorySlotScopeUseCases.remove(ManagedMemoryUseCase.STATE_BACKEND);
        }
    }


    /**
     * 获取此转换需要托管内存的算子作用域用例，以及此转换的用例特定权重。 这些权重用于在用例中跨转换共享托管内存。
     * 查看各个 {@link ManagedMemoryUseCase} 以了解具体的权重定义。
     */
    public Map<ManagedMemoryUseCase, Integer> getManagedMemoryOperatorScopeUseCaseWeights() {
        return Collections.unmodifiableMap(managedMemoryOperatorScopeUseCaseWeights);
    }

    /** 获取此转换需要托管内存的槽位作用域用例。 */
    public Set<ManagedMemoryUseCase> getManagedMemorySlotScopeUseCases() {
        return Collections.unmodifiableSet(managedMemorySlotScopeUseCases);
    }

    /**
     * 为此算子设置用户提供的哈希值。这将按原样用于创建 JobVertexID。
     *
     * <p>用户提供的哈希值是生成哈希值的替代方案，当通过默认哈希机制识别算子失败时（例如由于 Flink 版本之间的变化），会考虑使用它。
     *
     * <p><strong>重要</strong>：这应该作为一种变通方法或用于故障排查。
     * 提供的哈希值需要在每个转换和作业中是唯一的。
     * 否则，作业提交将失败。此外，您不能将用户指定的哈希值分配给算子链中的中间节点，尝试这样做会导致作业失败。
     *
     * <p>一个使用场景是在 Flink 版本之间迁移或以改变自动生成哈希值的方式更改作业。
     * 在这种情况下，通过此方法直接提供之前的哈希值（例如从旧日志中获取）可以帮助重新建立从状态到其目标算子的丢失映射。
     *
     * @param uidHash 用户为此算子提供的哈希值。这将成为 JobVertexID，显示在日志和 Web UI 中。
     */
    public void setUidHash(String uidHash) {

        checkNotNull(uidHash);
        checkArgument(
                uidHash.matches("^[0-9A-Fa-f]{32}$"),
                "Node hash must be a 32 character String that describes a hex code. Found: "
                        + uidHash);

        this.userProvidedNodeHash = uidHash;
    }

    /**
     * 获取用户提供的哈希值。
     * @return 用户提供的哈希值。
     */
    public String getUserProvidedNodeHash() {
        return userProvidedNodeHash;
    }

    /**
     * 为此 {@link Transformation} 设置一个 ID。稍后将对其进行哈希处理以生成 uidHash，
     * 然后用于创建 JobVertexID（显示在日志和 Web UI 中）。
     *
     * <p>指定的 ID 用于在作业提交之间分配相同的算子 ID（例如从保存点启动作业时）。
     *
     * <p><strong>重要</strong>：此 ID 需要在每个转换和作业中是唯一的。
     * 否则，作业提交将失败。
     *
     * @param uid 此转换的唯一用户指定 ID。
     */
    public void setUid(String uid) {
        this.uid = uid;
    }


    /**
     * 返回此转换的用户指定 ID。
     *
     * @return 此转换的唯一用户指定 ID。
     */
    public String getUid() {
        return uid;
    }

    /**
     * @return 将添加到从此 {@link Transformation} 报告的指标作用域中的附加变量。
     */
    public @Nullable Map<String, String> getAdditionalMetricVariables() {
        return additionalMetricVariables;
    }

    /**
     * 添加将被加入到从此算子报告的指标作用域中的附加变量。
     *
     * <p>某些转换可能会被翻译成多个算子，在这种情况下，指标变量可能只分配给一个特定的算子。
     * 例如 {@code SinkTransformation} 的附加变量仅由写入器算子继承。它们不用于提交器或全局提交器。
     *
     * @param key
     * @param value
     */
    public Transformation<T> addMetricVariable(String key, String value) {
        if (additionalMetricVariables == null) {
            additionalMetricVariables = new HashMap<>();
        }
        additionalMetricVariables.put(key, value);
        return this;
    }

    /**
     * 返回此转换的槽位共享组（如果存在）。
     *
     * @see #setSlotSharingGroup(SlotSharingGroup)
     */
    public Optional<SlotSharingGroup> getSlotSharingGroup() {
        return slotSharingGroup;
    }

    /**
     * 设置此转换的槽位共享组。如果可能，位于同一槽位共享组中的操作的并行实例将被共同放置在同一个 TaskManager 槽位中。
     *
     * <p>最初，一个操作位于默认槽位共享组中。可以使用 {@code setSlotSharingGroup("default")}
     * 显式设置。
     *
     * @param slotSharingGroupName 槽位共享组的名称。
     */
    public void setSlotSharingGroup(String slotSharingGroupName) {
        this.slotSharingGroup =
                Optional.of(SlotSharingGroup.newBuilder(slotSharingGroupName).build());
    }

    /**
     * 设置此转换的槽位共享组。如果可能，位于同一槽位共享组中的操作的并行实例将被共同放置在同一个 TaskManager 槽位中。
     *
     * <p>最初，一个操作位于默认槽位共享组中。可以通过构造一个名称为 {@code "default"}
     * 的 {@link SlotSharingGroup} 来显式设置。
     *
     * @param slotSharingGroup 包含名称及其资源规格的槽位共享组。
     */
    public void setSlotSharingGroup(SlotSharingGroup slotSharingGroup) {
        this.slotSharingGroup = Optional.of(slotSharingGroup);
    }

    /**
     * <b>注意：</b>这目前是一个内部未公开的功能。尚不清楚这是否会在长期内得到支持和保持稳定。
     *
     * <p>设置标识共同位置组的键。具有相同共同位置键的算子将由调度器将其对应的子任务
     * 放置到同一个槽位中。
     *
     * <p>将其设置为 null 表示没有共同位置约束。
     */
    public void setCoLocationGroupKey(@Nullable String coLocationGroupKey) {
        this.coLocationGroupKey = coLocationGroupKey;
    }

    @Nullable
    public String getCoLocationGroupKey() {
        return coLocationGroupKey;
    }

    /**
     * 尝试填充类型信息。当程序使用类型提示时，可以稍后填充类型信息。
     * 此方法检查类型信息是否曾被访问过，如果类型已被访问则不允许修改。
     * 这通过确保操作的不同部分不会假定不同的类型信息来保证一致性。
     *
     * @param outputType 要填充的类型信息。
     * @throws IllegalStateException 如果类型信息之前已被访问，则抛出此异常。
     */
    public void setOutputType(TypeInformation<T> outputType) {
        if (typeUsed) {
            throw new IllegalStateException(
                    "TypeInformation cannot be filled in for the type after it has been used. "
                            + "Please make sure that the type info hints are the first call after"
                            + " the transformation function, "
                            + "before any access to types or semantic properties, etc.");
        }
        this.outputType = outputType;
    }

    /**
     * 以 {@link TypeInformation} 形式返回此 {@code Transformation} 的输出类型。
     * 一旦使用过此方法，就不能再使用 {@link #setOutputType} 更改输出类型。
     *
     * @return 此 {@code Transformation} 的输出类型
     */
    public TypeInformation<T> getOutputType() {
        if (outputType instanceof MissingTypeInfo) {
            MissingTypeInfo typeInfo = (MissingTypeInfo) this.outputType;
            throw new InvalidTypesException(
                    "The return type of function '"
                            + typeInfo.getFunctionName()
                            + "' could not be determined automatically, due to type erasure. "
                            + "You can give type information hints by using the returns(...) "
                            + "method on the result of the transformation call, or by letting "
                            + "your function implement the 'ResultTypeQueryable' "
                            + "interface.",
                    typeInfo.getTypeException());
        }
        typeUsed = true;
        return this.outputType;
    }

    /**
     * 设置此 {@code Transformation} 的缓冲超时时间。超时时间定义了数据在部分填充的缓冲区中停留多长时间后才通过网络发送。
     *
     * <p>较低的超时时间会导致较低的尾部延迟，但可能会影响吞吐量。对于 Flink 1.5+，对于高并行度的作业，1ms 的超时时间是可行的。
     *
     * <p>值为 -1 表示应使用默认缓冲超时时间。值为零表示不应进行缓冲，所有记录/事件应立即通过网络发送，无需额外缓冲。
     */
    public void setBufferTimeout(long bufferTimeout) {
        checkArgument(bufferTimeout >= -1);
        this.bufferTimeout = bufferTimeout;
    }

    /**
     * 返回此 {@code Transformation} 的缓冲超时时间。
     *
     * @see #setBufferTimeout(long)
     */
    public long getBufferTimeout() {
        return bufferTimeout;
    }

    /**
     * 返回此 {@code Transformation} 的所有传递前驱 {@code Transformation}。
     * 例如，这用于确定迭代的反馈边是否实际上将迭代头作为前驱。
     *
     * @return 传递前驱的列表。
     */
    protected abstract List<Transformation<?>> getTransitivePredecessorsInternal();

    /**
     * 返回此 {@code Transformation} 的所有传递前驱 {@code Transformation}。
     * 例如，这用于确定迭代的反馈边是否实际上将迭代头作为前驱。
     * 此方法只是对 {@code getTransitivePredecessorsInternal} 方法的公共访问包装。它在内部使用缓存。
     *
     * @return 传递前驱的列表。
     */
    public final List<Transformation<?>> getTransitivePredecessors() {
        return predecessorsCache.computeIfAbsent(this, key -> getTransitivePredecessorsInternal());
    }

    /**
     * 返回在转换图中作为当前转换的直接前驱的 {@link Transformation 转换}。
     */
    public abstract List<Transformation<?>> getInputs();

    /** Enabling the async state for this transformation. */
    public void enableAsyncState() {
        // Subclass should override this method if they support async state processing.
        throw new UnsupportedOperationException(
                "The transformation does not support async state, "
                        + "or you are enabling the async state without a keyed context "
                        + "(not behind a keyBy()).");
    }

    @Override
    public String toString() {
        return getClass().getSimpleName()
                + "{"
                + "id="
                + id
                + ", name='"
                + name
                + '\''
                + ", outputType="
                + outputType
                + ", parallelism="
                + parallelism
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Transformation)) {
            return false;
        }

        Transformation<?> that = (Transformation<?>) o;
        return Objects.equals(bufferTimeout, that.bufferTimeout)
                && Objects.equals(id, that.id)
                && Objects.equals(additionalMetricVariables, that.additionalMetricVariables)
                && Objects.equals(parallelism, that.parallelism)
                && Objects.equals(name, that.name)
                && Objects.equals(outputType, that.outputType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, outputType, parallelism, bufferTimeout);
    }

    public void setAttribute(Attribute attribute) {
        this.attribute = attribute;
    }

    public Attribute getAttribute() {
        return attribute;
    }
}
