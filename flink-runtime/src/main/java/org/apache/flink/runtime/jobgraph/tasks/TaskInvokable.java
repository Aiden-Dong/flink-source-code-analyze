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
package org.apache.flink.runtime.jobgraph.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.io.network.partition.consumer.InputGate;

import javax.annotation.Nullable;

/**
 * An invokable part of the task.
 *
 * <p>The TaskManager first calls the {@link #restore} method when executing a task. If the call
 *    succeeds and the task isn't cancelled then TM proceeds to {@link #invoke()}. All operations of
 *    the task happen in these two methods (setting up input output stream readers and writers as well
 *    as the task's core operation).
 *
 * <p>After that, {@link #cleanUp(Throwable)} is called (regardless of an failures or cancellations
 * during the above calls).
 *
 * <p>Implementations must have a constructor with a single argument of type {@link org.apache.flink.runtime.execution.Environment}.
 *
 * <p><i>Developer note: While constructors cannot be enforced at compile time, we did not yet
 * venture on the endeavor of introducing factories (it is only an internal API after all, and with
 * Java 8, one can use {@code Class::new} almost like a factory lambda.</i>
 *
 * @see CheckpointableTask
 * @see CoordinatedTask
 * @see AbstractInvokable
 */
@Internal
public interface TaskInvokable {


    /**
     * 恢复任务的状态, 在 invoke() 之前调用，用于从 Checkpoint/Savepoint 恢复状态
     * 调用时机:
     *   -> Task 状态转换到 INITIALIZING 后调用
     *   -> 在 invoke() 之前调用
     *
     * 方法职责:
     *     1. 检查是否有 Checkpoint 需要恢复
     *     2. 从 StateBackend 读取状态快照
     *     3. 恢复各种类型的状态:
     *        - Keyed State    : ValueState, ListState, MapState, etc.
     *        - Operator State : ListState, UnionListState, BroadcastState
     *        - Timer State    : ProcessingTime/EventTime Timers
     *     4. 调用算子的状态初始化方法:
     *        - initializeState(context)
     *        - 用户自定义的状态恢复逻辑
     *
     * 特点:
     * - 可能耗时较长: 如果状态很大 (几GB ~ 几TB)
     * - 如果没有 Checkpoint (首次启动): 初始化空状态
     * - 如果恢复失败: 任务会失败，可能会重试
     *
     * 异常处理:
     * - 如果抛出异常，任务不会进入 invoke()
     * - 仍然会调用 cleanUp() 清理资源
     *
     * @throws Exception 恢复失败时抛出异常
     */
    void restore() throws Exception;

    /**
     * 启动任务执行, 这是任务的核心方法，包含所有的执行逻辑
     * 调用时机:
     *       -  Task 状态转换到 RUNNING 后调用
     *       -  在 restore() 成功完成后调用
     * 方法职责:
     *   1. 初始化算子链 (OperatorChain)
     *   2. 打开所有算子 (调用 operator.open())
     *   3. 开始处理数据:
     *      - Source: 循环读取数据源
     *      - OneInput: 从输入读取记录并处理
     *      - TwoInput: 从两个输入读取记录并处理
     *   4. 持续运行直到:
     *      - 所有数据处理完成 (批处理)
     *      - 任务被取消
     *      - 发生异常
     * 特点:
     *   - 阻塞方法   : 只有任务完成或被取消时才返回
     *   - 长时间运行 : 流式任务可能运行几天、几周甚至更长
     *
     * 资源清理:
     *   - 无论 invoke() 成功或失败，最后都会调用 cleanUp()
     *
     * @throws Exception 执行失败时抛出异常
     */
    void invoke() throws Exception;

    /**
     * 取消任务, 当任务被取消时调用 (用户取消或执行失败)
     * 调用时机: 用户主动取消作业, JobManager 取消任务, 作业失败需要取消所有任务, 可以在任何时候被调用 (与 restore/invoke/cleanUp 并发)
     *
     * 方法职责:
     *    1.设置取消标志
     *    2.中断阻塞操作:停止读取数据源/中断网络 I/O / 唤醒等待的线程
     *    3.快速响应取消请求
     * 特点:
     *    - 异步方法 : 不阻塞调用线程
     *    - 幂等性   : 可以多次调用
     *    - 最佳努力 : 尽快停止任务，但不保证立即停止
     *
     * 三线程取消机制:
     *    1. 第一个线程: 调用 cancel() 和关闭输入输出
     *    2. 第二个线程: 定期中断任务线程
     *    3. 第三个线程: 看门狗，超时后强制 kill
     *
     * @throws Exception 取消过程中的异常
     */
    void cancel() throws Exception;

    /**
     * 清理 invoke() 或 restore() 中使用的任何资源, 这个方法必须被调用，无论前面的方法成功或失败
     *
     * 调用时机:
     *        - invoke() 正常完成后
     *        - invoke() 抛出异常后
     *        - restore() 抛出异常后
     *        - 任务被取消后
     * 方法职责:
     *      1. 关闭所有算子 (调用 operator.close())
     *      2. 释放资源:
     *          关闭数据库连接, 关闭文件句柄, 释放网络连接, 释放内存资源
     *      3. 清理临时文件
     *      4. 记录清理日志
     *
     * 参数说明:
     *     @param throwable 如果 restore() 或 invoke() 发生异常，传入该异常；如果正常完成，传入 null
     *
     * 注意事项:
     * - CancelTaskException 不应该被当作失败处理 (这是正常的取消)
     * - 即使清理过程中发生异常，也要尽可能清理所有资源
     * - 这是最后的清理机会，必须保证执行
     *
     * @throws Exception 清理失败时抛出异常 (但不会影响任务状态)
     */
    void cleanUp(@Nullable Throwable throwable) throws Exception;

    /**
     * 检查任务是否使用非阻塞输入
     * 用途:
     *     - 区分 DataStream API (非阻塞) 和 DataSet API (阻塞)
     *     - 影响任务取消时的行为
     * 返回值:
     *     - true : 使用阻塞输入  (DataSet API, InputGate.getNext())
     *     - false: 使用非阻塞输入 (DataStream API, InputGate.pollNext())
     * 影响:
     *     - 如果使用阻塞输入，取消时需要关闭 InputGate 来中断阻塞
     *     - 如果使用非阻塞输入，不需要特殊处理 (StreamTask 自己管理)
     *
     * 注意:
     * - 这个方法将随 DataSet API 一起移除
     *
     * @return true 如果使用阻塞输入
     */
    boolean isUsingNonBlockingInput();

    /**
     * 检查任务是否应该在取消时被中断，如果是则执行中断操作
     *
     * 用途:
     *    - 在任务取消时，决定是否要中断任务线程
     *    - 用于强制停止卡住的任务
     *
     * 调用时机:
     *    - Task.cancel() 的第二个线程定期调用
     *    - 每隔一段时间 (taskCancellationInterval) 调用一次
     *
     * 参数:
     *   @param toInterrupt 要中断的线程 (通常是任务执行线程)
     *   @param taskName 任务名称 (可选，用于日志)
     *   @param timeout 超时时间 (可选，用于记录堆栈)
     *
     * 典型行为:
     * - StreamTask: 不中断线程 (自己管理取消)
     * - BatchTask: 中断线程 (打断阻塞的 I/O 操作)
     */
    void maybeInterruptOnCancel(Thread toInterrupt, @Nullable String taskName, @Nullable Long timeout);
}
