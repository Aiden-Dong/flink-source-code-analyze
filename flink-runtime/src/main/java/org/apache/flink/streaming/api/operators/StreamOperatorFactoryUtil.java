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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.operators.coordination.OperatorEventDispatcher;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.legacy.YieldingOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeServiceAware;
import org.apache.flink.streaming.runtime.tasks.StreamTask;

import java.util.Optional;
import java.util.function.Supplier;

/** A utility to instantiate new operators with a given factory. */
public class StreamOperatorFactoryUtil {
    /**
     * 1. 从 operatorConfig 中获取 StreamOperatorFactory（operator工厂）
     * 2. 调用工厂方法创建真实的operator实例（如 MapOperator、FilterOperator）
     * 3. 将 output 传给operator，设置到operator的 this.output 字段
     * 4. 返回：operator实例 + ProcessingTimeService（可选）
     *
     * @param operatorFactory operator 工厂，负责创建 operator 实例.
     * @param containingTask 包含此 operator 的 StreamTask.
     * @param configuration operator 的配置信息.
     * @param output operator 的输出接口.
     * @param operatorEventDispatcher operator 事件分发器
     * @return a newly created and configured operator, and the {@link ProcessingTimeService}
     *     instance it can access.
     */
    public static <OUT, OP extends StreamOperator<OUT>> Tuple2<OP, Optional<ProcessingTimeService>> createOperator(
                    StreamOperatorFactory<OUT> operatorFactory,
                    StreamTask<OUT, ?> containingTask,
                    StreamConfig configuration,
                    Output<StreamRecord<OUT>> output,
                    OperatorEventDispatcher operatorEventDispatcher) {

        //为当前 operator 创建专属的邮箱执行器
        // • 提供线程模型：所有操作在 Task 主线程的 mailbox 中按顺序执行
        //• 用于调度定时器、异步操作
        //• 保证线程安全（单线程执行模型）
        MailboxExecutor mailboxExecutor = containingTask
                        .getMailboxExecutorFactory()
                        .createExecutor(configuration.getChainIndex());

        // 作用：如果工厂支持 yielding（让步），注入 mailboxExecutor
        // YieldingOperatorFactory 是什么？
        // • 一种特殊的工厂，创建的 operator 可以在处理过程中"让步"（yield）
        // • 让步：暂停当前处理，允许其他任务（如 checkpoint）执行
        // • 需要 mailboxExecutor 来实现协同调度
        if (operatorFactory instanceof YieldingOperatorFactory) {
            ((YieldingOperatorFactory<?>) operatorFactory).setMailboxExecutor(mailboxExecutor);
        }

        // 创建一个懒加载的 ProcessingTimeService 工厂（Supplier）
        //  • 使用 Lambda 创建 Supplier<ProcessingTimeService>
        //  • 调用时才真正创建 ProcessingTimeService
        //  • createProcessingTimeService(mailboxExecutor) - 绑定到 mailboxExecutor
        //
        // ProcessingTimeService 的作用 :
        //  • 提供处理时间（Processing Time）语义
        //  • 注册定时器、延迟回调
        //  • 基于系统时钟（非事件时间）
        final Supplier<ProcessingTimeService> processingTimeServiceFactory =
                () -> containingTask.getProcessingTimeServiceFactory().createProcessingTimeService(mailboxExecutor);

        // 作用：如果工厂需要处理时间服务，提前创建并注入
        // 逻辑分析：
        //    1. 检查工厂是否实现了 ProcessingTimeServiceAware 接口
        //    2. 如果是，立即创建 ProcessingTimeService（调用 get()）
        //    3. 通过 setProcessingTimeService() 注入给工厂
        //    4. 保存引用到 processingTimeService 变量
        //    5. 如果不是，processingTimeService = null
        final ProcessingTimeService processingTimeService;
        if (operatorFactory instanceof ProcessingTimeServiceAware) {
            processingTimeService = processingTimeServiceFactory.get();
            ((ProcessingTimeServiceAware) operatorFactory).setProcessingTimeService(processingTimeService);
        } else {
            processingTimeService = null;
        }

        // 作用：调用工厂方法创建真正的 operator 实例
        OP op = operatorFactory.createStreamOperator( new StreamOperatorParameters<>(
                                containingTask,   // 当前所属的 Task
                                configuration,    // 当前算子的配置
                                output,           // 当前算子的输出下游
                                processingTimeService != null ? () -> processingTimeService : processingTimeServiceFactory,   // 当前算子时间处理器
                                operatorEventDispatcher,      // 算子的事件分发器
                                mailboxExecutor));
        if (op instanceof YieldingOperator) {
            ((YieldingOperator<?>) op).setMailboxExecutor(mailboxExecutor);
        }
        return new Tuple2<>(op, Optional.ofNullable(processingTimeService));
    }
}
