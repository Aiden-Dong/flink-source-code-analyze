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

package org.apache.flink.api.common.operators;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.function.FutureTaskWithException;
import org.apache.flink.util.function.RunnableWithException;
import org.apache.flink.util.function.ThrowingRunnable;

import javax.annotation.Nonnull;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;

/**
 * -------------------------------- MailboxExecutor --------------------
 * MailboxExecutor 是 Flink 任务线程的异步执行器，基于邮箱模型
 * 核心思想:
 *   - 任务线程有一个"邮箱" (Mailbox)
 *   - 其他线程可以往邮箱里投递"邮件" (Mail)
 *   - 任务线程定期检查邮箱，处理邮件
 *   - 确保单线程执行模型，避免并发问题
 *
 * 类比:
 *   就像你的电子邮箱:
 *   - 别人可以给你发邮件 (execute())
 *   - 你定期检查邮箱 (yield() / tryYield())
 *   - 按顺序处理邮件 (FIFO)
 *   - 一次只处理一封 (单线程)
 *
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                      Flink 邮箱模型                                  │
 * └─────────────────────────────────────────────────────────────────────┘
 *
 *                     其他线程
 *        (Checkpoint Thread, Timer Thread, etc.)
 *                         │
 *                         │ execute(mail)
 *                         ▼
 *               ┌──────────────────────┐
 *               │     TaskMailbox      │  ← 邮箱 (队列)
 *               │  ┌────────────────┐  │
 *               │  │ Mail 1         │  │
 *               │  │ Mail 2         │  │
 *               │  │ Mail 3         │  │
 *               │  │ ...            │  │
 *               │  └────────────────┘  │
 *               └──────────────────────┘
 *                         │
 *                         │ 任务线程定期检查
 *                         ▼
 *               ┌──────────────────────┐
 *               │   Task Thread        │
 *               │  (Main Loop)         │
 *               │                      │
 *               │  while (running) {   │
 *               │    processRecord();  │ ← 默认动作
 *               │    yield();          │ ← 处理邮件
 *               │  }                   │
 *               └──────────────────────┘
 * ----------------------------------------------------------------------
 *
 * 类似于 {@link java.util.concurrent.Executor} 的接口，基于邮箱执行模型构建。
 * {@code MailboxExecutor} 还可以通过从任务线程让出控制权来执行邮箱的下游消息。
 *
 * <p>所有提交函数都可以从任何线程调用，并将以 FIFO 方式将操作排队以进行进一步处理。
 *
 * <p>让出函数避免以下情况：一个算子无法完全处理输入记录，并阻塞任务线程直到某些资源可用。
 * 然而，自从引入邮箱模型后，阻塞任务线程不仅会阻塞新输入，还会阻塞所有事件的处理。如果资源依赖于
 * 下游算子能够处理此类事件（例如，定时器），那么我们可能很容易出现活锁。
 *
 * <p>让出函数只会处理来自算子本身和任何下游算子的事件。上游算子的事件仅在输入已完全处理或
 * 它们自己让出时才被处理。此方法避免了拥塞和潜在的死锁，但会略微无序地处理邮件，有效地创建一个
 * 不包含来自上游算子消息的邮箱视图。
 *
 * <p><b>所有让出函数都必须在邮箱线程中调用</b>，以免违反单线程执行模型。有两种典型情况，都是
 * 等待直到资源可用。主要区别在于资源是否通过邮箱消息本身变得可用。
 *
 * <p>如果资源通过邮箱邮件变得可用，我们可以有效地阻塞任务线程。隐式地，这要求邮件由不同的线程入队。
 *
 * <pre>{@code
 * while (资源不可用) {
 *     mailboxExecutor.yield();
 * }
 * }</pre>
 *
 * <pre>在其他线程中{@code
 * mailboxExecutor.execute(() -> 释放资源, "释放资源");
 * }</pre>
 *
 * <p>如果资源通过外部机制变得可用，或者相应的邮件需要在任务线程中入队，我们不能阻塞。
 *
 * <pre>{@code
 * while (资源不可用) {
 *     if (!mailboxExecutor.tryYield()) {
 *         // 做一些事情或休眠一小段时间
 *         if (特殊条件) {
 *             释放资源
 *         }
 *     }
 * }
 * }</pre>
 */
@PublicEvolving
public interface MailboxExecutor {
    /** A constant for empty args to save on object allocation. */
    Object[] EMPTY_ARGS = new Object[0];

    /** Extra options to configure enqueued mails. */
    @PublicEvolving
    interface MailOptions {

        /**
         * Runtime can decide to defer execution of deferrable mails. For example, to unblock
         * subtask thread as quickly as possible, deferrable mails are not executed during {@link
         * #yield()} or {@link #tryYield()}. This is done to speed up checkpointing, by skipping
         * execution of potentially long-running mails.
         */
        boolean isDeferrable();

        /**
         * The urgent mail will be executed first compared to other mails. For example, handling
         * unaligned checkpoint barrier or some control mails are expected to be executed as soon as
         * possible.
         */
        boolean isUrgent();

        static MailOptions options() {
            return MailOptionsImpl.DEFAULT;
        }

        /** Mark this mail as deferrable. */
        static MailOptions deferrable() {
            return MailOptionsImpl.DEFERRABLE;
        }

        /** Mark this mail as urgent. */
        static MailOptions urgent() {
            return MailOptionsImpl.URGENT;
        }
    }

    /**
     * 将任务放入邮箱，稍后在任务线程执行
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default void execute(ThrowingRunnable<? extends Exception> command, String description) {
        execute(command, description, EMPTY_ARGS);
    }

    /**
     * 将任务放入邮箱，稍后在任务线程执行
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default void execute(MailOptions mailOptions, ThrowingRunnable<? extends Exception> command, String description) {
        execute(mailOptions, command, description, EMPTY_ARGS);
    }

    /**
     * 将任务放入邮箱，稍后在任务线程执行
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default void execute(ThrowingRunnable<? extends Exception> command, String descriptionFormat, Object... descriptionArgs) {
        execute(MailOptions.options(), command, descriptionFormat, descriptionArgs);
    }

    /**
     * 将任务放入邮箱，稍后在任务线程执行
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    void execute(MailOptions mailOptions, ThrowingRunnable<? extends Exception> command, String descriptionFormat, Object... descriptionArgs);

    /**
     * 提交任务并获取 Future 结果
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default @Nonnull Future<Void> submit(@Nonnull RunnableWithException command, String descriptionFormat, Object... descriptionArgs) {
        FutureTaskWithException<Void> future = new FutureTaskWithException<>(command);
        execute(future, descriptionFormat, descriptionArgs);
        return future;
    }

    /**
     * 提交任务并获取 Future 结果
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default @Nonnull Future<Void> submit(@Nonnull RunnableWithException command, String description) {
        FutureTaskWithException<Void> future = new FutureTaskWithException<>(command);
        execute(future, description, EMPTY_ARGS);
        return future;
    }

    /**
     * 提交任务并获取 Future 结果
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default @Nonnull <T> Future<T> submit(@Nonnull Callable<T> command, String descriptionFormat, Object... descriptionArgs) {
        FutureTaskWithException<T> future = new FutureTaskWithException<>(command);
        execute(future, descriptionFormat, descriptionArgs);
        return future;
    }

    /**
     * 提交任务并获取 Future 结果
     * 可以从任何线程调用 (线程安全)
     * 任务会被加入 FIFO 队列
     */
    default @Nonnull <T> Future<T> submit(@Nonnull Callable<T> command, String description) {
        FutureTaskWithException<T> future = new FutureTaskWithException<>(command);
        execute(future, description, EMPTY_ARGS);
        return future;
    }

    /**
     * 作用: 暂停当前处理，检查并处理邮箱中的邮件
     * 必须在任务线程调用, 会阻塞直到处理完所有邮件, 处理完后返回，继续执行
     */
    void yield() throws InterruptedException, FlinkRuntimeException;

    /**
     * 如果有邮件就处理，没有就直接返回
     */
    boolean tryYield() throws FlinkRuntimeException;

    /**
     * Return if operator/function should interrupt a longer computation and return from the
     * currently processed elemenent/watermark, for example in order to let Flink perform a
     * checkpoint.
     *
     * @return whether operator/function should interrupt its computation.
     */
    boolean shouldInterrupt();
}
