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

using FlinkNet.Annotations;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Api.Common.Operators;

/// <summary>
/// Executor-like interface built around a mailbox-based execution model. An <see cref="IMailboxExecutor"/>
/// can also execute downstream messages of a mailbox by yielding control from the task thread.
///
/// <para>All submission functions can be called from any thread and will enqueue the action for further
/// processing in a FIFO fashion.</para>
///
/// <para>The yielding functions avoid the following situation: One operator cannot fully process an input
/// record and blocks the task thread until some resources are available. However, since the introduction of
/// the mailbox model blocking the task thread will not only block new inputs but also all events from being
/// processed. If the resources depend on downstream operators being able to process such events (e.g.,
/// timers), then we may easily arrive at some livelocks.</para>
///
/// <para>The yielding functions will only process events from the operator itself and any downstream
/// operator. Events of upstream operators are only processed when the input has been fully processed or if
/// they yield themselves. This method avoids congestion and potential deadlocks, but will process mails
/// slightly out-of-order, effectively creating a view on the mailbox that contains no message from upstream
/// operators.</para>
///
/// <para><b>All yielding functions must be called in the mailbox thread</b> to not violate the
/// single-threaded execution model. There are two typical cases, both waiting until the resource is
/// available. The main difference is if the resource becomes available through a mailbox message itself or
/// not.</para>
///
/// <para>If the resource becomes available through a mailbox mail, we can effectively block the task thread.
/// Implicitly, this requires the mail to be enqueued by a different thread.</para>
///
/// <code>
/// while (resource not available)
/// {
///     mailboxExecutor.Yield();
/// }
/// </code>
///
/// <para>in some other thread</para>
///
/// <code>
/// mailboxExecutor.Execute(() => free resource, "freeing resource");
/// </code>
///
/// <para>If the resource becomes available through an external mechanism or the corresponding mail needs to
/// be enqueued in the task thread, we cannot block.</para>
///
/// <code>
/// while (resource not available)
/// {
///     if (!mailboxExecutor.TryYield())
///     {
///         // do stuff or sleep for a small amount of time
///         if (special condition)
///         {
///             free resource
///         }
///     }
/// }
/// </code>
/// </summary>
[PublicEvolving]
public interface IMailboxExecutor
{
    /// <summary>Extra options to configure enqueued mails.</summary>
    [PublicEvolving]
    public interface IMailOptions
    {
        /// <summary>Runtime can decide to defer execution of deferrable mails. For example, to unblock
        /// subtask thread as quickly as possible, deferrable mails are not executed during
        /// <see cref="Yield"/> or <see cref="TryYield"/>. This is done to speed up checkpointing, by skipping
        /// execution of potentially long-running mails.</summary>
        bool IsDeferrable { get; }

        /// <summary>The urgent mail will be executed first compared to other mails. For example, handling
        /// unaligned checkpoint barrier or some control mails are expected to be executed as soon as
        /// possible.</summary>
        bool IsUrgent { get; }

        static IMailOptions Options() => MailOptionsImpl.Default;

        /// <summary>Mark this mail as deferrable.</summary>
        static IMailOptions Deferrable() => MailOptionsImpl.Deferrable;

        /// <summary>Mark this mail as urgent.</summary>
        static IMailOptions Urgent() => MailOptionsImpl.Urgent;
    }

    /// <summary>
    /// Executes the given command at some time in the future in the mailbox thread.
    ///
    /// <para>An optional description can (and should) be added to ease debugging and error-reporting. The
    /// description may contain placeholders that refer to the provided description arguments, as in
    /// <see cref="string.Format(string, object?[])"/>. The actual description is only formatted on
    /// demand.</para>
    /// </summary>
    /// <param name="command">The action to add to the mailbox for execution.</param>
    /// <param name="descriptionFormat">The optional description for the command that is used for debugging
    /// and error-reporting.</param>
    /// <param name="descriptionArgs">The parameters used to format the final description string.</param>
    /// <exception cref="InvalidOperationException">Thrown if this task cannot be accepted for execution,
    /// e.g. because the mailbox is quiesced or closed.</exception>
    void Execute(Action command, string descriptionFormat, params object?[] descriptionArgs) =>
        Execute(IMailOptions.Options(), command, descriptionFormat, descriptionArgs);

    /// <summary>
    /// Executes the given command at some time in the future in the mailbox thread.
    ///
    /// <para>An optional description can (and should) be added to ease debugging and error-reporting. The
    /// description may contain placeholders that refer to the provided description arguments, as in
    /// <see cref="string.Format(string, object?[])"/>. The actual description is only formatted on
    /// demand.</para>
    /// </summary>
    /// <param name="mailOptions">Additional options to configure behaviour of the
    /// <paramref name="command"/>.</param>
    /// <param name="command">The action to add to the mailbox for execution.</param>
    /// <param name="descriptionFormat">The optional description for the command that is used for debugging
    /// and error-reporting.</param>
    /// <param name="descriptionArgs">The parameters used to format the final description string.</param>
    /// <exception cref="InvalidOperationException">Thrown if this task cannot be accepted for execution,
    /// e.g. because the mailbox is quiesced or closed.</exception>
    void Execute(
        IMailOptions mailOptions, Action command, string descriptionFormat, params object?[] descriptionArgs);

    /// <summary>
    /// Submits the given command for execution in the future in the mailbox thread and returns a
    /// <see cref="Task"/> that completes when the command has been executed.
    ///
    /// <para>PORT NOTE: the returned <see cref="Task"/> cannot be cancelled, unlike Java's
    /// <c>Future</c>.</para>
    ///
    /// <para>WARNING: An exception raised by the <paramref name="command"/> will not fail the Flink task but
    /// is stored in the returned <see cref="Task"/>. Thus, it's an anti-pattern to call this method without
    /// handling the returned task, and <see cref="Execute(Action, string, object?[])"/> should be used
    /// instead.</para>
    ///
    /// <para>An optional description can (and should) be added to ease debugging and error-reporting. The
    /// description may contain placeholders that refer to the provided description arguments, as in
    /// <see cref="string.Format(string, object?[])"/>. The actual description is only formatted on
    /// demand.</para>
    /// </summary>
    /// <param name="command">The command to submit.</param>
    /// <param name="descriptionFormat">The optional description for the command that is used for debugging
    /// and error-reporting.</param>
    /// <param name="descriptionArgs">The parameters used to format the final description string.</param>
    /// <returns>A task representing pending completion of the command.</returns>
    /// <exception cref="InvalidOperationException">Thrown if this task cannot be accepted for execution,
    /// e.g. because the mailbox is quiesced or closed.</exception>
    Task Submit(Action command, string descriptionFormat, params object?[] descriptionArgs)
    {
        ArgumentNullException.ThrowIfNull(command);
        return Submit<object?>(
            () =>
            {
                command();
                return null;
            },
            descriptionFormat,
            descriptionArgs);
    }

    /// <summary>
    /// Submits the given command for execution in the future in the mailbox thread and returns a
    /// <see cref="Task{TResult}"/> with the result of the command.
    ///
    /// <para>PORT NOTE: the returned <see cref="Task{TResult}"/> cannot be cancelled, unlike Java's
    /// <c>Future</c>.</para>
    ///
    /// <para>WARNING: An exception raised by the <paramref name="command"/> will not fail the Flink task but
    /// is stored in the returned <see cref="Task{TResult}"/>. Thus, it's an anti-pattern to call this method
    /// without handling the returned task, and <see cref="Execute(Action, string, object?[])"/> should be
    /// used instead.</para>
    ///
    /// <para>An optional description can (and should) be added to ease debugging and error-reporting. The
    /// description may contain placeholders that refer to the provided description arguments, as in
    /// <see cref="string.Format(string, object?[])"/>. The actual description is only formatted on
    /// demand.</para>
    /// </summary>
    /// <param name="command">The command to submit.</param>
    /// <param name="descriptionFormat">The optional description for the command that is used for debugging
    /// and error-reporting.</param>
    /// <param name="descriptionArgs">The parameters used to format the final description string.</param>
    /// <returns>A task representing pending completion of the command.</returns>
    /// <exception cref="InvalidOperationException">Thrown if this task cannot be accepted for execution,
    /// e.g. because the mailbox is quiesced or closed.</exception>
    Task<T> Submit<T>(Func<T> command, string descriptionFormat, params object?[] descriptionArgs)
    {
        ArgumentNullException.ThrowIfNull(command);

        // Code that waits for the result must not go on in the mailbox thread.
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        Execute(
            () =>
            {
                T? result = default;
                Exception? exception = null;
                try
                {
                    result = command();
                }
                catch (Exception e)
                {
                    exception = e;
                }
                using (Interruption.Delay())
                {
                    if (exception is null)
                    {
                        completion.SetResult(result!);
                    }
                    else
                    {
                        completion.SetException(exception);
                    }
                }
            },
            descriptionFormat,
            descriptionArgs);
        return completion.Task;
    }

    /// <summary>
    /// This method starts running the command at the head of the mailbox and is intended to be used by the
    /// mailbox thread to yield from a currently ongoing action to another command. The method blocks until
    /// another command to run is available in the mailbox and must only be called from the mailbox thread to
    /// not violate the single-threaded execution model.
    ///
    /// <para>PORT NOTE: if the command throws an exception, this one is passed on as it is. Java wraps a
    /// checked exception into a <c>FlinkRuntimeException</c>.</para>
    /// </summary>
    /// <exception cref="ThreadInterruptedException">Thrown on interruption.</exception>
    /// <exception cref="InvalidOperationException">Thrown if the mailbox is closed and can no longer supply
    /// commands for yielding.</exception>
    void Yield();

    /// <summary>
    /// This method attempts to run the command at the head of the mailbox. This is intended to be used by the
    /// mailbox thread to yield from a currently ongoing action to another command. The method returns true if
    /// a command was found and executed or false if the mailbox was empty. Must only be called from the
    /// mailbox thread to not violate the single-threaded execution model.
    ///
    /// <para>PORT NOTE: if the command throws an exception, this one is passed on as it is. Java wraps a
    /// checked exception into a <c>FlinkRuntimeException</c>.</para>
    /// </summary>
    /// <returns>True on successful yielding to another command, false if there was no command to yield
    /// to.</returns>
    /// <exception cref="InvalidOperationException">Thrown if the mailbox is closed and can no longer supply
    /// commands for yielding.</exception>
    bool TryYield();

    /// <summary>
    /// Return if operator/function should interrupt a longer computation and return from the currently
    /// processed element/watermark, for example in order to let Flink perform a checkpoint.
    /// </summary>
    /// <returns>Whether operator/function should interrupt its computation.</returns>
    bool ShouldInterrupt();
}
