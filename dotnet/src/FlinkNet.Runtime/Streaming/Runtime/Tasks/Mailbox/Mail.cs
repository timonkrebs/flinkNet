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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>
/// An executable bound to a specific operator in the chain, such that it can be picked for downstream
/// mailbox.
///
/// <para>PORT NOTE: Java's <c>StreamTaskActionExecutor</c>, which can execute a mail while it holds a lock,
/// is left out. Only the task of the old <c>SourceFunction</c> needs it.</para>
/// </summary>
[Internal]
public class Mail
{
    /// <summary>The action to execute.</summary>
    private readonly Action _runnable;

    /// <summary>The priority of the mail. The priority does not determine the order, but helps to hide
    /// upstream mails from downstream processors to avoid live/deadlocks.</summary>
    private readonly int _priority;

    /// <summary>The description of the mail that is used for debugging and error-reporting.</summary>
    private readonly string _descriptionFormat;

    private readonly object?[] _descriptionArgs;

    /// <summary>Called if the mail will not be executed, or null.</summary>
    private readonly Action? _cancellation;

    public Mail(
        Action runnable, int priority, string descriptionFormat, params object?[] descriptionArgs)
        : this(
            IMailboxExecutor.IMailOptions.Options(), runnable, priority, descriptionFormat, descriptionArgs)
    {
    }

    public Mail(
        IMailboxExecutor.IMailOptions mailOptions,
        Action runnable,
        int priority,
        string descriptionFormat,
        params object?[] descriptionArgs)
        : this(mailOptions, runnable, null, priority, descriptionFormat, descriptionArgs)
    {
    }

    private Mail(
        IMailboxExecutor.IMailOptions mailOptions,
        Action runnable,
        Action? cancellation,
        int priority,
        string descriptionFormat,
        object?[] descriptionArgs)
    {
        ArgumentNullException.ThrowIfNull(mailOptions);
        ArgumentNullException.ThrowIfNull(runnable);
        ArgumentNullException.ThrowIfNull(descriptionFormat);
        ArgumentNullException.ThrowIfNull(descriptionArgs);
        MailOptions = mailOptions;
        _runnable = runnable;
        _cancellation = cancellation;
        _priority = priority;
        _descriptionFormat = descriptionFormat;
        _descriptionArgs = descriptionArgs;
    }

    /// <summary>Creates a mail that calculates the result of a future. If the mail is not executed, it can
    /// cancel the future (<see cref="TryCancel"/>).</summary>
    internal static Mail Create<T>(
        IRunnableFuture<T> future, int priority, string descriptionFormat, object?[] descriptionArgs) =>
        new(
            IMailboxExecutor.IMailOptions.Options(),
            future.Run,
            () => future.Cancel(),
            priority,
            descriptionFormat,
            descriptionArgs);

    public IMailboxExecutor.IMailOptions MailOptions { get; }

    /// <summary>The priority, which is the lowest one for a mail that is
    /// <see cref="IMailboxExecutor.IMailOptions.Deferrable"/>.</summary>
    public int Priority => MailOptions.IsDeferrable ? ITaskMailbox.MinPriority : _priority;

    /// <summary>Cancels the future of the mail, if it has one.</summary>
    public void TryCancel() => _cancellation?.Invoke();

    /// <inheritdoc/>
    public override string ToString() =>
        _descriptionArgs.Length == 0
            ? _descriptionFormat
            : string.Format(CultureInfo.InvariantCulture, _descriptionFormat, _descriptionArgs);

    public void Run() => _runnable();
}
