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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>Implementation of an executor service build around a mailbox-based execution model.</summary>
/// <param name="mailbox">The mailbox that manages the submitted actions.</param>
/// <param name="priority">The priority of the mails, and of those to which the executor yields.</param>
/// <param name="mailboxProcessor">Executes the mails. It is only needed for <see cref="IsIdle"/>.</param>
[Internal]
public sealed class MailboxExecutorImpl(
    ITaskMailbox mailbox, int priority, MailboxProcessor? mailboxProcessor = null) : IMailboxExecutor
{
    public bool IsIdle =>
        !mailboxProcessor!.IsDefaultActionAvailable
        && !mailbox.HasMail()
        && mailbox.GetState() == ITaskMailbox.State.Open;

    /// <inheritdoc/>
    public void Execute(
        IMailboxExecutor.IMailOptions mailOptions,
        Action command,
        string descriptionFormat,
        params object?[] descriptionArgs) =>
        mailbox.Put(new Mail(mailOptions, command, priority, descriptionFormat, descriptionArgs));

    /// <summary>Submits the given command like <see cref="IMailboxExecutor.Submit{T}"/>. If the mailbox is
    /// closed before the command has been executed, the returned <see cref="Task{TResult}"/> is
    /// cancelled.</summary>
    /// <inheritdoc cref="IMailboxExecutor.Submit{T}"/>
    public Task<T> Submit<T>(Func<T> command, string descriptionFormat, params object?[] descriptionArgs)
    {
        ArgumentNullException.ThrowIfNull(command);
        var future = new FutureTask<T>(command);
        mailbox.Put(Mail.Create(future, priority, descriptionFormat, descriptionArgs));
        return future.Task;
    }

    /// <inheritdoc/>
    public void Yield() => mailbox.Take(priority).Run();

    /// <inheritdoc/>
    public bool TryYield()
    {
        if (mailbox.TryTake(priority) is not { } mail)
        {
            return false;
        }
        mail.Run();
        return true;
    }

    /// <inheritdoc/>
    public bool ShouldInterrupt() =>
        // TODO: FLINK-35051 we shouldn't interrupt for every mail, but only for the time sensitive ones, for
        // example related to checkpointing.
        mailbox.HasMail();

    [VisibleForTesting]
    public int Priority => priority;
}
