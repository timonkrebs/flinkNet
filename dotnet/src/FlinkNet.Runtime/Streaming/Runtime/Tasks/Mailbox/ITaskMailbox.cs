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

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>
/// A task mailbox provides read and write access to a mailbox and has a lifecycle of open -> (quiesced) ->
/// closed. Mails have a priority that can be used to retrieve only relevant letters.
///
/// <para><b>Threading model</b></para>
///
/// <para>The mailbox is bound to a mailbox thread passed during creation. Most operations may only occur
/// through that thread. Write operations (<see cref="Put"/>) can be executed by any thread. All other methods
/// can only be invoked by the mailbox thread, which is passed upon construction. To verify that the current
/// thread is allowed to take any mail, use <see cref="IsMailboxThread"/>, but all methods will perform the
/// check themselves and fail accordingly if called from another thread.</para>
///
/// <para><b>Life cycle</b></para>
///
/// <para>In the open state, the mailbox supports put and take operations. In the quiesced state, the mailbox
/// supports only take operations.</para>
///
/// <para><b>Batch</b></para>
///
/// <para>A batch is a local view on the mailbox that does not contain simultaneously added mails similar to
/// iterators of copy-on-write collections.</para>
///
/// <para>A batch serves two purposes: it reduces synchronization if more than one mail is processable at the
/// time of the creation of a batch. Furthermore, it allows to divide the work of a mailbox in smaller logical
/// chunks, such that the task threads cannot be blocked by a mail that enqueues itself and thus provides
/// input starvation.</para>
///
/// <para>A batch is consumed with <see cref="TryTakeFromBatch"/>, and batch will be created during taking
/// mail. Note that there is no blocking method that takes from a batch, as batches can only be created and
/// consumed from the mailbox thread.</para>
///
/// <para>Also note that a batch can only be created in <see cref="MailboxProcessor.RunMailboxLoop"/>. A batch
/// must not be extended in any of the consuming methods as we may run into task input starvation again.
/// Assume a case where the mailbox loop handles a timeout event that produces a record. That record is
/// subsequently handled downstream, where it may lead to a <see cref="IMailboxExecutor.Yield"/> triggering
/// another consumption method. If we extend the batch in any way during that processing, we effectively lose
/// the bounded processing guarantee of mails inside the mailbox loop.</para>
/// </summary>
[Internal]
public interface ITaskMailbox
{
    /// <summary>The minimal priority for mails. The priority is used when no operator is associated with the
    /// mail.</summary>
    const int MinPriority = -1;

    /// <summary>The maximal priority for mails. This priority indicates that the message should be performed
    /// before any mail associated with an operator.</summary>
    const int MaxPriority = int.MaxValue;

    /// <summary>Check if the current thread is the mailbox thread. Read operations will fail if they are
    /// called from another thread.</summary>
    /// <returns>only true if called from the mailbox thread.</returns>
    bool IsMailboxThread();

    /// <summary>Returns <c>true</c> if the mailbox contains mail. Must be called from the mailbox thread
    /// (<see cref="IsMailboxThread"/>).</summary>
    bool HasMail();

    /// <summary>Returns either the oldest mail from the mailbox (head of queue) if the mailbox is not empty
    /// or null otherwise. Must be called from the mailbox thread (<see cref="IsMailboxThread"/>).</summary>
    /// <param name="priority">Mails with a lower priority are ignored.</param>
    /// <exception cref="MailboxClosedException">if mailbox is already closed.</exception>
    Mail? TryTake(int priority);

    /// <summary>This method returns the oldest mail from the mailbox (head of queue) or blocks until a mail
    /// is available. Must be called from the mailbox thread (<see cref="IsMailboxThread"/>).</summary>
    /// <param name="priority">Mails with a lower priority are ignored.</param>
    /// <exception cref="ThreadInterruptedException">on interruption.</exception>
    /// <exception cref="MailboxClosedException">if mailbox is already closed.</exception>
    Mail Take(int priority);

    // --- Batch

    /// <summary>
    /// Creates a batch of mails that can be taken with <see cref="TryTakeFromBatch"/>. The batch does not
    /// affect <see cref="TryTake"/> and <see cref="Take"/>; that is, they return the same mails even if no
    /// batch had been created.
    ///
    /// <para>The default batch is empty. Thus, this method must be invoked once before
    /// <see cref="TryTakeFromBatch"/>.</para>
    ///
    /// <para>If a batch is not completely consumed by <see cref="TryTakeFromBatch"/>, its elements are
    /// carried over to the new batch.</para>
    ///
    /// <para>Must be called from the mailbox thread (<see cref="IsMailboxThread"/>).</para>
    /// </summary>
    /// <returns>true if there is at least one element in the batch; that is, if there is any mail at all at
    /// the time of the invocation.</returns>
    bool CreateBatch();

    /// <summary>
    /// Returns either the oldest mail from the batch (head of queue) if the batch is not empty or null
    /// otherwise.
    ///
    /// <para>Must be called from the mailbox thread (<see cref="IsMailboxThread"/>).</para>
    ///
    /// <para>Note that there is no blocking method that takes from a batch, as batches can only be created
    /// and consumed from the mailbox thread.</para>
    /// </summary>
    /// <exception cref="MailboxClosedException">if mailbox is already closed.</exception>
    Mail? TryTakeFromBatch();

    // --- Write methods

    /// <summary>
    /// Enqueues the given mail to the mailbox. A mail that is
    /// <see cref="IMailboxExecutor.IMailOptions.IsUrgent"/> will be put in the head.
    ///
    /// <para>Mails can be added from any thread.</para>
    /// </summary>
    /// <param name="mail">the mail to enqueue.</param>
    /// <exception cref="MailboxClosedException">if the mailbox is quiesced or closed.</exception>
    void Put(Mail mail);

    // --- Lifecycle methods

    /// <summary>This enum represents the states of the mailbox lifecycle.</summary>
    enum State
    {
        /// <summary>The only state in which the mailbox accepts mails.</summary>
        Open,

        Quiesced,

        Closed,
    }

    /// <summary>Drains the mailbox and returns all mails that were still enqueued.</summary>
    /// <returns>list with all mails that where enqueued in the mailbox.</returns>
    IReadOnlyList<Mail> Drain();

    /// <summary>Quiesce the mailbox. In this state, the mailbox supports only take operations and all pending
    /// and future put operations will throw <see cref="MailboxClosedException"/>.</summary>
    void Quiesce();

    /// <summary>Close the mailbox. In this state, all pending and future put operations and all pending and
    /// future take operations will throw <see cref="MailboxClosedException"/>. Returns all mails that were
    /// still enqueued.</summary>
    /// <returns>list with all mails that where enqueued in the mailbox at the time of closing.</returns>
    IReadOnlyList<Mail> Close();

    /// <summary>Returns the current state of the mailbox as defined by the lifecycle enum
    /// <see cref="State"/>.</summary>
    State GetState();

    /// <summary>The current number of mails in this mailbox. (This includes mails in the batch not processed
    /// yet.)</summary>
    int Size { get; }

    /// <summary>
    /// Runs the given code exclusively on this mailbox. No synchronized operations can be run concurrently to
    /// the given action (e.g., <see cref="Put"/> or modifying lifecycle methods).
    ///
    /// <para>Use this methods when you want to atomically execute code that uses different methods (e.g.,
    /// check for state and then put message if open).</para>
    /// </summary>
    /// <param name="runnable">the action to execute</param>
    void RunExclusively(Action runnable);

    /// <summary>Exception thrown when <see cref="ITaskMailbox"/> is closed.</summary>
    /// <param name="message">Explains what was not possible.</param>
    class MailboxClosedException(string message) : InvalidOperationException(message);
}
