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
using static FlinkNet.Streaming.Runtime.Tasks.Mailbox.ITaskMailbox;

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>Implementation of <see cref="ITaskMailbox"/> in the fashion of a blocking queue and tailored
/// towards our use case with multiple writers and single reader.</summary>
/// <param name="taskMailboxThread">Reference to the thread that executes the mailbox mails.</param>
public class TaskMailboxImpl(Thread taskMailboxThread) : ITaskMailbox
{
    /// <summary>Lock for all concurrent ops. The mailbox thread waits for it if the mailbox is
    /// empty.</summary>
    private readonly object _lock = new();

    /// <summary>Internal queue of mails, guarded by the lock.</summary>
    private readonly LinkedList<Mail> _queue = new();

    /// <summary>The current batch of mails. A new batch can be created with <see cref="CreateBatch"/> and
    /// consumed with <see cref="TryTakeFromBatch"/>.</summary>
    private readonly LinkedList<Mail> _batch = new();

    /// <summary>The state of the mailbox in the lifecycle of open, quiesced, and closed, guarded by the lock.
    /// </summary>
    private State _state = State.Open;

    /// <summary>Performance optimization where this is true if the queue is not empty. Will not reflect the
    /// state of the batch.</summary>
    private volatile bool _hasNewMail;

    /// <summary>Performance optimization where there is new urgent mail. When there is no urgent mail in the
    /// batch, it should be checked every time mail is taken, including taking mail from batch
    /// queue.</summary>
    private volatile bool _hasNewUrgentMail;

    [VisibleForTesting]
    public TaskMailboxImpl()
        : this(Thread.CurrentThread)
    {
    }

    /// <inheritdoc/>
    public bool IsMailboxThread() => Thread.CurrentThread == taskMailboxThread;

    /// <inheritdoc/>
    public bool HasMail()
    {
        CheckIsMailboxThread();
        return _hasNewMail || _batch.Count > 0;
    }

    /// <inheritdoc/>
    public int Size
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _batch.Count + _queue.Count;
            }
        }
    }

    /// <inheritdoc/>
    public Mail? TryTake(int priority)
    {
        CheckIsMailboxThread();
        CheckTakeStateConditions();
        MoveUrgentMailsToBatchIfNeeded(onlyMoveUrgentMails: true);
        if (TakeOrNull(_batch, priority) is { } head)
        {
            return head;
        }
        if (!_hasNewMail)
        {
            return null;
        }
        using (Synchronized.On(_lock))
        {
            Mail? value = TakeOrNull(_queue, priority);
            if (value is not null)
            {
                UpdateNewMailFlags();
            }
            return value;
        }
    }

    /// <inheritdoc/>
    public Mail Take(int priority)
    {
        CheckIsMailboxThread();
        CheckTakeStateConditions();
        MoveUrgentMailsToBatchIfNeeded(onlyMoveUrgentMails: true);
        if (TakeOrNull(_batch, priority) is { } head)
        {
            return head;
        }
        using (Synchronized.On(_lock))
        {
            Mail? headMail;
            while ((headMail = TakeOrNull(_queue, priority)) is null)
            {
                // to ease debugging
                Monitor.Wait(_lock, 1000);
            }
            UpdateNewMailFlags();
            return headMail;
        }
    }

    private void UpdateNewMailFlags()
    {
        Mail? head = _queue.First?.Value;
        _hasNewMail = head is not null;
        _hasNewUrgentMail = head is not null && head.MailOptions.IsUrgent;
    }

    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public bool CreateBatch()
    {
        MoveUrgentMailsToBatchIfNeeded(onlyMoveUrgentMails: false);
        return _batch.Count > 0;
    }

    /// <summary>
    /// Moves the mails, or only those that are urgent, from the queue to the batch.
    ///
    /// <para>To ensure that urgent mails are executed in FIFO order, moving mails from queue to batch only
    /// happens when batch doesn't have urgent mails. In addition, in order to reduce the frequent acquisition
    /// of locks caused by moving, moving is not required if batch is not empty and no new urgent
    /// mails.</para>
    ///
    /// <code>
    /// All received mails (from head to tail):
    ///   Urgent mails:     MailA -> MailB -> MailC -> MailD -> MailE -> MailF
    ///   Non-urgent mails: Mail1 -> Mail2 -> Mail3 -> Mail4 -> Mail5 -> Mail6 -> Mail7
    ///
    /// All received mails (The actual storage structure):
    ///   queue: urgent and non-urgent mails (the urgent ones are in reverse order)
    ///      MailF - MailE - MailD - Mail6 - Mail7 (the second batch)
    ///   batch: urgent and non-urgent mails (both are FIFO)
    ///      MailA - MailB - MailC - Mail1 - Mail2 - Mail3 - Mail4 - Mail5 (the first batch)
    ///
    /// The mails are moved once MailA, MailB and MailC have been taken from the batch:
    ///
    /// Step 1: moving all urgent mails into the head of the batch:
    ///   queue: Mail6 - Mail7
    ///   batch: MailD - MailE - MailF - Mail1 - Mail2 - Mail3 - Mail4 - Mail5
    /// Step 2: moving all non-urgent mails into the tail of the batch:
    ///   queue:
    ///   batch: MailD - MailE - MailF - Mail1 - Mail2 - Mail3 - Mail4 - Mail5 - Mail6 - Mail7
    /// </code>
    /// </summary>
    private void MoveUrgentMailsToBatchIfNeeded(bool onlyMoveUrgentMails)
    {
        CheckIsMailboxThread();
        if (_batch.First is { } head)
        {
            // To ensure that urgent mails are executed in FIFO order, moving mails from queue to batch only
            // happens when batch doesn't have urgent mails. Moreover, in order to reduce the frequent lock
            // acquisition caused by movement, if the batch is not empty and there are no new urgent mails,
            // there is no need to move.
            if (head.Value.MailOptions.IsUrgent || !_hasNewUrgentMail)
            {
                return;
            }
        }
        else if (onlyMoveUrgentMails ? !_hasNewUrgentMail : !_hasNewMail)
        {
            return;
        }

        using (Synchronized.On(_lock))
        {
            while (_queue.First is { } node && (!onlyMoveUrgentMails || node.Value.MailOptions.IsUrgent))
            {
                _queue.RemoveFirst();
                if (node.Value.MailOptions.IsUrgent)
                {
                    _batch.AddFirst(node);
                }
                else
                {
                    _batch.AddLast(node);
                }
            }
            _hasNewUrgentMail = false;
            _hasNewMail = _queue.Count > 0;
        }
    }

    /// <inheritdoc/>
    public Mail? TryTakeFromBatch()
    {
        CheckIsMailboxThread();
        CheckTakeStateConditions();
        MoveUrgentMailsToBatchIfNeeded(onlyMoveUrgentMails: true);
        if (_batch.First is not { } head)
        {
            return null;
        }
        _batch.RemoveFirst();
        return head.Value;
    }

    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public void Put(Mail mail)
    {
        ArgumentNullException.ThrowIfNull(mail);
        if (mail.MailOptions.IsUrgent)
        {
            PutFirst(mail);
        }
        else
        {
            PutLast(mail);
        }
    }

    /// <summary>Adds the given action to the tail of the mailbox.</summary>
    private void PutLast(Mail mail)
    {
        using (Synchronized.On(_lock))
        {
            CheckPutStateConditions();
            _queue.AddLast(mail);
            _hasNewMail = true;
            Monitor.Pulse(_lock);
        }
    }

    /// <summary>Adds the given action to the head of the mailbox.</summary>
    private void PutFirst(Mail mail)
    {
        if (IsMailboxThread()
            && _batch.First is { } head
            && !head.Value.MailOptions.IsUrgent
            && !_hasNewUrgentMail)
        {
            // To ensure that urgent mails are executed in FIFO order, the urgent mail can be put in batch
            // directly if there is no any urgent mail in mailbox
            CheckPutStateConditions();
            _batch.AddFirst(mail);
            return;
        }
        using (Synchronized.On(_lock))
        {
            CheckPutStateConditions();
            _queue.AddFirst(mail);
            _hasNewMail = true;
            _hasNewUrgentMail = true;
            Monitor.Pulse(_lock);
        }
    }

    // ------------------------------------------------------------------------

    private static Mail? TakeOrNull(LinkedList<Mail> queue, int priority)
    {
        for (LinkedListNode<Mail>? node = queue.First; node is not null; node = node.Next)
        {
            if (node.Value.Priority >= priority)
            {
                queue.Remove(node);
                return node.Value;
            }
        }
        return null;
    }

    /// <inheritdoc/>
    public IReadOnlyList<Mail> Drain()
    {
        var drainedMails = new List<Mail>(_batch);
        _batch.Clear();
        using (Synchronized.On(_lock))
        {
            drainedMails.AddRange(_queue);
            _queue.Clear();
            _hasNewUrgentMail = false;
            _hasNewMail = false;
            return drainedMails;
        }
    }

    private void CheckIsMailboxThread()
    {
        if (!IsMailboxThread())
        {
            throw new InvalidOperationException(
                "Illegal thread detected. This method must be called from inside the mailbox thread!");
        }
    }

    private void CheckPutStateConditions()
    {
        if (_state != State.Open)
        {
            throw new MailboxClosedException(
                $"Mailbox is in state {_state}, but is required to be in state {State.Open} for put "
                    + "operations.");
        }
    }

    private void CheckTakeStateConditions()
    {
        if (_state == State.Closed)
        {
            throw new MailboxClosedException(
                $"Mailbox is in state {_state}, but is required to be in state {State.Open} or "
                    + $"{State.Quiesced} for take operations.");
        }
    }

    /// <inheritdoc/>
    public void Quiesce()
    {
        CheckIsMailboxThread();
        using (Synchronized.On(_lock))
        {
            if (_state == State.Open)
            {
                _state = State.Quiesced;
            }
        }
    }

    /// <inheritdoc/>
    public IReadOnlyList<Mail> Close()
    {
        CheckIsMailboxThread();
        using (Synchronized.On(_lock))
        {
            if (_state == State.Closed)
            {
                return [];
            }
            IReadOnlyList<Mail> droppedMails = Drain();
            _state = State.Closed;
            return droppedMails;
        }
    }

    /// <inheritdoc/>
    public State GetState()
    {
        if (IsMailboxThread())
        {
            return _state;
        }
        using (Synchronized.On(_lock))
        {
            return _state;
        }
    }

    /// <inheritdoc/>
    public void RunExclusively(Action runnable)
    {
        using (Synchronized.On(_lock))
        {
            runnable();
        }
    }
}
