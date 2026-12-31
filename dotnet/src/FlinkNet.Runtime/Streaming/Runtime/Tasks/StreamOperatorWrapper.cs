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
using FlinkNet.Api.Common.State;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// This class handles the finish, endInput and other related logic of a <see cref="IStreamOperator"/>. It
/// also automatically propagates the finish operation to the next wrapper that the <see cref="Next"/> points
/// to, so we can use <see cref="Next"/> to link all operator wrappers in the operator chain and finish all
/// operators only by calling the <see cref="Finish"/> method of the header operator wrapper.
///
/// <para>PORT NOTE: Java's class knows the type of the operator. In the port, only the chain knows the type
/// of its main operator.</para>
/// </summary>
[Internal]
public sealed class StreamOperatorWrapper
{
    private readonly IProcessingTimeService? _processingTimeService;

    private readonly IMailboxExecutor _mailboxExecutor;

    private readonly bool _isHead;

    /// <param name="wrapped">The operator.</param>
    /// <param name="processingTimeService">Runs the timers of the operator, if it has any.</param>
    /// <param name="mailboxExecutor">Runs the mails of the operator.</param>
    /// <param name="isHead">Whether the operator is the first one in the chain.</param>
    internal StreamOperatorWrapper(
        IStreamOperator wrapped,
        IProcessingTimeService? processingTimeService,
        IMailboxExecutor mailboxExecutor,
        bool isHead)
    {
        ArgumentNullException.ThrowIfNull(wrapped);
        ArgumentNullException.ThrowIfNull(mailboxExecutor);
        StreamOperator = wrapped;
        _processingTimeService = processingTimeService;
        _mailboxExecutor = mailboxExecutor;
        _isHead = isHead;
    }

    /// <summary>
    /// Checks if the wrapped operator has been closed.
    ///
    /// <para>Note that this property must be read in the task thread.</para>
    /// </summary>
    public bool IsClosed { get; private set; }

    public IStreamOperator StreamOperator { get; }

    internal StreamOperatorWrapper? Previous { get; set; }

    internal StreamOperatorWrapper? Next { get; set; }

    /// <summary>Ends an input of the operator contained by this wrapper.</summary>
    /// <param name="inputId">the input ID starts from 1 which indicates the first input.</param>
    public void EndOperatorInput(int inputId)
    {
        if (StreamOperator is IBoundedOneInput boundedOneInput)
        {
            boundedOneInput.EndInput();
        }
        else if (StreamOperator is IBoundedMultiInput boundedMultiInput)
        {
            boundedMultiInput.EndInput(inputId);
        }
    }

    public void NotifyCheckpointComplete(long checkpointId)
    {
        if (!IsClosed)
        {
            StreamOperator.NotifyCheckpointComplete(checkpointId);
        }
    }

    public void NotifyCheckpointSubsumed(long checkpointId)
    {
        if (!IsClosed)
        {
            (StreamOperator as IInternalCheckpointListener)?.NotifyCheckpointSubsumed(checkpointId);
        }
    }

    /// <summary>
    /// Finishes the wrapped operator and propagates the finish operation to the next wrapper that the
    /// <see cref="Next"/> points to.
    ///
    /// <para>Note that this method must be called in the task thread, because we need to call
    /// <see cref="IMailboxExecutor.TryYield"/> to take the mails of closing operator and running timers and
    /// run them.</para>
    /// </summary>
    public void Finish(StopMode stopMode)
    {
        if (!_isHead && stopMode == StopMode.Drain)
        {
            // NOTE: This only do for the case where the operator is one-input operator. At present, any
            // non-head operator on the operator chain is one-input operator.
            EndOperatorInput(1);
        }

        QuiesceTimeServiceAndFinishOperator(stopMode);

        // propagate the close operation to the next wrapper
        Next?.Finish(stopMode);
    }

    /// <summary>Close the operator.</summary>
    public void Close()
    {
        IsClosed = true;
        StreamOperator.Close();
    }

    /// <summary>
    /// PORT NOTE: Java combines the steps to a future, for which it waits. In the port, only the running
    /// timers need a future, since the rest happens in this thread.
    /// </summary>
    private void QuiesceTimeServiceAndFinishOperator(StopMode stopMode)
    {
        // step 1. to ensure that there is no longer output triggered by the timers before invoking the
        // "Finish()" method of the operator, we quiesce the processing time service to prevent the pending
        // timers from firing, but wait the timers in running to finish
        if (_processingTimeService is not null)
        {
            WaitForTimers(_processingTimeService.Quiesce());
        }

        // step 2. invoke the "Finish()" method of the operator. executing the close operation must be
        // deferred to the mailbox to ensure that mails already in the mailbox are finished before closing the
        // operator
        if (stopMode == StopMode.Drain)
        {
            _mailboxExecutor.Execute(
                StreamOperator.Finish, "StreamOperatorWrapper#finishOperator for {0}", StreamOperator);
        }

        // step 3. ensure that the mails that are from the operator and still in the mailbox are completed
        // before the next operator is finished
        RunMails();
    }

    /// <summary>Runs the mails of the operator until its running timers have finished.</summary>
    private void WaitForTimers(Task timersFinished)
    {
        while (!timersFinished.IsCompleted)
        {
            RunMails();

            // we wait a little bit to avoid unnecessary CPU occupation due to empty loops, such as when all
            // mails of the operator have been processed but a timer is still running
            Task.WaitAny([timersFinished], millisecondsTimeout: 1);
        }

        timersFinished.GetAwaiter().GetResult();
    }

    private void RunMails()
    {
        while (_mailboxExecutor.TryYield())
        {
        }
    }

    /// <summary>Returns a wrapper and all after it, or all before it.</summary>
    /// <param name="first">The first wrapper to return. There is none if it is null.</param>
    /// <param name="reverse">Whether to return the previous wrappers instead of the next ones.</param>
    internal static IEnumerable<StreamOperatorWrapper> ReadIterator(
        StreamOperatorWrapper? first, bool reverse)
    {
        for (StreamOperatorWrapper? current = first;
            current is not null;
            current = reverse ? current.Previous : current.Next)
        {
            yield return current;
        }
    }
}
