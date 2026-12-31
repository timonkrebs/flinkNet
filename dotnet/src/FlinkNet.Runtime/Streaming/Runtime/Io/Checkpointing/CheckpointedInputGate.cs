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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>The <see cref="CheckpointedInputGate"/> uses <see cref="CheckpointBarrierHandler"/> to handle
/// incoming <see cref="CheckpointBarrier"/> from the <see cref="InputGate"/>.</summary>
[Internal]
public class CheckpointedInputGate : IPullingAsyncDataInput<BufferOrEvent>, IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(CheckpointedInputGate));

    private readonly CheckpointBarrierHandler _barrierHandler;

    private readonly IUpstreamRecoveryTracker _upstreamRecoveryTracker;

    /// <summary>The gate that the buffer draws its input from.</summary>
    private readonly InputGate _inputGate;

    private readonly IMailboxExecutor _mailboxExecutor;

    /// <param name="inputGate">The input gate to draw the buffers and events from.</param>
    /// <param name="barrierHandler">Handler that controls which channels are blocked.</param>
    /// <param name="mailboxExecutor">Processes the events that overtake the data.</param>
    /// <param name="upstreamRecoveryTracker">Tracks the channels that still send recovered data, or null if
    /// there are none.</param>
    public CheckpointedInputGate(
        InputGate inputGate,
        CheckpointBarrierHandler barrierHandler,
        IMailboxExecutor mailboxExecutor,
        IUpstreamRecoveryTracker? upstreamRecoveryTracker = null)
    {
        _inputGate = inputGate;
        _barrierHandler = barrierHandler;
        _mailboxExecutor = mailboxExecutor;
        _upstreamRecoveryTracker = upstreamRecoveryTracker ?? IUpstreamRecoveryTracker.NoOp;

        WaitForPriorityEvents();
    }

    /// <summary>
    /// Eagerly pulls and processes all priority events. Must be called from task thread.
    ///
    /// <para>Basic assumption is that no priority event needs to be handled by the
    /// <see cref="StreamTaskNetworkInput{T}"/>.</para>
    /// </summary>
    private void ProcessPriorityEvents()
    {
        // check if the priority event is still not processed (could have been pulled before mail was being
        // executed)
        bool hasPriorityEvent = _inputGate.GetPriorityEventAvailableFuture().IsCompleted;
        while (hasPriorityEvent && PollNext() is { } bufferOrEvent)
        {
            // process as many priority events as possible
            if (!bufferOrEvent.HasPriority)
            {
                throw new InvalidOperationException("Should only poll priority events");
            }

            hasPriorityEvent = bufferOrEvent.MorePriorityEvents;
        }

        // re-enqueue mail to process future priority events
        WaitForPriorityEvents();
    }

    private void WaitForPriorityEvents() =>
        FutureUtils.AssertNoException(
            FutureUtils.ThenRun(_inputGate.GetPriorityEventAvailableFuture(), EnqueuePriorityEventMail));

    private void EnqueuePriorityEventMail()
    {
        try
        {
            _mailboxExecutor.Execute(
                IMailboxExecutor.IMailOptions.Urgent(),
                ProcessPriorityEvents,
                "process priority event @ gate {0}",
                _inputGate);
        }
        catch (ITaskMailbox.MailboxClosedException)
        {
            Log.LogDebug("Ignored a priority event, since the mailbox of the task is closed.");
        }
    }

    public Task GetAvailableFuture() => _inputGate.GetAvailableFuture();

    public BufferOrEvent? PollNext()
    {
        BufferOrEvent? next = _inputGate.PollNext();
        if (next is null)
        {
            if (_inputGate.IsFinished)
            {
                IsFinished = true;
            }
        }
        else if (next.IsEvent)
        {
            HandleEvent(next);
        }
        else if (next.IsBuffer)
        {
            // https://issues.apache.org/jira/browse/FLINK-19537 This is not entirely true, as it's ignoring
            // the buffer/bytes accumulated in the record deserializers. If buffer is processed here, it
            // doesn't mean it was fully processed (so we can over estimate the amount of processed bytes). On
            // the other hand some records/bytes might be processed without polling anything from this
            // CheckpointedInputGate (underestimating the amount of processed bytes). All in all this should
            // have been calculated on the StreamTaskNetworkInput level, where we have an access to the
            // records deserializers. However the current is on average accurate and it might be just good
            // enough (at least for the time being).
            _barrierHandler.AddProcessedBytes(next.Buffer.Size);
        }

        return next;
    }

    private void HandleEvent(BufferOrEvent bufferOrEvent)
    {
        InputChannelInfo channelInfo = bufferOrEvent.ChannelInfo;
        switch (bufferOrEvent.Event)
        {
            case CheckpointBarrier checkpointBarrier:
                _barrierHandler.ProcessBarrier(checkpointBarrier, channelInfo, isRpcTriggered: false);
                break;
            case CancelCheckpointMarker cancelCheckpointMarker:
                _barrierHandler.ProcessCancellationBarrier(cancelCheckpointMarker, channelInfo);
                break;
            case EndOfData:
                _inputGate.AcknowledgeAllRecordsProcessed(channelInfo);
                break;
            case EndOfPartitionEvent:
                _barrierHandler.ProcessEndOfPartition(channelInfo);
                break;
            case EventAnnouncement { AnnouncedEvent: CheckpointBarrier announcedBarrier } announcement:
                _barrierHandler.ProcessBarrierAnnouncement(
                    announcedBarrier, announcement.SequenceNumber, channelInfo);
                break;
            case EventAnnouncement { AnnouncedEvent: var announcedEvent }:
                throw new InvalidOperationException(
                    "Only CheckpointBarrier announcement are currently supported, but found "
                        + $"[{announcedEvent}]");
            case EndOfOutputChannelStateEvent:
                _upstreamRecoveryTracker.HandleEndOfRecovery(channelInfo);
                break;
        }
    }

    public Task GetAllBarriersReceivedFuture(long checkpointId) =>
        _barrierHandler.GetAllBarriersReceivedFuture(checkpointId);

    /// <summary>Whether the end of the input has been read.</summary>
    public bool IsFinished { get; private set; }

    public EndOfDataStatus HasReceivedEndOfData() => _inputGate.HasReceivedEndOfData();

    public void ResumeGateConsumption() => _inputGate.ResumeGateConsumption();

    /// <summary>Cleans up all internally held resources.</summary>
    public void Dispose()
    {
        _barrierHandler.Dispose();
        GC.SuppressFinalize(this);
    }

    // ------------------------------------------------------------------------
    //  Properties
    // ------------------------------------------------------------------------

    /// <summary>The ID defining the current pending, or just completed, checkpoint.</summary>
    [VisibleForTesting]
    internal long LatestCheckpointId => _barrierHandler.LatestCheckpointId;

    /// <summary>Gets the time that the latest alignment took, in nanoseconds. If there is currently an
    /// alignment in progress, it will return the time spent in the current alignment so far.</summary>
    /// <returns>The duration in nanoseconds</returns>
    [VisibleForTesting]
    internal long GetAlignmentDurationNanos() => _barrierHandler.GetAlignmentDurationNanos();

    /// <summary>the time that elapsed, in nanoseconds, between the creation of the latest checkpoint and the
    /// time when it's first <see cref="CheckpointBarrier"/> was received by this
    /// <see cref="InputGate"/>.</summary>
    [VisibleForTesting]
    internal long CheckpointStartDelayNanos => _barrierHandler.CheckpointStartDelayNanos;

    /// <summary>number of underlying input channels.</summary>
    public int NumberOfInputChannels => _inputGate.NumberOfInputChannels;

    // ------------------------------------------------------------------------
    // Utilities
    // ------------------------------------------------------------------------

    public override string? ToString() => _barrierHandler.ToString();

    public InputChannel GetChannel(int channelIndex) => _inputGate.GetChannel(channelIndex);

    public IReadOnlyList<InputChannelInfo> GetChannelInfos() => _inputGate.GetChannelInfos();

    public bool AllChannelsRecovered => _upstreamRecoveryTracker.AllChannelsRecovered;

    [VisibleForTesting]
    internal CheckpointBarrierHandler CheckpointBarrierHandler => _barrierHandler;
}
