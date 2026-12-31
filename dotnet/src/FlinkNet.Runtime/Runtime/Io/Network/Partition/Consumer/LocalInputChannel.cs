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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Logger;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>An input channel, which requests a local subpartition.</summary>
public class LocalInputChannel : InputChannel, IBufferAvailabilityListener
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LocalInputChannel));

    // ------------------------------------------------------------------------

    private readonly object _requestLock = new();

    /// <summary>The local partition manager.</summary>
    private readonly IResultPartitionProvider _partitionManager;

    /// <summary>Task event dispatcher for backwards events.</summary>
    private readonly ITaskEventPublisher _taskEventPublisher;

    /// <summary>The consumed subpartition.</summary>
    private volatile IResultSubpartitionView? _subpartitionView;

    private volatile bool _isReleased;

    private readonly ChannelStatePersister _channelStatePersister;

    /// <summary>
    /// The recovered buffers, which come before those of the subpartition.
    ///
    /// <para>PORT NOTE: access to the buffers is synchronized on this object. In Java, it isn't: if the gate
    /// is closed while the task reads from it, which happens when the task is canceled, a buffer can be
    /// recycled twice.</para>
    /// </summary>
    private readonly Queue<BufferAndBacklog> _toBeConsumedBuffers = new();

    /// <summary>Flag indicating whether there is a pending priority event (e.g., checkpoint barrier) in the
    /// subpartition view that should be consumed before the recovered buffers. This is set by
    /// <see cref="NotifyPriorityEvent"/> and checked in <see cref="GetNextBuffer"/>.</summary>
    private volatile bool _hasPendingPriorityEvent;

    /// <summary>Creates a channel that first returns the given buffers. These are the ones of a
    /// <see cref="RecoveredInputChannel"/> that the task has not consumed yet.</summary>
    public LocalInputChannel(
        SingleInputGate inputGate,
        int channelIndex,
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet consumedSubpartitionIndexSet,
        IResultPartitionProvider partitionManager,
        ITaskEventPublisher taskEventPublisher,
        int initialBackoff,
        int maxBackoff,
        ICounter numBytesIn,
        ICounter numBuffersIn,
        IChannelStateWriter stateWriter,
        IReadOnlyList<IBuffer> initialRecoveredBuffers)
        : base(
            inputGate,
            channelIndex,
            partitionId,
            consumedSubpartitionIndexSet,
            initialBackoff,
            maxBackoff,
            numBytesIn,
            numBuffersIn)
    {
        ArgumentNullException.ThrowIfNull(partitionManager);
        ArgumentNullException.ThrowIfNull(taskEventPublisher);

        _partitionManager = partitionManager;
        _taskEventPublisher = taskEventPublisher;
        _channelStatePersister = new ChannelStatePersister(stateWriter, ChannelInfo);

        for (int i = 0; i < initialRecoveredBuffers.Count; i++)
        {
            _toBeConsumedBuffers.Enqueue(
                new BufferAndBacklog(
                    initialRecoveredBuffers[i],
                    buffersInBacklog: 0,
                    i + 1 < initialRecoveredBuffers.Count
                        ? initialRecoveredBuffers[i + 1].DataType
                        : BufferDataType.None,
                    // The sequence number starts at the minimum, consistent with RecoveredInputChannel.
                    sequenceNumber: int.MinValue + i));
        }
    }

    [VisibleForTesting]
    internal IResultSubpartitionView? SubpartitionView => _subpartitionView;

    internal override bool IsReleased => _isReleased;

    // ------------------------------------------------------------------------
    // Consume
    // ------------------------------------------------------------------------

    public override void CheckpointStarted(CheckpointBarrier barrier)
    {
        // Collect the recovered buffers that have not been consumed yet when the checkpoint barrier
        // arrives, to be persisted.
        var inflightBuffers = new List<IBuffer>();
        using (Synchronized.On(_toBeConsumedBuffers))
        {
            foreach (BufferAndBacklog bufferAndBacklog in _toBeConsumedBuffers)
            {
                if (bufferAndBacklog.Buffer.IsBuffer)
                {
                    inflightBuffers.Add(bufferAndBacklog.Buffer.RetainBuffer());
                }
            }
        }
        _channelStatePersister.StartPersisting(barrier.Id, inflightBuffers);
    }

    public override void CheckpointStopped(long checkpointId) =>
        _channelStatePersister.StopPersisting(checkpointId);

    internal override void RequestSubpartitions()
    {
        bool retriggerRequest = false;
        bool notifyDataAvailable = false;

        // The lock is required to request only once in the presence of retriggered requests.
        using (Synchronized.On(_requestLock))
        {
            if (_isReleased)
            {
                throw new InvalidOperationException("LocalInputChannel has been released already");
            }

            if (_subpartitionView is null)
            {
                Log.LogDebug(
                    "{Channel}: Requesting LOCAL subpartitions {IndexSet} of partition "
                        + "{Partition}. {Persister}",
                    this,
                    ConsumedSubpartitionIndexSet,
                    PartitionId,
                    _channelStatePersister);

                try
                {
                    IResultSubpartitionView subpartitionView = _partitionManager.CreateSubpartitionView(
                        PartitionId, ConsumedSubpartitionIndexSet, this);

                    // make the subpartition view visible
                    _subpartitionView = subpartitionView;

                    // check if the channel was released in the meantime
                    if (_isReleased)
                    {
                        subpartitionView.ReleaseAllResources();
                        _subpartitionView = null;
                    }
                    else
                    {
                        notifyDataAvailable = true;
                    }
                }
                catch (PartitionNotFoundException) when (IncreaseBackoff())
                {
                    retriggerRequest = true;
                }
            }
        }

        if (notifyDataAvailable)
        {
            NotifyChannelNonEmpty();
        }

        // Do this outside of the lock scope as this might lead to a
        // deadlock with a concurrent release of the channel via the
        // input gate.
        if (retriggerRequest)
        {
            InputGate.RetriggerPartitionRequest(ChannelInfo);
        }
    }

    /// <summary>Retriggers a subpartition request.</summary>
    /// <param name="schedule">runs an action after a delay</param>
    internal void RetriggerSubpartitionRequest(Action<Action, TimeSpan> schedule)
    {
        using (Synchronized.On(_requestLock))
        {
            if (_subpartitionView is not null)
            {
                throw new InvalidOperationException("already requested partition");
            }

            schedule(
                () =>
                {
                    try
                    {
                        RequestSubpartitions();
                    }
                    catch (Exception e)
                    {
                        SetError(e);
                    }
                },
                TimeSpan.FromMilliseconds(CurrentBackoff));
        }
    }

    protected override int PeekNextBufferSubpartitionIdInternal()
    {
        CheckError();

        return GetSubpartitionView() is { } subpartitionView
            ? subpartitionView.PeekNextBufferSubpartitionId()
            : -1;
    }

    public override BufferAndAvailability? GetNextBuffer()
    {
        CheckError();

        if (_toBeConsumedBuffers.Count > 0 && GetNextRecoveredBuffer() is { } recovered)
        {
            return GetBufferAndAvailability(recovered, isRecovered: true);
        }

        if (GetSubpartitionView() is not { } subpartitionView)
        {
            return null;
        }

        BufferAndBacklog? next = subpartitionView.GetNextBuffer();
        // ignore the empty buffer directly
        while (next is not null && next.Buffer.ReadableBytes == 0)
        {
            next.Buffer.RecycleBuffer();
            next = subpartitionView.GetNextBuffer();
            NumBuffersIn.Inc();
        }

        if (next is null)
        {
            return subpartitionView.IsReleased
                ? throw new CancelTaskException($"Consumed partition {subpartitionView} has been released.")
                : null;
        }

        return GetBufferAndAvailability(next, isRecovered: false);
    }

    /// <summary>Returns the view of the subpartition, or null if the channel is released.</summary>
    private IResultSubpartitionView? GetSubpartitionView()
    {
        IResultSubpartitionView? subpartitionView = _subpartitionView;
        if (subpartitionView is not null)
        {
            return subpartitionView;
        }

        // There is a possible race condition between writing a EndOfPartitionEvent (1) and flushing (3) the
        // Local channel on the sender side, and reading EndOfPartitionEvent (2) and processing flush
        // notification (4). When they happen in that order (1 - 2 - 3 - 4), flush notification can re-enqueue
        // LocalInputChannel after (or during) it was released during reading the EndOfPartitionEvent (2).
        if (_isReleased)
        {
            return null;
        }

        // this can happen if the request for the partition was triggered asynchronously
        // by the time trigger
        // would be good to avoid that, by guaranteeing that RequestSubpartitions() and
        // GetNextBuffer() always come from the same thread
        // we could do that by letting the timer insert a special "requesting channel" into the
        // input gate's queue
        return CheckAndWaitForSubpartitionView();
    }

    /// <summary>Returns the next recovered buffer, handling pending priority events and dynamic availability
    /// detection for the last recovered buffer.</summary>
    private BufferAndBacklog? GetNextRecoveredBuffer()
    {
        // If there is a pending priority event (e.g., unaligned checkpoint barrier), fetch it
        // from the subpartition view first, skipping the recovered buffers. This ensures priority
        // events are processed immediately even when there are pending recovered buffers.
        if (_hasPendingPriorityEvent)
        {
            // PORT NOTE: Java resets the flag after it has taken the event, and so it can miss the
            // notification of another event that comes in the meantime.
            _hasPendingPriorityEvent = false;

            IResultSubpartitionView subpartitionView = _subpartitionView
                ?? throw new InvalidOperationException("No subpartition view available");
            BufferAndBacklog? @event = subpartitionView.GetNextBuffer();
            if (@event is null || !@event.Buffer.DataType.HasPriority())
            {
                throw new InvalidOperationException(
                    $"Expected priority event, but got {@event?.Buffer.DataType.ToString() ?? "null"}");
            }

            if (@event.NextDataType.HasPriority())
            {
                _hasPendingPriorityEvent = true;
                return @event;
            }

            // The actual next element to consume is a recovered buffer, and not from the subpartition view.
            using (Synchronized.On(_toBeConsumedBuffers))
            {
                return _toBeConsumedBuffers.TryPeek(out BufferAndBacklog? following)
                    ? new BufferAndBacklog(
                        @event.Buffer,
                        @event.BuffersInBacklog,
                        following.Buffer.DataType,
                        @event.SequenceNumber)
                    : @event;
            }
        }

        BufferAndBacklog? next;
        using (Synchronized.On(_toBeConsumedBuffers))
        {
            if (!_toBeConsumedBuffers.TryDequeue(out next))
            {
                // the channel was released in the meantime
                return null;
            }
        }

        // If this is the last recovered buffer, dynamically check if the subpartition view has data
        // available, because this was not known when the channel was created.
        if (next.NextDataType == BufferDataType.None
            && _subpartitionView?.GetAvailabilityAndBacklog(isCreditAvailable: true) is
                { IsAvailable: true } availability)
        {
            next = new BufferAndBacklog(
                next.Buffer, availability.Backlog, BufferDataType.DataBuffer, next.SequenceNumber);
        }
        return next;
    }

    private BufferAndAvailability GetBufferAndAvailability(BufferAndBacklog next, bool isRecovered)
    {
        IBuffer buffer = next.Buffer;
        NumBytesIn.Inc(buffer.ReadableBytes);
        NumBuffersIn.Inc();
        _channelStatePersister.CheckForBarrier(buffer);
        if (!isRecovered)
        {
            // PORT NOTE: CheckpointStarted has already persisted the recovered buffers. Java does it again
            // here, so that a job that restarts from this checkpoint would process their records twice.
            _channelStatePersister.MaybePersist(buffer);
        }
        NetworkActionsLogger.TraceInput(
            "LocalInputChannel#GetNextBuffer",
            buffer,
            InputGate.OwningTaskName,
            ChannelInfo,
            _channelStatePersister,
            next.SequenceNumber);
        return new BufferAndAvailability(
            buffer, next.NextDataType, next.BuffersInBacklog, next.SequenceNumber);
    }

    public void NotifyDataAvailable(IResultSubpartitionView view) => NotifyChannelNonEmpty();

    public override void NotifyPriorityEvent(int prioritySequenceNumber)
    {
        // Set flag so that GetNextBuffer() knows to fetch priority event from the subpartition view
        // before consuming the recovered buffers.
        _hasPendingPriorityEvent = true;
        base.NotifyPriorityEvent(prioritySequenceNumber);
    }

    private IResultSubpartitionView CheckAndWaitForSubpartitionView()
    {
        // synchronizing on the request lock means this blocks until the asynchronous request
        // for the partition view has been completed
        // by then the subpartition view is visible or the channel is released
        using (Synchronized.On(_requestLock))
        {
            CheckNotReleased();
            return _subpartitionView
                ?? throw new InvalidOperationException(
                    "Queried for a buffer before requesting the subpartition.");
        }
    }

    public override void ResumeConsumption()
    {
        IResultSubpartitionView subpartitionView = GetSubpartitionViewOfActiveChannel();

        subpartitionView.ResumeConsumption();

        if (subpartitionView.GetAvailabilityAndBacklog(isCreditAvailable: true).IsAvailable)
        {
            NotifyChannelNonEmpty();
        }
    }

    public override void AcknowledgeAllRecordsProcessed() =>
        GetSubpartitionViewOfActiveChannel().AcknowledgeAllDataProcessed();

    private IResultSubpartitionView GetSubpartitionViewOfActiveChannel()
    {
        CheckNotReleased();
        return _subpartitionView
            ?? throw new InvalidOperationException("The subpartition has not been requested yet.");
    }

    // ------------------------------------------------------------------------
    // Task events
    // ------------------------------------------------------------------------

    internal override void SendTaskEvent(TaskEvent @event)
    {
        CheckError();
        if (_subpartitionView is null)
        {
            throw new InvalidOperationException(
                "Tried to send task event to producer before requesting the subpartition.");
        }

        if (!_taskEventPublisher.Publish(PartitionId, @event))
        {
            throw new IOException(
                $"Error while publishing event {@event} to producer. The producer could not be found.");
        }
    }

    // ------------------------------------------------------------------------
    // Life cycle
    // ------------------------------------------------------------------------

    /// <summary>Releases the partition reader.</summary>
    internal override void ReleaseAllResources()
    {
        if (!_isReleased)
        {
            _isReleased = true;

            _subpartitionView?.ReleaseAllResources();
            _subpartitionView = null;

            // Release any remaining recovered buffers to avoid memory leak.
            using (Synchronized.On(_toBeConsumedBuffers))
            {
                while (_toBeConsumedBuffers.TryDequeue(out BufferAndBacklog? bufferAndBacklog))
                {
                    bufferAndBacklog.Buffer.RecycleBuffer();
                }
            }
        }
    }

    internal override void AnnounceBufferSize(int newBufferSize)
    {
        CheckNotReleased();

        _subpartitionView?.NotifyNewBufferSize(newBufferSize);
    }

    internal override int GetBuffersInUseCount() =>
        _toBeConsumedBuffers.Count + (_subpartitionView?.GetNumberOfQueuedBuffers() ?? 0);

    public override int UnsynchronizedGetNumberOfQueuedBuffers() =>
        _toBeConsumedBuffers.Count + (_subpartitionView?.UnsynchronizedGetNumberOfQueuedBuffers() ?? 0);

    private void CheckNotReleased()
    {
        if (_isReleased)
        {
            throw new InvalidOperationException("Channel released.");
        }
    }

    public override string ToString() => $"LocalInputChannel [{PartitionId}]";
}
