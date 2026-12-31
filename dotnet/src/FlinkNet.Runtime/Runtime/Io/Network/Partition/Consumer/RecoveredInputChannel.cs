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

using FlinkNet.Core.Memory;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Logger;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>An input channel reads recovered state from previous unaligned checkpoint snapshots.</summary>
public abstract class RecoveredInputChannel : InputChannel, IChannelStateHolder
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RecoveredInputChannel));

    /// <summary>The size of buffers that don't come from a pool, which is the default page size of Flink's
    /// memory manager.</summary>
    private const int UnpooledBufferSize = 32 * 1024;

    private readonly Queue<IBuffer> _receivedBuffers = new();

    private readonly TaskCompletionSource _stateConsumedFuture =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource _bufferFilteringCompleteFuture =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Changed with the lock on <see cref="_receivedBuffers"/>.</summary>
    private volatile bool _isReleased;

    /// <summary>The buffer number of recovered buffers. Starts at the minimum to have no collisions with
    /// actual buffer numbers.</summary>
    private int _sequenceNumber = int.MinValue;

    private bool _exclusiveBuffersAssigned;

    private long _lastStoppedCheckpointId = -1;

    private IChannelStateWriter? _channelStateWriter;

    protected RecoveredInputChannel(
        SingleInputGate inputGate,
        int channelIndex,
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet consumedSubpartitionIndexSet,
        int initialBackoff,
        int maxBackoff,
        ICounter numBytesIn,
        ICounter numBuffersIn,
        int networkBuffersPerChannel)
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
        BufferManager = new BufferManager(inputGate.MemorySegmentProvider, this, numRequiredBuffers: 0);
        NetworkBuffersPerChannel = networkBuffersPerChannel;
    }

    protected BufferManager BufferManager { get; }

    protected int NetworkBuffersPerChannel { get; }

    protected IChannelStateWriter ChannelStateWriter =>
        _channelStateWriter ?? throw new InvalidOperationException(
            "The writer of the channel state is not set.");

    /// <summary>Completes when the recovered buffers have been filtered for this channel, at the point when
    /// <see cref="FinishReadRecoveredState"/> is called. This completes before
    /// <see cref="StateConsumedFuture"/>, enabling earlier RUNNING state transition when unaligned checkpoint
    /// during recovery is enabled.</summary>
    internal Task BufferFilteringCompleteFuture => _bufferFilteringCompleteFuture.Task;

    internal Task StateConsumedFuture => _stateConsumedFuture.Task;

    internal override bool IsReleased => _isReleased;

    public void SetChannelStateWriter(IChannelStateWriter channelStateWriter)
    {
        ArgumentNullException.ThrowIfNull(channelStateWriter);
        if (_channelStateWriter is not null)
        {
            throw new InvalidOperationException("Already initialized");
        }
        _channelStateWriter = channelStateWriter;
    }

    public InputChannel ToInputChannel()
    {
        if (!BufferFilteringCompleteFuture.IsCompleted)
        {
            throw new InvalidOperationException("buffer filtering is not complete");
        }
        if (!InputGate.IsCheckpointingDuringRecoveryEnabled && !StateConsumedFuture.IsCompleted)
        {
            throw new InvalidOperationException("recovered state is not fully consumed");
        }

        // Extract remaining buffers before conversion.
        // These buffers have been filtered but not yet consumed by the Task.
        IBuffer[] remainingBuffers;
        using (Synchronized.On(_receivedBuffers))
        {
            remainingBuffers = [.. _receivedBuffers];
            _receivedBuffers.Clear();
        }

        InputChannel inputChannel = ToInputChannelInternal(remainingBuffers);
        inputChannel.CheckpointStopped(_lastStoppedCheckpointId);
        return inputChannel;
    }

    public override void CheckpointStopped(long checkpointId) => _lastStoppedCheckpointId = checkpointId;

    /// <summary>Creates the physical <see cref="InputChannel"/> from this recovered channel.</summary>
    /// <param name="remainingBuffers">buffers that have been filtered but not yet consumed by the Task. These
    /// buffers will be migrated to the new physical channel.</param>
    protected abstract InputChannel ToInputChannelInternal(IReadOnlyList<IBuffer> remainingBuffers);

    public void OnRecoveredStateBuffer(IBuffer buffer)
    {
        NetworkActionsLogger.TraceRecover(
            "InputChannelRecoveredStateHandler#Recover", buffer, InputGate.OwningTaskName, ChannelInfo);

        bool isReleased;
        bool wasEmpty = false;
        using (Synchronized.On(_receivedBuffers))
        {
            // Similar to NotifyBufferAvailable(), make sure that we never add a buffer
            // after ReleaseAllResources() released all buffers.
            isReleased = _isReleased;
            if (!isReleased)
            {
                wasEmpty = _receivedBuffers.Count == 0;
                _receivedBuffers.Enqueue(buffer);
            }
        }

        if (isReleased)
        {
            buffer.RecycleBuffer();
        }
        else if (wasEmpty)
        {
            NotifyChannelNonEmpty();
        }
    }

    public void FinishReadRecoveredState()
    {
        // Adding the event and completing the future must be atomic. Without this, either ordering has a
        // race:
        // - event first: the task thread consumes EndOfInputChannelStateEvent, which completes
        // StateConsumedFuture.   When checkpointing during recovery is disabled, this triggers
        // RequestPartitions -> ToInputChannel(),   which fails because BufferFilteringCompleteFuture is not
        // yet done.
        // - future first: ToInputChannel() extracts buffers before the event is added, losing the
        //   EndOfInputChannelStateEvent.
        // Both ToInputChannel() and GetNextRecoveredStateBuffer() take the same lock, so holding it here
        // guarantees that BufferFilteringCompleteFuture is always done before StateConsumedFuture.
        using (Synchronized.On(_receivedBuffers))
        {
            OnRecoveredStateBuffer(
                EventSerializer.ToBuffer(EndOfInputChannelStateEvent.Instance, hasPriority: false));
            FutureUtils.Complete(_bufferFilteringCompleteFuture);
        }
        BufferManager.ReleaseFloatingBuffers();
        Log.LogDebug(
            "{TaskName}/{ChannelInfo} finished recovering input.", InputGate.OwningTaskName, ChannelInfo);
    }

    private BufferAndAvailability? GetNextRecoveredStateBuffer()
    {
        IBuffer? next;
        BufferDataType nextDataType;
        using (Synchronized.On(_receivedBuffers))
        {
            if (_isReleased)
            {
                throw new InvalidOperationException("Trying to read from released RecoveredInputChannel");
            }
            _receivedBuffers.TryDequeue(out next);
            nextDataType = _receivedBuffers.TryPeek(out IBuffer? following)
                ? following.DataType
                : BufferDataType.None;
        }

        if (next is null)
        {
            return null;
        }
        if (IsEndOfInputChannelStateEvent(next))
        {
            next.RecycleBuffer();
            FutureUtils.Complete(_stateConsumedFuture);
            return null;
        }
        return new BufferAndAvailability(next, nextDataType, buffersInBacklog: 0, _sequenceNumber++);
    }

    private static bool IsEndOfInputChannelStateEvent(IBuffer buffer)
    {
        if (buffer.IsBuffer)
        {
            return false;
        }

        AbstractEvent @event = EventSerializer.FromBuffer(buffer);
        buffer.ReaderIndex = 0;
        return @event is EndOfInputChannelStateEvent;
    }

    protected override int PeekNextBufferSubpartitionIdInternal() => throw new NotSupportedException();

    public override BufferAndAvailability? GetNextBuffer()
    {
        CheckError();
        return GetNextRecoveredStateBuffer();
    }

    internal override int GetBuffersInUseCount() => GetNumberOfQueuedBuffers();

    public override void ResumeConsumption() =>
        throw new NotSupportedException("RecoveredInputChannel should never be blocked.");

    // We should not receive the EndOfUserRecordsEvent since it would
    // turn into real channel before requesting partition. Besides,
    // the event would not be persist in the unaligned checkpoint
    // case, thus this also cannot happen during restoring state.
    public override void AcknowledgeAllRecordsProcessed() =>
        throw new NotSupportedException(
            "RecoveredInputChannel should not need acknowledge all records processed.");

    internal sealed override void RequestSubpartitions() =>
        throw new NotSupportedException("RecoveredInputChannel should never request partition.");

    internal override void SendTaskEvent(TaskEvent @event) =>
        throw new NotSupportedException("RecoveredInputChannel should never send any task events.");

    internal override void ReleaseAllResources()
    {
        IBuffer[] releasedBuffers;
        using (Synchronized.On(_receivedBuffers))
        {
            if (_isReleased)
            {
                return;
            }
            _isReleased = true;
            releasedBuffers = [.. _receivedBuffers];
            _receivedBuffers.Clear();
        }

        BufferManager.ReleaseAllBuffers(releasedBuffers);
    }

    protected internal int GetNumberOfQueuedBuffers()
    {
        using (Synchronized.On(_receivedBuffers))
        {
            return _receivedBuffers.Count;
        }
    }

    public IBuffer RequestBufferBlocking()
    {
        // not in setup to avoid assigning buffers unnecessarily if there is no state
        if (!_exclusiveBuffersAssigned)
        {
            BufferManager.RequestExclusiveBuffers(NetworkBuffersPerChannel);
            _exclusiveBuffersAssigned = true;
        }

        if (!InputGate.IsCheckpointingDuringRecoveryEnabled)
        {
            return BufferManager.RequestBufferBlocking();
        }

        // Use heap buffer fallback to avoid deadlock during filtering recovery: the filtering
        // thread first requests buffers to read state (pre-filter), then requests more buffers
        // to write filtered output (post-filter). If pre-filter buffers exhaust the pool,
        // post-filter allocation blocks, stalling the thread so pre-filter buffers can never
        // be consumed and released — the thread deadlocks itself. Heap buffers bypass the pool
        // so post-filter writes always proceed.
        return BufferManager.RequestBuffer()
            ?? new NetworkBuffer(
                MemorySegmentFactory.AllocateUnpooledSegment(UnpooledBufferSize),
                FreeingBufferRecycler.Instance);
    }

    public override void CheckpointStarted(CheckpointBarrier barrier) =>
        throw new CheckpointException(CheckpointFailureReason.CheckpointDeclinedTaskNotReady);

    internal override void AnnounceBufferSize(int newBufferSize)
    {
        // Not supported.
    }
}
