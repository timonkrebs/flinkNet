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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// An input channel that gets its buffers from the test in the same way as Java's <c>RemoteInputChannel</c>
/// gets them from the network: it announces a barrier that may overtake data later, and gives the overtaken
/// buffers to the checkpoint.
///
/// <para>The port has no connections between machines yet.</para>
/// </summary>
/// <param name="inputGate">The gate of the channel.</param>
/// <param name="channelIndex">The index of the channel within the gate.</param>
/// <param name="stateWriter">What gets the overtaken buffers.</param>
public sealed class RemoteTestInputChannel(
    SingleInputGate inputGate, int channelIndex, IChannelStateWriter? stateWriter = null)
    : InputChannel(
        inputGate,
        channelIndex,
        new ResultPartitionID(),
        new ResultSubpartitionIndexSet(0),
        initialBackoff: 0,
        maxBackoff: 0,
        new SimpleCounter(),
        new SimpleCounter())
{
    private const int None = -1;

    private readonly PrioritizedDeque<SequenceBuffer> _receivedBuffers = new();
    private readonly ChannelStatePersister _channelStatePersister = new(
        stateWriter ?? IChannelStateWriter.NoOp, new InputChannelInfo(inputGate.GateIndex, channelIndex));

    private int _expectedSequenceNumber;
    private int _lastBarrierSequenceNumber = None;
    private long _lastBarrierId = None;
    private bool _isReleased;

    /// <summary>How often the sender was told to go on after a checkpoint.</summary>
    public int NumResumptions { get; private set; }

    public bool IsAcknowledged { get; private set; }

    internal override bool IsReleased => _isReleased;

    /// <summary>Handles a buffer that the sender has sent.</summary>
    public void OnBuffer(IBuffer buffer)
    {
        int sequenceNumber;
        bool wasEmpty;
        bool firstPriorityEvent = false;
        lock (_receivedBuffers)
        {
            if (_isReleased)
            {
                buffer.RecycleBuffer();
                return;
            }

            sequenceNumber = _expectedSequenceNumber++;
            wasEmpty = _receivedBuffers.IsEmpty;

            var sequenceBuffer = new SequenceBuffer(buffer, sequenceNumber);
            if (buffer.DataType.HasPriority())
            {
                firstPriorityEvent = AddPriorityBuffer(sequenceBuffer);
            }
            else
            {
                _receivedBuffers.Add(sequenceBuffer);
                if (buffer.DataType.RequiresAnnouncement())
                {
                    firstPriorityEvent = AddPriorityBuffer(Announce(sequenceBuffer));
                }
            }

            if (_channelStatePersister.CheckForBarrier(buffer) is { } barrierId && barrierId > _lastBarrierId)
            {
                _lastBarrierId = barrierId;
                _lastBarrierSequenceNumber = sequenceNumber;
            }

            _channelStatePersister.MaybePersist(buffer);
        }

        if (firstPriorityEvent)
        {
            NotifyPriorityEvent(sequenceNumber);
        }

        if (wasEmpty)
        {
            NotifyChannelNonEmpty();
        }
    }

    public override BufferAndAvailability? GetNextBuffer()
    {
        lock (_receivedBuffers)
        {
            if (_receivedBuffers.Poll() is not { } next)
            {
                return _isReleased
                    ? throw new CancelTaskException("Queried for a buffer after channel has been released.")
                    : null;
            }

            BufferDataType nextDataType = _receivedBuffers.Peek()?.Buffer.DataType ?? BufferDataType.None;
            return new BufferAndAvailability(next.Buffer, nextDataType, 0, next.SequenceNumber);
        }
    }

    public override void CheckpointStarted(CheckpointBarrier barrier)
    {
        lock (_receivedBuffers)
        {
            if (barrier.Id < _lastBarrierId)
            {
                throw new CheckpointException(
                    $"Sequence number for checkpoint {barrier.Id} is not known (it was likely been "
                        + $"overwritten by a newer checkpoint {_lastBarrierId})",
                    CheckpointFailureReason.CheckpointSubsumed);
            }

            if (barrier.Id > _lastBarrierId)
            {
                ResetLastBarrier();
            }

            _channelStatePersister.StartPersisting(barrier.Id, GetInflightBuffers());
        }
    }

    public override void CheckpointStopped(long checkpointId)
    {
        lock (_receivedBuffers)
        {
            _channelStatePersister.StopPersisting(checkpointId);
            if (_lastBarrierId == checkpointId)
            {
                ResetLastBarrier();
            }
        }
    }

    public override void ConvertToPriorityEvent(int sequenceNumber)
    {
        bool firstPriorityEvent;
        lock (_receivedBuffers)
        {
            Assert.True(_channelStatePersister.HasBarrierReceived);
            int numPriorityElementsBeforeRemoval = _receivedBuffers.NumPriorityElements;
            SequenceBuffer toPrioritize =
                _receivedBuffers.GetAndRemove(buffer => buffer.SequenceNumber == sequenceNumber);
            Assert.Equal(sequenceNumber, _lastBarrierSequenceNumber);
            Assert.False(toPrioritize.Buffer.IsBuffer);
            Assert.Equal(numPriorityElementsBeforeRemoval, _receivedBuffers.NumPriorityElements);

            // set the priority flag (checked on poll)
            // don't convert the barrier itself (barrier controller might not have been switched yet)
            AbstractEvent @event = EventSerializer.FromBuffer(toPrioritize.Buffer);
            firstPriorityEvent = AddPriorityBuffer(
                new SequenceBuffer(EventSerializer.ToBuffer(@event, hasPriority: true), sequenceNumber));
        }

        if (firstPriorityEvent)
        {
            // The gate may have seen the number of the barrier already, with its announcement.
            NotifyPriorityEvent(_expectedSequenceNumber);
        }
    }

    public override void ResumeConsumption() => NumResumptions++;

    public override void AcknowledgeAllRecordsProcessed() => IsAcknowledged = true;

    protected override int PeekNextBufferSubpartitionIdInternal() => 0;

    internal override void RequestSubpartitions()
    {
    }

    internal override void SendTaskEvent(TaskEvent @event) => throw new NotSupportedException();

    internal override void ReleaseAllResources()
    {
        lock (_receivedBuffers)
        {
            _isReleased = true;
            _receivedBuffers.Clear();
        }
    }

    internal override void AnnounceBufferSize(int newBufferSize)
    {
    }

    internal override int GetBuffersInUseCount() => _receivedBuffers.Count;

    /// <returns>whether it is the first priority buffer</returns>
    private bool AddPriorityBuffer(SequenceBuffer sequenceBuffer)
    {
        _receivedBuffers.AddPriorityElement(sequenceBuffer);
        return _receivedBuffers.NumPriorityElements == 1;
    }

    private static SequenceBuffer Announce(SequenceBuffer sequenceBuffer)
    {
        var barrier = Assert.IsType<CheckpointBarrier>(EventSerializer.FromBuffer(sequenceBuffer.Buffer));
        sequenceBuffer.Buffer.ReaderIndex = 0;
        return new SequenceBuffer(
            EventSerializer.ToBuffer(
                new EventAnnouncement(barrier, sequenceBuffer.SequenceNumber), hasPriority: true),
            sequenceBuffer.SequenceNumber);
    }

    /// <summary>Returns the buffers that the last barrier has overtaken, or all buffers if there is none. The
    /// caller has the lock.</summary>
    private List<IBuffer> GetInflightBuffers() =>
        [.. _receivedBuffers
            .Skip(_receivedBuffers.NumPriorityElements)
            .Where(buffer => buffer.Buffer.IsBuffer)
            .TakeWhile(buffer => _lastBarrierSequenceNumber == None
                || buffer.SequenceNumber < _lastBarrierSequenceNumber)
            .Select(buffer => buffer.Buffer.RetainBuffer())];

    private void ResetLastBarrier()
    {
        _lastBarrierId = None;
        _lastBarrierSequenceNumber = None;
    }

    private sealed record SequenceBuffer(IBuffer Buffer, int SequenceNumber);
}
