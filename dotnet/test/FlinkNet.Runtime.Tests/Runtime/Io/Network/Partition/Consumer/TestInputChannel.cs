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

using System.Collections.Concurrent;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>A mocked input channel.</summary>
/// <param name="inputGate">The gate of the channel.</param>
/// <param name="channelIndex">The index of the channel within the gate.</param>
/// <param name="reuseLastReturnBuffer">Whether the channel returns the last buffer again and again.</param>
/// <param name="notifyChannelNonEmpty">Whether the channel notifies the gate about new buffers.</param>
public class TestInputChannel(
    SingleInputGate inputGate,
    int channelIndex,
    bool reuseLastReturnBuffer = true,
    bool notifyChannelNonEmpty = false)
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
    private readonly ConcurrentQueue<Func<BufferAndAvailability?>> _buffers = new();

    private readonly List<IBuffer> _allReturnedBuffers = [];

    private Func<BufferAndAvailability?>? _lastProvider;

    private bool _isReleased;

    private int _sequenceNumber;

    /// <summary>The size that was announced last.</summary>
    public int CurrentBufferSize { get; private set; }

    public bool IsBlocked { get; set; }

    public Action? ActionOnResumed { get; set; }

    // what the gate has called
    public bool IsSetUp { get; private set; }

    public int NumRequests { get; private set; }

    public int NumReleases { get; private set; }

    public bool IsAcknowledged { get; private set; }

    public long? LastStoppedCheckpointId { get; private set; }

    public int? ConvertedSequenceNumber { get; private set; }

    public List<TaskEvent> TaskEvents { get; } = [];

    /// <summary>The error of the release, if it has to fail.</summary>
    public Exception? ReleaseError { get; set; }

    internal override bool IsReleased => _isReleased;

    /// <summary>Creates the channels of a gate.</summary>
    internal static TestInputChannel[] CreateInputChannels(
        SingleInputGate inputGate, int numberOfInputChannels)
    {
        TestInputChannel[] mocks =
            [.. Enumerable.Range(0, numberOfInputChannels).Select(i => new TestInputChannel(inputGate, i))];
        inputGate.SetInputChannels(mocks);
        return mocks;
    }

    public TestInputChannel Read(IBuffer buffer, BufferDataType nextType = BufferDataType.DataBuffer)
    {
        AddBufferAndAvailability(new BufferAndAvailability(buffer, nextType, 0, _sequenceNumber++));
        if (notifyChannelNonEmpty)
        {
            NotifyChannelNonEmpty();
        }
        return this;
    }

    internal TestInputChannel ReadBuffer(BufferDataType nextType = BufferDataType.DataBuffer) =>
        Read(BufferBuilderTestUtils.BuildSomeBuffer(1), nextType);

    internal TestInputChannel ReadEndOfData(StopMode mode = StopMode.Drain)
    {
        AddBufferAndAvailability(
            new BufferAndAvailability(
                EventSerializer.ToBuffer(new EndOfData(mode), hasPriority: false),
                BufferDataType.EventBuffer,
                0,
                _sequenceNumber++));
        return this;
    }

    internal TestInputChannel ReadEndOfPartitionEvent()
    {
        AddBufferAndAvailability(() =>
        {
            _isReleased = true;
            return new BufferAndAvailability(
                EventSerializer.ToBuffer(EndOfPartitionEvent.Instance, hasPriority: false),
                BufferDataType.None,
                0,
                _sequenceNumber++);
        });
        return this;
    }

    internal void AddBufferAndAvailability(BufferAndAvailability bufferAndAvailability) =>
        AddBufferAndAvailability(() => bufferAndAvailability);

    internal void AddBufferAndAvailability(Func<BufferAndAvailability?> provider) =>
        _buffers.Enqueue(provider);

    /// <summary>Notifies the gate, as a real channel does.</summary>
    internal new void NotifyChannelNonEmpty() => InputGate.NotifyChannelNonEmpty(this);

    internal override void Setup() => IsSetUp = true;

    internal override void RequestSubpartitions() => NumRequests++;

    public override void CheckpointStopped(long checkpointId) => LastStoppedCheckpointId = checkpointId;

    public override void ConvertToPriorityEvent(int sequenceNumber) =>
        ConvertedSequenceNumber = sequenceNumber;

    protected override int PeekNextBufferSubpartitionIdInternal() => throw new NotSupportedException();

    public override BufferAndAvailability? GetNextBuffer()
    {
        Assert.False(_isReleased);

        if (_buffers.TryDequeue(out Func<BufferAndAvailability?>? provider))
        {
            if (reuseLastReturnBuffer)
            {
                _lastProvider = provider;
            }
            BufferAndAvailability? next = provider();
            if (next is not null)
            {
                _allReturnedBuffers.Add(next.Buffer);
            }
            return next;
        }
        return _lastProvider?.Invoke();
    }

    internal override void SendTaskEvent(TaskEvent @event) => TaskEvents.Add(@event);

    internal override void ReleaseAllResources()
    {
        _isReleased = true;
        NumReleases++;
        if (ReleaseError is not null)
        {
            throw ReleaseError;
        }
    }

    internal override void AnnounceBufferSize(int newBufferSize) => CurrentBufferSize = newBufferSize;

    internal override int GetBuffersInUseCount() => _buffers.Count;

    public override void ResumeConsumption()
    {
        IsBlocked = false;
        ActionOnResumed?.Invoke();
    }

    public override void AcknowledgeAllRecordsProcessed() => IsAcknowledged = true;

    public void AssertReturnedEventsAreRecycled() =>
        Assert.All(
            _allReturnedBuffers.Where(buffer => !buffer.IsBuffer), buffer => Assert.True(buffer.IsRecycled));
}
