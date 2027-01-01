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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Mock <see cref="InputGate"/> that returns the given buffers and events.</summary>
public sealed class MockInputGate : MockIndexedInputGate
{
    private readonly Queue<BufferOrEvent> _bufferOrEvents;
    private readonly bool[] _closed;
    private readonly bool _finishAfterLastBuffer;
    private readonly SortedSet<int> _blockedChannels = [];

    public MockInputGate(
        int numberOfChannels, IEnumerable<BufferOrEvent> bufferOrEvents, bool finishAfterLastBuffer = true)
        : base(gateIndex: 0, numberOfChannels)
    {
        _bufferOrEvents = new Queue<BufferOrEvent>(bufferOrEvents);
        _closed = new bool[numberOfChannels];
        _finishAfterLastBuffer = finishAfterLastBuffer;

        AvailabilityHelper.ResetAvailable();
    }

    public IEnumerable<int> BlockedChannels => _blockedChannels;

    public override bool IsFinished => _finishAfterLastBuffer && _bufferOrEvents.Count == 0;

    public override void CheckpointStopped(long cancelledCheckpointId)
    {
        // ignore, we do not support the GetChannel method, therefore we can not use the base method
    }

    public override EndOfDataStatus HasReceivedEndOfData() => throw new NotSupportedException();

    public override BufferOrEvent? GetNext()
    {
        _bufferOrEvents.TryDequeue(out BufferOrEvent? next);
        if (!_finishAfterLastBuffer && _bufferOrEvents.Count == 0)
        {
            AvailabilityHelper.ResetUnavailable();
        }

        if (next is null)
        {
            return null;
        }

        int channelIdx = next.ChannelInfo.InputChannelIdx;
        if (_closed[channelIdx])
        {
            throw new InvalidOperationException(
                $"Inconsistent: Channel {channelIdx} has data even though it is already closed.");
        }

        if (next.Event is EndOfPartitionEvent)
        {
            _closed[channelIdx] = true;
        }

        return next;
    }

    public override void ResumeGateConsumption() => _blockedChannels.Clear();

    public override void ResumeConsumption(InputChannelInfo channelInfo) =>
        _blockedChannels.Remove(channelInfo.InputChannelIdx);

    public override void BlockConsumption(InputChannelInfo channelInfo)
    {
        if (!_blockedChannels.Add(channelInfo.InputChannelIdx))
        {
            throw new ArgumentException("Blocking the same channel multiple times");
        }
    }
}
