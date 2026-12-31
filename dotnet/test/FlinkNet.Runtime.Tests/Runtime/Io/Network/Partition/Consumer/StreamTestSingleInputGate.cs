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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// Test <see cref="SingleInputGate"/> that allows setting multiple channels. Use
/// <see cref="SendElement"/> to offer an element on a specific channel. Use <see cref="SendEvent"/> to offer
/// an event on the specified channel. Use <see cref="EndInput"/> to notify all channels of input end.
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
public sealed class StreamTestSingleInputGate<T>
{
    private const int BufferSize = 1024;

    private readonly TestInputChannel[] _inputChannels;
    private readonly ConcurrentQueue<object>[] _inputQueues;
    private readonly TypeSerializer<T> _serializer;

    public StreamTestSingleInputGate(
        int numInputChannels, TypeSerializer<T> serializer, int gateIndex = 0)
    {
        _serializer = serializer;
        InputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = numInputChannels,
            GateIndex = gateIndex,
        }.Build();
        _inputChannels = TestInputChannel.CreateInputChannels(InputGate, numInputChannels);
        _inputQueues = [.. _inputChannels.Select(_ => new ConcurrentQueue<object>())];
        for (int i = 0; i < numInputChannels; i++)
        {
            ConcurrentQueue<object> queue = _inputQueues[i];
            _inputChannels[i].AddBufferAndAvailability(() => GetNext(queue));
        }
    }

    public SingleInputGate InputGate { get; }

    public void SendElement(StreamElement element, int channel) => Send(element, channel);

    public void SendEvent(AbstractEvent @event, int channel) => Send(@event, channel);

    public void SendBuffer(IBuffer buffer, int channel) => Send(buffer, channel);

    public void EndInput(bool emitEndOfData = true)
    {
        for (int i = 0; i < _inputChannels.Length; i++)
        {
            if (emitEndOfData)
            {
                Send(new EndOfData(StopMode.Drain), i);
            }

            Send(EndOfPartitionEvent.Instance, i);
        }
    }

    /// <summary>Returns true iff all input queues are empty.</summary>
    public bool AllQueuesEmpty() => _inputQueues.All(queue => queue.IsEmpty);

    private void Send(object input, int channel)
    {
        _inputQueues[channel].Enqueue(input);
        _inputChannels[channel].NotifyChannelNonEmpty();
    }

    private BufferAndAvailability? GetNext(ConcurrentQueue<object> queue)
    {
        if (!queue.TryDequeue(out object? next))
        {
            return null;
        }

        IBuffer buffer = next switch
        {
            IBuffer data => data,
            AbstractEvent @event => EventSerializer.ToBuffer(@event, hasPriority: false),
            _ => Serialize((StreamElement)next),
        };
        return new BufferAndAvailability(
            buffer, queue.IsEmpty ? BufferDataType.None : BufferDataType.DataBuffer, 0, 0);
    }

    private IBuffer Serialize(StreamElement element)
    {
        var serializationDelegate =
            new SerializationDelegate<StreamElement>(new StreamElementSerializer<T>(_serializer))
            {
                Instance = element,
            };
        using BufferBuilder bufferBuilder = BufferBuilderTestUtils.CreateBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferBuilder.AppendAndCommit(
            RecordWriter.SerializeRecord(new DataOutputSerializer(128), serializationDelegate));
        bufferBuilder.Finish();
        return BufferBuilderTestUtils.BuildSingleBuffer(bufferConsumer);
    }
}
