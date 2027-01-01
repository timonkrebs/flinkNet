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
public class StreamTestSingleInputGate
{
    private const int BufferSize = 1024;

    private readonly TestInputChannel[] _inputChannels;
    private readonly ConcurrentQueue<object>[] _inputQueues;
    private readonly TypeSerializer<StreamElement> _serializer;

    /// <param name="serializer">Serializes the elements that are sent.</param>
    /// <param name="inputGate">The gate, whose channels are set here.</param>
    public StreamTestSingleInputGate(TypeSerializer<StreamElement> serializer, SingleInputGate inputGate)
    {
        _serializer = serializer;
        InputGate = inputGate;
        _inputChannels = TestInputChannel.CreateInputChannels(inputGate, inputGate.NumberOfInputChannels);
        _inputQueues = [.. _inputChannels.Select(_ => new ConcurrentQueue<object>())];
        for (int i = 0; i < _inputChannels.Length; i++)
        {
            int channel = i;
            _inputChannels[i].AddBufferAndAvailability(() => GetNext(channel));
            _inputChannels[i].ActionOnResumed = () => Notify(channel);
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

    /// <summary>Returns true iff all input queues are empty, or wait for the barriers of other
    /// channels.</summary>
    public bool HasNothingToRead() => Enumerable.Range(0, _inputChannels.Length).All(HasNothingToRead);

    private bool HasNothingToRead(int channel) =>
        _inputChannels[channel].IsBlocked || _inputQueues[channel].IsEmpty;

    private void Send(object input, int channel)
    {
        _inputQueues[channel].Enqueue(input);
        Notify(channel);
    }

    private void Notify(int channel)
    {
        if (!HasNothingToRead(channel))
        {
            _inputChannels[channel].NotifyChannelNonEmpty();
        }
    }

    private BufferAndAvailability? GetNext(int channel)
    {
        if (_inputChannels[channel].IsBlocked || !_inputQueues[channel].TryDequeue(out object? next))
        {
            return null;
        }

        IBuffer buffer = next switch
        {
            IBuffer data => data,
            AbstractEvent @event => EventSerializer.ToBuffer(@event, hasPriority: false),
            _ => Serialize((StreamElement)next),
        };

        // A task sends nothing after a barrier until this one has got the barriers of all channels. Java's
        // class does not consider this.
        _inputChannels[channel].IsBlocked = buffer.DataType.IsBlockingUpstream();
        return new BufferAndAvailability(
            buffer, HasNothingToRead(channel) ? BufferDataType.None : BufferDataType.DataBuffer, 0, 0);
    }

    private IBuffer Serialize(StreamElement element)
    {
        var serializationDelegate = new SerializationDelegate<StreamElement>(_serializer)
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

/// <summary>A <see cref="StreamTestSingleInputGate"/> for the records of one type.</summary>
/// <param name="numInputChannels">The number of channels of the gate.</param>
/// <param name="serializer">Serializes the records.</param>
/// <param name="gateIndex">The index of the gate.</param>
/// <typeparam name="T">The type of the records.</typeparam>
public sealed class StreamTestSingleInputGate<T>(
    int numInputChannels, TypeSerializer<T> serializer, int gateIndex = 0)
    : StreamTestSingleInputGate(
        new StreamElementSerializer<T>(serializer),
        new SingleInputGateBuilder { NumberOfChannels = numInputChannels, GateIndex = gateIndex }.Build());
