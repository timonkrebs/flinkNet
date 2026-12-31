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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Streaming.Runtime.Io;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>Tests for <see cref="InputGateWithMetrics"/>. Not in Java.</summary>
public sealed class InputGateWithMetricsTest
{
    /// <summary>Everything reaches the gate.</summary>
    [Fact]
    public void TestCallsAreForwarded()
    {
        var gate = new RecordingInputGate();
        var channel = new InputChannelInfo(3, 1);
        var @event = new TestEvent();
        var writer = new RecordingChannelStateWriter();
        var wrapper = new InputGateWithMetrics(gate, new SimpleCounter());

        wrapper.Setup();
        wrapper.RequestPartitions();
        wrapper.SetChannelStateWriter(writer);
        wrapper.FinishReadRecoveredState();
        wrapper.SendTaskEvent(@event);
        wrapper.ResumeGateConsumption();
        wrapper.ResumeConsumption(channel);
        wrapper.AcknowledgeAllRecordsProcessed(channel);
        wrapper.TriggerDebloating();
        wrapper.Dispose();
        wrapper.IsCheckpointingDuringRecoveryEnabled = true;

        Assert.Equal(
            [
                ("Setup", null), ("RequestPartitions", null), ("SetChannelStateWriter", writer),
                ("FinishReadRecoveredState", null), ("SendTaskEvent", @event),
                ("ResumeGateConsumption", null), ("ResumeConsumption", channel),
                ("AcknowledgeAllRecordsProcessed", channel), ("TriggerDebloating", null), ("Dispose", null),
            ],
            gate.Calls);
        Assert.True(gate.IsCheckpointingDuringRecoveryEnabled);
        Assert.True(wrapper.IsCheckpointingDuringRecoveryEnabled);
    }

    [Fact]
    public void TestPropertiesAreForwarded()
    {
        var gate = new RecordingInputGate();
        var wrapper = new InputGateWithMetrics(gate, new SimpleCounter());

        Assert.Equal((3, 2), (wrapper.GateIndex, wrapper.NumberOfInputChannels));
        Assert.Equal(ResultPartitionType.Pipelined, wrapper.ConsumedPartitionType);
        Assert.False(wrapper.IsFinished);
        Assert.Equal(EndOfDataStatus.Drained, wrapper.HasReceivedEndOfData());
        Assert.Same(gate.UnfinishedChannels, wrapper.GetUnfinishedChannels());
        Assert.Same(gate.Available, wrapper.GetAvailableFuture());
        Assert.Same(gate.PriorityEventAvailable, wrapper.GetPriorityEventAvailableFuture());
        Assert.Same(gate.StateConsumed, wrapper.GetStateConsumedFuture());
        Assert.Same(gate.BufferFilteringComplete, wrapper.GetBufferFilteringCompleteFuture());
    }

    [Fact]
    public void TestBytesAreCounted()
    {
        var channel = new InputChannelInfo(3, 1);
        var gate = new RecordingInputGate();
        gate.Elements.Enqueue(new BufferOrEvent(new TestEvent(), false, channel, true, 100, false));
        gate.Elements.Enqueue(new BufferOrEvent(new TestEvent(), false, channel, true, 20, false));
        gate.Elements.Enqueue(null);
        var counter = new SimpleCounter();
        var wrapper = new InputGateWithMetrics(gate, counter);

        Assert.Equal(100, wrapper.GetNext()!.Size);
        Assert.Equal(20, wrapper.PollNext()!.Size);
        Assert.Null(wrapper.PollNext());

        Assert.Equal(120, counter.Count);
    }

    private sealed class TestEvent : TaskEvent
    {
        public override void Write(FlinkNet.Core.Memory.IDataOutputView output)
        {
        }

        public override void Read(FlinkNet.Core.Memory.IDataInputView input)
        {
        }
    }

    /// <summary>Records what is called.</summary>
    private sealed class RecordingInputGate() : MockIndexedInputGate(gateIndex: 3, numberOfInputChannels: 2)
    {
        public List<(string Method, object? Argument)> Calls { get; } = [];

        public Queue<BufferOrEvent?> Elements { get; } = new();

        public IReadOnlyList<InputChannelInfo> UnfinishedChannels { get; } = [new InputChannelInfo(3, 0)];

        public Task Available { get; } = new TaskCompletionSource().Task;

        public Task PriorityEventAvailable { get; } = new TaskCompletionSource().Task;

        public Task StateConsumed { get; } = new TaskCompletionSource().Task;

        public Task BufferFilteringComplete { get; } = new TaskCompletionSource().Task;

        public override IReadOnlyList<InputChannelInfo> GetUnfinishedChannels() => UnfinishedChannels;

        public override EndOfDataStatus HasReceivedEndOfData() => EndOfDataStatus.Drained;

        public override Task GetAvailableFuture() => Available;

        public override Task GetPriorityEventAvailableFuture() => PriorityEventAvailable;

        public override Task GetStateConsumedFuture() => StateConsumed;

        public override Task GetBufferFilteringCompleteFuture() => BufferFilteringComplete;

        public override BufferOrEvent? GetNext() => Elements.Dequeue();

        public override void Setup() => Calls.Add(("Setup", null));

        public override void RequestPartitions() => Calls.Add(("RequestPartitions", null));

        public override void SetChannelStateWriter(IChannelStateWriter channelStateWriter) =>
            Calls.Add(("SetChannelStateWriter", channelStateWriter));

        public override void FinishReadRecoveredState() => Calls.Add(("FinishReadRecoveredState", null));

        public override void SendTaskEvent(TaskEvent @event) => Calls.Add(("SendTaskEvent", @event));

        public override void ResumeGateConsumption() => Calls.Add(("ResumeGateConsumption", null));

        public override void ResumeConsumption(InputChannelInfo channelInfo) =>
            Calls.Add(("ResumeConsumption", channelInfo));

        public override void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo) =>
            Calls.Add(("AcknowledgeAllRecordsProcessed", channelInfo));

        public override void TriggerDebloating() => Calls.Add(("TriggerDebloating", null));

        public override void Dispose() => Calls.Add(("Dispose", null));
    }
}
