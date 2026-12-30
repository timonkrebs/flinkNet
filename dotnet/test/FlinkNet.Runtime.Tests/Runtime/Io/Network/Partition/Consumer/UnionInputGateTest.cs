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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Tests for <see cref="UnionInputGate"/>.</summary>
public class UnionInputGateTest : InputGateTestBase
{
    /// <summary>Tests basic correctness of buffer-or-event interleaving and correct null return value after
    /// receiving all end-of-partition events. For buffer-or-event instances, it is important to verify that
    /// they have been set off to the correct logical index.</summary>
    [Fact]
    public void TestBasicGetNextLogic()
    {
        // Setup
        SingleInputGate ig1 = CreateInputGate(3);
        SingleInputGate ig2 = CreateInputGate(5);

        var union = new UnionInputGate(ig1, ig2);
        Assert.Equal(ig1.NumberOfInputChannels + ig2.NumberOfInputChannels, union.NumberOfInputChannels);

        TestInputChannel[][] inputChannels =
            [TestInputChannel.CreateInputChannels(ig1, 3), TestInputChannel.CreateInputChannels(ig2, 5)];

        inputChannels[0][0].ReadBuffer(); // 0 => 0
        inputChannels[0][0].ReadEndOfData(); // 0 => 0
        inputChannels[0][0].ReadEndOfPartitionEvent(); // 0 => 0
        inputChannels[1][2].ReadBuffer(); // 2 => 5
        inputChannels[1][2].ReadEndOfData(); // 2 => 5
        inputChannels[1][2].ReadEndOfPartitionEvent(); // 2 => 5
        inputChannels[1][0].ReadBuffer(); // 0 => 3
        inputChannels[1][1].ReadBuffer(); // 1 => 4
        inputChannels[0][1].ReadBuffer(); // 1 => 1
        inputChannels[1][3].ReadBuffer(); // 3 => 6
        inputChannels[0][1].ReadEndOfData(); // 1 => 1
        inputChannels[1][3].ReadEndOfData(); // 3 => 6
        inputChannels[0][1].ReadEndOfPartitionEvent(); // 1 => 1
        inputChannels[1][3].ReadEndOfPartitionEvent(); // 3 => 6
        inputChannels[0][2].ReadBuffer(); // 1 => 2
        inputChannels[0][2].ReadEndOfData(); // 1 => 2
        inputChannels[0][2].ReadEndOfPartitionEvent(); // 1 => 2
        inputChannels[1][4].ReadBuffer(); // 4 => 7
        inputChannels[1][4].ReadEndOfData(); // 4 => 7
        inputChannels[1][1].ReadEndOfData(); // 0 => 3
        inputChannels[1][0].ReadEndOfData(); // 0 => 3
        inputChannels[1][4].ReadEndOfPartitionEvent(); // 4 => 7
        inputChannels[1][1].ReadEndOfPartitionEvent(); // 0 => 3
        inputChannels[1][0].ReadEndOfPartitionEvent(); // 0 => 3

        foreach (TestInputChannel channel in inputChannels[0].Concat(inputChannels[1]))
        {
            channel.NotifyChannelNonEmpty();
        }

        VerifyBufferOrEvent(union, true, 0, true); // gate 1, channel 0
        VerifyBufferOrEvent(union, true, 3, true); // gate 2, channel 0
        VerifyBufferOrEvent(union, true, 1, true); // gate 1, channel 1
        VerifyBufferOrEvent(union, true, 4, true); // gate 2, channel 1
        VerifyBufferOrEvent(union, true, 2, true); // gate 1, channel 2
        VerifyBufferOrEvent(union, true, 5, true); // gate 2, channel 1
        VerifyBufferOrEvent(union, false, 0, true); // gate 1, channel 0
        VerifyBufferOrEvent(union, true, 6, true); // gate 2, channel 1
        VerifyBufferOrEvent(union, false, 1, true); // gate 1, channel 1
        VerifyBufferOrEvent(union, true, 7, true); // gate 2, channel 1
        VerifyBufferOrEvent(union, false, 2, true); // gate 1, channel 2
        VerifyBufferOrEvent(union, false, 3, true); // gate 2, channel 0
        VerifyBufferOrEvent(union, false, 0, true); // gate 1, channel 0
        VerifyBufferOrEvent(union, false, 4, true); // gate 1, channel 1
        VerifyBufferOrEvent(union, false, 1, true); // gate 1, channel 1
        Assert.Equal(EndOfDataStatus.NotEndOfData, union.HasReceivedEndOfData());
        VerifyBufferOrEvent(union, false, 5, true); // gate 2, channel 2
        VerifyBufferOrEvent(union, false, 2, true); // gate 1, channel 2
        VerifyBufferOrEvent(union, false, 6, true); // gate 2, channel 3
        VerifyBufferOrEvent(union, false, 7, true); // gate 2, channel 4
        Assert.Equal(EndOfDataStatus.Drained, union.HasReceivedEndOfData());
        Assert.False(union.IsFinished);
        VerifyBufferOrEvent(union, false, 3, true); // gate 2, channel 0
        VerifyBufferOrEvent(union, false, 4, true); // gate 2, channel 1
        VerifyBufferOrEvent(union, false, 5, true); // gate 2, channel 2
        VerifyBufferOrEvent(union, false, 6, true); // gate 2, channel 3
        VerifyBufferOrEvent(union, false, 7, false); // gate 2, channel 4

        // Return null when the input gate has received all end-of-partition events
        Assert.True(union.IsFinished);
        Assert.Null(union.GetNext());
    }

    [Fact]
    public void TestDrainFlagComputation()
    {
        // Setup
        SingleInputGate inputGate1 = CreateInputGate();
        SingleInputGate inputGate2 = CreateInputGate();

        TestInputChannel[] inputChannels1 = TestInputChannel.CreateInputChannels(inputGate1, 2);
        TestInputChannel[] inputChannels2 = TestInputChannel.CreateInputChannels(inputGate2, 2);

        // Test
        inputChannels1[1].ReadEndOfData(StopMode.Drain);
        inputChannels1[0].ReadEndOfData(StopMode.NoDrain);

        inputChannels2[1].ReadEndOfData(StopMode.Drain);
        inputChannels2[0].ReadEndOfData(StopMode.Drain);

        var unionInputGate = new UnionInputGate(inputGate1, inputGate2);

        inputGate1.NotifyChannelNonEmpty(inputChannels1[0]);
        inputGate1.NotifyChannelNonEmpty(inputChannels1[1]);
        inputGate2.NotifyChannelNonEmpty(inputChannels2[0]);
        inputGate2.NotifyChannelNonEmpty(inputChannels2[1]);

        VerifyBufferOrEvent(unionInputGate, false, 0, true);
        VerifyBufferOrEvent(unionInputGate, false, 2, true);
        // we have received EndOfData on a single input only
        Assert.Equal(EndOfDataStatus.NotEndOfData, unionInputGate.HasReceivedEndOfData());

        VerifyBufferOrEvent(unionInputGate, false, 1, true);
        VerifyBufferOrEvent(unionInputGate, false, 3, true);
        // both channels received EndOfData, one channel said we should not drain
        Assert.Equal(EndOfDataStatus.Stopped, unionInputGate.HasReceivedEndOfData());
    }

    [Fact]
    public void TestIsAvailable()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithOneChannel();
        (SingleInputGate inputGate2, _) = CreateGateWithOneChannel();

        CheckIsAvailable(new UnionInputGate(inputGate1, inputGate2), inputGate1, inputChannel1);
    }

    [Fact]
    public void TestAvailability()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, _) = CreateGateWithNotifyingChannel();

        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        inputChannel1.Read(BuildSomeBuffer(1));
        Assert.True(inputGate.GetAvailableFuture().IsCompleted);
        inputChannel1.Read(BuildSomeBuffer(2));
        Assert.True(inputGate.GetAvailableFuture().IsCompleted);
        Assert.Equal(1, inputGate.GetNext()!.Buffer!.Size);
        Assert.True(inputGate.GetAvailableFuture().IsCompleted);
    }

    [Fact]
    public void TestIsAvailableAfterFinished()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithOneChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithOneChannel();

        CheckIsAvailableAfterFinished(
            new UnionInputGate(inputGate1, inputGate2),
            () =>
            {
                inputChannel1.ReadEndOfPartitionEvent();
                inputChannel2.ReadEndOfPartitionEvent();
                inputGate1.NotifyChannelNonEmpty(inputChannel1);
                inputGate2.NotifyChannelNonEmpty(inputChannel2);
            });
    }

    [Fact]
    public void TestGetChannelWithShiftedGateIndexes()
    {
        GateIndex = 2;
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithOneChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithOneChannel();

        var unionInputGate = new UnionInputGate(inputGate1, inputGate2);

        Assert.Same(inputChannel1, unionInputGate.GetChannel(0));
        Assert.Same(inputChannel2, unionInputGate.GetChannel(1));
    }

    [Fact]
    public async Task TestBufferFilteringCompleteFutureAggregation()
    {
        // Create 2 SingleInputGates, each with 1 RecoveredInputChannel
        SingleInputGate ig1 =
            new SingleInputGateBuilder { IsCheckpointingDuringRecoveryEnabled = true }.Build();
        LocalRecoveredInputChannel channel1 = new InputChannelBuilder().BuildLocalRecoveredChannel(ig1);
        ig1.SetInputChannels(channel1);

        SingleInputGate ig2 =
            new SingleInputGateBuilder { GateIndex = 1, IsCheckpointingDuringRecoveryEnabled = true }.Build();
        LocalRecoveredInputChannel channel2 = new InputChannelBuilder().BuildLocalRecoveredChannel(ig2);
        ig2.SetInputChannels(channel2);

        var union = new UnionInputGate(ig1, ig2);

        // Initially, the filtering should not be done
        Task filteringComplete = union.GetBufferFilteringCompleteFuture();
        Assert.False(filteringComplete.IsCompleted);
        Assert.False(union.GetStateConsumedFuture().IsCompleted);

        // Complete buffer filtering on first gate only
        channel1.FinishReadRecoveredState();
        Assert.True(ig1.GetBufferFilteringCompleteFuture().IsCompleted);
        Assert.False(union.GetBufferFilteringCompleteFuture().IsCompleted);

        // Complete buffer filtering on second gate
        channel2.FinishReadRecoveredState();
        Assert.True(ig2.GetBufferFilteringCompleteFuture().IsCompleted);
        Assert.True(union.GetBufferFilteringCompleteFuture().IsCompleted);
        await filteringComplete.OrTimeout();

        // State consumed futures should still NOT be done (state not consumed yet)
        Task stateConsumed = union.GetStateConsumedFuture();
        Assert.False(stateConsumed.IsCompleted);

        // not in Java
        Assert.Null(union.PollNext());
        await stateConsumed.OrTimeout();
    }

    /// <summary>Not in Java: the union passes the end of the state on to its gates.</summary>
    [Fact]
    public void TestFinishReadRecoveredState()
    {
        SingleInputGate[] inputGates =
        [
            .. Enumerable.Range(0, 2).Select(i =>
            {
                SingleInputGate gate = new SingleInputGateBuilder { GateIndex = i }.Build();
                gate.SetInputChannels(new InputChannelBuilder().BuildLocalRecoveredChannel(gate));
                return gate;
            }),
        ];
        var union = new UnionInputGate(inputGates);

        union.FinishReadRecoveredState();

        Assert.True(union.GetBufferFilteringCompleteFuture().IsCompleted);
        Assert.False(union.GetStateConsumedFuture().IsCompleted);
        Assert.Null(union.PollNext());
        Assert.True(union.GetStateConsumedFuture().IsCompleted);
    }

    [Fact]
    public void TestEmptyPull()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, _) = CreateGateWithNotifyingChannel();

        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        inputChannel1.NotifyChannelNonEmpty();
        Assert.True(inputGate.GetAvailableFuture().IsCompleted);
        Assert.Null(inputGate.PollNext());
        Assert.False(inputGate.GetAvailableFuture().IsCompleted);
    }

    /// <summary>Not in Java: a union needs several gates with different indexes.</summary>
    [Fact]
    public void TestInvalidGates()
    {
        SingleInputGate inputGate1 = CreateInputGate(1);
        GateIndex = 0;
        SingleInputGate inputGate2 = CreateInputGate(1);

        Assert.Throws<ArgumentException>(() => new UnionInputGate(inputGate1));
        ArgumentException exception =
            Assert.Throws<ArgumentException>(() => new UnionInputGate(inputGate1, inputGate2));
        Assert.Contains("Given indices: [0, 0]", exception.Message);
    }

    /// <summary>Not in Java: a gate that already has data is read first, and a thread can wait for data of
    /// all gates.</summary>
    [Fact]
    public void TestGetNextWaitsForData()
    {
        (SingleInputGate inputGate1, _) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithNotifyingChannel();
        inputChannel2.Read(BuildSomeBuffer(1), BufferDataType.None);

        var inputGate = new UnionInputGate(inputGate1, inputGate2);
        Assert.Same(IAvailabilityProvider.Available, inputGate.GetAvailableFuture());
        Assert.Equal(1, inputGate.GetNext()!.Size);

        BufferOrEvent? next = null;
        TestThread consumer = TestThread.Start(() => next = inputGate.GetNext());
        consumer.WaitUntilWaiting();
        inputChannel2.Read(BuildSomeBuffer(2), BufferDataType.None);
        consumer.Sync();
        Assert.Equal(2, next!.Size);
        Assert.Equal(inputChannel2.ChannelInfo, next.ChannelInfo);
        Assert.False(next.MoreAvailable);
    }

    /// <summary>Not in Java: an event with priority overtakes the data of all gates.</summary>
    [Fact]
    public void TestPriorityEvents()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithNotifyingChannel();
        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        inputChannel1.Read(BuildSomeBuffer(1), BufferDataType.None);
        Task priorityEventAvailable = inputGate.GetPriorityEventAvailableFuture();
        Assert.False(priorityEventAvailable.IsCompleted);

        for (int sequenceNumber = 0; sequenceNumber < 2; sequenceNumber++)
        {
            AddPriorityEvent(inputChannel2, sequenceNumber, BufferDataType.None);
            inputGate2.NotifyPriorityEvent(inputChannel2, sequenceNumber);

            Assert.True(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
            BufferOrEvent @event = inputGate.GetNext()!;
            Assert.True(@event.HasPriority);
            Assert.True(@event.MoreAvailable);
            Assert.Equal(inputChannel2.ChannelInfo, @event.ChannelInfo);
            Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        }

        Assert.True(priorityEventAvailable.IsCompleted);
        Assert.Equal(1, inputGate.GetNext()!.Size);
        Assert.Null(inputGate.PollNext());
    }

    /// <summary>Not in Java: a gate is only in the queue once, and an event with priority also overtakes the
    /// data of its own gate.</summary>
    [Fact]
    public void TestPriorityEventsOfOneGate()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithNotifyingChannel();
        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        // two events
        AddPriorityEvent(inputChannel2, sequenceNumber: 0, BufferDataType.PrioritizedEventBuffer);
        AddPriorityEvent(inputChannel2, sequenceNumber: 1, BufferDataType.None);
        inputGate2.NotifyPriorityEvent(inputChannel2, 0);
        Assert.True(inputGate.PollNext()!.MoreAvailable);
        Assert.True(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        BufferOrEvent second = inputGate.PollNext()!;
        Assert.True(second.HasPriority);
        Assert.False(second.MoreAvailable);
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);

        // the second gate already has data when the event comes
        inputChannel1.Read(BuildSomeBuffer(1), BufferDataType.None);
        inputChannel2.NotifyChannelNonEmpty();
        AddPriorityEvent(inputChannel2, sequenceNumber: 2, BufferDataType.DataBuffer);
        inputChannel2.Read(BuildSomeBuffer(2), BufferDataType.None);
        inputGate2.NotifyPriorityEvent(inputChannel2, 2);
        Assert.True(inputGate.PollNext()!.HasPriority);
        Assert.Equal(1, inputGate.PollNext()!.Size);
        BufferOrEvent last = inputGate.PollNext()!;
        Assert.Equal(2, last.Size);
        Assert.False(last.MoreAvailable);
    }

    /// <summary>Not in Java: the union ignores the notification if the event was read in the
    /// meantime.</summary>
    [Fact]
    public void TestOutdatedPriorityNotification()
    {
        (SingleInputGate inputGate1, _) = CreateGateWithNotifyingChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithNotifyingChannel();
        // runs before the union is notified
        BufferOrEvent? read = null;
        inputGate2.GetPriorityEventAvailableFuture().ContinueWith(
            _ => read = inputGate2.PollNext(), TaskContinuationOptions.ExecuteSynchronously);
        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        AddPriorityEvent(inputChannel2, sequenceNumber: 0, BufferDataType.None);
        inputGate2.NotifyPriorityEvent(inputChannel2, 0);

        Assert.True(read!.HasPriority);
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        Assert.Null(inputGate.PollNext());
    }

    /// <summary>Not in Java: the methods that the union passes on to its gates.</summary>
    [Fact]
    public void TestDelegations()
    {
        (SingleInputGate inputGate1, TestInputChannel inputChannel1) = CreateGateWithOneChannel();
        (SingleInputGate inputGate2, TestInputChannel inputChannel2) = CreateGateWithOneChannel();
        TestInputChannel[] channels = [inputChannel1, inputChannel2];
        var inputGate = new UnionInputGate(inputGate1, inputGate2);

        inputGate.RequestPartitions();
        Assert.Equal([1, 1], channels.Select(channel => channel.NumRequests));

        var taskEvent = new TestTaskEvent();
        inputGate.SendTaskEvent(taskEvent);
        Assert.All(channels, channel => Assert.Same(taskEvent, Assert.Single(channel.TaskEvents)));

        inputChannel1.IsBlocked = true;
        inputChannel2.IsBlocked = true;
        inputGate.ResumeConsumption(inputChannel2.ChannelInfo);
        Assert.Equal([true, false], channels.Select(channel => channel.IsBlocked));
        inputGate.ResumeGateConsumption();
        Assert.False(inputChannel1.IsBlocked);

        inputGate.AcknowledgeAllRecordsProcessed(inputChannel2.ChannelInfo);
        Assert.Equal([false, true], channels.Select(channel => channel.IsAcknowledged));
    }

    private static void AddPriorityEvent(
        TestInputChannel inputChannel, int sequenceNumber, BufferDataType nextDataType) =>
        inputChannel.AddBufferAndAvailability(
            new BufferAndAvailability(
                EventSerializer.ToBuffer(
                    new CheckpointBarrier(1, 1, CheckpointOptions.ForCheckpointWithDefaultLocation()),
                    hasPriority: true),
                nextDataType,
                buffersInBacklog: 0,
                sequenceNumber));

    private (SingleInputGate Gate, TestInputChannel Channel) CreateGateWithOneChannel()
    {
        SingleInputGate inputGate = CreateInputGate(1);
        return (inputGate, TestInputChannel.CreateInputChannels(inputGate, 1)[0]);
    }

    /// <summary>Creates a gate whose channel returns each buffer once, and notifies the gate about
    /// it.</summary>
    private (SingleInputGate Gate, TestInputChannel Channel) CreateGateWithNotifyingChannel()
    {
        SingleInputGate inputGate = CreateInputGate(1);
        var inputChannel =
            new TestInputChannel(inputGate, 0, reuseLastReturnBuffer: false, notifyChannelNonEmpty: true);
        inputGate.SetInputChannels(inputChannel);
        return (inputGate, inputChannel);
    }
}
