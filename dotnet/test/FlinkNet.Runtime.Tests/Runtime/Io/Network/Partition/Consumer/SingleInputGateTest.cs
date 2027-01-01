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

using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Tests.Runtime.Deployment;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;
using static FlinkNet.Tests.Runtime.Io.Network.Partition.InputChannelTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;


/// <summary>Tests for <see cref="SingleInputGate"/>.</summary>
public class SingleInputGateTest : InputGateTestBase
{
    [Fact]
    public void TestCheckpointsDeclinedUnlessStateConsumed()
    {
        using SingleInputGate gate = CreateGateWithRecoveredChannels(new NetworkBufferPool(16, 1024));
        Assert.False(gate.GetStateConsumedFuture().IsCompleted);

        var barrier = new CheckpointBarrier(
            1L,
            1L,
            CheckpointOptions.AlignedNoTimeout(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));
        Assert.Throws<CheckpointException>(() => gate.CheckpointStarted(barrier));
    }

    [Fact]
    public void TestBufferFilteringCompleteFutureAggregation()
    {
        using SingleInputGate inputGate = CreateGateWithRecoveredChannels(new NetworkBufferPool(16, 1024));

        // Enable unaligned during recovery for this test so that the future of the filtering is completed by
        // FinishReadRecoveredState()
        inputGate.IsCheckpointingDuringRecoveryEnabled = true;
        inputGate.Setup();

        // Initially, the aggregated future should not be completed
        Assert.False(inputGate.GetBufferFilteringCompleteFuture().IsCompleted);

        inputGate.FinishReadRecoveredState();
        Assert.True(inputGate.GetBufferFilteringCompleteFuture().IsCompleted);

        // The state should not be consumed until data is consumed
        Assert.False(inputGate.GetStateConsumedFuture().IsCompleted);

        // Consuming the EndOfInputChannelStateEvent should complete the future
        Assert.Null(inputGate.PollNext());
        Assert.True(inputGate.GetStateConsumedFuture().IsCompleted);
    }

    /// <summary>Tests that <see cref="InputGate.Setup"/> creates the buffer pool, but does not request
    /// partitions.</summary>
    [Fact]
    public void TestSetupLogic()
    {
        var networkBufferPool = new NetworkBufferPool(16, 1024);
        SingleInputGate inputGate = CreateGateWithRecoveredChannels(networkBufferPool);

        // before setup
        Assert.Throws<InvalidOperationException>(() => inputGate.BufferPool);
        Assert.All(inputGate.InputChannels, channel => Assert.IsType<LocalRecoveredInputChannel>(channel));
        Assert.Equal(16, networkBufferPool.NumberOfAvailableMemorySegments);

        inputGate.Setup();

        // after setup, there is one floating buffer. The channels don't take buffers yet.
        Assert.Equal(1, inputGate.BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(15, networkBufferPool.NumberOfAvailableMemorySegments);

        inputGate.FinishReadRecoveredState();
        Consume(inputGate);
        inputGate.ConvertRecoveredInputChannels();
        Assert.All(inputGate.InputChannels, channel => Assert.IsType<LocalInputChannel>(channel));
        Assert.Equal(1, inputGate.BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(15, networkBufferPool.NumberOfAvailableMemorySegments);

        // not in Java
        Assert.Throws<InvalidOperationException>(inputGate.Setup);
        Assert.Throws<InvalidOperationException>(() => inputGate.SetBufferPool(new NoOpBufferPool()));

        IBufferPool bufferPool = inputGate.BufferPool;
        Assert.False(bufferPool.IsDestroyed);
        inputGate.Dispose();
        Assert.True(bufferPool.IsDestroyed);
        Assert.Equal(16, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    [Fact]
    public void TestPartitionRequestLogic()
    {
        using SingleInputGate gate = CreateGateWithRecoveredChannels(new NetworkBufferPool(16, 1024));

        gate.FinishReadRecoveredState();
        Consume(gate);
        gate.RequestPartitions();
        // check channel error during above partition request
        Assert.Null(gate.PollNext());

        Assert.All(
            gate.InputChannels,
            channel => Assert.NotNull(Assert.IsType<LocalInputChannel>(channel).SubpartitionView));

        // not in Java: nothing happens the second time
        gate.RequestPartitions();
        Assert.Null(gate.PollNext());
    }

    /// <summary>Not in Java: a gate needs all of its channels before the partitions are requested.</summary>
    [Fact]
    public void TestRequestPartitionsWithoutChannels()
    {
        using SingleInputGate gate = CreateInputGate(2);

        Assert.Throws<ArgumentException>(() => gate.SetInputChannels(new TestInputChannel(gate, 0)));
        Assert.Throws<InvalidOperationException>(gate.RequestPartitions);

        gate.SetInputChannels(new TestInputChannel(gate, 1), new TestInputChannel(gate, 1));
        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(gate.RequestPartitions);
        Assert.Contains("number of total input channels [2]", exception.Message);
        Assert.Contains("currently set number of input channels [1]", exception.Message);
    }

    /// <summary>Not in Java: an error of a request is thrown when the task reads from the gate.</summary>
    [Fact]
    public void TestErrorOfPartitionRequest()
    {
        using SingleInputGate gate = CreateInputGate(2);
        var expected = new IOException("Expected test exception");
        gate.SetInputChannels(
            new TestInputChannel(gate, 0),
            new InputChannelBuilder
            {
                ChannelIndex = 1,
                PartitionManager = new TestingResultPartitionManager(() => throw expected),
            }.BuildLocalChannel(gate));

        gate.RequestPartitions();

        Assert.True(gate.GetAvailableFuture().IsCompleted);
        Assert.Same(expected, Assert.Throws<IOException>(gate.GetNext));
    }

    /// <summary>Tests basic correctness of buffer-or-event interleaving and correct null return value after
    /// receiving all end-of-partition events.</summary>
    [Fact]
    public void TestBasicGetNextLogic()
    {
        // Setup
        using SingleInputGate inputGate = CreateInputGate();
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 2);

        // Test
        inputChannels[0].ReadBuffer();
        inputChannels[0].ReadBuffer();
        inputChannels[1].ReadBuffer();
        inputChannels[1].ReadEndOfData();
        inputChannels[0].ReadEndOfData();
        inputChannels[1].ReadEndOfPartitionEvent();
        inputChannels[0].ReadEndOfPartitionEvent();

        inputGate.NotifyChannelNonEmpty(inputChannels[0]);
        inputGate.NotifyChannelNonEmpty(inputChannels[1]);

        VerifyBufferOrEvent(inputGate, true, 0, true);
        VerifyBufferOrEvent(inputGate, true, 1, true);
        VerifyBufferOrEvent(inputGate, true, 0, true);
        VerifyBufferOrEvent(inputGate, false, 1, true);
        // we have received EndOfData on a single channel only
        Assert.Equal(EndOfDataStatus.NotEndOfData, inputGate.HasReceivedEndOfData());
        VerifyBufferOrEvent(inputGate, false, 0, true);
        Assert.False(inputGate.IsFinished);
        Assert.Equal(EndOfDataStatus.Drained, inputGate.HasReceivedEndOfData());
        VerifyBufferOrEvent(inputGate, false, 1, true);
        VerifyBufferOrEvent(inputGate, false, 0, false);

        // Return null when the input gate has received all end-of-partition events
        Assert.Equal(EndOfDataStatus.Drained, inputGate.HasReceivedEndOfData());
        Assert.True(inputGate.IsFinished);
        Assert.Null(inputGate.GetNext());

        foreach (TestInputChannel channel in inputChannels)
        {
            channel.AssertReturnedEventsAreRecycled();
        }
    }

    [Fact]
    public void TestDrainFlagComputation()
    {
        // Setup
        using SingleInputGate inputGate1 = CreateInputGate();
        using SingleInputGate inputGate2 = CreateInputGate();
        TestInputChannel[] inputChannels1 = TestInputChannel.CreateInputChannels(inputGate1, 2);
        TestInputChannel[] inputChannels2 = TestInputChannel.CreateInputChannels(inputGate2, 2);

        // Test
        inputChannels1[1].ReadEndOfData(StopMode.Drain);
        inputChannels1[0].ReadEndOfData(StopMode.NoDrain);

        inputChannels2[1].ReadEndOfData(StopMode.Drain);
        inputChannels2[0].ReadEndOfData(StopMode.Drain);

        inputGate1.NotifyChannelNonEmpty(inputChannels1[0]);
        inputGate1.NotifyChannelNonEmpty(inputChannels1[1]);
        inputGate2.NotifyChannelNonEmpty(inputChannels2[0]);
        inputGate2.NotifyChannelNonEmpty(inputChannels2[1]);

        VerifyBufferOrEvent(inputGate1, false, 0, true);
        // we have received EndOfData on a single channel only
        Assert.Equal(EndOfDataStatus.NotEndOfData, inputGate1.HasReceivedEndOfData());
        VerifyBufferOrEvent(inputGate1, false, 1, true);
        // one of the channels said we should not drain
        Assert.Equal(EndOfDataStatus.Stopped, inputGate1.HasReceivedEndOfData());

        VerifyBufferOrEvent(inputGate2, false, 0, true);
        // we have received EndOfData on a single channel only
        Assert.Equal(EndOfDataStatus.NotEndOfData, inputGate2.HasReceivedEndOfData());
        VerifyBufferOrEvent(inputGate2, false, 1, true);
        // both channels said we should drain
        Assert.Equal(EndOfDataStatus.Drained, inputGate2.HasReceivedEndOfData());
    }

    [Fact]
    public void TestNotifyAfterEndOfPartition()
    {
        using SingleInputGate inputGate = CreateInputGate(2);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 2)[0];

        inputChannel.ReadEndOfPartitionEvent();
        inputChannel.NotifyChannelNonEmpty();
        Assert.Same(EndOfPartitionEvent.Instance, inputGate.PollNext()!.Event);

        // gate is still active because of secondary channel
        // test if released channel is enqueued
        inputChannel.NotifyChannelNonEmpty();
        Assert.Null(inputGate.PollNext());
    }

    [Fact]
    public void TestIsAvailable()
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];

        CheckIsAvailable(inputGate, inputGate, inputChannel);
    }

    [Fact]
    public void TestIsAvailableAfterFinished()
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];

        CheckIsAvailableAfterFinished(
            inputGate,
            () =>
            {
                inputChannel.ReadEndOfPartitionEvent();
                inputGate.NotifyChannelNonEmpty(inputChannel);
            });
    }

    [Fact]
    public void TestIsMoreAvailableReadingFromSingleInputChannel()
    {
        // Setup
        using SingleInputGate inputGate = CreateInputGate();
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 2);

        // Test
        inputChannels[0].ReadBuffer();
        inputChannels[0].ReadEndOfPartitionEvent();

        inputGate.NotifyChannelNonEmpty(inputChannels[0]);

        VerifyBufferOrEvent(inputGate, true, 0, true);
        VerifyBufferOrEvent(inputGate, false, 0, false);
    }

    /// <summary>Java's <c>testBackwardsEventWithUninitializedChannel</c>, with channels that are
    /// known.</summary>
    [Fact]
    public void TestBackwardsEvent()
    {
        var taskEventPublisher = new TestingTaskEventPublisher();
        var partitionManager = new TestingResultPartitionManager(new NoOpResultSubpartitionView());

        using SingleInputGate inputGate = CreateInputGate(2);
        LocalInputChannel[] inputChannels =
        [
            .. Enumerable.Range(0, 2).Select(i => new InputChannelBuilder
            {
                ChannelIndex = i,
                PartitionManager = partitionManager,
                TaskEventPublisher = taskEventPublisher,
            }.BuildLocalChannel(inputGate)),
        ];
        inputGate.SetInputChannels(inputChannels);

        // the partitions have to be requested first
        TaskEvent taskEvent = new TestTaskEvent();
        Assert.Throws<InvalidOperationException>(() => inputGate.SendTaskEvent(taskEvent));

        inputGate.RequestPartitions();
        Assert.Equal(2, partitionManager.Counter);

        inputGate.SendTaskEvent(taskEvent);
        Assert.Equal(
            inputChannels.Select(channel => (channel.PartitionId, taskEvent)), taskEventPublisher.Events);

        // not in Java: the producer is gone
        taskEventPublisher.HasProducer = false;
        Assert.Throws<IOException>(() => inputGate.SendTaskEvent(taskEvent));
    }

    /// <summary>Tests that the release of the input gate is noticed while polling the channels for available
    /// data.</summary>
    [Fact]
    public void TestReleaseWhilePollingChannel()
    {
        // Setup the input gate with a single channel that does nothing
        SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel.CreateInputChannels(inputGate, 1);

        TestThread asyncConsumer = TestThread.Start(() => inputGate.GetNext());
        asyncConsumer.WaitUntilWaiting();

        // Release the input gate
        inputGate.Dispose();

        // Wait for the thread to finish and verify expected exceptions. If the input gate status is not
        // properly checked during requests, this call will never return.
        Assert.Throws<InvalidOperationException>(asyncConsumer.Sync);
    }

    /// <summary>Not in Java: a thread that waits for data can be interrupted.</summary>
    [Fact]
    public void TestInterruptWhilePollingChannel()
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];

        TestThread asyncConsumer = TestThread.Start(() => inputGate.GetNext());
        asyncConsumer.WaitUntilWaiting();
        asyncConsumer.Interrupt();
        Assert.Throws<ThreadInterruptedException>(asyncConsumer.Sync);

        // the gate can still be used
        inputChannel.ReadBuffer();
        inputChannel.NotifyChannelNonEmpty();
        Assert.True(inputGate.GetNext()!.IsBuffer);
    }

    /// <summary>Not in Java, apart from the exceptions.</summary>
    [Fact]
    public void TestClosedGate()
    {
        SingleInputGate inputGate = CreateInputGate(2);
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 2);
        inputChannels[0].ReadBuffer();
        inputChannels[0].NotifyChannelNonEmpty();
        Assert.False(inputGate.CloseFuture.IsCompleted);

        inputGate.Dispose();
        inputGate.Dispose();

        Assert.True(inputGate.CloseFuture.IsCompletedSuccessfully);
        Assert.All(inputChannels, channel => Assert.Equal(1, channel.NumReleases));
        Assert.Throws<CancelTaskException>(inputGate.GetNext);
        Assert.Throws<CancelTaskException>(inputGate.PollNext);
        Assert.Throws<InvalidOperationException>(inputGate.RequestPartitions);
        inputGate.RetriggerPartitionRequest(new InputChannelInfo(0, 0));
        inputGate.TriggerDebloating();
        Assert.Null(inputGate.RetriggeredLocalRequests);
    }

    /// <summary>Tests request back off configuration is correctly forwarded to the channels.</summary>
    [Fact]
    public void TestRequestBackoffConfiguration()
    {
        const int InitialBackoff = 137;
        const int MaxBackoff = 1001;

        using SingleInputGate gate = CreateGateWithFactory(
            [new ResultPartitionID()],
            initialBackoff: InitialBackoff,
            maxBackoff: MaxBackoff);
        gate.SetChannelStateWriter(IChannelStateWriter.NoOp);

        gate.FinishReadRecoveredState();
        Consume(gate);
        gate.ConvertRecoveredInputChannels();

        InputChannel channel = Assert.IsType<LocalInputChannel>(Assert.Single(gate.InputChannels));
        channel.CheckError();

        Assert.Equal(0, channel.CurrentBackoff);
        foreach (int expected in
            new[] { InitialBackoff, InitialBackoff * 2, InitialBackoff * 2 * 2, MaxBackoff })
        {
            Assert.True(channel.IncreaseBackoff());
            Assert.Equal(expected, channel.CurrentBackoff);
        }
        Assert.False(channel.IncreaseBackoff());
    }

    /// <summary>Test that the gate creates one channel for each partition, and that the channel consumes the
    /// right subpartitions.</summary>
    [Fact]
    public void TestSingleInputGateWithSubpartitionIndexRange()
    {
        var partitionManager = new ResultPartitionManager();
        PipelinedResultPartition[] partitions =
        [
            .. Enumerable.Range(0, 3).Select(_ => PartitionTestUtils.CreatePartition(
                new NetworkBufferPool(10, 128), ResultPartitionType.Pipelined, 3, partitionManager)),
        ];
        foreach (PipelinedResultPartition partition in partitions)
        {
            partition.Setup();
        }

        var indexSet = new ResultSubpartitionIndexSet(0, 1);
        using SingleInputGate gate = CreateGateWithFactory(
            [.. partitions.Select(partition => partition.PartitionId)],
            subpartitions: indexSet,
            partitionManager: partitionManager);
        gate.SetChannelStateWriter(IChannelStateWriter.NoOp);

        Assert.Equal(
            partitions.Select(partition => partition.PartitionId),
            gate.InputChannels.Select(channel => channel.PartitionId));
        Assert.All(
            gate.InputChannels, channel => Assert.Equal(indexSet, channel.ConsumedSubpartitionIndexSet));
        Assert.All(gate.InputChannels, channel => Assert.IsType<LocalRecoveredInputChannel>(channel));

        // test setup
        gate.Setup();
        Assert.Equal(1, gate.BufferPool.NumberOfRequiredMemorySegments);

        gate.FinishReadRecoveredState();
        Consume(gate);

        // test request partitions
        gate.RequestPartitions();
        Assert.Null(gate.PollNext());
        Assert.All(
            gate.InputChannels,
            channel => Assert.NotNull(Assert.IsType<LocalInputChannel>(channel).SubpartitionView));

        // not in Java: the gate returns the data of all subpartitions, but the end of each channel only once
        foreach (PipelinedResultPartition partition in partitions)
        {
            partition.EmitRecord([1], 0);
            partition.EmitRecord([2, 2], 1);
            partition.EmitRecord([3, 3, 3], 2);
            partition.NotifyEndOfData(StopMode.Drain);
            partition.Finish();
        }

        var received = new List<BufferOrEvent>();
        while (!gate.IsFinished)
        {
            received.Add(gate.GetNext()!);
        }

        Assert.Null(gate.PollNext());
        Assert.Equal(EndOfDataStatus.Drained, gate.HasReceivedEndOfData());
        foreach (InputChannelInfo channelInfo in gate.GetChannelInfos())
        {
            BufferOrEvent[] ofChannel = [.. received.Where(next => next.ChannelInfo.Equals(channelInfo))];
            Assert.Equal([1, 2], ofChannel.Where(next => next.IsBuffer).Select(next => next.Size).Order());
            Assert.IsType<EndOfData>(Assert.Single(ofChannel, next => next.Event is EndOfData).Event);
            Assert.IsType<EndOfPartitionEvent>(ofChannel[^1].Event);
            Assert.Equal(4, ofChannel.Length);
        }
    }

    [Fact]
    public void TestQueuedBuffers()
    {
        var partitionManager = new ResultPartitionManager();
        PipelinedResultPartition resultPartition = PartitionTestUtils.CreatePartition(
            new NetworkBufferPool(10, 128), ResultPartitionType.Pipelined, 1, partitionManager);
        resultPartition.Setup();

        using SingleInputGate inputGate = CreateInputGate(2);
        inputGate.SetInputChannels(
            new InputChannelBuilder
            {
                ChannelIndex = 0,
                RecoveredBuffers = [BuildSomeBuffer(100)],
            }.BuildLocalChannel(inputGate),
            new InputChannelBuilder
            {
                ChannelIndex = 1,
                PartitionId = resultPartition.PartitionId,
                PartitionManager = partitionManager,
            }.BuildLocalChannel(inputGate));
        inputGate.RequestPartitions();

        Assert.Equal(1, inputGate.GetNumberOfQueuedBuffers());

        resultPartition.EmitRecord(new byte[1], 0);
        Assert.Equal(2, inputGate.GetNumberOfQueuedBuffers());

        // as in Java, a local channel doesn't know the size
        Assert.Equal(0, inputGate.GetSizeOfQueuedBuffers());
        resultPartition.Release();
    }

    /// <summary>Tests that if the partition is not found while getting the next buffer from the channel, the
    /// exception is thrown to the task.</summary>
    [Fact]
    public void TestPartitionNotFoundExceptionWhileGetNextBuffer()
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        LocalInputChannel localChannel = new InputChannelBuilder
        {
            PartitionManager = new ResultPartitionManager(),
        }.BuildLocalChannel(inputGate);
        ResultPartitionID partitionId = localChannel.PartitionId;

        inputGate.SetInputChannels(localChannel);
        localChannel.SetError(new PartitionNotFoundException(partitionId));
        Assert.Equal(partitionId, Assert.Throws<PartitionNotFoundException>(inputGate.GetNext).PartitionId);
    }

    [Fact]
    public void TestAnnounceBufferSize()
    {
        SingleInputGate inputGate = CreateInputGate(2);
        LocalInputChannel[] channels =
        [
            .. Enumerable.Range(0, 2).Select(i => new InputChannelBuilder
            {
                ChannelIndex = i,
                PartitionManager = new TestingResultPartitionManager(CreateResultSubpartitionView()),
            }.BuildLocalChannel(inputGate)),
        ];
        inputGate.SetInputChannels(channels);
        inputGate.RequestPartitions();

        inputGate.AnnounceBufferSize(10);

        // Release all channels and gate one by one.
        channels[0].ReleaseAllResources();
        inputGate.AnnounceBufferSize(11);

        channels[1].ReleaseAllResources();
        inputGate.AnnounceBufferSize(12);

        inputGate.Dispose();
        inputGate.AnnounceBufferSize(13);

        // No exceptions should happen.
    }

    /// <summary>Not in Java: the gate announces a new size if its throughput changes.</summary>
    [Fact]
    public void TestTriggerDebloating()
    {
        var clock = new ManualClock();
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = 2,
            Clock = clock,
            BufferDebloater = CreateBufferDebloater(),
        }.Build();
        TestInputChannel[] channels = TestInputChannel.CreateInputChannels(inputGate, 2);

        // 100 bytes per second, and 4 more buffers
        channels[0].Read(BuildSomeBuffer(100));
        for (int i = 0; i < 2; i++)
        {
            channels[0].ReadBuffer();
            channels[1].ReadBuffer();
        }
        channels[0].NotifyChannelNonEmpty();
        Assert.Equal(100, inputGate.GetNext()!.Size);
        clock.AdvanceTime(TimeSpan.FromSeconds(1));
        Assert.Equal(4, inputGate.GetBuffersInUseCount());

        inputGate.TriggerDebloating();
        Assert.All(channels, channel => Assert.Equal(25, channel.CurrentBufferSize));
        Assert.Equal(TimeSpan.FromSeconds(1), inputGate.LastEstimatedTimeToConsume);

        // the throughput is ten times as high, but the size at most doubles
        channels[1].ReleaseAllResources();
        channels[0].Read(BuildSomeBuffer(998));
        Assert.True(inputGate.GetNext()!.IsBuffer);
        Assert.True(inputGate.GetNext()!.IsBuffer);
        Assert.Equal(998, inputGate.GetNext()!.Size);
        clock.AdvanceTime(TimeSpan.FromSeconds(1));
        inputGate.TriggerDebloating();
        Assert.Equal(50, channels[0].CurrentBufferSize);
        Assert.Equal(25, channels[1].CurrentBufferSize);

        inputGate.Dispose();
        clock.AdvanceTime(TimeSpan.FromSeconds(1));
        inputGate.TriggerDebloating();
        Assert.Equal(50, channels[0].CurrentBufferSize);
    }

    /// <summary>Not in Java: the time in which there was no data doesn't belong to the throughput.</summary>
    [Fact]
    public void TestDebloatingIgnoresIdleTime()
    {
        var clock = new ManualClock();
        using SingleInputGate inputGate = new SingleInputGateBuilder
        {
            Clock = clock,
            BufferDebloater = CreateBufferDebloater(),
        }.Build();
        TestInputChannel channel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];
        channel.Read(BuildSomeBuffer(100), BufferDataType.None);
        channel.NotifyChannelNonEmpty();
        Assert.Equal(100, inputGate.PollNext()!.Size);
        clock.AdvanceTime(TimeSpan.FromSeconds(1));
        Assert.Null(inputGate.PollNext());
        clock.AdvanceTime(TimeSpan.FromSeconds(9));
        for (int i = 0; i < 4; i++)
        {
            channel.ReadBuffer();
        }

        inputGate.TriggerDebloating();

        Assert.Equal(25, channel.CurrentBufferSize);
    }

    [Fact]
    public void TestSingleInputGateInfo()
    {
        const int NumSingleInputGates = 2;
        const int NumInputChannels = 3;

        for (int i = 0; i < NumSingleInputGates; i++)
        {
            using SingleInputGate gate =
                new SingleInputGateBuilder { GateIndex = i, NumberOfChannels = NumInputChannels }.Build();
            TestInputChannel.CreateInputChannels(gate, NumInputChannels);

            int channelCounter = 0;
            foreach (InputChannelInfo channelInfo in gate.GetChannelInfos())
            {
                Assert.Equal(i, channelInfo.GateIdx);
                Assert.Equal(channelCounter++, channelInfo.InputChannelIdx);
            }
            Assert.Equal(NumInputChannels, channelCounter);
        }
    }

    [Fact]
    public void TestGetUnfinishedChannels()
    {
        using SingleInputGate inputGate =
            new SingleInputGateBuilder { GateIndex = 1, NumberOfChannels = 3 }.Build();
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 3);
        var unfinished = inputChannels.Select(channel => channel.ChannelInfo).ToList();
        Assert.Equal(unfinished, inputGate.GetUnfinishedChannels());

        foreach (int finished in new[] { 1, 0, 2 })
        {
            inputChannels[finished].ReadEndOfPartitionEvent();
            inputGate.NotifyChannelNonEmpty(inputChannels[finished]);
            inputGate.GetNext();
            unfinished.Remove(inputChannels[finished].ChannelInfo);
            Assert.Equal(unfinished, inputGate.GetUnfinishedChannels());
        }
        Assert.Empty(unfinished);
    }

    [Fact]
    public void TestBufferInUseCount()
    {
        // Setup
        using SingleInputGate inputGate = CreateInputGate();
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 2);

        // It should be no buffers when all channels are empty.
        Assert.Equal(0, inputGate.GetBuffersInUseCount());

        // Add buffers into channels.
        inputChannels[0].ReadBuffer();
        Assert.Equal(1, inputGate.GetBuffersInUseCount());

        inputChannels[0].ReadBuffer();
        Assert.Equal(2, inputGate.GetBuffersInUseCount());

        inputChannels[1].ReadBuffer();
        Assert.Equal(3, inputGate.GetBuffersInUseCount());
    }

    [Theory]
    [InlineData(ResultPartitionType.Pipelined, 2)]
    [InlineData(ResultPartitionType.Blocking, 2)]
    [InlineData(ResultPartitionType.Pipelined, 500)]
    [InlineData(ResultPartitionType.Blocking, 500)]
    public void TestCalculateInputGateNetworkBuffers(ResultPartitionType type, int subpartitionRangeSize)
    {
        const int NumPartitions = 3;
        int maxRequiredBuffersPerGate = type == ResultPartitionType.Pipelined
            ? InputGateSpecUtils.DefaultMaxRequiredBuffersPerGateForStream
            : InputGateSpecUtils.DefaultMaxRequiredBuffersPerGateForBatch;

        using SingleInputGate gate = CreateGateWithFactory(
            [
                .. Enumerable.Range(0, NumPartitions * subpartitionRangeSize)
                    .Select(_ => new ResultPartitionID()),
            ],
            type,
            maxRequiredBuffersPerGate);
        gate.Setup();

        int targetTotalBuffersPerGate = 2 * NumPartitions * subpartitionRangeSize + 8;
        bool isLimited = targetTotalBuffersPerGate >= maxRequiredBuffersPerGate;
        Assert.Equal(
            isLimited ? maxRequiredBuffersPerGate : 1, gate.BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(isLimited ? targetTotalBuffersPerGate : 8, gate.BufferPool.MaxNumberOfMemorySegments);
    }

    /// <summary>Not in Java, where only the classes that use a gate are tested with priority events: an event
    /// with priority overtakes the data of all channels.</summary>
    [Fact]
    public void TestPriorityEvents()
    {
        using SingleInputGate inputGate = CreateInputGate(3);
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 3);
        for (int i = 0; i < 2; i++)
        {
            inputChannels[i].ReadBuffer(BufferDataType.None);
            inputChannels[i].NotifyChannelNonEmpty();
        }

        // the channel has two events with priority
        Task priorityEventAvailable = inputGate.GetPriorityEventAvailableFuture();
        Assert.False(priorityEventAvailable.IsCompleted);
        AddPriorityEvent(inputChannels[2], sequenceNumber: 0, BufferDataType.PrioritizedEventBuffer);
        AddPriorityEvent(inputChannels[2], sequenceNumber: 1, BufferDataType.None);
        inputGate.NotifyPriorityEvent(inputChannels[2], 0);
        Assert.True(priorityEventAvailable.IsCompleted);
        Assert.Same(IAvailabilityProvider.Available, inputGate.GetPriorityEventAvailableFuture());

        BufferOrEvent first = inputGate.PollNext()!;
        Assert.True(first.HasPriority);
        Assert.True(first.MorePriorityEvents);
        Assert.Equal(2, first.ChannelInfo.InputChannelIdx);
        Assert.True(inputGate.GetPriorityEventAvailableFuture().IsCompleted);

        BufferOrEvent second = inputGate.PollNext()!;
        Assert.True(second.HasPriority);
        Assert.False(second.MorePriorityEvents);
        Assert.True(second.MoreAvailable);
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);

        // the events were already read when these notifications come, so they are ignored
        inputGate.NotifyPriorityEvent(inputChannels[2], 0);
        inputGate.NotifyPriorityEvent(inputChannels[2], 1);
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);

        // the channels with data follow in their old order
        Assert.Equal([0, 1], [ReadChannelIndex(inputGate), ReadChannelIndex(inputGate)]);
        Assert.Null(inputGate.PollNext());

        // a channel with data can still get priority
        for (int i = 0; i < 2; i++)
        {
            inputChannels[i].ReadBuffer(BufferDataType.None);
            inputChannels[i].NotifyChannelNonEmpty();
        }
        AddPriorityEvent(inputChannels[2], sequenceNumber: 2, BufferDataType.None);
        inputGate.NotifyChannelNonEmpty(inputChannels[2]);
        inputGate.NotifyPriorityEvent(inputChannels[2], 2);
        Assert.Equal(
            [2, 0, 1],
            [ReadChannelIndex(inputGate), ReadChannelIndex(inputGate), ReadChannelIndex(inputGate)]);
        Assert.Null(inputGate.PollNext());
    }

    /// <summary>Not in Java: the sequence numbers overflow after 2^31 buffers.</summary>
    [Theory]
    [InlineData(int.MinValue, int.MinValue, false)]
    [InlineData(int.MinValue, int.MinValue + 1, true)]
    [InlineData(5, 4, false)]
    [InlineData(5, 5, false)]
    [InlineData(5, 6, true)]
    [InlineData(int.MaxValue, int.MaxValue, false)]
    [InlineData(int.MaxValue, int.MinValue, true)]
    [InlineData(int.MaxValue - 1, int.MinValue + 5, true)]
    [InlineData(int.MinValue, int.MaxValue, false)]
    [InlineData(int.MaxValue, 0, false)]
    [InlineData(-1, 0, true)]
    [InlineData(-1, int.MaxValue / 2, true)]
    [InlineData(0, -1, false)]
    public void TestOutdatedPriorityNotification(int lastSequenceNumber, int sequenceNumber, bool isNew)
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];
        AddPriorityEvent(inputChannel, lastSequenceNumber, BufferDataType.None);
        inputChannel.NotifyChannelNonEmpty();
        Assert.True(inputGate.PollNext()!.HasPriority);

        AddPriorityEvent(inputChannel, sequenceNumber, BufferDataType.None);
        inputGate.NotifyPriorityEvent(inputChannel, sequenceNumber);
        Assert.Equal(isNew, inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        Assert.Equal(isNew, inputGate.PollNext() is not null);
    }

    /// <summary>Not in Java: data that the task has not read yet moves to the new channel.</summary>
    [Fact]
    public void TestConvertRecoveredInputChannelsWithRemainingBuffers()
    {
        using SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = 2,
            IsCheckpointingDuringRecoveryEnabled = true,
        }.Build();
        LocalRecoveredInputChannel[] channels =
        [
            .. Enumerable.Range(0, 2)
                .Select(
                    i => new InputChannelBuilder { ChannelIndex = i }.BuildLocalRecoveredChannel(inputGate)),
        ];
        inputGate.SetInputChannels(channels);
        channels[1].OnRecoveredStateBuffer(BuildSomeBuffer(10));
        channels[1].OnRecoveredStateBuffer(BuildSomeBuffer(20));
        inputGate.FinishReadRecoveredState();

        inputGate.RequestPartitions();

        Assert.All(channels, channel => Assert.True(channel.IsReleased));
        Assert.All(inputGate.InputChannels, channel => Assert.IsType<LocalInputChannel>(channel));
        Assert.Equal(4, inputGate.GetBuffersInUseCount());
        var received = new List<BufferOrEvent>();
        while (inputGate.PollNext() is { } next)
        {
            received.Add(next);
        }
        Assert.Equal(
            [10, 20],
            received
                .Where(next => next.ChannelInfo.InputChannelIdx == 1 && next.IsBuffer)
                .Select(next => next.Size));
        Assert.Equal(2, received.Count(next => next.Event is EndOfInputChannelStateEvent));
        Assert.Equal(4, received.Count);
    }

    /// <summary>Not in Java: after the conversion, the queue has the channels with data, and each of them
    /// only once.</summary>
    [Fact]
    public void TestQueueAfterConversion()
    {
        using SingleInputGate inputGate = CreateGateWithRecoveredChannels(new NetworkBufferPool(16, 1024));
        inputGate.IsCheckpointingDuringRecoveryEnabled = true;
        inputGate.FinishReadRecoveredState();
        Assert.Equal(2, inputGate.InputChannelsWithData.Count);
        // the first channel has nothing left
        Assert.Null(inputGate.GetChannel(0).GetNextBuffer());

        inputGate.ConvertRecoveredInputChannels();

        LocalInputChannel channel =
            Assert.IsType<LocalInputChannel>(Assert.Single(inputGate.InputChannelsWithData));
        Assert.Same(inputGate.GetChannel(1), channel);
        channel.NotifyDataAvailable(new NoOpResultSubpartitionView());
        Assert.Single(inputGate.InputChannelsWithData);
    }

    // ---------------------------------------------------------------------------------------------
    // Not in Java
    // ---------------------------------------------------------------------------------------------

    [Theory]
    [InlineData(-1, 1)]
    [InlineData(0, 0)]
    public void TestInvalidArguments(int gateIndex, int numberOfChannels) =>
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new SingleInputGateBuilder
            {
                GateIndex = gateIndex,
                NumberOfChannels = numberOfChannels,
            }.Build());

    /// <summary>The gate needs a buffer of its own before it can be used.</summary>
    [Fact]
    public void TestSetupWaitsForBuffer()
    {
        var networkBufferPool = new NetworkBufferPool(2, 128);
        IBufferPool otherPool = networkBufferPool.CreateBufferPool(1, 2);
        IBuffer[] buffers = [otherPool.RequestBuffer()!, otherPool.RequestBuffer()!];
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            BufferPoolFactory = () => networkBufferPool.CreateBufferPool(1, 1),
        }.Build();
        TestInputChannel channel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];

        TestThread setup = TestThread.Start(inputGate.Setup);
        setup.WaitUntilWaiting();
        Assert.False(channel.IsSetUp);
        buffers[0].RecycleBuffer();
        setup.Sync();

        Assert.True(channel.IsSetUp);
        Assert.Equal(1, inputGate.BufferPool.NumberOfAvailableMemorySegments);
        inputGate.Dispose();
        buffers[1].RecycleBuffer();
        otherPool.LazyDestroy();
        Assert.Equal(2, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>The methods that the gate passes on to its channels.</summary>
    [Fact]
    public void TestDelegations()
    {
        using SingleInputGate inputGate = CreateInputGate(2);
        TestInputChannel[] channels = TestInputChannel.CreateInputChannels(inputGate, 2);

        inputGate.RequestPartitions();
        inputGate.RequestPartitions();
        Assert.Equal([1, 1], channels.Select(channel => channel.NumRequests));

        inputGate.CheckpointStopped(3L);
        Assert.All(channels, channel => Assert.Equal(3L, channel.LastStoppedCheckpointId));

        inputGate.ConvertToPriorityEvent(1, 42);
        Assert.Equal([null, 42], channels.Select(channel => channel.ConvertedSequenceNumber));

        channels[0].IsBlocked = true;
        channels[1].IsBlocked = true;
        inputGate.ResumeConsumption(channels[1].ChannelInfo);
        Assert.Equal([true, false], channels.Select(channel => channel.IsBlocked));
        inputGate.ResumeGateConsumption();
        Assert.False(channels[0].IsBlocked);

        inputGate.AcknowledgeAllRecordsProcessed(channels[1].ChannelInfo);
        Assert.Equal([false, true], channels.Select(channel => channel.IsAcknowledged));

        foreach (TestInputChannel channel in channels)
        {
            channel.ReadEndOfPartitionEvent();
            channel.NotifyChannelNonEmpty();
            Assert.Equal(4, inputGate.PollNext()!.Size);
        }
        Assert.Throws<InvalidOperationException>(
            () => inputGate.ResumeConsumption(channels[1].ChannelInfo));
        Assert.Throws<InvalidOperationException>(inputGate.ResumeGateConsumption);
        Assert.Throws<InvalidOperationException>(
            () => inputGate.AcknowledgeAllRecordsProcessed(channels[1].ChannelInfo));
    }

    [Fact]
    public void TestIsAvailableWithRemainingData()
    {
        using SingleInputGate inputGate = CreateInputGate(2);
        foreach (TestInputChannel channel in TestInputChannel.CreateInputChannels(inputGate, 2))
        {
            channel.ReadBuffer(BufferDataType.None);
            channel.NotifyChannelNonEmpty();
        }

        Assert.True(inputGate.PollNext()!.MoreAvailable);
        Assert.True(inputGate.GetAvailableFuture().IsCompleted);
        Assert.False(inputGate.PollNext()!.MoreAvailable);
        Assert.False(inputGate.GetAvailableFuture().IsCompleted);
    }

    /// <summary>An event with priority can come while the task reads data.</summary>
    [Fact]
    public void TestPriorityEventAfterData()
    {
        using SingleInputGate inputGate = CreateInputGate(1);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];
        inputChannel.ReadBuffer(BufferDataType.PrioritizedEventBuffer);
        inputChannel.NotifyChannelNonEmpty();

        BufferOrEvent next = inputGate.PollNext()!;

        Assert.True(next.IsBuffer);
        Assert.True(next.MorePriorityEvents);
    }

    /// <summary>The producer can notify the channel after its last event, so that the channel is in the queue
    /// again.</summary>
    [Fact]
    public void TestLateNotificationAtTheEnd()
    {
        using SingleInputGate inputGate = CreateInputGate(2);
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 2);
        foreach (TestInputChannel channel in inputChannels)
        {
            channel.AddBufferAndAvailability(
                new BufferAndAvailability(
                    EventSerializer.ToBuffer(EndOfPartitionEvent.Instance, hasPriority: false),
                    BufferDataType.DataBuffer,
                    buffersInBacklog: 0,
                    sequenceNumber: 0));
        }

        inputChannels[0].NotifyChannelNonEmpty();
        Assert.Same(EndOfPartitionEvent.Instance, inputGate.PollNext()!.Event);
        Assert.Empty(inputGate.InputChannelsWithData);
        Assert.Null(inputGate.PollNext());

        inputChannels[1].NotifyChannelNonEmpty();
        Assert.False(inputGate.PollNext()!.MoreAvailable);
        Assert.Empty(inputGate.InputChannelsWithData);
        Assert.True(inputGate.IsFinished);
        Assert.Equal([1, 1], inputChannels.Select(channel => channel.NumReleases));
    }

    [Fact]
    public void TestSecondEndOfData()
    {
        using SingleInputGate inputGate = CreateInputGate(2);
        TestInputChannel inputChannel = TestInputChannel.CreateInputChannels(inputGate, 2)[0];
        inputChannel.ReadEndOfData();
        inputChannel.ReadEndOfData();
        inputChannel.NotifyChannelNonEmpty();

        Assert.IsType<EndOfData>(inputGate.PollNext()!.Event);
        Assert.Throws<InvalidOperationException>(inputGate.PollNext);
    }

    /// <summary>If the release of a channel fails, the gate still releases the others and its
    /// buffers.</summary>
    [Fact]
    public void TestDisposeWithErrors()
    {
        var networkBufferPool = new NetworkBufferPool(1, 128);
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = 3,
            BufferPoolFactory = () => networkBufferPool.CreateBufferPool(1, 1),
        }.Build();
        TestInputChannel[] inputChannels = TestInputChannel.CreateInputChannels(inputGate, 3);
        inputChannels[0].ReleaseError = new IOException("test");
        inputChannels[1].ReleaseError = new InvalidOperationException("test");
        inputGate.Setup();

        inputGate.Dispose();

        Assert.All(inputChannels, channel => Assert.Equal(1, channel.NumReleases));
        Assert.True(inputGate.CloseFuture.IsCompletedSuccessfully);
        Assert.Equal(1, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    private static BufferDebloater CreateBufferDebloater() =>
        new(
            "Test task",
            gateIndex: 0,
            targetTotalTime: 1000,
            maxBufferSize: 1000,
            minBufferSize: 10,
            bufferDebloatThresholdPercentages: 50,
            numberOfSamples: 1);

    private static SingleInputGate CreateGateWithRecoveredChannels(NetworkBufferPool networkBufferPool)
    {
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = 2,
            SegmentProvider = networkBufferPool,
            BufferPoolFactory = () => networkBufferPool.CreateBufferPool(1, 8),
        }.Build();
        inputGate.SetInputChannels(
            new InputChannelBuilder { ChannelIndex = 0 }.BuildLocalRecoveredChannel(inputGate),
            new InputChannelBuilder { ChannelIndex = 1 }.BuildLocalRecoveredChannel(inputGate));
        return inputGate;
    }

    private static SingleInputGate CreateGateWithFactory(
        ResultPartitionID[] consumedPartitions,
        ResultPartitionType type = ResultPartitionType.Pipelined,
        int? maxRequiredBuffersPerGate = null,
        int initialBackoff = 0,
        int maxBackoff = 0,
        IndexRange? subpartitions = null,
        ResultPartitionManager? partitionManager = null)
    {
        var builder = new NettyShuffleEnvironmentBuilder
        {
            BufferSize = 64,
            PartitionRequestInitialBackoff = initialBackoff,
            PartitionRequestMaxBackoff = maxBackoff,
            MaxRequiredBuffersPerGate = maxRequiredBuffersPerGate,
            ResultPartitionManager = partitionManager ?? new ResultPartitionManager(),
        };
        NettyShuffleEnvironment environment = builder.Build();
        return Assert.Single(environment.CreateInputGates(
            environment.CreateShuffleIOOwnerContext(
                "TestTask", ExecutionAttemptID.RandomId(), new UnregisteredMetricsGroup()),
            [
                DeploymentTestUtils.CreateGateDescriptor(
                    builder.TaskManagerLocation,
                    subpartitions ?? new IndexRange(0, 0),
                    consumedPartitions,
                    type),
            ]));
    }

    private static void Consume(SingleInputGate gate)
    {
        while (!gate.GetStateConsumedFuture().IsCompleted)
        {
            Assert.Null(gate.PollNext());
        }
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

    private static int ReadChannelIndex(SingleInputGate inputGate) =>
        inputGate.PollNext()!.ChannelInfo.InputChannelIdx;

    private sealed class TestingTaskEventPublisher : ITaskEventPublisher
    {
        public bool HasProducer { get; set; } = true;

        public List<(ResultPartitionID PartitionId, TaskEvent Event)> Events { get; } = [];

        public bool Publish(ResultPartitionID partitionId, TaskEvent @event)
        {
            Events.Add((partitionId, @event));
            return HasProducer;
        }
    }
}
