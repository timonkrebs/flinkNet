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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;
using static FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing.BufferOrEvents;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Tests for the behaviors of the <see cref="CheckpointedInputGate"/>.</summary>
public sealed class UnalignedCheckpointsTest : IDisposable
{
    private const long DefaultCheckpointId = 0L;

    private static readonly CheckpointOptions Unaligned =
        CheckpointOptions.Unaligned(CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    // One millisecond passes for each buffer and event.
    private readonly ManualClock _clock = new();
    private readonly RecordingChannelStateWriter _channelStateWriter = new();
    private readonly List<BufferOrEvent> _output = [];

    private CheckpointedInputGate? _inputGate;

    public void Dispose()
    {
        if (_inputGate is not null)
        {
            Assert.Null(_inputGate.PollNext());
            Assert.True(_inputGate.IsFinished);
            _inputGate.Dispose();
        }
    }

    /// <summary>
    /// Validates that the buffer behaves correctly if no checkpoint barriers come, for a single input
    /// channel.
    /// </summary>
    [Fact]
    public void TestSingleChannelNoBarriers()
    {
        _inputGate = CreateInputGate(1, new AbortableCheckpointHandler(1));
        BufferOrEvent[] sequence = AddSequence(
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateEndOfPartition(0));

        AssertOutput(sequence);
        AssertInflightData();
    }

    /// <summary>
    /// Validates that the buffer behaves correctly if no checkpoint barriers come, for an input with multiple
    /// input channels.
    /// </summary>
    [Fact]
    public void TestMultiChannelNoBarriers()
    {
        _inputGate = CreateInputGate(4, new AbortableCheckpointHandler(1));
        BufferOrEvent[] sequence = AddSequence(
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateBuffer(3),
            CreateBuffer(1),
            CreateEndOfPartition(3),
            CreateBuffer(1),
            CreateEndOfPartition(1),
            CreateBuffer(2),
            CreateEndOfPartition(2));

        AssertOutput(sequence);
        AssertInflightData();
    }

    /// <summary>
    /// Validates that the buffer preserved the order of elements for a input with a single input channel, and
    /// checkpoint events.
    /// </summary>
    [Fact]
    public void TestSingleChannelWithBarriers()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(1, handler);
        BufferOrEvent[] sequence = AddSequence(
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBarrier(2, 0),
            CreateBarrier(3, 0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBarrier(4, 0),
            CreateBarrier(5, 0),
            CreateBarrier(6, 0),
            CreateBuffer(0),
            CreateEndOfPartition(0));

        AssertOutput(sequence);
    }

    /// <summary>
    /// Validates that the buffer correctly aligns the streams for inputs with multiple input channels, by
    /// buffering and blocking certain inputs.
    /// </summary>
    [Fact]
    public void TestMultiChannelWithBarriers()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler);

        // checkpoint with in-flight data
        BufferOrEvent[] sequence1 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBuffer(0), // last buffer = in-flight
            CreateBarrier(1, 0));

        // checkpoint 1 triggered unaligned
        AssertOutput(sequence1);
        Assert.Equal(1, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData(sequence1[7]);

        // checkpoint without in-flight data
        BufferOrEvent[] sequence2 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateBarrier(2, 2));

        AssertOutput(sequence2);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // checkpoint with data only from one channel
        BufferOrEvent[] sequence3 = AddSequence(
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 2),
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 0),
            CreateBarrier(3, 1));

        AssertOutput(sequence3);
        Assert.Equal(3L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // empty checkpoint
        AddSequence(CreateBarrier(4, 1), CreateBarrier(4, 2), CreateBarrier(4, 0));

        AssertOutput();
        Assert.Equal(4L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // checkpoint with in-flight data in mixed order
        BufferOrEvent[] sequence5 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(5, 1),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(5, 2),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(5, 0));

        AssertOutput(sequence5);
        Assert.Equal(5L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData(sequence5[4], sequence5[5], sequence5[6], sequence5[10]);

        // some trailing data
        BufferOrEvent[] sequence6 = AddSequence(
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1),
            CreateEndOfPartition(2));

        AssertOutput(sequence6);
        AssertInflightData();
    }

    [Fact]
    public async Task TestMetrics()
    {
        const int bufferSize = 100;
        const long checkpointId = 1;
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler);

        AddSequence(
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 1),
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 0),
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 2),
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1),
            CreateEndOfPartition(2));

        Assert.Equal(checkpointId, _inputGate.LatestCheckpointId);
        Assert.Equal(2_000_000L, _inputGate.CheckpointStartDelayNanos);
        Assert.Equal(8_000_000L, await handler.LastAlignmentDurationNanos!.OrTimeout());
        Assert.Equal(6L * bufferSize, await handler.LastBytesProcessedDuringAlignment!.OrTimeout());
    }

    [Fact]
    public void TestMultiChannelTrailingInflightData()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler, enableCheckpointsAfterTasksFinish: false);

        BufferOrEvent[] sequence = AddSequence(
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBarrier(1, 0),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBarrier(2, 1),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateEndOfPartition(1),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBarrier(2, 2),
            CreateBuffer(2),
            CreateEndOfPartition(2),
            CreateBuffer(0),
            CreateEndOfPartition(0));

        AssertOutput(sequence);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        // TODO: treat EndOfPartitionEvent as a special CheckpointBarrier?
        AssertInflightData();
    }

    [Fact]
    public void TestMissingCancellationBarriers()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(2, handler);
        BufferOrEvent[] sequence = AddSequence(
            CreateBarrier(1L, 0),
            CreateCancellationBarrier(2L, 0),
            CreateCancellationBarrier(3L, 0),
            CreateCancellationBarrier(3L, 1),
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1));

        AssertOutput(sequence);
        Assert.Equal(1, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(3L, handler.LastCanceledCheckpointId);
        AssertInflightData();
    }

    [Fact]
    public void TestEarlyCleanup()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler, enableCheckpointsAfterTasksFinish: false);

        // checkpoint 1
        BufferOrEvent[] sequence1 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBarrier(1, 0));
        AssertOutput(sequence1);
        Assert.Equal(1, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // checkpoint 2
        BufferOrEvent[] sequence2 = AddSequence(
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBarrier(2, 1),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateEndOfPartition(1),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBarrier(2, 2),
            CreateBuffer(2),
            CreateEndOfPartition(2),
            CreateBuffer(0),
            CreateEndOfPartition(0));
        AssertOutput(sequence2);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();
    }

    [Fact]
    public void TestStartAlignmentWithClosedChannels()
    {
        var handler = new AbortableCheckpointHandler(2);
        _inputGate = CreateInputGate(4, handler);

        BufferOrEvent[] sequence1 = AddSequence(
            // close some channels immediately
            CreateEndOfPartition(2),
            CreateEndOfPartition(1),

            // checkpoint without in-flight data
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(3),
            CreateBarrier(2, 3),
            CreateBarrier(2, 0));
        AssertOutput(sequence1);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // checkpoint with in-flight data
        BufferOrEvent[] sequence2 = AddSequence(
            CreateBuffer(3),
            CreateBuffer(0),
            CreateBarrier(3, 3),
            CreateBuffer(3),
            CreateBuffer(0),
            CreateBarrier(3, 0));
        AssertOutput(sequence2);
        Assert.Equal(3L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData(sequence2[4]);

        // empty checkpoint
        BufferOrEvent[] sequence3 = AddSequence(CreateBarrier(4, 0), CreateBarrier(4, 3));
        AssertOutput(sequence3);
        Assert.Equal(4L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // some data, one channel closes
        BufferOrEvent[] sequence4 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(3),
            CreateEndOfPartition(0));
        AssertOutput(sequence4);
        Assert.Equal(-1L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // checkpoint on last remaining channel
        BufferOrEvent[] sequence5 = AddSequence(
            CreateBuffer(3),
            CreateBarrier(5, 3),
            CreateBuffer(3),
            CreateEndOfPartition(3));
        AssertOutput(sequence5);
        Assert.Equal(5L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();
    }

    [Fact]
    public void TestEndOfStreamWhileCheckpoint()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler);

        // one checkpoint
        BufferOrEvent[] sequence1 = AddSequence(
            CreateBarrier(1, 0), CreateBarrier(1, 1), CreateBarrier(1, 2));
        AssertOutput(sequence1);
        Assert.Equal(1, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        BufferOrEvent[] sequence2 = AddSequence(
            // some buffers
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(2),

            // start the checkpoint that will be incomplete
            CreateBarrier(2, 2),
            CreateBarrier(2, 0),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(1),

            // close one after the barrier one before the barrier
            CreateEndOfPartition(2),
            CreateEndOfPartition(1),
            CreateBuffer(0),

            // final end of stream
            CreateEndOfPartition(0));
        AssertOutput(sequence2);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData(sequence2[7]);
    }

    [Fact]
    public void TestNotifyAbortCheckpointBeforeCancellingAsyncCheckpoint()
    {
        bool? allBarriersReceived = null;
        var handler = new AbortableCheckpointHandler(1)
        {
            OnAbort = checkpointId =>
                allBarriersReceived = _inputGate!.GetAllBarriersReceivedFuture(checkpointId).IsCompleted,
        };
        _inputGate = CreateInputGate(2, handler);
        AddSequence(CreateBarrier(1, 0), CreateCancellationBarrier(1, 1));

        AddSequence(CreateEndOfPartition(0), CreateEndOfPartition(1));
        Assert.False(allBarriersReceived);
    }

    [Fact]
    public void TestSingleChannelAbortCheckpoint()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(1, handler);
        BufferOrEvent[] sequence1 = AddSequence(
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBarrier(2, 0),
            CreateCancellationBarrier(4, 0));

        AssertOutput(sequence1);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(4L, handler.LastCanceledCheckpointId);
        AssertInflightData();

        BufferOrEvent[] sequence2 = AddSequence(
            CreateBarrier(5, 0),
            CreateBuffer(0),
            CreateCancellationBarrier(6, 0),
            CreateBuffer(0),
            CreateEndOfPartition(0));

        AssertOutput(sequence2);
        Assert.Equal(5L, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(6L, handler.LastCanceledCheckpointId);
        AssertInflightData();
    }

    [Fact]
    public void TestMultiChannelAbortCheckpoint()
    {
        var handler = new AbortableCheckpointHandler(1);
        _inputGate = CreateInputGate(3, handler);
        // some buffers and a successful checkpoint
        BufferOrEvent[] sequence1 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(2));

        AssertOutput(sequence1);
        Assert.Equal(1, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // canceled checkpoint on last barrier
        BufferOrEvent[] sequence2 = AddSequence(
            CreateBarrier(2, 0),
            CreateBarrier(2, 2),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateCancellationBarrier(2, 1));

        AssertOutput(sequence2);
        Assert.Equal(2L, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(2L, handler.LastCanceledCheckpointId);
        AssertInflightData();

        // one more successful checkpoint
        BufferOrEvent[] sequence3 = AddSequence(
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(3, 1),
            CreateBarrier(3, 2),
            CreateBarrier(3, 0));

        AssertOutput(sequence3);
        Assert.Equal(3L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // this checkpoint gets immediately canceled, don't start a checkpoint at all
        BufferOrEvent[] sequence4 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(1),
            CreateCancellationBarrier(4, 1),
            CreateBarrier(4, 2),
            CreateBuffer(0),
            CreateBarrier(4, 0));

        AssertOutput(sequence4);
        Assert.Equal(-1L, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(4L, handler.LastCanceledCheckpointId);
        AssertInflightData();

        // a simple successful checkpoint
        // another successful checkpoint
        BufferOrEvent[] sequence5 = AddSequence(
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(5, 2),
            CreateBarrier(5, 1),
            CreateBarrier(5, 0),
            CreateBuffer(0),
            CreateBuffer(1));

        AssertOutput(sequence5);
        Assert.Equal(5L, _channelStateWriter.LastStartedCheckpointId);
        AssertInflightData();

        // abort multiple cancellations and a barrier after the cancellations, don't start a
        // checkpoint at all
        BufferOrEvent[] sequence6 = AddSequence(
            CreateCancellationBarrier(6, 1),
            CreateCancellationBarrier(6, 2),
            CreateBarrier(6, 0),
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1),
            CreateEndOfPartition(2));

        AssertOutput(sequence6);
        Assert.Equal(-1L, _channelStateWriter.LastStartedCheckpointId);
        Assert.Equal(6L, handler.LastCanceledCheckpointId);
        AssertInflightData();
    }

    /// <summary>
    /// Tests <see cref="SingleCheckpointBarrierHandler.ProcessCancellationBarrier"/> abort the current
    /// pending checkpoint triggered by <see cref="CheckpointBarrierHandler.ProcessBarrier"/>.
    /// </summary>
    [Theory]
    [InlineData(DefaultCheckpointId)]
    [InlineData(DefaultCheckpointId + 1)]
    public void TestProcessCancellationBarrierAfterProcessBarrier(long cancelledCheckpointId)
    {
        var target = new AbortableCheckpointHandler(DefaultCheckpointId);
        SingleCheckpointBarrierHandler handler = CreateHandler(target, numberOfChannels: 2);

        // should trigger respective checkpoint
        handler.ProcessBarrier(
            BuildCheckpointBarrier(DefaultCheckpointId), new InputChannelInfo(0, 0), isRpcTriggered: false);

        Assert.True(handler.IsCheckpointPending);
        Assert.Equal(DefaultCheckpointId, handler.LatestCheckpointId);

        // should abort current checkpoint while processing CancelCheckpointMarker
        handler.ProcessCancellationBarrier(
            new CancelCheckpointMarker(cancelledCheckpointId), new InputChannelInfo(0, 0));
        VerifyAbortedCheckpoint(handler, target, cancelledCheckpointId);

        // should update current checkpoint id and abort notification while processing
        // CancelCheckpointMarker
        handler.ProcessCancellationBarrier(
            new CancelCheckpointMarker(cancelledCheckpointId + 1L), new InputChannelInfo(0, 0));
        VerifyAbortedCheckpoint(handler, target, cancelledCheckpointId + 1L);
    }

    [Fact]
    public void TestProcessCancellationBarrierBeforeProcessAndReceiveBarrier()
    {
        var target = new AbortableCheckpointHandler(DefaultCheckpointId);
        SingleCheckpointBarrierHandler handler = CreateHandler(target, numberOfChannels: 1);

        handler.ProcessCancellationBarrier(
            new CancelCheckpointMarker(DefaultCheckpointId), new InputChannelInfo(0, 0));

        VerifyAbortedCheckpoint(handler, target, DefaultCheckpointId);

        // it would not trigger checkpoint since the respective cancellation barrier already
        // happened before
        handler.ProcessBarrier(
            BuildCheckpointBarrier(DefaultCheckpointId), new InputChannelInfo(0, 0), isRpcTriggered: false);

        VerifyAbortedCheckpoint(handler, target, DefaultCheckpointId);
        Assert.Equal(0, target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestEndOfStreamWithPendingCheckpoint()
    {
        const int numberOfChannels = 2;
        var target = new AbortableCheckpointHandler(DefaultCheckpointId);
        SingleCheckpointBarrierHandler handler =
            CreateHandler(target, numberOfChannels, enableCheckpointsAfterTasksFinish: false);

        // should trigger respective checkpoint
        handler.ProcessBarrier(
            BuildCheckpointBarrier(DefaultCheckpointId), new InputChannelInfo(0, 0), isRpcTriggered: false);

        Assert.True(handler.IsCheckpointPending);
        Assert.Equal(DefaultCheckpointId, handler.LatestCheckpointId);
        Assert.Equal(numberOfChannels, handler.NumOpenChannels);

        // should abort current checkpoint while processing eof
        handler.ProcessEndOfPartition(new InputChannelInfo(0, 0));

        VerifyAbortedCheckpoint(handler, target, DefaultCheckpointId);
        Assert.Equal(numberOfChannels - 1, handler.NumOpenChannels);
    }

    [Fact]
    public void TestTriggerCheckpointsWithEndOfPartition()
    {
        var validator = new AbortableCheckpointHandler(-1);
        _inputGate = CreateInputGate(3, validator);

        BufferOrEvent[] sequence = AddSequence(
            CreateBarrier(1, 1),
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(1),
            CreateEndOfPartition(2),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1));

        AssertOutput(sequence);
        Assert.Equal([1L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
        AssertInflightData(sequence[1]);
    }

    [Fact]
    public void TestTriggerCheckpointsAfterReceivedEndOfPartition()
    {
        var validator = new AbortableCheckpointHandler(-1);
        _inputGate = CreateInputGate(3, validator);

        BufferOrEvent[] sequence1 = AddSequence(
            CreateEndOfPartition(0),
            CreateBarrier(3, 1),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateEndOfPartition(1),
            CreateBarrier(3, 2));
        AssertOutput(sequence1);
        AssertInflightData(sequence1[3]);
        Assert.Equal([3L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);

        BufferOrEvent[] sequence2 = AddSequence(
            CreateBuffer(2),
            CreateBarrier(4, 2),
            CreateEndOfPartition(2));
        AssertOutput(sequence2);
        AssertInflightData();
        Assert.Equal([3L, 4L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
    }

    // Not in Java. There, the alignment starts again when the channel ends, so that it seems to be shorter and
    // the first buffer isn't counted.
    [Fact]
    public async Task TestAlignmentIsMeasuredFromFirstBarrierEvenIfItsChannelEnds()
    {
        var validator = new ValidatingCheckpointHandler(1);
        _inputGate = CreateInputGate(2, validator);

        BufferOrEvent[] sequence = AddSequence(
            CreateBarrier(1, 0),
            CreateBuffer(1, 100),
            CreateEndOfPartition(0),
            CreateBuffer(1, 200));
        Assert.Equal([1L], validator.TriggeredCheckpoints);
        Assert.False(validator.LastAlignmentDurationNanos!.IsCompleted);
        Assert.Equal(4_000_000L, _inputGate.GetAlignmentDurationNanos());

        AddSequence(CreateBarrier(1, 1), CreateBuffer(1, 400), CreateEndOfPartition(1));
        Assert.Equal(4_000_000L, await validator.LastAlignmentDurationNanos.OrTimeout());
        Assert.Equal(300L, await validator.LastBytesProcessedDuringAlignment!.OrTimeout());
        AssertInflightData(sequence[1], sequence[3]);
    }

    private static BufferOrEvent CreateBarrier(long checkpointId, int channel) =>
        BufferOrEvents.CreateBarrier(checkpointId, channel, options: Unaligned);

    private static CheckpointBarrier BuildCheckpointBarrier(long id) => new(id, 1, Unaligned);

    private static void VerifyAbortedCheckpoint(
        SingleCheckpointBarrierHandler handler, ValidatingCheckpointHandler target, long currentCheckpointId)
    {
        Assert.False(handler.IsCheckpointPending);
        Assert.Equal(currentCheckpointId, handler.LatestCheckpointId);
        Assert.Equal(currentCheckpointId, target.LastCanceledCheckpointId);
    }

    /// <summary>Creates a handler for a gate whose channels nobody uses.</summary>
    private SingleCheckpointBarrierHandler CreateHandler(
        ICheckpointableTask target, int numberOfChannels, bool enableCheckpointsAfterTasksFinish = true)
    {
        SingleInputGate inputGate =
            new SingleInputGateBuilder { NumberOfChannels = numberOfChannels }.Build();
        TestInputChannel.CreateInputChannels(inputGate, numberOfChannels);
        return SingleCheckpointBarrierHandler.CreateUnalignedCheckpointBarrierHandler(
            TestSubtaskCheckpointCoordinator.Instance,
            "test",
            target,
            _clock,
            enableCheckpointsAfterTasksFinish,
            inputGate);
    }

    private CheckpointedInputGate CreateInputGate(
        int numberOfChannels, ICheckpointableTask toNotify, bool enableCheckpointsAfterTasksFinish = true)
    {
        SingleInputGate gate = new SingleInputGateBuilder { NumberOfChannels = numberOfChannels }.Build();
        gate.SetInputChannels(
            [.. Enumerable.Range(0, numberOfChannels)
                .Select(index => new RemoteTestInputChannel(gate, index, _channelStateWriter))]);
        return new CheckpointedInputGate(
            gate,
            SingleCheckpointBarrierHandler.CreateUnalignedCheckpointBarrierHandler(
                new TestSubtaskCheckpointCoordinator(_channelStateWriter),
                "Test",
                toNotify,
                _clock,
                enableCheckpointsAfterTasksFinish,
                gate),
            new SyncMailboxExecutor());
    }

    /// <summary>Sends buffers and events, and reads all that is available after each of them.</summary>
    private BufferOrEvent[] AddSequence(params BufferOrEvent[] sequence)
    {
        _output.Clear();
        foreach (BufferOrEvent next in sequence)
        {
            var channel = (RemoteTestInputChannel)_inputGate!.GetChannel(next.ChannelInfo.InputChannelIdx);
            channel.OnBuffer(
                next.Buffer
                    ?? EventSerializer.ToBuffer(next.Event!, hasPriority: next.Event is CheckpointBarrier));
            while (_inputGate.PollNext() is { } polled)
            {
                _output.Add(polled);
            }

            _clock.AdvanceTime(TimeSpan.FromMilliseconds(1));
        }

        return sequence;
    }

    private void AssertInflightData(params BufferOrEvent[] expected)
    {
        Assert.Equal(expected.Select(bufferOrEvent => bufferOrEvent.Buffer!), _channelStateWriter.AddedInput);
        _channelStateWriter.Reset();
    }

    /// <summary>Compares everything but the barriers.</summary>
    private void AssertOutput(params BufferOrEvent[] expectedSequence)
    {
        Assert.Equal(GetIds(expectedSequence), GetIds(_output));

        static IEnumerable<object> GetIds(IEnumerable<BufferOrEvent> elements) =>
            elements
                .Where(element => element.Event is not (CheckpointBarrier or CancelCheckpointMarker))
                .Select(element => (object?)element.Buffer ?? element.Event!);
    }

    /// <summary>Accepts any checkpoint after one was aborted.</summary>
    private sealed class AbortableCheckpointHandler(long nextExpectedCheckpointId)
        : ValidatingCheckpointHandler(nextExpectedCheckpointId)
    {
        public Action<long>? OnAbort { get; init; }

        public override void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause)
        {
            base.AbortCheckpointOnBarrier(checkpointId, cause);
            NextExpectedCheckpointId = -1;
            OnAbort?.Invoke(checkpointId);
        }
    }
}
