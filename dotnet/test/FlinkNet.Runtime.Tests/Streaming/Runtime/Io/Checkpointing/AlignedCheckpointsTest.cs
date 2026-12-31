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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;
using static FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing.BufferOrEvents;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Tests for the behavior of the barrier tracker.</summary>
public sealed class AlignedCheckpointsTest : IDisposable
{
    // One millisecond passes for each buffer and event.
    private readonly ManualClock _clock = new();

    private MockInputGate _mockInputGate = null!;
    private CheckpointedInputGate _inputGate = null!;

    public void Dispose()
    {
        Assert.Null(_inputGate.PollNext());
        Assert.True(_inputGate.IsFinished);

        _inputGate.Dispose();
    }

    /// <summary>
    /// Validates that the buffer behaves correctly if no checkpoint barriers come, for a single input
    /// channel.
    /// </summary>
    [Fact]
    public void TestSingleChannelNoBarriers()
    {
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0), CreateBuffer(0),
            CreateBuffer(0), CreateEndOfPartition(0)
        ];
        _inputGate = CreateCheckpointedInputGate(1, sequence);

        CheckNext(sequence);

        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
    }

    /// <summary>
    /// Validates that the buffer behaves correctly if no checkpoint barriers come, for an input with multiple
    /// input channels.
    /// </summary>
    [Fact]
    public void TestMultiChannelNoBarriers()
    {
        BufferOrEvent[] sequence =
        [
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
            CreateEndOfPartition(2)
        ];
        _inputGate = CreateCheckpointedInputGate(4, sequence);

        CheckNext(sequence);

        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
    }

    /// <summary>
    /// Validates that the buffer preserved the order of elements for a input with a single input channel, and
    /// checkpoint events.
    /// </summary>
    [Fact]
    public void TestSingleChannelWithBarriers()
    {
        BufferOrEvent[] sequence =
        [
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
            CreateEndOfPartition(0)
        ];
        var handler = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(1, sequence, handler);

        handler.NextExpectedCheckpointId = 1L;

        CheckNext(sequence);
    }

    /// <summary>
    /// Validates that the buffer correctly aligns the streams for inputs with multiple input channels.
    /// </summary>
    [Fact]
    public void TestMultiChannelWithBarriers()
    {
        BufferOrEvent[] sequence =
        [
            // checkpoint with data from multi channels
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(0),
            CreateBarrier(1, 0),

            // another checkpoint
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateBarrier(2, 2),

            // checkpoint with data only from one channel
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 2),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBarrier(3, 0),
            CreateBarrier(3, 1),

            // empty checkpoint
            CreateBarrier(4, 1),
            CreateBarrier(4, 2),
            CreateBarrier(4, 0),

            // some trailing data
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1),
            CreateEndOfPartition(2)
        ];
        var handler = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(3, sequence, handler);

        handler.NextExpectedCheckpointId = 1L;

        // pre checkpoint 1
        CheckNext(sequence[0..3]);
        Assert.Equal(1, handler.NextExpectedCheckpointId);

        // checkpoint 1 done
        CheckNext(sequence[3..7]);
        Assert.Equal(2L, handler.NextExpectedCheckpointId);
        AssertAlignmentDuration(3);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // pre checkpoint 2
        CheckNext(sequence[7..12]);
        Assert.Equal(2L, handler.NextExpectedCheckpointId);

        // checkpoint 2 barriers come together
        CheckNext(sequence[12..15]);
        Assert.Equal(3L, handler.NextExpectedCheckpointId);
        AssertAlignmentDuration(2);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[15..17]);

        // checkpoint 3
        CheckNext(sequence[17..22]);
        Assert.Equal(4L, handler.NextExpectedCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // checkpoint 4
        CheckNext(sequence[22..25]);
        Assert.Equal(5L, handler.NextExpectedCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // remaining data
        CheckNext(sequence[25..29]);
    }

    /// <summary>
    /// Validates that the buffer skips over the current checkpoint if it receives a barrier from a later
    /// checkpoint on a non-blocked input.
    /// </summary>
    [Fact]
    public void TestMultiChannelJumpingOverCheckpoint()
    {
        BufferOrEvent[] sequence =
        [
            // checkpoint 1
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(1),
            CreateBuffer(0),

            // checkpoint 2 will not complete: pre-mature barrier from checkpoint 3
            CreateBarrier(2, 1),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBuffer(2),
            CreateBarrier(3, 2),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBarrier(3, 0),
            CreateBarrier(4, 1),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateEndOfPartition(0),
            CreateBuffer(2),
            CreateEndOfPartition(2),
            CreateBuffer(1),
            CreateEndOfPartition(1)
        ];
        var handler = new ValidatingCheckpointHandler();
        _inputGate =
            CreateCheckpointedInputGate(3, sequence, handler, enableCheckpointsAfterTasksFinish: false);

        handler.NextExpectedCheckpointId = 1L;

        // pre checkpoint 1
        CheckNext(sequence[0..3]);

        // checkpoint 1
        CheckNext(sequence[3]);
        Assert.Equal(1, _inputGate.LatestCheckpointId);
        CheckNext(sequence[4..7]);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[7..9]);

        // alignment of checkpoint 2
        CheckNext(sequence[9]);
        Assert.Equal(2L, _inputGate.LatestCheckpointId);
        CheckNext(sequence[10..13]);

        // checkpoint 2 aborted, checkpoint 3 started
        Assert.Equal([0, 1], _mockInputGate.BlockedChannels);
        CheckNext(sequence[13]);
        Assert.Equal(3L, _inputGate.LatestCheckpointId);
        Assert.Equal([2], _mockInputGate.BlockedChannels);
        CheckNext(sequence[14..17]);

        // checkpoint 3 aborted, checkpoint 4 started
        Assert.Equal([0, 2], _mockInputGate.BlockedChannels);
        CheckNext(sequence[17]);
        Assert.Equal(4L, _inputGate.LatestCheckpointId);
        Assert.Equal([1], _mockInputGate.BlockedChannels);
        CheckNext(sequence[18..20]);

        // checkpoint 4 aborted (due to end of partition)
        CheckNext(sequence[20]);
        Assert.Empty(_mockInputGate.BlockedChannels);
        CheckNext(sequence[21..25]);

        Assert.Equal(1, handler.TriggeredCheckpointCounter);
        Assert.Equal(3L, handler.AbortedCheckpointCounter);
    }

    [Fact]
    public async Task TestMetrics()
    {
        const int bufferSize = 100;
        const long checkpointId = 1;
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 1, timestamp: 1),
            CreateBuffer(0, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 0),
            CreateBuffer(2, bufferSize),
            CreateBarrier(checkpointId, 2),
            CreateBuffer(0, bufferSize),
            CreateBuffer(1, bufferSize),
            CreateBuffer(2, bufferSize),
            CreateEndOfPartition(0),
            CreateEndOfPartition(1),
            CreateEndOfPartition(2)
        ];
        var handler = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(3, sequence, handler);

        CheckNext(sequence);

        Assert.Equal(checkpointId, _inputGate.LatestCheckpointId);
        Assert.Equal(2_000_000L, _inputGate.CheckpointStartDelayNanos);
        Assert.Equal(5_000_000L, await handler.LastAlignmentDurationNanos!.OrTimeout());
        Assert.Equal(3L * bufferSize, await handler.LastBytesProcessedDuringAlignment!.OrTimeout());
    }

    [Fact]
    public void TestMissingCancellationBarriers()
    {
        BufferOrEvent[] sequence =
        [
            CreateBarrier(1L, 0),
            CreateCancellationBarrier(3L, 1),
            CreateCancellationBarrier(2L, 0),
            CreateCancellationBarrier(3L, 0),
            CreateBuffer(0)
        ];
        var validator = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence);

        Assert.Empty(_mockInputGate.BlockedChannels);
    }

    [Fact]
    public void TestStartAlignmentWithClosedChannels()
    {
        BufferOrEvent[] sequence =
        [
            // close some channels immediately
            CreateEndOfPartition(2),
            CreateEndOfPartition(1),

            // checkpoint without blocked data
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(3),
            CreateBarrier(2, 3),
            CreateBarrier(2, 0),

            // empty checkpoint
            CreateBarrier(3, 0),
            CreateBarrier(3, 3),

            // some data, one channel closes
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(3),
            CreateEndOfPartition(0),

            // checkpoint on last remaining channel
            CreateBuffer(3),
            CreateBarrier(4, 3),
            CreateBuffer(3),
            CreateEndOfPartition(3)
        ];
        _inputGate = CreateCheckpointedInputGate(4, sequence);

        // pre checkpoint 2
        CheckNext(sequence[0..5]);

        // checkpoint 2 alignment
        CheckNext(sequence[5..7]);
        Assert.Equal(2L, _inputGate.LatestCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // checkpoint 3 alignment
        CheckNext(sequence[7..9]);
        Assert.Equal(3L, _inputGate.LatestCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // after checkpoint 3
        CheckNext(sequence[9..14]);

        // checkpoint 4 alignment
        CheckNext(sequence[14]);
        Assert.Equal(4L, _inputGate.LatestCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[15..17]);
    }

    [Fact]
    public void TestEndOfStreamWhileCheckpoint()
    {
        BufferOrEvent[] sequence =
        [
            // one checkpoint
            CreateBarrier(1, 0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),

            // some buffers
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(2),

            // start the checkpoint that will be incomplete
            CreateBarrier(2, 2),
            CreateBarrier(2, 0),
            CreateBuffer(1),

            // close one after the barrier one before the barrier
            CreateEndOfPartition(1),
            CreateEndOfPartition(2),
            CreateBuffer(0),

            // final end of stream
            CreateEndOfPartition(0)
        ];
        _inputGate = CreateCheckpointedInputGate(3, sequence);

        // data after first checkpoint
        CheckNext(sequence[0..3]);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[3..6]);
        Assert.Equal(1, _inputGate.LatestCheckpointId);

        // alignment of second checkpoint
        CheckNext(sequence[6]);
        Assert.Equal(2L, _inputGate.LatestCheckpointId);
        CheckNext(sequence[7..9]);

        // first end-of-partition encountered: checkpoint will not be completed
        CheckNext(sequence[9]);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[10..13]);
    }

    [Fact]
    public void TestSingleChannelAbortCheckpoint()
    {
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBarrier(2, 0),
            CreateBuffer(0),
            CreateCancellationBarrier(4, 0),
            CreateBarrier(5, 0),
            CreateBuffer(0),
            CreateCancellationBarrier(6, 0),
            CreateBuffer(0)
        ];
        var toNotify = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(1, sequence, toNotify);

        toNotify.NextExpectedCheckpointId = 1;
        CheckNext(sequence[0..2]);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
        Assert.Empty(_mockInputGate.BlockedChannels);

        toNotify.NextExpectedCheckpointId = 2;
        CheckNext(sequence[2..4]);
        Assert.Empty(_mockInputGate.BlockedChannels);

        toNotify.NextExpectedCheckpointId = 5;
        CheckNext(sequence[4..6]);
        Assert.Equal(4L, _inputGate.LatestCheckpointId);
        Assert.Equal(4, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
        CheckNext(sequence[6]);
        Assert.Equal(5L, _inputGate.LatestCheckpointId);
        Assert.Equal(4, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[7..10]);
        Assert.Equal(6L, _inputGate.LatestCheckpointId);
        Assert.Equal(6, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());

        Assert.Equal(3, toNotify.TriggeredCheckpointCounter);
        Assert.Equal(2, toNotify.AbortedCheckpointCounter);
    }

    [Fact]
    public void TestMultiChannelAbortCheckpoint()
    {
        BufferOrEvent[] sequence =
        [
            // some buffers and a successful checkpoint
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(2),

            // aborted on last barrier
            CreateBarrier(2, 0),
            CreateBarrier(2, 2),
            CreateBuffer(1),
            CreateCancellationBarrier(2, 1),

            // successful checkpoint
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(3, 1),
            CreateBarrier(3, 2),
            CreateBarrier(3, 0),

            // abort on first barrier
            CreateBuffer(0),
            CreateBuffer(1),
            CreateCancellationBarrier(4, 1),
            CreateBarrier(4, 2),
            CreateBuffer(2),
            CreateBarrier(4, 0),

            // another successful checkpoint
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(5, 2),
            CreateBarrier(5, 1),
            CreateBarrier(5, 0),
            CreateBuffer(0),
            CreateBuffer(1),

            // abort multiple cancellations and a barrier after the cancellations
            CreateCancellationBarrier(6, 1),
            CreateCancellationBarrier(6, 2),
            CreateBarrier(6, 0),

            CreateBuffer(0)
        ];
        var toNotify = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(3, sequence, toNotify);

        // pre checkpoint
        CheckNext(sequence[0..3]);

        // first successful checkpoint
        toNotify.NextExpectedCheckpointId = 1;
        CheckNext(sequence[3]);
        Assert.Equal([1], _mockInputGate.BlockedChannels);
        CheckNext(sequence[4]);
        Assert.Equal([1, 2], _mockInputGate.BlockedChannels);
        CheckNext(sequence[5..7]);
        AssertAlignmentDuration(3);
        Assert.Empty(_mockInputGate.BlockedChannels);

        CheckNext(sequence[7..9]);

        // alignment of second checkpoint
        CheckNext(sequence[9]);
        Assert.Equal([0], _mockInputGate.BlockedChannels);
        CheckNext(sequence[10]);
        Assert.Equal([0, 2], _mockInputGate.BlockedChannels);
        CheckNext(sequence[11]);

        // canceled checkpoint on last barrier
        CheckNext(sequence[12]);
        Assert.Equal(2, toNotify.LastCanceledCheckpointId);
        Assert.Empty(_mockInputGate.BlockedChannels);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        CheckNext(sequence[13..15]);

        // one more successful checkpoint
        toNotify.NextExpectedCheckpointId = 3;
        CheckNext(sequence[15..18]);
        AssertAlignmentDuration(2);
        Assert.Empty(_mockInputGate.BlockedChannels);
        CheckNext(sequence[18..20]);

        // this checkpoint gets immediately canceled
        CheckNext(sequence[20]);
        Assert.Equal(4, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
        CheckNext(sequence[21]);
        Assert.Empty(_mockInputGate.BlockedChannels);
        CheckNext(sequence[22..24]);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // some buffers
        CheckNext(sequence[24..27]);

        // a simple successful checkpoint
        toNotify.NextExpectedCheckpointId = 5;
        CheckNext(sequence[27..30]);
        AssertAlignmentDuration(2);
        Assert.Empty(_mockInputGate.BlockedChannels);
        CheckNext(sequence[30..32]);

        // this checkpoint gets immediately canceled
        CheckNext(sequence[32..34]);
        Assert.Equal(6, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
        CheckNext(sequence[34]);
        Assert.Empty(_mockInputGate.BlockedChannels);
        CheckNext(sequence[35]);

        Assert.Equal(3, toNotify.TriggeredCheckpointCounter);
        Assert.Equal(3, toNotify.AbortedCheckpointCounter);
    }

    /// <summary>
    /// This tests where a checkpoint barriers meets a canceled checkpoint.
    ///
    /// <para>The newer checkpoint barrier must not try to cancel the already canceled checkpoint.</para>
    /// </summary>
    [Fact]
    public void TestAbortOnCanceledBarriers()
    {
        BufferOrEvent[] sequence =
        [
            // starting a checkpoint
            CreateBuffer(1),
            CreateBarrier(1, 1),
            CreateBuffer(2),
            CreateBuffer(0),

            // cancel the initial checkpoint
            CreateCancellationBarrier(1, 0),

            // receiving a buffer
            CreateBuffer(1),

            // starting a new checkpoint
            CreateBarrier(2, 1),

            // some more buffers
            CreateBuffer(2),
            CreateBuffer(0),

            // ignored barrier - already canceled and moved to next checkpoint
            CreateBarrier(1, 2),

            // some more buffers
            CreateBuffer(0),
            CreateBuffer(2),

            // complete next checkpoint regularly
            CreateBarrier(2, 0),
            CreateBarrier(2, 2),

            // some more buffers
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2)
        ];
        var toNotify = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(3, sequence, toNotify);

        CheckNext(sequence[0]);

        // starting first checkpoint
        CheckNext(sequence[1..4]);

        // cancelled by cancellation barrier
        CheckNext(sequence[4..6]);
        Assert.Equal(1, toNotify.LastCanceledCheckpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier,
            toNotify.CheckpointFailureReason);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // the next checkpoint alignment
        CheckNext(sequence[6..9]);

        // ignored barrier and unblock channel directly
        CheckNext(sequence[9]);
        Assert.Equal([1], _mockInputGate.BlockedChannels);
        CheckNext(sequence[10..12]);

        // checkpoint 2 done
        toNotify.NextExpectedCheckpointId = 2;
        CheckNext(sequence[12..14]);
        AssertAlignmentDuration(7);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // trailing data
        CheckNext(sequence[14..17]);

        Assert.Equal(1, toNotify.TriggeredCheckpointCounter);
        Assert.Equal(1, toNotify.AbortedCheckpointCounter);
    }

    /// <summary>
    /// This tests the where a cancellation barrier is received for a checkpoint already canceled due to
    /// receiving a newer checkpoint barrier.
    /// </summary>
    [Fact]
    public void TestIgnoreCancelBarrierIfCheckpointSubsumed()
    {
        BufferOrEvent[] sequence =
        [
            // starting a checkpoint
            CreateBuffer(2),
            CreateBarrier(3, 1),
            CreateBarrier(3, 0),
            CreateBuffer(2),

            // newer checkpoint barrier cancels/subsumes pending checkpoint
            CreateBarrier(5, 2),

            // some queued buffers
            CreateBuffer(1),
            CreateBuffer(0),

            // cancel barrier the initial checkpoint /it is already canceled)
            CreateCancellationBarrier(3, 0),

            // some more buffers
            CreateBuffer(0),
            CreateBuffer(1),

            // complete next checkpoint regularly
            CreateBarrier(5, 0),
            CreateBarrier(5, 1),

            // some more buffers
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2)
        ];
        var toNotify = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(3, sequence, toNotify);

        CheckNext(sequence[0]);

        // beginning of first checkpoint
        CheckNext(sequence[1..4]);

        // future barrier aborts checkpoint
        Assert.Equal([0, 1], _mockInputGate.BlockedChannels);
        CheckNext(sequence[4]);
        Assert.Equal(3, toNotify.LastCanceledCheckpointId);
        Assert.Equal(CheckpointFailureReason.CheckpointDeclinedSubsumed, toNotify.CheckpointFailureReason);
        Assert.Equal([2], _mockInputGate.BlockedChannels);
        CheckNext(sequence[5..7]);

        // alignment of next checkpoint
        CheckNext(sequence[7..10]);

        // checkpoint finished
        toNotify.NextExpectedCheckpointId = 5;
        CheckNext(sequence[10..12]);
        AssertAlignmentDuration(7);
        Assert.Empty(_mockInputGate.BlockedChannels);

        // remaining data
        CheckNext(sequence[12..15]);

        // check overall notifications
        Assert.Equal(1, toNotify.TriggeredCheckpointCounter);
        Assert.Equal(1, toNotify.AbortedCheckpointCounter);
    }

    [Fact]
    public void TestTriggerCheckpointsWithEndOfPartition()
    {
        BufferOrEvent[] sequence = [CreateBarrier(1, 0), CreateBarrier(1, 1), CreateEndOfPartition(2)];

        var validator = new ValidatingCheckpointHandler(-1L);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);

        Assert.Equal([1L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
        Assert.False(_inputGate.CheckpointBarrierHandler.IsCheckpointPending);
    }

    [Fact]
    public void TestDeduplicateChannelsWithBothBarrierAndEndOfPartition()
    {
        BufferOrEvent[] sequence =
        [
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateEndOfPartition(1),
            CreateBarrier(2, 2)
        ];

        var validator = new ValidatingCheckpointHandler(-1L);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence[0..3]);

        // Here the checkpoint should not be triggered.
        Assert.Equal(0, validator.TriggeredCheckpointCounter);
        Assert.Equal(0, validator.AbortedCheckpointCounter);

        // The last barrier aligned the pending checkpoint 2.
        CheckNext(sequence[3]);
        Assert.Equal([2L], validator.TriggeredCheckpoints);
        Assert.False(_inputGate.CheckpointBarrierHandler.IsCheckpointPending);
    }

    [Fact]
    public void TestTriggerCheckpointsAfterReceivedEndOfPartition()
    {
        BufferOrEvent[] sequence =
        [
            CreateEndOfPartition(2),
            CreateBarrier(6, 0),
            CreateBarrier(6, 1),
            CreateEndOfPartition(1),
            CreateBarrier(7, 0)
        ];

        var validator = new ValidatingCheckpointHandler(-1L);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);

        Assert.Equal([6L, 7L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
        Assert.False(_inputGate.CheckpointBarrierHandler.IsCheckpointPending);
    }

    private CheckpointedInputGate CreateCheckpointedInputGate(
        int numberOfChannels,
        BufferOrEvent[] sequence,
        ICheckpointableTask? toNotify = null,
        bool enableCheckpointsAfterTasksFinish = true)
    {
        _mockInputGate = new MockInputGate(numberOfChannels, sequence);
        return new CheckpointedInputGate(
            _mockInputGate,
            SingleCheckpointBarrierHandler.Aligned(
                "Testing",
                toNotify ?? new TestCheckpointableTask(),
                _clock,
                numberOfChannels,
                (_, _) => () => { },
                enableCheckpointsAfterTasksFinish,
                _mockInputGate),
            new SyncMailboxExecutor());
    }

    /// <summary>Checks that the gate returns these elements next.</summary>
    private void CheckNext(params BufferOrEvent[] expected)
    {
        foreach (BufferOrEvent next in expected)
        {
            Assert.Same(next, _inputGate.PollNext());
            _clock.AdvanceTime(TimeSpan.FromMilliseconds(1));
        }
    }

    private void AssertAlignmentDuration(int numElements) =>
        Assert.Equal(numElements * 1_000_000L, _inputGate.GetAlignmentDurationNanos());
}
