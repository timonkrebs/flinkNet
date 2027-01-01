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
public sealed class CheckpointBarrierTrackerTest : IDisposable
{
    // One millisecond passes for each buffer and event.
    private readonly ManualClock _clock = new();

    private CheckpointedInputGate _inputGate = null!;

    public void Dispose()
    {
        Assert.Null(_inputGate.PollNext());
        Assert.True(_inputGate.IsFinished);

        _inputGate.Dispose();
    }

    [Fact]
    public void TestSingleChannelNoBarriers()
    {
        BufferOrEvent[] sequence = [CreateBuffer(0), CreateBuffer(0), CreateBuffer(0)];
        _inputGate = CreateCheckpointedInputGate(1, sequence);

        CheckNext(sequence);
    }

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
            CreateBuffer(3),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(2)
        ];
        _inputGate = CreateCheckpointedInputGate(4, sequence);

        CheckNext(sequence);
    }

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
            CreateBuffer(0)
        ];
        var validator = new CheckpointSequenceValidator(1, 2, 3, 4, 5, 6);
        _inputGate = CreateCheckpointedInputGate(1, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    [Fact]
    public void TestSingleChannelWithSkippedBarriers()
    {
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBarrier(3, 0),
            CreateBuffer(0),
            CreateBarrier(4, 0),
            CreateBarrier(6, 0),
            CreateBuffer(0),
            CreateBarrier(7, 0),
            CreateBuffer(0),
            CreateBarrier(10, 0),
            CreateBuffer(0)
        ];
        var validator = new CheckpointSequenceValidator(1, 3, 4, 6, 7, 10);
        _inputGate = CreateCheckpointedInputGate(1, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    [Fact]
    public void TestMultiChannelWithBarriers()
    {
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateBarrier(2, 2),
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 2),
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 0),
            CreateBarrier(3, 1),
            CreateBarrier(4, 1),
            CreateBarrier(4, 2),
            CreateBarrier(4, 0),
            CreateBuffer(0)
        ];
        var validator = new CheckpointSequenceValidator(1, 2, 3, 4);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    [Fact]
    public void TestMultiChannelSkippingCheckpoints()
    {
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBuffer(0),
            CreateBarrier(1, 1),
            CreateBarrier(1, 2),
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(1, 0),
            CreateBuffer(0),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateBarrier(2, 2),
            CreateBuffer(2),
            CreateBuffer(2),
            CreateBarrier(3, 2),
            CreateBuffer(2),
            CreateBuffer(2),

            // jump to checkpoint 4
            CreateBarrier(4, 0),
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(4, 1),
            CreateBuffer(1),
            CreateBarrier(4, 2),
            CreateBuffer(0)
        ];
        var validator = new CheckpointSequenceValidator(1, 2, 4);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    /// <summary>
    /// This test validates that the barrier tracker does not immediately discard a pending checkpoint as soon
    /// as it sees a barrier from a later checkpoint from some channel.
    ///
    /// <para>This behavior is crucial, otherwise topologies where different inputs have different latency
    /// (and that latency is close to or higher than the checkpoint interval) may skip many checkpoints, or
    /// fail to complete a checkpoint all together.</para>
    /// </summary>
    [Fact]
    public void TestCompleteCheckpointsOnLateBarriers()
    {
        BufferOrEvent[] sequence =
        [
            // checkpoint 2
            CreateBuffer(1),
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBarrier(2, 1),
            CreateBarrier(2, 0),
            CreateBarrier(2, 2),

            // incomplete checkpoint 3
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBarrier(3, 1),
            CreateBarrier(3, 2),

            // some barriers from checkpoint 4
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBarrier(4, 2),
            CreateBarrier(4, 1),
            CreateBuffer(1),
            CreateBuffer(2),

            // last barrier from checkpoint 3
            CreateBarrier(3, 0),

            // complete checkpoint 4
            CreateBuffer(0),
            CreateBarrier(4, 0),

            // regular checkpoint 5
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(5, 1),
            CreateBuffer(0),
            CreateBarrier(5, 0),
            CreateBuffer(1),
            CreateBarrier(5, 2),

            // checkpoint 6 (incomplete),
            CreateBuffer(1),
            CreateBarrier(6, 1),
            CreateBuffer(0),
            CreateBarrier(6, 0),

            // checkpoint 7, with early barriers for checkpoints 8 and 9
            CreateBuffer(1),
            CreateBarrier(7, 1),
            CreateBuffer(0),
            CreateBarrier(7, 2),
            CreateBuffer(2),
            CreateBarrier(8, 2),
            CreateBuffer(0),
            CreateBarrier(8, 1),
            CreateBuffer(1),
            CreateBarrier(9, 1),

            // complete checkpoint 7, first barriers from checkpoint 10
            CreateBarrier(7, 0),
            CreateBuffer(0),
            CreateBarrier(9, 2),
            CreateBuffer(2),
            CreateBarrier(10, 2),

            // complete checkpoint 8 and 9
            CreateBarrier(8, 0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(9, 0),

            // trailing data
            CreateBuffer(1),
            CreateBuffer(0),
            CreateBuffer(2),

            // complete checkpoint 10
            CreateBarrier(10, 0),
            CreateBarrier(10, 1),
        ];
        var validator = new CheckpointSequenceValidator(2, 3, 4, 5, 7, 8, 9, 10);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    [Fact]
    public async Task TestNextFirstCheckpointBarrierOvertakesCancellationBarrier()
    {
        BufferOrEvent[] sequence =
        [
            // start checkpoint 1
            CreateBarrier(1, 1),

            // start checkpoint 2(just suppose checkpoint 1 was canceled)
            CreateBarrier(2, 1),

            // cancellation barrier of checkpoint 1
            CreateCancellationBarrier(1, 0),

            // finish the checkpoint 2
            CreateBarrier(2, 0)
        ];

        var validator = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence);

        Assert.Equal(2_000_000L, await validator.LastAlignmentDurationNanos!.OrTimeout());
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
            CreateCancellationBarrier(4, 0),
            CreateBarrier(5, 0),
            CreateBuffer(0),
            CreateCancellationBarrier(6, 0),
            CreateBuffer(0)
        ];
        // negative values mean an expected cancellation call!
        var validator = new CheckpointSequenceValidator(1, 2, -4, 5, -6);
        _inputGate = CreateCheckpointedInputGate(1, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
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
            CreateBuffer(2),
            CreateBuffer(1),
            CreateBarrier(1, 0),

            // aborted on last barrier
            CreateBuffer(0),
            CreateBuffer(2),
            CreateBarrier(2, 0),
            CreateBarrier(2, 2),
            CreateBuffer(0),
            CreateBuffer(2),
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
            CreateBuffer(0),
            CreateBarrier(4, 0),

            // another successful checkpoint
            CreateBuffer(0),
            CreateBuffer(1),
            CreateBuffer(2),
            CreateBarrier(5, 2),
            CreateBarrier(5, 1),
            CreateBarrier(5, 0),

            // abort multiple cancellations and a barrier after the cancellations
            CreateBuffer(0),
            CreateBuffer(1),
            CreateCancellationBarrier(6, 1),
            CreateCancellationBarrier(6, 2),
            CreateBarrier(6, 0),
            CreateBuffer(0)
        ];
        // negative values mean an expected cancellation call!
        var validator = new CheckpointSequenceValidator(1, -2, 3, -4, 5, -6);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
    }

    /// <summary>
    /// Tests that each checkpoint is only aborted once in case of an interleaved cancellation barrier arrival
    /// of two consecutive checkpoints.
    /// </summary>
    [Fact]
    public void TestInterleavedCancellationBarriers()
    {
        BufferOrEvent[] sequence =
        [
            CreateBarrier(1L, 0),
            CreateCancellationBarrier(2L, 0),
            CreateCancellationBarrier(1L, 1),
            CreateCancellationBarrier(2L, 1),
            CreateCancellationBarrier(1L, 2),
            CreateCancellationBarrier(2L, 2),
            CreateBuffer(0)
        ];
        var validator = new CheckpointSequenceValidator(-1, -2);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);
        Assert.True(validator.IsComplete);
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

        Assert.Equal(2_000_000L, _inputGate.CheckpointStartDelayNanos);
        Assert.Equal(5_000_000L, await handler.LastAlignmentDurationNanos!.OrTimeout());
        Assert.Equal(3L * bufferSize, await handler.LastBytesProcessedDuringAlignment!.OrTimeout());
    }

    [Fact]
    public async Task TestSingleChannelMetrics()
    {
        const int bufferSize = 100;
        const long checkpointId = 1;
        BufferOrEvent[] sequence =
        [
            CreateBuffer(0, bufferSize),
            CreateBuffer(0, bufferSize),
            CreateBarrier(checkpointId, 0, timestamp: 1),
            CreateBuffer(0, bufferSize),
            CreateEndOfPartition(0)
        ];
        var handler = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(1, sequence, handler);

        CheckNext(sequence);

        Assert.Equal(1_000_000L, _inputGate.CheckpointStartDelayNanos);
        Assert.Equal(0L, await handler.LastAlignmentDurationNanos!.OrTimeout());
        Assert.Equal(0L, await handler.LastBytesProcessedDuringAlignment!.OrTimeout());
    }

    [Fact]
    public void TestTriggerCheckpointsWithEndOfPartition()
    {
        BufferOrEvent[] sequence =
        [
            CreateBarrier(1, 0),
            CreateBarrier(2, 0),
            CreateBarrier(2, 1),
            CreateBarrier(3, 0),
            CreateBarrier(4, 0),
            CreateBarrier(4, 1),
            CreateBarrier(5, 1),
            CreateEndOfPartition(2)
        ];

        var validator = new ValidatingCheckpointHandler(4);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        var checkpointBarrierTracker = (CheckpointBarrierTracker)_inputGate.CheckpointBarrierHandler;

        CheckNext(sequence);

        // Only checkpoints 4 is triggered and the previous checkpoints are ignored.
        Assert.Equal([4L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
        Assert.Equal([5L], checkpointBarrierTracker.GetPendingCheckpointIds());
        Assert.Equal(2, checkpointBarrierTracker.NumOpenChannels);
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

        var validator = new ValidatingCheckpointHandler(-1);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence[0..3]);

        // Here the checkpoint should not be triggered.
        Assert.Equal(0, validator.TriggeredCheckpointCounter);
        Assert.Equal(0, validator.AbortedCheckpointCounter);

        // The last barrier aligned the pending checkpoint 2.
        CheckNext(sequence[3]);
        Assert.Equal([2L], validator.TriggeredCheckpoints);
    }

    [Fact]
    public void TestTriggerCheckpointsAfterReceivedEndOfPartition()
    {
        BufferOrEvent[] sequence =
        [
            CreateEndOfPartition(2),
            CreateBarrier(5, 0),
            CreateBarrier(6, 0),
            CreateBarrier(6, 1),
            CreateEndOfPartition(1),
            CreateBarrier(7, 0)
        ];

        var validator = new ValidatingCheckpointHandler(-1);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);

        Assert.Equal([6L, 7L], validator.TriggeredCheckpoints);
        Assert.Equal(0, validator.AbortedCheckpointCounter);
    }

    [Fact]
    public void TestNoFastPathWithChannelFinishedDuringCheckpoints()
    {
        BufferOrEvent[] sequence = [CreateBarrier(1, 0), CreateEndOfPartition(0), CreateBarrier(1, 1)];

        var validator = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence);

        // The last barrier should finish the pending checkpoint instead of trigger a "new" one.
        Assert.Equal(1, validator.TriggeredCheckpointCounter);
        Assert.False(_inputGate.CheckpointBarrierHandler.IsCheckpointPending);
    }

    [Fact]
    public void TestCompleteAndRemoveAbortedCheckpointWithEndOfPartition()
    {
        BufferOrEvent[] sequence =
        [
            CreateCancellationBarrier(4, 0),
            CreateBarrier(4, 1),
            CreateBarrier(5, 1),
            CreateEndOfPartition(2)
        ];

        var validator = new ValidatingCheckpointHandler(-1);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        var checkpointBarrierTracker = (CheckpointBarrierTracker)_inputGate.CheckpointBarrierHandler;

        CheckNext(sequence);

        Assert.Equal(1, validator.AbortedCheckpointCounter);
        Assert.Equal(4L, validator.LastCanceledCheckpointId);
        Assert.Equal(0, validator.TriggeredCheckpointCounter);
        Assert.Equal([5L], checkpointBarrierTracker.GetPendingCheckpointIds());
        Assert.Equal(2, checkpointBarrierTracker.NumOpenChannels);
    }

    [Fact]
    public void TestAbortCheckpointsAfterEndOfPartitionReceived()
    {
        BufferOrEvent[] sequence =
        [
            CreateEndOfPartition(2),
            CreateBarrier(5, 0),
            CreateBarrier(6, 0),
            CreateCancellationBarrier(6, 1),
            CreateEndOfPartition(1),
            CreateCancellationBarrier(7, 0)
        ];

        var validator = new ValidatingCheckpointHandler(-1);
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);

        CheckNext(sequence);

        Assert.Equal([5L, 6L, 7L], validator.AbortedCheckpoints);
        Assert.Equal(0, validator.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestNoFastPathWithChannelFinishedDuringCheckpointsCancel()
    {
        BufferOrEvent[] sequence =
            [CreateBarrier(1, 0), CreateEndOfPartition(0), CreateCancellationBarrier(1, 1)];

        var checkpointHandler = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(2, sequence, checkpointHandler);

        CheckNext(sequence);

        Assert.Equal(1, checkpointHandler.LastCanceledCheckpointId);
        // If go with the fast path, the pending checkpoint would not be removed normally.
        Assert.False(_inputGate.CheckpointBarrierHandler.IsCheckpointPending);
    }

    [Fact]
    public async Task TestTwoLastBarriersOneByOne()
    {
        BufferOrEvent[] sequence =
        [
            // start checkpoint 1
            CreateBarrier(1, 1),

            // start checkpoint 2
            CreateBarrier(2, 1),

            // finish the checkpoint 1
            CreateBarrier(1, 0),

            // finish the checkpoint 2
            CreateBarrier(2, 0)
        ];

        var validator = new ValidatingCheckpointHandler();
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence);

        Assert.Equal(2_000_000L, await validator.LastAlignmentDurationNanos!.OrTimeout());
    }

    // Not in Java.
    [Fact]
    public void TestTracksLimitedNumberOfCheckpoints()
    {
        var validator = new ValidatingCheckpointHandler();
        BufferOrEvent[] sequence =
        [
            .. Enumerable.Range(1, 52).Select(id => CreateBarrier(id, 0)),
            CreateBarrier(2, 1),
            CreateBarrier(3, 1),
        ];
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence[..^2]);
        Assert.Equal(Enumerable.Range(3, 50).Select(id => (long)id), GetPendingCheckpointIds());
        Assert.Equal(52, _inputGate.LatestCheckpointId);

        // The second checkpoint has been forgotten.
        CheckNext(sequence[^2]);
        Assert.Empty(validator.TriggeredCheckpoints);
        CheckNext(sequence[^1]);
        Assert.Equal([3L], validator.TriggeredCheckpoints);
        Assert.Equal(49, GetPendingCheckpointIds().Count);
    }

    // Not in Java.
    [Fact]
    public void TestRemembersCancelledCheckpointUntilAllChannelsHaveSentIt()
    {
        var validator = new ValidatingCheckpointHandler();
        BufferOrEvent[] sequence =
        [
            CreateBarrier(1, 0),
            CreateCancellationBarrier(1, 1),
            CreateCancellationBarrier(3, 0),
            CreateBarrier(2, 1),
            CreateBarrier(3, 1),
            CreateBarrier(3, 2),
        ];
        _inputGate = CreateCheckpointedInputGate(3, sequence, validator);
        Assert.Equal(-1, _inputGate.LatestCheckpointId);

        CheckNext(sequence[..2]);
        Assert.Equal([1L], validator.AbortedCheckpoints);
        Assert.Equal([1L], GetPendingCheckpointIds());

        // The first checkpoint is not aborted again, and the second one is too old.
        CheckNext(sequence[2..5]);
        Assert.Equal([1L, 3L], validator.AbortedCheckpoints);
        Assert.Equal([3L], GetPendingCheckpointIds());
        CheckNext(sequence[5]);
        Assert.Empty(GetPendingCheckpointIds());
        Assert.Empty(validator.TriggeredCheckpoints);
    }

    // Not in Java.
    [Fact]
    public void TestCancellationWithSingleChannelLeavesNothingPending()
    {
        var validator = new ValidatingCheckpointHandler();
        BufferOrEvent[] sequence = [CreateBarrier(1, 0), CreateCancellationBarrier(2, 0), CreateBarrier(3, 0)];
        _inputGate = CreateCheckpointedInputGate(1, sequence, validator);

        CheckNext(sequence[..2]);
        validator.NextExpectedCheckpointId = 3;
        CheckNext(sequence[2]);
        Assert.Equal([2L], validator.AbortedCheckpoints);
        Assert.Equal([1L, 3L], validator.TriggeredCheckpoints);
        Assert.Empty(GetPendingCheckpointIds());
        Assert.Equal(0, _inputGate.GetAlignmentDurationNanos());
    }

    // Not in Java.
    [Fact]
    public void TestCancellationOfLastOpenChannelEndsAlignment()
    {
        var validator = new ValidatingCheckpointHandler();
        BufferOrEvent[] sequence =
            [CreateBarrier(1, 0), CreateEndOfPartition(0), CreateCancellationBarrier(2, 1)];
        _inputGate = CreateCheckpointedInputGate(2, sequence, validator);

        CheckNext(sequence[..2]);
        Assert.True(_inputGate.CheckpointBarrierHandler.IsDuringAlignment);
        CheckNext(sequence[2]);
        Assert.Equal([2L], validator.AbortedCheckpoints);
        Assert.False(_inputGate.CheckpointBarrierHandler.IsDuringAlignment);
    }

    // Not in Java.
    [Fact]
    public void TestEndOfPartitionAbortsPendingCheckpointsIfTheyNeedAllTasks()
    {
        var validator = new ValidatingCheckpointHandler();
        BufferOrEvent[] sequence =
        [
            CreateBarrier(1, 0),
            CreateBarrier(2, 0),
            CreateCancellationBarrier(1, 1),
            CreateEndOfPartition(1),
        ];
        _inputGate = CreateCheckpointedInputGate(
            3, sequence, validator, enableCheckpointAfterTasksFinished: false);

        CheckNext(sequence);
        Assert.Equal([1L, 2L], validator.AbortedCheckpoints);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedInputEndOfStream, validator.CheckpointFailureReason);
        Assert.Empty(GetPendingCheckpointIds());
        Assert.False(_inputGate.CheckpointBarrierHandler.IsDuringAlignment);
    }

    private IReadOnlyList<long> GetPendingCheckpointIds() =>
        ((CheckpointBarrierTracker)_inputGate.CheckpointBarrierHandler).GetPendingCheckpointIds();

    private CheckpointedInputGate CreateCheckpointedInputGate(
        int numberOfChannels,
        BufferOrEvent[] sequence,
        ICheckpointableTask? toNotify = null,
        bool enableCheckpointAfterTasksFinished = true) =>
        new(
            new MockInputGate(numberOfChannels, sequence),
            new CheckpointBarrierTracker(
                numberOfChannels,
                toNotify ?? new TestCheckpointableTask(),
                _clock,
                enableCheckpointAfterTasksFinished),
            new SyncMailboxExecutor());

    /// <summary>Checks that the gate returns these elements next.</summary>
    private void CheckNext(params BufferOrEvent[] expected)
    {
        foreach (BufferOrEvent next in expected)
        {
            Assert.Same(next, _inputGate.PollNext());
            _clock.AdvanceTime(TimeSpan.FromMilliseconds(1));
        }
    }
}
