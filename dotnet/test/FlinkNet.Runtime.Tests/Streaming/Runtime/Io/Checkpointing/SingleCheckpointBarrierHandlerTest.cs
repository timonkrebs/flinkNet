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
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Tests in which order <see cref="SingleCheckpointBarrierHandler"/> calls the inputs and the task.
/// Not in Java, where only tests with a whole input gate cover it.</summary>
public class SingleCheckpointBarrierHandlerTest
{
    private const long Timeout = 100;

    private static readonly CheckpointOptions Aligned = CheckpointOptions.AlignedNoTimeout(
        CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    private static readonly CheckpointOptions Timeoutable = CheckpointOptions.AlignedWithTimeout(
        CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, Timeout);

    private static readonly CheckpointOptions Unaligned =
        CheckpointOptions.Unaligned(CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    private readonly List<string> _calls = [];
    private readonly ClockWithDelayedActions _clock = new();
    private readonly TestSubtaskCheckpointCoordinator _coordinator;
    private readonly TestInput _input;

    /// <summary>When each checkpoint was started.</summary>
    private readonly Dictionary<long, long> _timestamps = [];

    private CheckpointException? _errorOnInit;

    public SingleCheckpointBarrierHandlerTest()
    {
        _input = new TestInput(_calls);
        _coordinator = new TestSubtaskCheckpointCoordinator(IChannelStateWriter.NoOp)
        {
            OnInitInputsCheckpoint = (id, options) =>
            {
                if (_errorOnInit is not null)
                {
                    throw _errorOnInit;
                }

                _calls.Add(Describe("init", id, options));
            },
        };
    }

    [Fact]
    public void TestAlignedCheckpoint()
    {
        using SingleCheckpointBarrierHandler handler = CreateAligned(2);

        SendBarrier(handler, 1, 0, Timeoutable);
        AssertCalls("block 0");
        Assert.True(handler.IsCheckpointPending);
        SendBarrier(handler, 1, 1, Timeoutable);
        AssertCalls("block 1", "trigger 1", "resume 0", "resume 1");
        Assert.False(handler.IsCheckpointPending);

        // It never switches to unaligned checkpoints.
        Assert.Equal(0, _clock.NumTimers);
        Assert.Throws<InvalidOperationException>(() => SendBarrier(handler, 2, 0, Unaligned));
    }

    [Fact]
    public void TestAlternatingCheckpointThatStaysAligned()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(3);

        SendBarrier(handler, 1, 0, Timeoutable);
        AssertCalls("block 0");
        Assert.Equal(1, _clock.NumTimers);

        // The time is not over yet.
        _clock.AdvanceTimeWithoutRunningCallables(Timeout);
        SendBarrier(handler, 1, 1, Timeoutable);
        AssertCalls("block 1");
        SendBarrier(handler, 1, 2, Timeoutable);
        AssertCalls("block 2", "init 1", "trigger 1", "resume 0", "resume 1", "resume 2");
        Assert.Equal(1, _clock.NumCancelledTimers);
        handler.Dispose();
        Assert.Equal(1, _clock.NumCancelledTimers);
    }

    [Fact]
    public void TestAlternatingCheckpointThatTimesOut()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(3);

        SendAnnouncement(handler, 1, 0, 5);
        SendAnnouncement(handler, 1, 1, 6);
        SendAnnouncement(handler, 1, 2, 7);
        SendBarrier(handler, 1, 0, Timeoutable);
        AssertCalls("block 0");

        _clock.AdvanceTime(Timeout + 1);
        AssertCalls("prioritize 1@6", "prioritize 2@7", "init 1 unaligned", "start 1", "trigger 1 unaligned");

        // One barrier could be converted, the other one could not.
        SendBarrier(handler, 1, 1, Unaligned);
        AssertCalls();
        SendBarrier(handler, 1, 2, Timeoutable);
        AssertCalls("block 2", "stop 1", "resume 0", "resume 2");

        // The timer has fired, so there is nothing to cancel.
        Assert.Equal(0, _clock.NumCancelledTimers);

        // The next checkpoint is aligned again.
        SendBarrier(handler, 2, 0, Timeoutable);
        AssertCalls("block 0");
    }

    [Fact]
    public void TestAlternatingCheckpointTimesOutWhenBarrierIsReceived()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(3);

        SendBarrier(handler, 1, 0, Timeoutable);
        _clock.AdvanceTimeWithoutRunningCallables(Timeout + 1);
        SendBarrier(handler, 1, 1, Timeoutable);
        AssertCalls("block 0", "block 1", "init 1 unaligned", "start 1", "trigger 1 unaligned");
        SendBarrier(handler, 1, 2, Unaligned);
        AssertCalls("stop 1", "resume 0", "resume 1");
    }

    [Fact]
    public void TestAlternatingCheckpointTimesOutWhenChannelEnds()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(3);

        SendBarrier(handler, 1, 0, Timeoutable);
        _clock.AdvanceTimeWithoutRunningCallables(Timeout + 1);
        EndPartition(handler, 1);
        AssertCalls("block 0", "init 1 unaligned", "start 1", "trigger 1 unaligned");
        EndPartition(handler, 2);
        AssertCalls("stop 1", "resume 0");
    }

    [Fact]
    public void TestAlternatingCheckpointIsCompleteWhenLastChannelEnds()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(3);

        SendBarrier(handler, 1, 0, Timeoutable);
        EndPartition(handler, 1);
        AssertCalls("block 0");
        EndPartition(handler, 2);
        AssertCalls("init 1", "trigger 1", "resume 0");
        Assert.Equal(1, handler.NumOpenChannels);
    }

    [Fact]
    public void TestUnalignedCheckpointWithAlignedBarriers()
    {
        using SingleCheckpointBarrierHandler handler = CreateUnaligned(2);

        for (long checkpointId = 1; checkpointId <= 3; checkpointId++)
        {
            SendBarrier(handler, checkpointId, 0, Aligned);
            AssertCalls(
                "block 0",
                $"init {checkpointId} unaligned",
                $"start {checkpointId}",
                $"trigger {checkpointId} unaligned");
            SendBarrier(handler, checkpointId, 1, Unaligned);
            AssertCalls($"stop {checkpointId}", "resume 0");
        }
    }

    [Fact]
    public void TestUnalignedCheckpointWithSingleChannel()
    {
        using SingleCheckpointBarrierHandler handler = CreateUnaligned(1);

        SendBarrier(handler, 1, 0, Unaligned);
        AssertCalls("init 1 unaligned", "start 1", "trigger 1 unaligned", "stop 1");
        SendAnnouncement(handler, 2, 0, 5);
        AssertCalls("prioritize 0@5");
    }

    /// <summary>A barrier of the JobManager doesn't come from the network, so there is no channel to
    /// block.</summary>
    [Fact]
    public void TestBarrierOfJobManagerDoesNotBlockChannel()
    {
        using SingleCheckpointBarrierHandler aligned = CreateAligned(2);
        SendBarrier(aligned, 1, 0, Aligned, isRpcTriggered: true);
        SendBarrier(aligned, 1, 1, Aligned, isRpcTriggered: true);
        AssertCalls("trigger 1");

        using SingleCheckpointBarrierHandler alternating = CreateAlternating(2);
        SendBarrier(alternating, 1, 0, Aligned, isRpcTriggered: true);
        SendBarrier(alternating, 1, 1, Aligned, isRpcTriggered: true);
        AssertCalls("init 1", "trigger 1");

        using SingleCheckpointBarrierHandler unaligned = CreateUnaligned(2);
        SendBarrier(unaligned, 1, 0, Aligned, isRpcTriggered: true);
        SendBarrier(unaligned, 1, 1, Aligned, isRpcTriggered: true);
        AssertCalls("init 1 unaligned", "start 1", "trigger 1 unaligned", "stop 1");
    }

    /// <summary>A channel that has ended can't be resumed, and its events don't matter anymore.</summary>
    [Fact]
    public void TestEndedChannelIsForgotten()
    {
        using (SingleCheckpointBarrierHandler aligned = CreateAligned(2))
        {
            SendBarrier(aligned, 1, 0, Aligned);
            EndPartition(aligned, 0);
            SendBarrier(aligned, 1, 1, Aligned);
            AssertCalls("block 0", "block 1", "trigger 1", "resume 1");
        }

        using (SingleCheckpointBarrierHandler unaligned = CreateUnaligned(2))
        {
            SendBarrier(unaligned, 1, 0, Aligned);
            EndPartition(unaligned, 0);
            SendBarrier(unaligned, 1, 1, Unaligned);
            AssertCalls("block 0", "init 1 unaligned", "start 1", "trigger 1 unaligned", "stop 1");
        }

        using SingleCheckpointBarrierHandler alternating = CreateAlternating(4);
        SendAnnouncement(alternating, 1, 0, 5);
        SendAnnouncement(alternating, 1, 1, 6);
        SendAnnouncement(alternating, 1, 2, 7);
        EndPartition(alternating, 0);
        SendBarrier(alternating, 1, 3, Timeoutable);
        EndPartition(alternating, 1);
        AssertCalls("block 3");
        _clock.AdvanceTime(Timeout + 1);
        AssertCalls("prioritize 2@7", "init 1 unaligned", "start 1", "trigger 1 unaligned");
    }

    [Fact]
    public void TestObsoleteBarriersAndAnnouncements()
    {
        using SingleCheckpointBarrierHandler handler = CreateAlternating(2);
        SendAnnouncement(handler, 2, 0, 5);

        // The sender waits after an aligned barrier until the channel is resumed.
        SendBarrier(handler, 1, 1, Aligned);
        AssertCalls("resume 1");
        SendBarrier(handler, 1, 1, Unaligned);
        SendAnnouncement(handler, 1, 1, 6);
        AssertCalls();

        _clock.AdvanceTime(Timeout + 1);
        AssertCalls("prioritize 0@5");

        // The announcement of a checkpoint that is over is also ignored.
        SendBarrier(handler, 2, 0, Unaligned);
        SendBarrier(handler, 2, 1, Unaligned);
        AssertCalls("init 2 unaligned", "start 2", "trigger 2 unaligned", "stop 2");
        SendAnnouncement(handler, 2, 0, 5);
        SendAnnouncement(handler, 3, 1, 9);
        _clock.AdvanceTime(Timeout + 1);
        AssertCalls("prioritize 1@9");
    }

    [Fact]
    public void TestCheckpointIsOnlyAbortedOnce()
    {
        using SingleCheckpointBarrierHandler handler = CreateAligned(3);
        SendBarrier(handler, 1, 0, Aligned);
        Task pending = handler.GetAllBarriersReceivedFuture(1);

        handler.ProcessCancellationBarrier(new CancelCheckpointMarker(1), Channel(1));
        AssertCalls("block 0", "resume 0", "abort 1 CheckpointDeclinedOnCancellationBarrier");
        Assert.IsType<CheckpointException>(pending.Exception!.InnerException);
        handler.ProcessCancellationBarrier(new CancelCheckpointMarker(1), Channel(2));
        AssertCalls();
        Assert.False(handler.IsCheckpointPending);
    }

    [Fact]
    public void TestCheckpointIsAbortedIfItCannotBeStarted()
    {
        _errorOnInit = new CheckpointException(CheckpointFailureReason.IoException);
        using SingleCheckpointBarrierHandler handler = CreateAlternating(2);

        SendBarrier(handler, 1, 0, Timeoutable);
        _clock.AdvanceTime(Timeout + 1);
        AssertCalls("block 0", "resume 0", "abort 1 IoException");

        SendBarrier(handler, 2, 0, Unaligned);
        AssertCalls("abort 2 IoException");
        Assert.False(handler.IsCheckpointPending);
    }

    [Fact]
    public void TestAllBarriersReceivedFuture()
    {
        using SingleCheckpointBarrierHandler handler = CreateAligned(2);
        var exception = Assert.Throws<InvalidOperationException>(WaitForUnknownCheckpoint);
        Assert.Equal("Checkpoint 2 has not been started at all", exception.Message);

        SendBarrier(handler, 2, 0, Aligned);
        Assert.True(handler.GetAllBarriersReceivedFuture(1).IsCompletedSuccessfully);
        Task future = handler.GetAllBarriersReceivedFuture(2);
        Assert.False(future.IsCompleted);
        Assert.Equal(
            "test: current checkpoint: 2, current aligned channels: 1, target channel count: 2",
            handler.ToString());
        SendBarrier(handler, 2, 1, Aligned);
        Assert.True(future.IsCompletedSuccessfully);

        // If all channels have ended, there is nothing to wait for.
        EndPartition(handler, 0);
        EndPartition(handler, 1);
        Assert.True(handler.GetAllBarriersReceivedFuture(3).IsCompletedSuccessfully);

        void WaitForUnknownCheckpoint() => handler.GetAllBarriersReceivedFuture(2);
    }

    [Fact]
    public async Task TestMetricsOfAlignment()
    {
        var target = new ValidatingCheckpointHandler();
        using SingleCheckpointBarrierHandler handler = CreateUnaligned(2, target);

        handler.AddProcessedBytes(1);
        SendBarrier(handler, 1, 0, Unaligned);
        handler.AddProcessedBytes(2);
        Task<long> firstDuration = target.LastAlignmentDurationNanos!;
        Assert.False(firstDuration.IsCompleted);
        Assert.True(handler.IsDuringAlignment);

        // The first checkpoint is replaced, so its alignment is over.
        _clock.AdvanceTime(3);
        SendBarrier(handler, 2, 0, Unaligned);
        Assert.Equal(0L, await firstDuration.OrTimeout());
        handler.AddProcessedBytes(4);
        _clock.AdvanceTime(5);
        SendBarrier(handler, 2, 1, Unaligned);
        Assert.Equal(5_000_000L, await target.LastAlignmentDurationNanos!.OrTimeout());
        Assert.Equal(4L, await target.LastBytesProcessedDuringAlignment!.OrTimeout());

        // The clock must not go back.
        SendBarrier(handler, 3, 0, Unaligned);
        _clock.AdvanceTimeWithoutRunningCallables(-1);
        Assert.Throws<InvalidOperationException>(() => SendBarrier(handler, 3, 1, Unaligned));
    }

    private void AssertCalls(params string[] expected)
    {
        Assert.Equal(expected, _calls);
        _calls.Clear();
    }

    private void SendBarrier(
        SingleCheckpointBarrierHandler handler,
        long checkpointId,
        int channelIndex,
        CheckpointOptions options,
        bool isRpcTriggered = false) =>
        handler.ProcessBarrier(
            new CheckpointBarrier(checkpointId, GetTimestamp(checkpointId), options),
            Channel(channelIndex),
            isRpcTriggered);

    private void SendAnnouncement(
        SingleCheckpointBarrierHandler handler, long checkpointId, int channelIndex, int sequenceNumber) =>
        handler.ProcessBarrierAnnouncement(
            new CheckpointBarrier(checkpointId, GetTimestamp(checkpointId), Timeoutable),
            sequenceNumber,
            Channel(channelIndex));

    private static void EndPartition(SingleCheckpointBarrierHandler handler, int channelIndex) =>
        handler.ProcessEndOfPartition(Channel(channelIndex));

    private static InputChannelInfo Channel(int channelIndex) => new(0, channelIndex);

    private long GetTimestamp(long checkpointId)
    {
        _timestamps.TryAdd(checkpointId, _clock.AbsoluteTimeMillis());
        return _timestamps[checkpointId];
    }

    private SingleCheckpointBarrierHandler CreateAligned(int numChannels) =>
        SingleCheckpointBarrierHandler.Aligned(
            "test",
            new RecordingTask(_calls),
            _clock,
            numChannels,
            _clock.RegisterTask,
            enableCheckpointAfterTasksFinished: true,
            _input);

    private SingleCheckpointBarrierHandler CreateAlternating(int numChannels) =>
        SingleCheckpointBarrierHandler.Alternating(
            "test",
            new RecordingTask(_calls),
            _coordinator,
            _clock,
            numChannels,
            _clock.RegisterTask,
            enableCheckpointAfterTasksFinished: true,
            _input);

    private SingleCheckpointBarrierHandler CreateUnaligned(
        int numChannels, ICheckpointableTask? target = null) =>
        SingleCheckpointBarrierHandler.Unaligned(
            "test",
            target ?? new RecordingTask(_calls),
            _coordinator,
            _clock,
            numChannels,
            _clock.RegisterTask,
            enableCheckpointAfterTasksFinished: true,
            _input);

    private static string Describe(string call, long checkpointId, CheckpointOptions options) =>
        $"{call} {checkpointId}{(options.IsUnalignedCheckpoint ? " unaligned" : "")}";

    private sealed class RecordingTask(List<string> calls) : TestCheckpointableTask
    {
        public override void TriggerCheckpointOnBarrier(
            CheckpointMetaData checkpointMetaData,
            CheckpointOptions checkpointOptions,
            CheckpointMetricsBuilder checkpointMetrics) =>
            calls.Add(Describe("trigger", checkpointMetaData.CheckpointId, checkpointOptions));

        public override void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause) =>
            calls.Add($"abort {checkpointId} {cause.CheckpointFailureReason}");
    }

    private sealed class TestInput(List<string> calls) : MockIndexedInputGate
    {
        public override void BlockConsumption(InputChannelInfo channelInfo) =>
            calls.Add($"block {channelInfo.InputChannelIdx}");

        public override void ResumeConsumption(InputChannelInfo channelInfo) =>
            calls.Add($"resume {channelInfo.InputChannelIdx}");

        public override void CheckpointStarted(CheckpointBarrier barrier)
        {
            Assert.True(barrier.CheckpointOptions.IsUnalignedCheckpoint);
            calls.Add($"start {barrier.Id}");
        }

        public override void CheckpointStopped(long cancelledCheckpointId) =>
            calls.Add($"stop {cancelledCheckpointId}");

        public override void ConvertToPriorityEvent(int channelIndex, int sequenceNumber) =>
            calls.Add($"prioritize {channelIndex}@{sequenceNumber}");
    }
}
