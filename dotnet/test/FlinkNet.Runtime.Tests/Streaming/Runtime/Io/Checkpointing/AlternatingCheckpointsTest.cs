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

using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Timing out aligned checkpoints tests.</summary>
public class AlternatingCheckpointsTest
{
    private static readonly CheckpointStorageLocationReference Default =
        CheckpointStorageLocationReference.Default;

    private static readonly SavepointType Savepoint = SavepointType.Savepoint(SavepointFormatType.Canonical);

    private static readonly CheckpointOptions Unaligned =
        CheckpointOptions.Unaligned(CheckpointType.Checkpoint, Default);

    private readonly ClockWithDelayedActions _clock = new();
    private readonly ValidatingCheckpointHandler _target = new();

    /// <summary>Upon subsuming (or canceling) a checkpoint, channels should be notified regardless of whether
    /// UC controller is currently being used or not. Otherwise, channels may not capture in-flight
    /// buffers.</summary>
    [Fact]
    public void TestChannelResetOnNewBarrier()
    {
        var stateWriter = new RecordingChannelStateWriter();
        using CheckpointedInputGate gate =
            CreateGate(2, isRemote: _ => true, new TestMailbox(), stateWriter);

        // using AC because UC would require ordering in gate while polling
        SendBarrier(0, _clock.RelativeTimeMillis(), Savepoint, gate, 0);
        GetChannel(gate, 0).OnBuffer(DataBuffer(1024)); // to be captured
        Send(Barrier(1, _clock.RelativeTimeMillis(), Unaligned), 1, gate);

        Assert.Single(stateWriter.AddedInput);
    }

    /// <summary>If a checkpoint announcement was processed from one channel and then UC-barrier arrives on
    /// another channel, this UC barrier should be processed by the UC controller.</summary>
    [Fact]
    public void TestSwitchToUnalignedByUpstream()
    {
        using CheckpointedInputGate gate = CreateGate(2);
        var aligned = new CheckpointBarrier(1, _clock.RelativeTimeMillis(), AlignedWithTimeout(int.MaxValue));

        // process announcement but not the barrier
        Send(EventSerializer.ToBuffer(new EventAnnouncement(aligned, 0), hasPriority: true), 0, gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        // pretend it came from upstream before the first (AC) barrier was picked up
        Send(EventSerializer.ToBuffer(aligned.AsUnaligned(), hasPriority: true), 1, gate);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestCheckpointHandling() => TestBarrierHandling(CheckpointType.Checkpoint);

    [Fact]
    public void TestSavepointHandling() => TestBarrierHandling(Savepoint);

    [Fact]
    public void TestAlternation()
    {
        const int numBarriers = 123;
        const int numChannels = 123;
        using CheckpointedInputGate gate = CreateGate(numChannels);

        for (int barrier = 0; barrier < numBarriers; barrier++)
        {
            ISnapshotType type = barrier % 2 == 0 ? CheckpointType.Checkpoint : Savepoint;
            for (int channel = 0; channel < numChannels; channel++)
            {
                SendBarrier(barrier, _clock.RelativeTimeMillis(), type, gate, channel);
            }
        }

        Assert.Equal(Enumerable.Range(0, numBarriers).Select(id => (long)id), _target.TriggeredCheckpoints);
    }

    [Fact]
    public void TestAlignedAfterTimedOut()
    {
        const long alignedCheckpointTimeout = 100L;
        using CheckpointedInputGate gate = CreateGate(1, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        AssertAnnouncement(gate);
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);
        AssertBarrier(gate);

        Assert.Equal(1, _target.TriggeredCheckpointCounter);
        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout, checkpointId: 2));
        AssertAnnouncement(gate);
        AssertBarrier(gate);

        Assert.Equal(
            [Unaligned, AlignedWithTimeout(alignedCheckpointTimeout)], _target.TriggeredCheckpointOptions);
    }

    [Fact]
    public void TestAlignedNeverTimeoutableCheckpoint()
    {
        using CheckpointedInputGate gate = CreateGate(2);

        Send(BarrierWithTimeout(int.MaxValue), 0, gate);
        SendData(1000, 1, gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        Send(BarrierWithTimeout(int.MaxValue), 1, gate);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestTimeoutAlignment()
    {
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());
        TestTimeoutBarrierOnTwoChannels(gate, 10);
    }

    [Fact]
    public void TestTimeoutAlignmentAfterProcessingBarrier()
    {
        using CheckpointedInputGate gate = CreateGate(3, isRemote: _ => true, new TestMailbox());

        Send(BarrierWithTimeout(int.MaxValue), 2, gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        TestTimeoutBarrierOnTwoChannels(gate, int.MaxValue);
    }

    /// <summary>This test tries to make sure that the first time out happens after processing <see
    /// cref="EventAnnouncement"/> but before/during processing the first <see
    /// cref="CheckpointBarrier"/>.</summary>
    [Fact]
    public void TestTimeoutAlignmentOnFirstBarrier()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        AssertAnnouncement(gate);
        AssertAnnouncement(gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        _clock.AdvanceTime(alignedCheckpointTimeout * 4);

        AssertBarrier(gate);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestTimeoutAlignmentBeforeFirstBarrier()
    {
        // given: Local channels.
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => false, new TestMailbox());

        // when: Aligned checkpoint timeout expired before the first barrier received.
        IBuffer checkpointBarrier = BarrierWithTimeout(alignedCheckpointTimeout);
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);

        GetTestChannel(gate, 0).Read(checkpointBarrier);

        // then: The UC is triggered as soon as the first barrier is received.
        AssertBarrier(gate);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestTimeoutAlignmentWhenLocalBarrierFirst()
    {
        // given: Gate with remote and local channels.
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(3, isRemote: channel => channel > 0, new TestMailbox());

        // when: Execute the first checkpoint when announcement received first.
        GetTestChannel(gate, 0).Read(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 2).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        AssertAnnouncement(gate);
        AssertAnnouncement(gate);
        AssertBarrier(gate);
        AssertBarrier(gate);
        AssertBarrier(gate);

        // then: The checkpoint executed successfully.
        Assert.Equal(1, _target.TriggeredCheckpointCounter);

        // given: The time in the future.
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);

        IBuffer checkpointBarrier = BarrierWithTimeout(alignedCheckpointTimeout, checkpointId: 2);

        // when: Execute the second checkpoint when barrier from local channel without announcement received
        // first.
        GetTestChannel(gate, 0).Read(checkpointBarrier.RetainBuffer());
        AssertBarrier(gate);

        // then: Nothing happens because the alignment timeout should only start after this barrier.
        Assert.Equal(1, _target.TriggeredCheckpointCounter);

        // when: Receiving the barrier from second channel(with/without) announcement after time more than
        // alignment timeout.
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);
        GetChannel(gate, 1).OnBuffer(Rewind(checkpointBarrier));
        AssertAnnouncement(gate);
        AssertBarrier(gate);

        // then: The checkpoint should started as unaligned.
        Assert.Equal(2, _target.TriggeredCheckpointCounter);
        Assert.True(_target.TriggeredCheckpointOptions[^1].IsUnalignedCheckpoint);
    }

    [Fact]
    public void TestActiveTimeoutAfterLocalBarrierPassiveTimeout()
    {
        const long alignedCheckpointTimeout = 10;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: channel => channel > 0, new TestMailbox());

        GetTestChannel(gate, 0).Read(BarrierWithTimeout(alignedCheckpointTimeout));
        GetTestChannel(gate, 0).Read(DataBuffer());
        AssertBarrier(gate);

        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        _clock.AdvanceTimeWithoutRunningCallables(alignedCheckpointTimeout + 1);

        // the announcement should passively time out causing the barriers to overtake the data buffers
        AssertAnnouncement(gate);

        // we simulate active time out firing after the passive one
        _clock.ExecuteCallables();
        AssertBarrier(gate);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
        AssertData(gate);
    }

    /// <summary>This test tries to make sure that the first time out happens after processing <see
    /// cref="EventAnnouncement"/> but before/during processing the first <see cref="CheckpointBarrier"/> of
    /// at least second checkpoint.</summary>
    [Fact]
    public void TestTimeoutAlignmentOnAnnouncementForSecondCheckpoint()
    {
        const int numChannels = 2;
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(numChannels, isRemote: _ => true, new TestMailbox());

        PerformFirstCheckpoint(numChannels, gate, alignedCheckpointTimeout);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);

        for (int i = 0; i < numChannels; i++)
        {
            GetChannel(gate, i).OnBuffer(DataBuffer());
            GetChannel(gate, i).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout, checkpointId: 2));
        }

        for (int i = 0; i < numChannels; i++)
        {
            AssertAnnouncement(gate);
        }

        Assert.Equal(1, _target.TriggeredCheckpointCounter);

        _clock.AdvanceTime(alignedCheckpointTimeout * 4);

        // the barrier should overtake the data buffers
        AssertBarrier(gate);
        Assert.Equal(2, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestPassiveTimeoutAlignmentOnAnnouncement()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());
        IBuffer checkpointBarrier = BarrierWithTimeout(alignedCheckpointTimeout);

        GetChannel(gate, 0).OnBuffer(checkpointBarrier.RetainBuffer());
        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        AssertAnnouncement(gate);
        AssertBarrier(gate);
        _clock.AdvanceTimeWithoutRunningCallables(alignedCheckpointTimeout * 4);
        GetChannel(gate, 1).OnBuffer(Rewind(checkpointBarrier));
        AssertAnnouncement(gate);

        AssertBarrier(gate);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestActiveTimeoutAlignmentOnFirstBarrier()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true);

        Send(BarrierWithTimeout(alignedCheckpointTimeout), 0, gate);

        _clock.AdvanceTime(alignedCheckpointTimeout + 1);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);
    }

    [Fact]
    public void TestAllChannelsUnblockedAfteralignedCheckpointTimeout()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2);
        var checkpointBarrier = new CheckpointBarrier(
            1, _clock.RelativeTimeMillis(), AlignedWithTimeout(alignedCheckpointTimeout));
        var announcement = new EventAnnouncement(checkpointBarrier, 0);

        // we set timer on announcement and test channels do not produce announcements by themselves
        Send(EventSerializer.ToBuffer(announcement, hasPriority: true), 0, gate);

        // emulate blocking channels on aligned barriers
        GetTestChannel(gate, 0).IsBlocked = true;
        Send(EventSerializer.ToBuffer(checkpointBarrier, hasPriority: false), 0, gate);

        _clock.AdvanceTime(alignedCheckpointTimeout + 1);
        Send(EventSerializer.ToBuffer(announcement, hasPriority: true), 1, gate);

        // emulate blocking channels on aligned barriers
        GetTestChannel(gate, 1).IsBlocked = true;
        Send(EventSerializer.ToBuffer(checkpointBarrier, hasPriority: false), 1, gate);

        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);
        Assert.False(GetTestChannel(gate, 0).IsBlocked);
        Assert.False(GetTestChannel(gate, 1).IsBlocked);
    }

    [Fact]
    public void TestNoActiveTimeoutAlignmentAfterLastBarrier()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2);

        Send(BarrierWithTimeout(alignedCheckpointTimeout), 0, gate);
        Send(BarrierWithTimeout(alignedCheckpointTimeout), 1, gate);
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);

        Assert.Equal([AlignedWithTimeout(alignedCheckpointTimeout)], _target.TriggeredCheckpointOptions);
    }

    [Fact]
    public void TestNoActiveTimeoutAlignmentAfterAbort()
    {
        const long alignedCheckpointTimeout = 100;
        using CheckpointedInputGate gate = CreateGate(2);

        Send(BarrierWithTimeout(alignedCheckpointTimeout), 0, gate);
        Send(EventSerializer.ToBuffer(new CancelCheckpointMarker(1L), hasPriority: true), 0, gate);
        Send(EventSerializer.ToBuffer(new CancelCheckpointMarker(1L), hasPriority: true), 1, gate);
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);

        Assert.Empty(_target.TriggeredCheckpointOptions);
    }

    [Fact]
    public void TestNoActiveTimeoutAlignmentAfterClose()
    {
        const long alignedCheckpointTimeout = 100;

        // do not unregister timers on cancel
        var clock = new ClockWithDelayedActions { CanCancel = false };
        CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, clock: clock);

        Send(BarrierWithTimeout(alignedCheckpointTimeout), 0, gate);
        gate.Dispose();
        clock.AdvanceTime(alignedCheckpointTimeout + 1);

        Assert.Empty(_target.TriggeredCheckpointOptions);
    }

    // Not in Java. There, the timer of the new checkpoint would not be cancelled anymore.
    [Fact]
    public void TestLateTimerOfOldCheckpointDoesNotAffectNewOne()
    {
        const long alignedCheckpointTimeout = 100;

        // do not unregister timers on cancel
        var clock = new ClockWithDelayedActions { CanCancel = false };
        CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, clock: clock);

        Send(CreateBarrier(1), 0, gate);
        clock.AdvanceTime(alignedCheckpointTimeout / 2);
        Send(CreateBarrier(2), 0, gate);
        Assert.Equal(1, clock.NumCancelledTimers);
        clock.AdvanceTime((alignedCheckpointTimeout / 2) + 1);
        Assert.Equal(1, clock.NumTimers);

        gate.Dispose();
        Assert.Equal(2, clock.NumCancelledTimers);
        Assert.Empty(_target.TriggeredCheckpointOptions);

        IBuffer CreateBarrier(long checkpointId) =>
            Barrier(checkpointId, clock.RelativeTimeMillis(), AlignedWithTimeout(alignedCheckpointTimeout));
    }

    [Fact]
    public void TestActiveTimeoutAlignmentOnAnnouncement()
    {
        const long alignedCheckpointTimeout = 10;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        AssertAnnouncement(gate);
        AssertAnnouncement(gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        // the announcement should time out causing the barriers to overtake the data buffers
        _clock.AdvanceTime(alignedCheckpointTimeout + 1);
        AssertBarrier(gate);
        AssertBarrier(gate);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
        AssertData(gate);
        AssertData(gate);
    }

    [Fact]
    public void TestActiveTimeoutAfterAnnouncementPassiveTimeout()
    {
        const long alignedCheckpointTimeout = 10;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        AssertAnnouncement(gate);
        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        _clock.AdvanceTimeWithoutRunningCallables(alignedCheckpointTimeout + 1);

        // the announcement should passively time out causing the barriers to overtake the data buffers
        AssertAnnouncement(gate);

        // we simulate active time out firing after the passive one
        _clock.ExecuteCallables();
        AssertBarrier(gate);
        AssertBarrier(gate);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
        AssertData(gate);
        AssertData(gate);
    }

    [Fact]
    public void TestActiveTimeoutBeforeFirstAnnouncementPassiveTimeout()
    {
        // given: Two barriers from two channels.
        const long alignmentCheckpointTimeout = 10;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignmentCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignmentCheckpointTimeout));

        Assert.Equal(0, _target.TriggeredCheckpointCounter);

        // when: The receiving of the first announcement is delayed on more than alignment checkpoint timeout.
        _clock.AdvanceTimeWithoutRunningCallables(alignmentCheckpointTimeout + 1);

        AssertAnnouncement(gate);

        // we simulate active time out firing after the passive one
        _clock.ExecuteCallables();

        // then: Barriers should be reprioritized and the UC should be triggered.
        AssertAnnouncement(gate);
        AssertBarrier(gate);
        AssertBarrier(gate);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
        AssertData(gate);
    }

    [Fact]
    public void TestActiveTimeoutAfterBarrierPassiveTimeout()
    {
        const long alignedCheckpointTimeout = 10;
        using CheckpointedInputGate gate = CreateGate(2, isRemote: _ => true, new TestMailbox());
        IBuffer checkpointBarrier = BarrierWithTimeout(alignedCheckpointTimeout);

        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(checkpointBarrier.RetainBuffer());

        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        AssertAnnouncement(gate);

        // we simulate active time out firing after the passive one
        AssertData(gate);
        AssertData(gate);
        _clock.AdvanceTimeWithoutRunningCallables(alignedCheckpointTimeout + 1);

        // the first barrier should passively time out causing the second barrier to overtake the remaining
        // data buffer
        AssertBarrier(gate);
        _clock.ExecuteCallables();

        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(Rewind(checkpointBarrier));
        AssertAnnouncement(gate);
        AssertBarrier(gate);

        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
    }

    /// <summary>First we process aligned <see cref="CheckpointBarrier"/> and after that we receive an already
    /// unaligned <see cref="CheckpointBarrier"/>, that has timed out on an upstream task.</summary>
    [Fact]
    public void TestTimeoutAlignmentOnUnalignedCheckpoint()
    {
        var channelStateWriter = new RecordingChannelStateWriter();
        using CheckpointedInputGate gate =
            CreateGate(3, isRemote: _ => true, new TestMailbox(), channelStateWriter);

        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(int.MaxValue));

        AssertAnnouncement(gate);
        AssertBarrier(gate);

        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(Barrier(1, _clock.RelativeTimeMillis(), Unaligned));

        AssertBarrier(gate);

        Assert.Equal(2, channelStateWriter.GetAddedInput(GetChannel(gate, 1).ChannelInfo).Count);
        Assert.Equal(1, _target.TriggeredCheckpointCounter);
    }

    [Fact]
    public void TestTimeoutAlignmentAfterReceivedEndOfPartition()
    {
        const long alignedCheckpointTimeout = 100L;
        using CheckpointedInputGate gate = CreateGate(3, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        AssertAnnouncement(gate);
        AssertBarrier(gate);

        // Advances time but do not execute the registered callable which would turns into unaligned
        // checkpoint.
        _clock.AdvanceTimeWithoutRunningCallables(alignedCheckpointTimeout + 1);

        // The EndOfPartition should convert the checkpoint into unaligned.
        for (int channel = 1; channel <= 2; channel++)
        {
            GetChannel(gate, channel).OnBuffer(DataBuffer());
            GetChannel(gate, channel).OnBuffer(EndOfPartition());
            AssertData(gate);
            AssertEvent<EndOfPartitionEvent>(gate);
        }

        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);
    }

    /// <summary>
    /// This test verifies a special case that the checkpoint handler starts the new checkpoint via received
    /// barrier announcement from the first channel, then <see cref="EndOfPartitionEvent"/> from the second
    /// channel and then the barrier from the first channel. In this case we should ensure that the alignment
    /// starts. More information is available in https://issues.apache.org/jira/browse/FLINK-24068.
    /// </summary>
    [Fact]
    public void TestStartNewCheckpointViaAnnouncement()
    {
        const long alignedCheckpointTimeout = 10000L;
        using CheckpointedInputGate gate = CreateGate(3, isRemote: _ => true, new TestMailbox());

        GetChannel(gate, 0).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        GetChannel(gate, 1).OnBuffer(EndOfPartition());

        // The barrier announcement would start the checkpoint.
        AssertAnnouncement(gate);

        // When received the EndOfPartition from channel 1, the alignment should start.
        AssertEvent<EndOfPartitionEvent>(gate);
        Assert.True(gate.CheckpointBarrierHandler.IsDuringAlignment);

        // Received barrier from channel 0.
        AssertBarrier(gate);

        // The last barrier from channel 2 finalize the checkpoint.
        GetChannel(gate, 2).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        AssertAnnouncement(gate);
        AssertBarrier(gate);

        Assert.Equal([1L], _target.TriggeredCheckpoints);
    }

    [Fact]
    public void TestMetricsAlternation()
    {
        const int bufferSize = 1000;
        using CheckpointedInputGate gate = CreateGate(2);

        long startNanos = _clock.RelativeTimeNanos();
        long checkpoint1CreationTime = _clock.RelativeTimeMillis() - 10;
        SendBarrier(1, checkpoint1CreationTime, CheckpointType.Checkpoint, gate, 0);
        SendData(bufferSize, 0, gate);
        SendData(bufferSize, 1, gate);

        _clock.AdvanceTime(6);
        SendBarrier(1, checkpoint1CreationTime, CheckpointType.Checkpoint, gate, 1);
        SendData(bufferSize, 0, gate);

        AssertMetrics(gate, 1L, startNanos, 6_000_000L, 10_000_000L, bufferSize * 2);

        startNanos = _clock.RelativeTimeNanos();
        long checkpoint2CreationTime = _clock.RelativeTimeMillis() - 5;
        SendBarrier(2, checkpoint2CreationTime, Savepoint, gate, 0);
        SendData(bufferSize, 1, gate);

        AssertMetrics(gate, 2L, startNanos, 0L, 5_000_000L, bufferSize * 2);
        _clock.AdvanceTime(5);
        SendBarrier(2, checkpoint2CreationTime, Savepoint, gate, 1);
        SendData(bufferSize, 0, gate);

        AssertMetrics(gate, 2L, startNanos, 5_000_000L, 5_000_000L, bufferSize);

        startNanos = _clock.RelativeTimeNanos();
        long checkpoint3CreationTime = _clock.RelativeTimeMillis() - 7;
        Send(Barrier(3, checkpoint3CreationTime, Unaligned), 0, gate);
        SendData(bufferSize, 0, gate);
        SendData(bufferSize, 1, gate);
        AssertMetrics(gate, 3L, startNanos, 0L, 7_000_000L, -1L);
        _clock.AdvanceTime(10);
        Send(Barrier(3, checkpoint2CreationTime, Unaligned), 1, gate);
        AssertMetrics(gate, 3L, startNanos, 10_000_000L, 7_000_000L, bufferSize * 2);
    }

    [Fact]
    public void TestMetricsSingleChannel()
    {
        using CheckpointedInputGate gate = CreateGate(1);

        long checkpoint1CreationTime = _clock.RelativeTimeMillis() - 10;
        long startNanos = _clock.RelativeTimeNanos();

        SendData(1000, 0, gate);
        SendBarrier(1, checkpoint1CreationTime, CheckpointType.Checkpoint, gate, 0);
        SendData(1000, 0, gate);
        _clock.AdvanceTime(6);
        AssertMetrics(gate, 1L, startNanos, 0L, 10_000_000L, 0);

        long checkpoint2CreationTime = _clock.RelativeTimeMillis() - 5;
        startNanos = _clock.RelativeTimeNanos();
        SendData(1000, 0, gate);
        SendBarrier(2, checkpoint2CreationTime, Savepoint, gate, 0);
        SendData(1000, 0, gate);
        _clock.AdvanceTime(5);
        AssertMetrics(gate, 2L, startNanos, 0L, 5_000_000L, 0);
    }

    [Fact]
    public void TestPreviousHandlerReset()
    {
        SingleInputGate inputGate = new SingleInputGateBuilder { NumberOfChannels = 2 }.Build();
        TestInputChannel[] channels = TestInputChannel.CreateInputChannels(inputGate, 2);
        SingleCheckpointBarrierHandler barrierHandler = CreateHandlerFactory().Create(inputGate);

        for (int i = 0; i < 4; i++)
        {
            int channel = i % 2;
            ISnapshotType type = channel == 0 ? Savepoint : CheckpointType.Checkpoint;
            _target.NextExpectedCheckpointId = -1;

            channels[channel].IsBlocked = type.IsSavepoint;
            barrierHandler.ProcessBarrier(
                new CheckpointBarrier(i, _clock.RelativeTimeMillis(), new CheckpointOptions(type, Default)),
                new InputChannelInfo(0, channel),
                isRpcTriggered: false);
            Assert.Equal(type.IsSavepoint, channels[channel].IsBlocked);
            Assert.False(channels[(channel + 1) % 2].IsBlocked);

            Assert.True(barrierHandler.IsCheckpointPending);
            Assert.False(barrierHandler.GetAllBarriersReceivedFuture(i).IsCompleted);

            channels[0].IsBlocked = false;
            channels[1].IsBlocked = false;
        }
    }

    [Fact]
    public void TestHasInflightDataBeforeProcessBarrier()
    {
        SingleInputGate inputGate = new SingleInputGateBuilder { NumberOfChannels = 2 }.Build();
        TestInputChannel.CreateInputChannels(inputGate, 2);
        SingleCheckpointBarrierHandler barrierHandler = CreateHandlerFactory().Create(inputGate);

        const long id = 1;
        barrierHandler.ProcessBarrier(
            new CheckpointBarrier(
                id, _clock.RelativeTimeMillis(), new CheckpointOptions(CheckpointType.Checkpoint, Default)),
            new InputChannelInfo(0, 0),
            isRpcTriggered: false);

        Assert.False(barrierHandler.GetAllBarriersReceivedFuture(id).IsCompleted);
    }

    [Fact]
    public void TestOutOfOrderBarrier()
    {
        SingleInputGate inputGate = new SingleInputGateBuilder { NumberOfChannels = 2 }.Build();
        TestInputChannel secondChannel = TestInputChannel.CreateInputChannels(inputGate, 2)[1];
        SingleCheckpointBarrierHandler barrierHandler = CreateHandlerFactory().Create(inputGate);

        const long checkpointId = 10;
        const long outOfOrderSavepointId = 5;

        barrierHandler.ProcessBarrier(
            new CheckpointBarrier(
                checkpointId,
                _clock.RelativeTimeMillis(),
                new CheckpointOptions(CheckpointType.Checkpoint, Default)),
            new InputChannelInfo(0, 0),
            isRpcTriggered: false);
        secondChannel.IsBlocked = true;
        barrierHandler.ProcessBarrier(
            new CheckpointBarrier(
                outOfOrderSavepointId,
                _clock.RelativeTimeMillis(),
                new CheckpointOptions(Savepoint, Default)),
            new InputChannelInfo(0, 1),
            isRpcTriggered: false);

        Assert.Equal(checkpointId, barrierHandler.LatestCheckpointId);
        Assert.False(secondChannel.IsBlocked);
    }

    [Fact]
    public async Task TestNextFirstCheckpointBarrierOvertakesCancellationBarrier()
    {
        const long alignedCheckpointTimeout = 10000;
        using CheckpointedInputGate gate = CreateGate(2);

        Send(BarrierWithTimeout(alignedCheckpointTimeout), 0, gate);
        _clock.AdvanceTime(1000);
        Send(BarrierWithTimeout(alignedCheckpointTimeout, checkpointId: 2), 0, gate);
        _clock.AdvanceTime(1000);
        Send(EventSerializer.ToBuffer(new CancelCheckpointMarker(1L), hasPriority: true), 1, gate);
        _clock.AdvanceTime(1000);
        Send(BarrierWithTimeout(alignedCheckpointTimeout, checkpointId: 2), 1, gate);
        _clock.AdvanceTime(1000);

        Assert.Equal(2_000_000_000L, await _target.LastAlignmentDurationNanos!.OrTimeout());
    }

    private void TestTimeoutBarrierOnTwoChannels(CheckpointedInputGate gate, long alignedCheckpointTimeout)
    {
        IBuffer checkpointBarrier = BarrierWithTimeout(alignedCheckpointTimeout);

        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(DataBuffer());
        GetChannel(gate, 0).OnBuffer(checkpointBarrier);
        GetChannel(gate, 1).OnBuffer(DataBuffer());
        GetChannel(gate, 1).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));

        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        AssertAnnouncement(gate);
        _clock.AdvanceTime(alignedCheckpointTimeout * 2);
        AssertAnnouncement(gate);
        AssertBarrier(gate);
        AssertBarrier(gate);
        Assert.Equal([Unaligned], _target.TriggeredCheckpointOptions);

        // Followed by overtaken buffers
        AssertData(gate);
        AssertData(gate);
        AssertData(gate);
    }

    private void PerformFirstCheckpoint(
        int numChannels, CheckpointedInputGate gate, long alignedCheckpointTimeout)
    {
        for (int i = 0; i < numChannels; i++)
        {
            GetChannel(gate, i).OnBuffer(BarrierWithTimeout(alignedCheckpointTimeout));
        }

        Assert.Equal(0, _target.TriggeredCheckpointCounter);
        for (int i = 0; i < numChannels; i++)
        {
            AssertAnnouncement(gate);
        }

        for (int i = 0; i < numChannels; i++)
        {
            AssertBarrier(gate);
        }
    }

    private void TestBarrierHandling(ISnapshotType checkpointType)
    {
        const long barrierId = 123L;
        using CheckpointedInputGate gate = CreateGate(2);
        TestInputChannel fast = GetTestChannel(gate, 0);
        TestInputChannel slow = GetTestChannel(gate, 1);

        fast.IsBlocked = checkpointType.IsSavepoint;
        slow.IsBlocked = checkpointType.IsSavepoint;

        CheckpointOptions options = checkpointType.IsSavepoint
            ? CheckpointOptions.AlignedNoTimeout(checkpointType, Default)
            : Unaligned;
        Send(Barrier(barrierId, 1, options), 0, gate);
        Assert.Equal(checkpointType.IsSavepoint ? 0 : 1, _target.TriggeredCheckpointCounter);
        Send(Barrier(barrierId, 1, options), 1, gate);

        Assert.Equal([barrierId], _target.TriggeredCheckpoints);
        Assert.False(fast.IsBlocked);
        Assert.False(slow.IsBlocked);
    }

    private void AssertMetrics(
        CheckpointedInputGate gate,
        long latestCheckpointId,
        long alignmentDurationStartNanos,
        long alignmentDurationNanosMin,
        long startDelayNanos,
        long bytesProcessedDuringAlignment)
    {
        CheckpointBarrierHandler checkpointBarrierHandler = gate.CheckpointBarrierHandler;
        Assert.Equal(latestCheckpointId, checkpointBarrierHandler.LatestCheckpointId);
        Assert.InRange(
            checkpointBarrierHandler.GetAlignmentDurationNanos(),
            alignmentDurationNanosMin,
            _clock.RelativeTimeNanos() - alignmentDurationStartNanos);
        Assert.True(checkpointBarrierHandler.CheckpointStartDelayNanos >= startDelayNanos);

        Task<long> actualBytes = _target.LastBytesProcessedDuringAlignment!;
        Assert.Equal(
            bytesProcessedDuringAlignment, actualBytes.IsCompletedSuccessfully ? actualBytes.Result : -1L);
    }

    private TestBarrierHandlerFactory CreateHandlerFactory(ClockWithDelayedActions? clock = null) =>
        new(_target) { ActionRegistration = (clock ?? _clock).RegisterTask, Clock = clock ?? _clock };

    /// <summary>Creates a gate. Without a mailbox, its mails are executed at once.</summary>
    private CheckpointedInputGate CreateGate(
        int numChannels,
        Func<int, bool>? isRemote = null,
        TestMailbox? mailbox = null,
        IChannelStateWriter? stateWriter = null,
        ClockWithDelayedActions? clock = null) =>
        new TestCheckpointedInputGateBuilder(numChannels, CreateHandlerFactory(clock))
        {
            IsRemote = isRemote ?? (_ => false),
            MailboxExecutor = mailbox is null ? new SyncMailboxExecutor() : mailbox,
            ChannelStateWriter = stateWriter ?? new RecordingChannelStateWriter(),
        }.Build();

    private static RemoteTestInputChannel GetChannel(CheckpointedInputGate gate, int channelIndex) =>
        (RemoteTestInputChannel)gate.GetChannel(channelIndex);

    private static TestInputChannel GetTestChannel(CheckpointedInputGate gate, int channelIndex) =>
        (TestInputChannel)gate.GetChannel(channelIndex);

    private static void SendBarrier(
        long barrierId,
        long barrierCreationTime,
        ISnapshotType type,
        CheckpointedInputGate gate,
        int channel) =>
        Send(
            Barrier(barrierId, barrierCreationTime, CheckpointOptions.AlignedNoTimeout(type, Default)),
            channel,
            gate);

    private static void SendData(int dataSize, int channel, CheckpointedInputGate gate) =>
        Send(DataBuffer(dataSize), channel, gate);

    private static void Send(IBuffer buffer, int channelIndex, CheckpointedInputGate gate)
    {
        switch (gate.GetChannel(channelIndex))
        {
            case TestInputChannel channel:
                channel.Read(buffer, buffer.DataType);
                break;
            case RemoteTestInputChannel channel:
                channel.OnBuffer(buffer);
                break;
        }

        while (gate.PollNext() is not null)
        {
        }
    }

    private static IBuffer DataBuffer(int size = 100) => BufferBuilderTestUtils.BuildSomeBuffer(size);

    private static CheckpointOptions AlignedWithTimeout(long alignedCheckpointTimeout) =>
        CheckpointOptions.AlignedWithTimeout(CheckpointType.Checkpoint, Default, alignedCheckpointTimeout);

    private IBuffer BarrierWithTimeout(long alignedCheckpointTimeout, long checkpointId = 1) =>
        Barrier(checkpointId, _clock.RelativeTimeMillis(), AlignedWithTimeout(alignedCheckpointTimeout));

    private static IBuffer Barrier(long barrierId, long barrierTimestamp, CheckpointOptions options) =>
        EventSerializer.ToBuffer(
            new CheckpointBarrier(barrierId, barrierTimestamp, options),
            hasPriority: options.IsUnalignedCheckpoint);

    private static IBuffer EndOfPartition() =>
        EventSerializer.ToBuffer(EndOfPartitionEvent.Instance, hasPriority: false);

    /// <summary>Lets a buffer that has been read be read again.</summary>
    private static IBuffer Rewind(IBuffer buffer)
    {
        buffer.ReaderIndex = 0;
        return buffer;
    }

    private static void AssertAnnouncement(CheckpointedInputGate gate) =>
        AssertEvent<EventAnnouncement>(gate);

    private static void AssertBarrier(CheckpointedInputGate gate) => AssertEvent<CheckpointBarrier>(gate);

    private static void AssertEvent<T>(CheckpointedInputGate gate) =>
        Assert.IsType<T>(AssertPoll(gate).Event);

    private static void AssertData(CheckpointedInputGate gate) => Assert.True(AssertPoll(gate).IsBuffer);

    private static BufferOrEvent AssertPoll(CheckpointedInputGate gate)
    {
        BufferOrEvent? bufferOrEvent = gate.PollNext();
        Assert.NotNull(bufferOrEvent);
        return bufferOrEvent;
    }
}
