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
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary><see cref="ChannelStatePersister"/> test.</summary>
public class ChannelStatePersisterTest
{
    private static readonly CheckpointOptions Unaligned = CheckpointOptions.Unaligned(
        CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    private readonly RecordingChannelStateWriter _channelStateWriter = new();

    private readonly InputChannelInfo _channelInfo = new(0, 0);

    private readonly ChannelStatePersister _persister;

    public ChannelStatePersisterTest() =>
        _persister = new ChannelStatePersister(_channelStateWriter, _channelInfo);

    [Fact]
    public void TestNewBarrierNotOverwrittenByStopPersisting()
    {
        const long CheckpointId = 1L;
        _channelStateWriter.Start(CheckpointId, Unaligned);

        _persister.CheckForBarrier(Barrier(CheckpointId));
        _persister.StartPersisting(CheckpointId, [BuildSomeBuffer()]);
        Assert.Single(_channelStateWriter.GetAddedInput(_channelInfo));

        _persister.MaybePersist(BuildSomeBuffer());
        Assert.Single(_channelStateWriter.GetAddedInput(_channelInfo));

        // meanwhile, checkpoint coordinator timed out the 1st checkpoint and started the 2nd
        // now task thread is picking up the barrier and aborts the 1st:
        _persister.CheckForBarrier(Barrier(CheckpointId + 1));
        _persister.MaybePersist(BuildSomeBuffer());
        _persister.StopPersisting(CheckpointId);
        _persister.MaybePersist(BuildSomeBuffer());
        Assert.Single(_channelStateWriter.GetAddedInput(_channelInfo));

        Assert.True(_persister.HasBarrierReceived);
    }

    [Fact]
    public void TestNewBarrierNotOverwrittenByCheckForBarrier()
    {
        _persister.StartPersisting(1L, []);
        _persister.StartPersisting(2L, []);

        Assert.Null(_persister.CheckForBarrier(Barrier(1L)));

        Assert.False(_persister.HasBarrierReceived);
    }

    [Theory]
    [InlineData(true, true)] // testLateBarrierOnStartedAndCancelledCheckpoint
    [InlineData(false, true)] // testLateBarrierOnCancelledCheckpoint
    [InlineData(false, false)] // testLateBarrierOnNotYetCancelledCheckpoint
    public void TestLateBarrier(bool startCheckpointOnLateBarrier, bool cancelCheckpointBeforeLateBarrier)
    {
        const long LateCheckpointId = 1L;
        const long CheckpointId = 2L;
        if (startCheckpointOnLateBarrier)
        {
            _persister.StartPersisting(LateCheckpointId, []);
        }
        if (cancelCheckpointBeforeLateBarrier)
        {
            _persister.StopPersisting(LateCheckpointId);
        }
        _persister.CheckForBarrier(Barrier(LateCheckpointId));

        _channelStateWriter.Start(CheckpointId, Unaligned);
        _persister.StartPersisting(CheckpointId, [BuildSomeBuffer()]);
        _persister.MaybePersist(BuildSomeBuffer());
        _persister.CheckForBarrier(Barrier(CheckpointId));
        _persister.MaybePersist(BuildSomeBuffer());

        Assert.True(_persister.HasBarrierReceived);
        Assert.Equal(2, _channelStateWriter.GetAddedInput(_channelInfo).Count);
    }

    [Fact]
    public void TestLateBarrierTriggeringCheckpoint()
    {
        const long LateCheckpointId = 1L;
        const long CheckpointId = 2L;

        _persister.CheckForBarrier(Barrier(CheckpointId));

        IBuffer buffer = BuildSomeBuffer();
        CheckpointException exception = Assert.Throws<CheckpointException>(
            () => _persister.StartPersisting(LateCheckpointId, [buffer]));
        Assert.Equal(CheckpointFailureReason.CheckpointSubsumed, exception.CheckpointFailureReason);

        // not in Java, which loses the buffer
        Assert.True(buffer.IsRecycled);
    }

    /// <summary>Not in Java: nothing is persisted after the end of a checkpoint, and its barrier is ignored
    /// if it comes later.</summary>
    [Fact]
    public void TestStopPersisting()
    {
        _channelStateWriter.Start(5L, Unaligned);
        _persister.StartPersisting(5L, []);
        _persister.MaybePersist(BuildSomeBuffer());
        _persister.StopPersisting(4L);
        _persister.MaybePersist(BuildSomeBuffer());
        Assert.Equal(2, _channelStateWriter.GetAddedInput(_channelInfo).Count);

        _persister.StopPersisting(5L);
        _persister.MaybePersist(BuildSomeBuffer());
        Assert.Equal(2, _channelStateWriter.GetAddedInput(_channelInfo).Count);
        Assert.Null(_persister.CheckForBarrier(Barrier(5L)));

        _persister.StopPersisting(7L);
        Assert.Null(_persister.CheckForBarrier(Barrier(6L)));
        Assert.Null(_persister.CheckForBarrier(Barrier(7L)));
        Assert.False(_persister.HasBarrierReceived);
        Assert.Equal(8L, _persister.CheckForBarrier(Barrier(8L)));
        Assert.True(_persister.HasBarrierReceived);
    }

    /// <summary>Not in Java: the announcement of a barrier doesn't change anything, and data has no
    /// barrier.</summary>
    [Fact]
    public void TestAnnouncement()
    {
        var barrier = new CheckpointBarrier(5L, 1L, CheckpointOptions.ForCheckpointWithDefaultLocation());
        IBuffer announcement =
            EventSerializer.ToBuffer(new EventAnnouncement(barrier, 3), hasPriority: true);

        Assert.Equal(5L, _persister.CheckForBarrier(announcement));
        Assert.False(_persister.HasBarrierReceived);
        Assert.Null(_persister.CheckForBarrier(BuildSomeBuffer()));
        Assert.Null(
            _persister.CheckForBarrier(EventSerializer.ToBuffer(EndOfPartitionEvent.Instance, false)));

        IBuffer buffer = EventSerializer.ToBuffer(barrier, hasPriority: true);
        Assert.Equal(5L, _persister.CheckForBarrier(buffer));
        Assert.True(_persister.HasBarrierReceived);
        // the event can still be read
        Assert.Equal(barrier, EventSerializer.FromBuffer(buffer));
        Assert.Equal("ChannelStatePersister(lastSeenBarrier=5 (BarrierReceived))", _persister.ToString());
    }

    private static IBuffer Barrier(long id) =>
        EventSerializer.ToBuffer(
            new CheckpointBarrier(id, 1L, CheckpointOptions.ForCheckpointWithDefaultLocation()),
            hasPriority: true);
}
