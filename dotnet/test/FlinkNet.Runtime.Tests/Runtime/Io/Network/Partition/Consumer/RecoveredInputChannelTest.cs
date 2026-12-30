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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Tests for <see cref="RecoveredInputChannel"/>.</summary>
public class RecoveredInputChannelTest
{
    /// <summary>The conversion always requires that the filtering is complete, regardless of the
    /// setting.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestConversionOnlyPossibleAfterBufferFilteringComplete(bool configEnabled)
    {
        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(BuildChannel(configEnabled).ToInputChannel);
        Assert.Contains("buffer filtering is not complete", exception.Message);
    }

    [Fact]
    public void TestRequestPartitionsImpossible()
    {
        TestableRecoveredInputChannel channel = BuildChannel(false);
        Assert.Throws<NotSupportedException>(channel.RequestSubpartitions);

        // not in Java
        Assert.Throws<NotSupportedException>(channel.ResumeConsumption);
        Assert.Throws<NotSupportedException>(channel.AcknowledgeAllRecordsProcessed);
        Assert.Throws<NotSupportedException>(() => channel.SendTaskEvent(new TestTaskEvent()));
    }

    [Fact]
    public void TestCheckpointStartImpossible()
    {
        var barrier = new CheckpointBarrier(
            0L,
            0L,
            CheckpointOptions.Unaligned(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));
        CheckpointException exception =
            Assert.Throws<CheckpointException>(() => BuildChannel(false).CheckpointStarted(barrier));
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedTaskNotReady, exception.CheckpointFailureReason);
    }

    /// <summary>When the setting is enabled, the conversion is allowed when the filtering is
    /// complete.</summary>
    [Fact]
    public void TestToInputChannelAllowedWhenBufferFilteringCompleteAndConfigEnabled()
    {
        TestableRecoveredInputChannel channel = BuildChannel(true);

        // Initially, conversion should fail
        Assert.Contains(
            "buffer filtering is not complete",
            Assert.Throws<InvalidOperationException>(channel.ToInputChannel).Message);

        channel.FinishReadRecoveredState();
        Assert.True(channel.BufferFilteringCompleteFuture.IsCompleted);
        Assert.False(channel.StateConsumedFuture.IsCompleted);

        // Conversion should now succeed (no exception)
        Assert.IsType<TestInputChannel>(channel.ToInputChannel());

        // not in Java: the new channel gets the buffers that are left
        Assert.False(Assert.Single(channel.RemainingBuffers!).IsBuffer);
        Assert.Equal(0, channel.GetBuffersInUseCount());
    }

    /// <summary>When the setting is disabled, the conversion requires both that the filtering is complete and
    /// that the state is consumed.</summary>
    [Fact]
    public void TestToInputChannelAllowedWhenStateConsumedAndConfigDisabled()
    {
        TestableRecoveredInputChannel channel = BuildChannel(false);

        // Initially, conversion should fail (buffer filtering not complete)
        Assert.Contains(
            "buffer filtering is not complete",
            Assert.Throws<InvalidOperationException>(channel.ToInputChannel).Message);

        // After FinishReadRecoveredState(), the filtering is complete but the state is not consumed
        channel.FinishReadRecoveredState();
        Assert.True(channel.BufferFilteringCompleteFuture.IsCompleted);
        Assert.False(channel.StateConsumedFuture.IsCompleted);

        // Conversion should still fail because the state is not consumed
        Assert.Contains(
            "recovered state is not fully consumed",
            Assert.Throws<InvalidOperationException>(channel.ToInputChannel).Message);

        // Consume the EndOfInputChannelStateEvent to complete the future
        Assert.Null(channel.GetNextBuffer());
        Assert.True(channel.StateConsumedFuture.IsCompleted);

        // Now conversion should succeed
        Assert.IsType<TestInputChannel>(channel.ToInputChannel());
        Assert.Empty(channel.RemainingBuffers!);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestBufferFilteringCompleteFutureAlwaysCompletes(bool configEnabled)
    {
        TestableRecoveredInputChannel channel = BuildChannel(configEnabled);
        Assert.False(channel.BufferFilteringCompleteFuture.IsCompleted);
        channel.FinishReadRecoveredState();
        Assert.True(channel.BufferFilteringCompleteFuture.IsCompleted);
    }

    /// <summary>The future completes after consuming the EndOfInputChannelStateEvent regardless of the
    /// setting.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestStateConsumedFutureCompletesAfterConsumingAllBuffers(bool configEnabled)
    {
        TestableRecoveredInputChannel channel = BuildChannel(configEnabled);
        channel.OnRecoveredStateBuffer(BuildSomeBuffer(10));
        Assert.False(channel.StateConsumedFuture.IsCompleted);

        channel.FinishReadRecoveredState();
        Assert.False(channel.StateConsumedFuture.IsCompleted);

        // not in Java
        BufferAndAvailability? next = channel.GetNextBuffer();
        Assert.Equal(10, next!.Buffer.Size);
        Assert.Equal(int.MinValue, next.SequenceNumber);
        Assert.True(next.MoreAvailable);

        // Consuming the EndOfInputChannelStateEvent should complete the future. The channel doesn't return
        // the event.
        Assert.False(channel.StateConsumedFuture.IsCompleted);
        Assert.Null(channel.GetNextBuffer());
        Assert.True(channel.StateConsumedFuture.IsCompleted);
    }

    /// <summary>Not in Java: a released channel recycles its buffers, also those that come later.</summary>
    [Fact]
    public void TestRelease()
    {
        TestableRecoveredInputChannel channel = BuildChannel(false);
        IBuffer[] buffers = [BuildSomeBuffer(1), BuildSomeBuffer(2), BuildSomeBuffer(3)];
        channel.OnRecoveredStateBuffer(buffers[0]);
        channel.OnRecoveredStateBuffer(buffers[1]);
        Assert.Equal(2, channel.GetBuffersInUseCount());

        channel.ReleaseAllResources();
        channel.ReleaseAllResources();
        channel.OnRecoveredStateBuffer(buffers[2]);

        Assert.True(channel.IsReleased);
        Assert.All(buffers, buffer => Assert.True(buffer.IsRecycled));
        Assert.Equal(0, channel.GetBuffersInUseCount());
        Assert.Throws<InvalidOperationException>(channel.GetNextBuffer);
    }

    /// <summary>Not in Java: the state is read into the exclusive buffers of the channel. If there are none
    /// left, it uses the pool of the gate and then waits, or it uses other memory if checkpoints during the
    /// recovery are enabled.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestRequestBufferBlocking(bool configEnabled)
    {
        const int NumExclusiveBuffers = 2;
        const int BufferSize = 1024;
        var networkBufferPool = new NetworkBufferPool(NumExclusiveBuffers + 1, BufferSize);
        IBufferPool bufferPool = networkBufferPool.CreateBufferPool(1, 1);
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            SegmentProvider = networkBufferPool,
            BufferPoolFactory = () => bufferPool,
            IsCheckpointingDuringRecoveryEnabled = configEnabled,
        }.Build();
        var channel = new TestableRecoveredInputChannel(inputGate, NumExclusiveBuffers);
        inputGate.SetInputChannels(channel);
        inputGate.Setup();
        Assert.Equal(NumExclusiveBuffers, networkBufferPool.NumberOfAvailableMemorySegments);

        IBuffer first = channel.RequestBufferBlocking();
        IBuffer second = channel.RequestBufferBlocking();
        Assert.Equal(BufferSize, first.MaxCapacity);
        Assert.Equal(BufferSize, second.MaxCapacity);
        Assert.Equal(0, networkBufferPool.NumberOfAvailableMemorySegments);
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);

        IBuffer third = channel.RequestBufferBlocking();
        if (configEnabled)
        {
            Assert.Equal(32 * 1024, third.MaxCapacity);
            Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);
        }
        else
        {
            Assert.Equal(BufferSize, third.MaxCapacity);
            Assert.Equal(0, bufferPool.NumberOfAvailableMemorySegments);

            IBuffer? fourth = null;
            TestThread reader = TestThread.Start(() => fourth = channel.RequestBufferBlocking());
            reader.WaitUntilWaiting();
            first.RecycleBuffer();
            reader.Sync();
            first = fourth!;
            Assert.Equal(BufferSize, first.MaxCapacity);
        }

        // While the channel waits for a buffer of the pool, it keeps the next one until the end of the state.
        third.RecycleBuffer();
        Assert.Equal(configEnabled ? 1 : 0, bufferPool.NumberOfAvailableMemorySegments);
        channel.FinishReadRecoveredState();
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);

        // the channel gives the others back
        first.RecycleBuffer();
        second.RecycleBuffer();
        inputGate.Dispose();
        Assert.Equal(NumExclusiveBuffers + 1, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>Not in Java: the task can be cancelled, which releases the channel, before the thread that
    /// reads the state requests its first buffer.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestNoBuffersAreLostIfReleasedBeforeTheFirstRequest(bool configEnabled)
    {
        const int NumBuffers = 3;
        var networkBufferPool = new NetworkBufferPool(NumBuffers, 1024);
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            SegmentProvider = networkBufferPool,
            BufferPoolFactory = () => networkBufferPool.CreateBufferPool(1, 1),
            IsCheckpointingDuringRecoveryEnabled = configEnabled,
        }.Build();
        var channel = new TestableRecoveredInputChannel(inputGate, networkBuffersPerChannel: 2);
        inputGate.SetInputChannels(channel);
        inputGate.Setup();
        inputGate.Dispose();

        if (configEnabled)
        {
            channel.OnRecoveredStateBuffer(channel.RequestBufferBlocking());
        }
        else
        {
            Assert.Throws<CancelTaskException>(channel.RequestBufferBlocking);
        }

        Assert.Equal(NumBuffers, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>Not in Java: the state can contain events, which the task has to read. Only the last one
    /// marks the end, and not data with the same bytes.</summary>
    [Fact]
    public void TestDataAndEvents()
    {
        TestableRecoveredInputChannel channel = BuildChannel(false);
        IBuffer data =
            EventSerializer.ToBuffer(EndOfInputChannelStateEvent.Instance, hasPriority: false);
        data.DataType = BufferDataType.DataBuffer;
        var @event = new SubtaskConnectionDescriptor(1, 2);
        channel.OnRecoveredStateBuffer(data);
        channel.OnRecoveredStateBuffer(EventSerializer.ToBuffer(@event, hasPriority: false));
        channel.FinishReadRecoveredState();

        BufferAndAvailability first = channel.GetNextBuffer()!;
        Assert.Same(data, first.Buffer);
        Assert.Equal(int.MinValue, first.SequenceNumber);
        Assert.True(first.MoreAvailable);

        BufferAndAvailability second = channel.GetNextBuffer()!;
        Assert.Equal(@event, EventSerializer.FromBuffer(second.Buffer));
        Assert.Equal(int.MinValue + 1, second.SequenceNumber);
        Assert.True(second.MoreAvailable);
        Assert.False(second.MorePriorityEvents);

        Assert.False(channel.StateConsumedFuture.IsCompleted);
        Assert.Null(channel.GetNextBuffer());
        Assert.True(channel.StateConsumedFuture.IsCompleted);
    }

    /// <summary>Not in Java: the new channel knows which checkpoint was the last one that has ended, so that
    /// it ignores late barriers.</summary>
    [Fact]
    public void TestCheckpointStoppedBeforeConversion()
    {
        TestableRecoveredInputChannel channel = BuildChannel(true);
        channel.CheckpointStopped(5L);
        channel.FinishReadRecoveredState();

        Assert.Equal(5L, ((TestInputChannel)channel.ToInputChannel()).LastStoppedCheckpointId);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestErrors()
    {
        TestableRecoveredInputChannel channel = BuildChannel(false);
        channel.SetChannelStateWriter(IChannelStateWriter.NoOp);
        Assert.Throws<InvalidOperationException>(
            () => channel.SetChannelStateWriter(IChannelStateWriter.NoOp));

        channel.OnRecoveredStateBuffer(BuildSomeBuffer(1));
        var error = new IOException("test");
        channel.SetError(error);
        Assert.Same(error, Assert.Throws<IOException>(channel.GetNextBuffer));
    }

    private static TestableRecoveredInputChannel BuildChannel(bool checkpointingDuringRecoveryEnabled)
    {
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            IsCheckpointingDuringRecoveryEnabled = checkpointingDuringRecoveryEnabled,
        }.Build();
        var channel = new TestableRecoveredInputChannel(inputGate);
        inputGate.SetInputChannels(channel);
        return channel;
    }

    /// <summary>A channel that can be converted to a <see cref="TestInputChannel"/>.</summary>
    private sealed class TestableRecoveredInputChannel(
        SingleInputGate inputGate, int networkBuffersPerChannel = 10)
        : RecoveredInputChannel(
            inputGate,
            channelIndex: 0,
            new ResultPartitionID(),
            new ResultSubpartitionIndexSet(0),
            initialBackoff: 0,
            maxBackoff: 0,
            new SimpleCounter(),
            new SimpleCounter(),
            networkBuffersPerChannel)
    {
        public IReadOnlyList<IBuffer>? RemainingBuffers { get; private set; }

        protected override InputChannel ToInputChannelInternal(IReadOnlyList<IBuffer> remainingBuffers)
        {
            RemainingBuffers = remainingBuffers;
            return new TestInputChannel(InputGate, 0);
        }
    }
}
