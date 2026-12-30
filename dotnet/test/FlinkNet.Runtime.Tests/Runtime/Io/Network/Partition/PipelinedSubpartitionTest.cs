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

using System.Buffers.Binary;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for <see cref="PipelinedSubpartition"/>.</summary>
/// <seealso cref="PipelinedSubpartitionWithReadViewTest"/>
public class PipelinedSubpartitionTest : SubpartitionTestBase
{
    protected override PipelinedSubpartition CreateSubpartition() => CreatePipelinedSubpartition();

    [Fact]
    public virtual void TestIllegalReadViewRequest()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();

        // Successful request
        Assert.NotNull(subpartition.CreateReadView(new NoOpBufferAvailabilityListener()));

        Assert.Throws<InvalidOperationException>(
            () => subpartition.CreateReadView(new NoOpBufferAvailabilityListener()));
    }

    /// <summary>Verifies that the IsReleased check of the view checks the parent subpartition.</summary>
    [Fact]
    public void TestIsReleasedChecksParent()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        var reader = new PipelinedSubpartitionView(subpartition, new NoOpBufferAvailabilityListener());

        Assert.False(reader.IsReleased);

        subpartition.Release();
        Assert.True(reader.IsReleased);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void TestConcurrentProduceAndConsume(bool isSlowProducer, bool isSlowConsumer)
    {
        const int numberOfBuffers = 128;
        const int bufferSize = 4 * 1024;
        const int intsPerBuffer = bufferSize / sizeof(int);

        IEnumerable<byte[]> produced = Enumerable.Range(0, numberOfBuffers).Select(
            buffer => BufferBuilderTestUtils.ToBytes(
                Enumerable.Range(buffer * intsPerBuffer, intsPerBuffer).ToArray()));

        int consumed = 0;
        void OnBuffer(IBuffer buffer)
        {
            Assert.Equal(bufferSize, buffer.Size);
            for (int i = 0; i < intsPerBuffer; i++)
            {
                int value = BinaryPrimitives.ReadInt32BigEndian(
                    buffer.GetReadableSpan()[(i * sizeof(int))..]);
                Assert.Equal((consumed * intsPerBuffer) + i, value);
            }
            consumed++;
            buffer.RecycleBuffer();
        }

        PipelinedSubpartition subpartition = CreateSubpartition();
        var producer = new TestSubpartitionProducer(subpartition, isSlowProducer, produced);
        var consumer = new TestSubpartitionConsumer(isSlowConsumer, OnBuffer);
        PipelinedSubpartitionView view = subpartition.CreateReadView(consumer);

        TestThread producerThread = TestThread.Start(producer.Run);
        TestThread consumerThread = TestThread.Start(() => consumer.Run(view));
        producerThread.Sync();
        consumerThread.Sync();
        Assert.Equal(numberOfBuffers, consumed);
    }

    /// <summary>Tests cleanup of <see cref="PipelinedSubpartition.Release"/>.</summary>
    /// <param name="createView">whether the partition should have a view attached to it (<c>true</c>) or not
    /// (<c>false</c>)</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCleanupReleasedPartition(bool createView)
    {
        PipelinedSubpartition partition = CreateSubpartition();

        BufferConsumer buffer1 = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096);
        BufferConsumer buffer2 = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096);
        partition.Add(buffer1);
        partition.Add(buffer2);
        Assert.Equal(2, partition.GetNumberOfQueuedBuffers());

        IResultSubpartitionView? view =
            createView ? partition.CreateReadView(new NoOpBufferAvailabilityListener()) : null;

        partition.Release();
        Assert.Equal(0, partition.GetNumberOfQueuedBuffers());

        Assert.True(partition.IsReleased);
        Assert.NotEqual(false, view?.IsReleased);
        Assert.True(buffer1.IsRecycled);
        Assert.True(buffer2.IsRecycled);
        Assert.Equal(2, partition.TotalNumberOfBuffersUnsafe);
        Assert.Equal(0, partition.TotalNumberOfBytesUnsafe); // buffer data is never consumed
    }

    [Fact]
    public void TestReleaseParent()
    {
        PipelinedSubpartition partition = CreateSubpartition();
        partition.Add(
            BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(BufferBuilderTestUtils.BufferSize));
        partition.Finish();

        // Create the view
        IResultSubpartitionView view = partition.CreateReadView(new NoOpBufferAvailabilityListener());

        // The added bufferConsumer and end-of-partition event
        Assert.NotNull(view.GetNextBuffer());
        Assert.NotNull(view.GetNextBuffer());

        // Release the parent
        Assert.False(view.IsReleased);
        partition.Release();

        // Verify that parent release is reflected at partition view
        Assert.True(view.IsReleased);
    }

    [Fact]
    public void TestNumberOfQueueBuffers()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();

        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096));
        Assert.Equal(1, subpartition.GetNumberOfQueuedBuffers());

        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096));
        Assert.Equal(2, subpartition.GetNumberOfQueuedBuffers());

        subpartition.GetNextBuffer();

        Assert.Equal(1, subpartition.GetNumberOfQueuedBuffers());
    }

    [Fact]
    public void TestStartingBufferSize()
    {
        const int startingBufferSize = 1234;
        PipelinedSubpartition subpartition = CreatePipelinedSubpartition(startingBufferSize);

        Assert.Equal(
            startingBufferSize,
            subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4)));
    }

    [Fact]
    public void TestNewBufferSize()
    {
        // given: Buffer size equal to integer max value by default.
        PipelinedSubpartition subpartition = CreateSubpartition();
        Assert.Equal(
            int.MaxValue, subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4)));

        // when: Changing buffer size.
        subpartition.SetBufferSize(42);

        // then: Changes successfully applied.
        Assert.Equal(42, subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4)));
    }

    [Fact]
    public void TestNegativeNewBufferSize() =>
        Assert.ThrowsAny<ArgumentException>(() => CreateSubpartition().SetBufferSize(-1));

    [Fact]
    public void TestNegativeBufferSizeAsSignOfAddingFail()
    {
        // given: Buffer size equal to integer max value by default.
        PipelinedSubpartition subpartition = CreateSubpartition();
        Assert.Equal(
            int.MaxValue, subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4)));

        // when: Finishing the subpartition which make following adding impossible.
        subpartition.Finish();

        // then: -1 should be return because the add operation fails.
        Assert.Equal(-1, subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4)));
    }

    [Fact]
    public void TestProducerFailedException()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        IResultSubpartitionView view = subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
        Assert.Null(view.GetFailureCause());

        subpartition.Parent.Release(new InvalidOperationException("Expected test exception"));

        Exception? failureCause = view.GetFailureCause();
        Assert.IsType<ProducerFailedException>(failureCause);
        Assert.IsAssignableFrom<CancelTaskException>(failureCause);
    }

    [Fact]
    public async Task TestConsumeTimeoutableCheckpointBarrierQuickly()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);
        AssertChannelStateFutureAndQueuedBuffers(subpartition, null, true, 0, false);

        // test without data buffer, and with data buffers
        await TestConsumeQuicklyWithNDataBuffers(0, subpartition, 5);
        await TestConsumeQuicklyWithNDataBuffers(1, subpartition, 6);
        await TestConsumeQuicklyWithNDataBuffers(2, subpartition, 7);
    }

    private static async Task TestConsumeQuicklyWithNDataBuffers(
        int numberOfDataBuffers, PipelinedSubpartition subpartition, long checkpointId)
    {
        // add data buffers and barrier
        for (int i = 0; i < numberOfDataBuffers; i++)
        {
            subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096));
        }
        subpartition.Add(CreateTimeoutableBarrierBuffer(checkpointId));

        Assert.Equal(checkpointId, subpartition.ChannelStateCheckpointId);
        Task<IReadOnlyList<IBuffer>> channelStateFuture = subpartition.ChannelStateFuture!;
        AssertChannelStateFutureAndQueuedBuffers(
            subpartition, channelStateFuture, false, numberOfDataBuffers + 1, false);

        // poll data buffers first
        for (int i = 0; i < numberOfDataBuffers; i++)
        {
            PollBufferAndCheckType(subpartition, BufferDataType.DataBuffer);
        }
        PollBufferAndCheckType(subpartition, BufferDataType.TimeoutableAlignedCheckpointBarrier);
        AssertChannelStateFutureAndQueuedBuffers(subpartition, channelStateFuture, true, 0, true);
        Assert.Empty(await channelStateFuture);

        subpartition.ResumeConsumption();
    }

    [Fact]
    public async Task TestTimeoutAlignedToUnalignedBarrier()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        subpartition.SetChannelStateWriter(new KeepingChannelStateWriter());
        AssertChannelStateFutureAndQueuedBuffers(subpartition, null, true, 0, false);

        // test without data buffer, and with a data buffer
        await TestTimeoutWithNDataBuffers(0, subpartition, 7);
        await TestTimeoutWithNDataBuffers(1, subpartition, 8);
    }

    private static async Task TestTimeoutWithNDataBuffers(
        int numberOfDataBuffers, PipelinedSubpartition subpartition, long checkpointId)
    {
        // put data buffers and barrier
        var expectedSegments = new List<MemorySegment>();
        for (int i = 0; i < numberOfDataBuffers; i++)
        {
            BufferConsumer bufferConsumer = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096);
            using BufferConsumer copy = bufferConsumer.Copy();
            subpartition.Add(bufferConsumer);
            IBuffer expected = copy.Build();
            expectedSegments.Add(expected.MemorySegment);
            expected.RecycleBuffer();
        }
        subpartition.Add(CreateTimeoutableBarrierBuffer(checkpointId));

        Assert.Equal(checkpointId, subpartition.ChannelStateCheckpointId);
        Task<IReadOnlyList<IBuffer>> channelStateFuture = subpartition.ChannelStateFuture!;
        AssertChannelStateFutureAndQueuedBuffers(
            subpartition, channelStateFuture, false, numberOfDataBuffers + 1, false);

        subpartition.AlignedBarrierTimeout(checkpointId);
        AssertChannelStateFutureAndQueuedBuffers(
            subpartition, channelStateFuture, true, numberOfDataBuffers + 1, true);

        PollBufferAndCheckType(subpartition, BufferDataType.PrioritizedEventBuffer);
        for (int i = 0; i < numberOfDataBuffers; i++)
        {
            PollBufferAndCheckType(subpartition, BufferDataType.DataBuffer);
        }

        IReadOnlyList<IBuffer> channelState = await channelStateFuture;
        Assert.Equal(expectedSegments, channelState.Select(buffer => buffer.MemorySegment));
        Assert.All(channelState, buffer => Assert.Equal(4096, buffer.Size));
    }

    private static void PollBufferAndCheckType(PipelinedSubpartition subpartition, BufferDataType dataType)
    {
        BufferAndBacklog? buffer = subpartition.PollBuffer();
        Assert.Equal(dataType, buffer?.Buffer.DataType);
    }

    [Fact]
    public async Task TestConcurrentTimeoutableCheckpointBarrier()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);

        subpartition.Add(CreateTimeoutableBarrierBuffer(10));
        Assert.Equal(10, subpartition.ChannelStateCheckpointId);
        Task<IReadOnlyList<IBuffer>> checkpointFuture10 = subpartition.ChannelStateFuture!;

        // It should fail due to currently does not support concurrent unaligned checkpoints.
        subpartition.Add(CreateTimeoutableBarrierBuffer(11));
        await Assert.ThrowsAsync<InvalidOperationException>(() => checkpointFuture10);
    }

    [Fact]
    public async Task TestAbortedAndReleasedCheckpoints()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);

        subpartition.Add(CreateTimeoutableBarrierBuffer(1));
        Task<IReadOnlyList<IBuffer>> aborted = subpartition.ChannelStateFuture!;
        subpartition.AbortCheckpoint(2, new CheckpointException(CheckpointFailureReason.CheckpointDeclined));
        Assert.False(aborted.IsCompleted);
        var cause = new CheckpointException(CheckpointFailureReason.CheckpointDeclined);
        subpartition.AbortCheckpoint(1, cause);
        Assert.Same(cause, await Assert.ThrowsAsync<CheckpointException>(() => aborted));

        // the barrier of the aborted checkpoint doesn't matter anymore
        subpartition.AlignedBarrierTimeout(1);
        PollBufferAndCheckType(subpartition, BufferDataType.TimeoutableAlignedCheckpointBarrier);

        subpartition.Add(CreateTimeoutableBarrierBuffer(2));
        Task<IReadOnlyList<IBuffer>> released = subpartition.ChannelStateFuture!;
        subpartition.Release();
        await Assert.ThrowsAsync<InvalidOperationException>(() => released);
    }

    /// <summary>Not in Java: the barrier of an aborted checkpoint stays in the queue. It isn't part of the
    /// state of the next checkpoint.</summary>
    [Fact]
    public async Task TestTimeoutAfterAbortedCheckpoint()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        subpartition.SetChannelStateWriter(new KeepingChannelStateWriter());
        subpartition.Add(CreateTimeoutableBarrierBuffer(1));
        subpartition.AbortCheckpoint(1, new CheckpointException(CheckpointFailureReason.CheckpointDeclined));
        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(10));
        BufferConsumer barrier = CreateTimeoutableBarrierBuffer(2);
        subpartition.Add(barrier);
        Task<IReadOnlyList<IBuffer>> channelState = subpartition.ChannelStateFuture!;

        subpartition.AlignedBarrierTimeout(2);

        Assert.Equal([10], (await channelState).Select(buffer => buffer.Size));
        Assert.True(barrier.IsRecycled);
        IBuffer first = subpartition.PollBuffer()!.Buffer;
        Assert.Equal(BufferDataType.PrioritizedEventBuffer, first.DataType);
        Assert.Equal(2, Assert.IsType<CheckpointBarrier>(EventSerializer.FromBuffer(first)).Id);
        PollBufferAndCheckType(subpartition, BufferDataType.TimeoutableAlignedCheckpointBarrier);
        subpartition.ResumeConsumption();
        PollBufferAndCheckType(subpartition, BufferDataType.DataBuffer);
    }

    /// <summary>Not in Java: how the subpartition must not be used.</summary>
    [Fact]
    public void TestInvalidUse()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        Assert.Throws<InvalidOperationException>(subpartition.ResumeConsumption);
        Assert.ThrowsAny<ArgumentException>(
            () => new PipelinedSubpartition(0, -1, 1, PartitionTestUtils.CreatePartition()));

        subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);
        Assert.Throws<InvalidOperationException>(
            () => subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp));

        // the barrier of an aligned checkpoint can neither overtake records nor get a timeout
        var barrier = new CheckpointBarrier(1, 0, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.Throws<InvalidOperationException>(
            () => subpartition.Add(EventSerializer.ToBufferConsumer(barrier, hasPriority: true)));
        IBuffer buffer = EventSerializer.ToBuffer(barrier, hasPriority: false);
        buffer.DataType = BufferDataType.TimeoutableAlignedCheckpointBarrier;
        Assert.Throws<InvalidOperationException>(
            () => subpartition.Add(new BufferConsumer(buffer, buffer.Size)));
    }

    /// <summary>Not in Java: a receiver without exclusive buffers has reserved a buffer for each one of the
    /// sender. So it must also get the empty ones.</summary>
    [Theory]
    [InlineData(0, 0)]
    [InlineData(2, 8)]
    public void TestEmptyBufferWithoutExclusiveBuffers(int exclusiveBuffersPerChannel, int sizeOfFirstBuffer)
    {
        var subpartition = new PipelinedSubpartition(
            0, exclusiveBuffersPerChannel, 0, PartitionTestUtils.CreatePartition());
        Assert.Equal(0, subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(0)));
        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(8));

        Assert.Equal(sizeOfFirstBuffer, subpartition.PollBuffer()!.Buffer.Size);
    }

    /// <summary>Not in Java: a released subpartition has been consumed as well.</summary>
    [Fact]
    public void TestReleaseWithReadView()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartition();
        partition.PartitionManager.RegisterResultPartition(partition);
        ResultSubpartition subpartition = Assert.Single(partition.AllPartitions);
        subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
        partition.Dispose();
        Assert.False(partition.IsReleased);

        subpartition.Release();

        Assert.True(partition.IsReleased);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestToString()
    {
        PipelinedSubpartition subpartition = CreateSubpartition();
        string name = subpartition.GetType().Name;
        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(10));
        subpartition.Add(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(10));
        Assert.Equal(
            $"{name}#0 [number of buffers: 2 (0 bytes), number of buffers in backlog: 1, finished? false, "
                + "read view? false]",
            subpartition.ToString());

        subpartition.CreateReadView(new NoOpBufferAvailabilityListener()).GetNextBuffer();
        subpartition.Finish();
        Assert.Equal(
            $"{name}#0 [number of buffers: 3 (10 bytes), number of buffers in backlog: 1, finished? true, "
                + "read view? true]",
            subpartition.ToString());
    }

    private static BufferConsumer CreateTimeoutableBarrierBuffer(long checkpointId)
    {
        CheckpointOptions checkpointOptions = CheckpointOptions.AlignedWithTimeout(
            CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 1000);
        return EventSerializer.ToBufferConsumer(
            new CheckpointBarrier(checkpointId, 1234, checkpointOptions), hasPriority: false);
    }

    private static void AssertChannelStateFutureAndQueuedBuffers(
        PipelinedSubpartition subpartition,
        Task<IReadOnlyList<IBuffer>>? channelStateFuture,
        bool channelStateFutureIsNull,
        long numberOfQueuedBuffers,
        bool expectedFutureIsDone)
    {
        Assert.Equal(channelStateFutureIsNull, subpartition.ChannelStateFuture is null);
        Assert.Equal(numberOfQueuedBuffers, subpartition.GetNumberOfQueuedBuffers());
        Assert.Equal(expectedFutureIsDone, channelStateFuture?.IsCompleted ?? expectedFutureIsDone);
    }

    internal static PipelinedSubpartition CreatePipelinedSubpartition(
        int startingBufferSize = int.MaxValue) =>
        new(0, 2, startingBufferSize, PartitionTestUtils.CreatePartition());

    /// <summary>A writer that leaves the buffers to the test.</summary>
    private sealed class KeepingChannelStateWriter : IChannelStateWriter
    {
        public void Start(long checkpointId, CheckpointOptions checkpointOptions)
        {
        }

        public void AddInputData(
            long checkpointId, InputChannelInfo info, int startSeqNum, IEnumerator<IBuffer> data) =>
            throw new NotSupportedException();

        public void AddOutputData(
            long checkpointId, ResultSubpartitionInfo info, int startSeqNum, params IBuffer[] data) =>
            throw new NotSupportedException();

        public void AddOutputDataFuture(
            long checkpointId,
            ResultSubpartitionInfo info,
            int startSeqNum,
            Task<IReadOnlyList<IBuffer>> data)
        {
        }

        public void FinishInput(long checkpointId)
        {
        }

        public void FinishOutput(long checkpointId)
        {
        }

        public void Abort(long checkpointId, Exception cause, bool cleanup)
        {
        }

        public void Dispose()
        {
        }
    }
}
