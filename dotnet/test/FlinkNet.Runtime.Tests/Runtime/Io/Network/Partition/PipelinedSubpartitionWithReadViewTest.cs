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
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Additional tests for <see cref="PipelinedSubpartition"/> which require an availability listener
/// and a read view.</summary>
/// <seealso cref="PipelinedSubpartitionTest"/>
public class PipelinedSubpartitionWithReadViewTest : IDisposable
{
    private readonly ResultPartition _resultPartition;
    private readonly PipelinedSubpartition _subpartition;
    private readonly AwaitableBufferAvailabilityListener _availabilityListener = new();
    private readonly PipelinedSubpartitionView _readView;

    public PipelinedSubpartitionWithReadViewTest()
        : this(ResultPartitionType.Pipelined)
    {
    }

    private protected PipelinedSubpartitionWithReadViewTest(ResultPartitionType type)
    {
        _resultPartition = PartitionTestUtils.CreatePartition(type);
        _resultPartition.Setup();
        _subpartition = type == ResultPartitionType.PipelinedApproximate
            ? new PipelinedApproximateSubpartition(0, 2, int.MaxValue, _resultPartition)
            : new PipelinedSubpartition(0, 2, int.MaxValue, _resultPartition);
        _readView = _subpartition.CreateReadView(_availabilityListener);
    }

    public void Dispose()
    {
        _readView.ReleaseAllResources();
        _subpartition.Release();
        GC.SuppressFinalize(this);
    }

    private protected IReadOnlyCollection<ResultPartitionID> ReleaseReadView()
    {
        _readView.ReleaseAllResources();
        return _resultPartition.PartitionManager.GetUnreleasedPartitions();
    }

    [Fact]
    public void TestAddTwoNonFinishedBuffer()
    {
        _subpartition.Add(CreateBufferBuilder().CreateBufferConsumer());
        _subpartition.Add(CreateBufferBuilder().CreateBufferConsumer());

        Assert.Throws<InvalidOperationException>(() => _readView.GetNextBuffer());
    }

    [Fact]
    public virtual void TestRelease()
    {
        _readView.ReleaseAllResources();
        _resultPartition.Dispose();
        Assert.DoesNotContain(
            _resultPartition.PartitionId, _resultPartition.PartitionManager.GetUnreleasedPartitions());
    }

    [Fact]
    public void TestAddEmptyNonFinishedBuffer()
    {
        AssertNotifications(0);

        BufferBuilder bufferBuilder = CreateBufferBuilder();
        _subpartition.Add(bufferBuilder.CreateBufferConsumer());

        AssertNotifications(0);
        AssertNoNextBuffer(_readView);

        bufferBuilder.Finish();
        bufferBuilder = CreateBufferBuilder();
        _subpartition.Add(bufferBuilder.CreateBufferConsumer());

        AssertBacklog(1);
        AssertNotifications(1); // notification from finishing previous buffer.
        AssertNoNextBuffer(_readView);
        AssertBacklog(0);
    }

    [Fact]
    public void TestAddNonEmptyNotFinishedBuffer()
    {
        AssertNotifications(0);

        _subpartition.Add(CreateFilledUnfinishedBufferConsumer(1024));

        // note that since the buffer builder is not finished, there is still a retained instance!
        AssertBacklog(0);
        AssertNextBuffer(_readView, 1024, false, 0, false, false);
    }

    /// <summary>Normally moreAvailable flag from InputChannel should ignore non finished BufferConsumers,
    /// otherwise we would busy loop on the unfinished BufferConsumers.</summary>
    [Fact]
    public void TestUnfinishedBufferBehindFinished()
    {
        _subpartition.Add(CreateFilledFinishedBufferConsumer(1025)); // finished
        _subpartition.Add(CreateFilledUnfinishedBufferConsumer(1024)); // not finished

        AssertBacklog(1);
        Assert.True(_availabilityListener.NumNotifications > 0);
        AssertNextBuffer(_readView, 1025, false, 0, false, true);
        // not notified, but we could still access the unfinished buffer
        AssertNextBuffer(_readView, 1024, false, 0, false, false);
        AssertNoNextBuffer(_readView);
    }

    /// <summary>After flush call unfinished BufferConsumers should be reported as available, otherwise we
    /// might not flush some of the data.</summary>
    [Fact]
    public void TestFlushWithUnfinishedBufferBehindFinished()
    {
        _subpartition.Add(CreateFilledFinishedBufferConsumer(1025)); // finished
        _subpartition.Add(CreateFilledUnfinishedBufferConsumer(1024)); // not finished
        long oldNumNotifications = _availabilityListener.NumNotifications;

        AssertBacklog(1);

        _subpartition.Flush();
        // buffer queue is > 1, should already be notified, no further notification necessary
        Assert.True(oldNumNotifications > 0);
        AssertNotifications(oldNumNotifications);

        AssertBacklog(2);
        AssertNextBuffer(_readView, 1025, true, 1, false, true);
        AssertNextBuffer(_readView, 1024, false, 0, false, false);
        AssertNoNextBuffer(_readView);
    }

    /// <summary>A flush call with a buffer size of 1 should always notify consumers (unless already
    /// flushed).</summary>
    [Fact]
    public void TestFlushWithUnfinishedBufferBehindFinished2()
    {
        // no buffers -> no notification or any other effects
        _subpartition.Flush();
        AssertNotifications(0);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(1025)); // finished
        _subpartition.Add(CreateFilledUnfinishedBufferConsumer(1024)); // not finished

        AssertBacklog(1);
        AssertNextBuffer(_readView, 1025, false, 0, false, true);

        long oldNumNotifications = _availabilityListener.NumNotifications;
        _subpartition.Flush();
        // buffer queue is 1 again -> need to flush
        AssertNotifications(oldNumNotifications + 1);
        _subpartition.Flush();
        // calling again should not flush again
        AssertNotifications(oldNumNotifications + 1);

        AssertBacklog(1);
        AssertNextBuffer(_readView, 1024, false, 0, false, false);
        AssertNoNextBuffer(_readView);
    }

    [Fact]
    public void TestMultipleEmptyBuffers()
    {
        AssertNotifications(0);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(0));
        AssertNotifications(0);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(0));
        AssertNotifications(1);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(0));
        AssertNotifications(1);
        AssertBacklog(2);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(1024));
        AssertNotifications(1);

        AssertNextBuffer(_readView, 1024, false, 0, false, true);
    }

    [Fact]
    public void TestEmptyFlush()
    {
        _subpartition.Flush();
        AssertNotifications(0);
    }

    [Fact]
    public void TestBasicPipelinedProduceConsumeLogic()
    {
        // Empty => should return null
        AssertEventAvailable(false);
        AssertNoNextBuffer(_readView);
        AssertEventAvailable(false); // also after GetNextBuffer()
        AssertNotifications(0);

        // Add data to the queue...
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        AssertEventAvailable(false);

        AssertTotal(1, 0); // the bytes are only updated when getting the buffer
        AssertBacklog(0);
        AssertNotifications(0);

        // ...and one available result
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
        AssertTotal(1, BufferSize);
        AssertBacklog(0);
        AssertNoNextBuffer(_readView);
        AssertBacklog(0);

        // Add data to the queue...
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        AssertEventAvailable(false);

        AssertTotal(2, BufferSize);
        AssertBacklog(0);
        AssertNotifications(0);

        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
        AssertTotal(2, 2 * BufferSize);
        AssertBacklog(0);
        AssertNoNextBuffer(_readView);
        AssertBacklog(0);

        // some tests with events

        // fill with: buffer, event, and buffer
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        AssertEventAvailable(false);
        _subpartition.Add(CreateEventBufferConsumer(BufferSize, BufferDataType.EventBuffer));
        AssertEventAvailable(false);
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        AssertEventAvailable(false);

        AssertTotal(5, 2 * BufferSize);
        AssertBacklog(1); // two buffers (events don't count)
        AssertNotifications(1);

        // the first buffer
        AssertNextBuffer(_readView, BufferSize, true, 0, true, true);
        AssertTotal(5, 3 * BufferSize);
        AssertBacklog(0);

        // the event
        AssertNextEvent(_readView, BufferSize, null, false, 0, false, true);
        AssertTotal(5, 4 * BufferSize);
        AssertBacklog(0);

        // the remaining buffer
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
        AssertTotal(5, 5 * BufferSize);
        AssertBacklog(0);

        // nothing more
        AssertNoNextBuffer(_readView);
        AssertBacklog(0);
        AssertTotal(5, 5 * BufferSize);
        AssertNotifications(1);
    }

    [Fact]
    public void TestBarrierOvertaking()
    {
        var channelStateWriter = new RecordingChannelStateWriter();
        _subpartition.SetChannelStateWriter(channelStateWriter);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        AssertNotifications(0, 0);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        AssertNotifications(1, 0);

        BufferConsumer eventBuffer =
            EventSerializer.ToBufferConsumer(EndOfSuperstepEvent.Instance, hasPriority: false);
        int eventSize = eventBuffer.WrittenBytes;
        _subpartition.Add(eventBuffer);
        AssertNotifications(1, 0);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(4));
        AssertNotifications(1, 0);

        int barrierSize = AddUnalignedBarrier(channelStateWriter);
        AssertNotifications(1, 1);

        IReadOnlyList<IBuffer> inflight = channelStateWriter.GetAddedOutput(_subpartition.SubpartitionInfo);
        Assert.Equal([1, 2, 4], inflight.Select(buffer => buffer.Size));
        channelStateWriter.Reset();

        AssertNextEvent(_readView, barrierSize, typeof(CheckpointBarrier), true, 2, false, true);
        AssertNextBuffer(_readView, 1, true, 1, false, true);
        AssertNextBuffer(_readView, 2, true, 0, true, true);
        AssertNextEvent(_readView, eventSize, typeof(EndOfSuperstepEvent), false, 0, false, true);
        AssertNextBuffer(_readView, 4, false, 0, false, true);
        AssertNoNextBuffer(_readView);
    }

    [Fact]
    public void TestAvailabilityAfterPriority()
    {
        _subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);

        int barrierSize = AddUnalignedBarrier(IChannelStateWriter.NoOp);
        AssertNotifications(1, 1);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        AssertNotifications(2, 1);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        AssertNotifications(2, 1);

        AssertNextEvent(_readView, barrierSize, typeof(CheckpointBarrier), true, 1, false, true);
        AssertNextBuffer(_readView, 1, false, 0, false, true);
        AssertNextBuffer(_readView, 2, false, 0, false, true);
        AssertNoNextBuffer(_readView);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void TestBacklogConsistentWithNumberOfConsumableBuffers(bool isFlushRequested, bool isFinished)
    {
        const int numberOfAddedBuffers = 5;

        for (int i = 1; i <= numberOfAddedBuffers; i++)
        {
            _subpartition.Add(
                i < numberOfAddedBuffers || isFinished
                    ? CreateFilledFinishedBufferConsumer(1024)
                    : CreateFilledUnfinishedBufferConsumer(1024));
        }

        if (isFlushRequested)
        {
            _subpartition.Flush();
        }

        if (isFinished)
        {
            _subpartition.Finish();
        }

        int backlog = _subpartition.GetBuffersInBacklogUnsafe();

        int numberOfConsumableBuffers = 0;
        while (_readView.GetAvailabilityAndBacklog(true).IsAvailable)
        {
            IBuffer buffer = _readView.GetNextBuffer()!.Buffer;
            if (buffer.IsBuffer)
            {
                numberOfConsumableBuffers++;
            }
            buffer.RecycleBuffer();
        }

        Assert.Equal(numberOfConsumableBuffers, backlog);
    }

    [Fact]
    public void TestResumeBlockedSubpartitionWithEvents()
    {
        BlockSubpartitionByCheckpoint(1);

        // add an event after subpartition blocked
        _subpartition.Add(CreateEventBufferConsumer(BufferSize, BufferDataType.EventBuffer));
        // no data available notification after adding an event
        CheckNumNotificationsAndAvailability(1);

        // Resumption will make the subpartition available.
        ResumeConsumptionAndCheckAvailability(0, true);
        AssertNextEvent(_readView, BufferSize, null, false, 0, false, true);
    }

    [Fact]
    public void TestResumeBlockedSubpartitionWithUnfinishedBufferFlushed()
    {
        BlockSubpartitionByCheckpoint(1);

        // add a buffer and flush the subpartition
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        _subpartition.Flush();
        // no data available notification after adding a buffer and flushing the subpartition
        CheckNumNotificationsAndAvailability(1);

        // Resumption will make the subpartition available.
        ResumeConsumptionAndCheckAvailability(int.MaxValue, true);
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
    }

    [Fact]
    public void TestResumeBlockedSubpartitionWithUnfinishedBufferNotFlushed()
    {
        BlockSubpartitionByCheckpoint(1);

        // add a buffer but not flush the subpartition.
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        // no data available notification after adding a buffer.
        CheckNumNotificationsAndAvailability(1);

        // Resumption will not make the subpartition available since the data is not flushed before.
        ResumeConsumptionAndCheckAvailability(int.MaxValue, false);
    }

    [Fact]
    public void TestResumeBlockedSubpartitionWithFinishedBuffers()
    {
        BlockSubpartitionByCheckpoint(1);

        // add two buffers to the subpartition
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        // no data available notification after adding the second buffer
        CheckNumNotificationsAndAvailability(1);

        // Resumption will make the subpartition available.
        ResumeConsumptionAndCheckAvailability(int.MaxValue, true);
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
    }

    [Fact]
    public void TestResumeBlockedEmptySubpartition()
    {
        BlockSubpartitionByCheckpoint(1);

        // Resumption will not make the subpartition available since it is empty.
        ResumeConsumptionAndCheckAvailability(int.MaxValue, false);
        AssertNoNextBuffer(_readView);
    }

    [Fact]
    public void TestPriorityEventBypassesBlockedSubpartition()
    {
        _subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);

        // Block the subpartition by consuming an aligned checkpoint barrier
        BlockSubpartitionByCheckpoint(1);
        Assert.Equal(0, _availabilityListener.NumPriorityEvents);

        // While blocked, add an unaligned checkpoint barrier (priority event).
        // Even though IsBlocked=true, the priority event notification should NOT
        // be suppressed — priority events must bypass blocking.
        int barrierSize = AddUnalignedBarrier(IChannelStateWriter.NoOp);

        // Priority notification should fire immediately despite IsBlocked=true
        Assert.Equal(1, _availabilityListener.NumPriorityEvents);

        AssertNextEvent(_readView, barrierSize, typeof(CheckpointBarrier), false, 0, false, true);
        AssertNoNextBuffer(_readView);
    }

    [Fact]
    public void TestDataStillBlockedAfterPriorityEventBypasses()
    {
        var channelStateWriter = new RecordingChannelStateWriter();
        _subpartition.SetChannelStateWriter(channelStateWriter);

        // Block the subpartition
        BlockSubpartitionByCheckpoint(1);

        _subpartition.Add(CreateFilledFinishedBufferConsumer(BufferSize));
        AssertNoNextBuffer(_readView);

        // Add priority event while blocked — should notify and be pollable
        int barrierSize = AddUnalignedBarrier(channelStateWriter);
        Assert.Equal(1, _availabilityListener.NumPriorityEvents);

        // Recycle inflight buffer copies held by channel state writer
        Assert.Single(channelStateWriter.GetAddedOutput(_subpartition.SubpartitionInfo));
        channelStateWriter.Reset();

        AssertNextEvent(_readView, barrierSize, typeof(CheckpointBarrier), false, 0, false, true);
        AssertNoNextBuffer(_readView);

        // After ResumeConsumption, data becomes available
        _readView.ResumeConsumption();
        AssertNextBuffer(_readView, BufferSize, false, 0, false, true);
    }

    /// <summary>Not in Java: nothing can be read while the subpartition is blocked, so there is no
    /// backlog.</summary>
    [Fact]
    public void TestBacklogOfBlockedSubpartition()
    {
        BlockSubpartitionByCheckpoint(1);
        _subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        _subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        AssertBacklog(0);

        _readView.ResumeConsumption();
        AssertBacklog(1);
    }

    /// <summary>Not in Java: the reader must notice that a barrier overtakes the records.</summary>
    [Fact]
    public void TestTimeoutNotifiesReader()
    {
        _subpartition.SetChannelStateWriter(IChannelStateWriter.NoOp);
        _subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        AssertNextBuffer(_readView, 1, false, 0, false, true);
        _subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        CheckpointOptions options = CheckpointOptions.AlignedWithTimeout(
            CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 1000);
        _subpartition.Add(
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(5, 0, options), hasPriority: false));
        AssertNotifications(1, 0);

        _subpartition.AlignedBarrierTimeout(5);

        AssertNotifications(1, 1);
        Assert.Equal(1, _availabilityListener.LastPrioritySequenceNumber);
        BufferAndBacklog barrier = _readView.GetNextBuffer()!;
        Assert.Equal(BufferDataType.PrioritizedEventBuffer, barrier.Buffer.DataType);
        Assert.Equal(1, barrier.SequenceNumber);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestAcknowledgeAllDataProcessed()
    {
        _readView.AcknowledgeAllDataProcessed();
        Assert.True(_resultPartition.AllDataProcessedFuture.IsCompleted);
    }

    // ------------------------------------------------------------------------

    /// <summary>Adds the barrier of an unaligned checkpoint, and returns its size.</summary>
    private int AddUnalignedBarrier(IChannelStateWriter channelStateWriter)
    {
        CheckpointOptions options = CheckpointOptions.Unaligned(
            CheckpointType.Checkpoint, new CheckpointStorageLocationReference([0, 1, 2]));
        channelStateWriter.Start(0, options);
        BufferConsumer barrierBuffer =
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(0, 0, options), hasPriority: true);
        int size = barrierBuffer.WrittenBytes;
        _subpartition.Add(barrierBuffer);
        return size;
    }

    private void BlockSubpartitionByCheckpoint(int numNotifications)
    {
        _subpartition.Add(CreateEventBufferConsumer(BufferSize, BufferDataType.AlignedCheckpointBarrier));

        AssertNotifications(numNotifications);
        AssertNextEvent(_readView, BufferSize, null, false, 0, false, true);
    }

    private void CheckNumNotificationsAndAvailability(int numNotifications)
    {
        AssertNotifications(numNotifications);

        // view not available and no buffer can be read
        Assert.False(_readView.GetAvailabilityAndBacklog(true).IsAvailable);
        AssertNoNextBuffer(_readView);
    }

    private void ResumeConsumptionAndCheckAvailability(int availableCredit, bool dataAvailable)
    {
        _readView.ResumeConsumption();

        Assert.Equal(dataAvailable, _readView.GetAvailabilityAndBacklog(availableCredit > 0).IsAvailable);
    }

    private void AssertNotifications(long numNotifications) =>
        Assert.Equal(numNotifications, _availabilityListener.NumNotifications);

    private void AssertNotifications(long numNotifications, long numPriorityEvents) =>
        Assert.Equal(
            (numNotifications, numPriorityEvents),
            (_availabilityListener.NumNotifications, _availabilityListener.NumPriorityEvents));

    private void AssertBacklog(int backlog) =>
        Assert.Equal(backlog, _subpartition.GetBuffersInBacklogUnsafe());

    private void AssertTotal(long numBuffers, long numBytes) =>
        Assert.Equal(
            (numBuffers, numBytes),
            (_subpartition.TotalNumberOfBuffersUnsafe, _subpartition.TotalNumberOfBytesUnsafe));

    private void AssertEventAvailable(bool isAvailable) =>
        Assert.Equal(isAvailable, _readView.GetAvailabilityAndBacklog(false).IsAvailable);

    internal static void AssertNextBuffer(
        IResultSubpartitionView readView,
        int expectedReadableBufferSize,
        bool expectedIsDataAvailable,
        int expectedBuffersInBacklog,
        bool expectedIsEventAvailable,
        bool expectedRecycledAfterRecycle) =>
        AssertNextBufferOrEvent(
            readView,
            expectedReadableBufferSize,
            true,
            null,
            expectedIsDataAvailable,
            expectedBuffersInBacklog,
            expectedIsEventAvailable,
            expectedRecycledAfterRecycle);

    private static void AssertNextEvent(
        IResultSubpartitionView readView,
        int expectedReadableBufferSize,
        Type? expectedEventClass,
        bool expectedIsDataAvailable,
        int expectedBuffersInBacklog,
        bool expectedIsEventAvailable,
        bool expectedRecycledAfterRecycle) =>
        AssertNextBufferOrEvent(
            readView,
            expectedReadableBufferSize,
            false,
            expectedEventClass,
            expectedIsDataAvailable,
            expectedBuffersInBacklog,
            expectedIsEventAvailable,
            expectedRecycledAfterRecycle);

    private static void AssertNextBufferOrEvent(
        IResultSubpartitionView readView,
        int expectedReadableBufferSize,
        bool expectedIsBuffer,
        Type? expectedEventClass,
        bool expectedIsDataAvailable,
        int expectedBuffersInBacklog,
        bool expectedIsEventAvailable,
        bool expectedRecycledAfterRecycle)
    {
        BufferAndBacklog? bufferAndBacklog = readView.GetNextBuffer();
        Assert.NotNull(bufferAndBacklog);
        IBuffer buffer = bufferAndBacklog.Buffer;

        Assert.Equal(expectedReadableBufferSize, buffer.ReadableBytes);
        Assert.Equal(expectedIsBuffer, buffer.IsBuffer);
        if (expectedEventClass is not null)
        {
            AbstractEvent @event = EventSerializer.FromBuffer(buffer);
            Assert.IsType(expectedEventClass, @event);
        }
        Assert.Equal(expectedIsDataAvailable, bufferAndBacklog.IsDataAvailable);
        Assert.Equal(expectedIsDataAvailable, readView.GetAvailabilityAndBacklog(true).IsAvailable);
        Assert.Equal(expectedBuffersInBacklog, bufferAndBacklog.BuffersInBacklog);
        Assert.Equal(expectedIsEventAvailable, bufferAndBacklog.IsEventAvailable);
        Assert.Equal(expectedIsEventAvailable, readView.GetAvailabilityAndBacklog(false).IsAvailable);

        Assert.False(buffer.IsRecycled);
        buffer.RecycleBuffer();
        Assert.Equal(expectedRecycledAfterRecycle, buffer.IsRecycled);
    }

    internal static void AssertNoNextBuffer(IResultSubpartitionView readView) =>
        Assert.Null(readView.GetNextBuffer());
}
