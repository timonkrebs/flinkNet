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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

using TestRecordDeserializers =
    Dictionary<InputChannelInfo, StreamTaskNetworkInputTest.TestRecordDeserializer>;

/// <summary>Tests for <see cref="StreamTaskNetworkInput{T}"/>.</summary>
public class StreamTaskNetworkInputTest
{
    private const int PageSize = 1000;

    private static readonly string[] TmpDirectories = [Path.GetTempPath()];

    private readonly StreamTestSingleInputGate<long> _inputGate = new(2, LongSerializer.Instance);
    private readonly CollectingDataOutput<long> _output = new();

    [Fact]
    public void TestIsAvailableWithBufferedDataInDeserializer()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(CreateDataBuffer());

        AssertHasNextElement(input);
        AssertHasNextElement(input);
        Assert.Equal([42L, 44L], _output.Values);
    }

    /// <summary><see cref="InputGate"/> on <see cref="CheckpointBarrier"/> can enqueue a mailbox action to
    /// execute and <see cref="StreamTaskNetworkInput{T}"/> must allow this action to execute before
    /// processing a following record.</summary>
    [Fact]
    public void TestNoDataProcessedAfterCheckpointBarrier()
    {
        var barrier = new CheckpointBarrier(0, 0, CheckpointOptions.ForCheckpointWithDefaultLocation());
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            new BufferOrEvent(barrier, new InputChannelInfo(0, 0)), CreateDataBuffer());

        AssertHasNextElement(input);
        Assert.Empty(_output.Events);
    }

    [Fact]
    public async Task TestSnapshotAfterEndOfPartition()
    {
        const int checkpointId = 0;
        var inputGate = new StreamTestSingleInputGate<long>(1, LongSerializer.Instance);
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateUnalignedCheckpointedInputGate(inputGate.InputGate));

        inputGate.SendEvent(CreateUnalignedBarrier(checkpointId), 0);
        inputGate.SendElement(new StreamRecord<long>(42L), 0);

        AssertHasNextElement(input);
        AssertHasNextElement(input);
        Assert.Equal([42L], _output.Values);

        // send EndOfPartitionEvent and ensure that deserializer has been released
        inputGate.SendEvent(EndOfPartitionEvent.Instance, 0);
        input.EmitNext(_output);

        // now snapshot all inflight buffers
        await input.PrepareSnapshot(IChannelStateWriter.NoOp, checkpointId).OrTimeout();
    }

    [Fact]
    public void TestReleasingDeserializerTimely()
    {
        TestRecordDeserializers deserializers = CreateDeserializers(_inputGate.InputGate);
        var copiedDeserializers = new TestRecordDeserializers(deserializers);
        var input = new TestStreamTaskNetworkInput(_inputGate.InputGate, deserializers);

        foreach (InputChannelInfo channelInfo in _inputGate.InputGate.GetChannelInfos())
        {
            Assert.Contains(channelInfo, deserializers);

            _inputGate.SendEvent(EndOfPartitionEvent.Instance, channelInfo.InputChannelIdx);
            input.EmitNext(_output);
            Assert.True(copiedDeserializers[channelInfo].IsCleared);
            Assert.DoesNotContain(channelInfo, deserializers);
        }
    }

    [Fact]
    public void TestInputStatusAfterEndOfRecovery()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate));

        _inputGate.SendElement(new StreamRecord<long>(42L), 0);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        _inputGate.SendEvent(EndOfOutputChannelStateEvent.Instance, 0);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        _inputGate.SendEvent(EndOfOutputChannelStateEvent.Instance, 1);
        Assert.Equal(DataInputStatus.EndOfRecovery, input.EmitNext(_output));
    }

    [Fact]
    public void TestRecordsAreProcessedInBatches()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate), canEmitBatchOfRecords: () => true);

        // Test for records are processed in batches
        const int expectedElementCount = 3;
        for (int i = 0; i < expectedElementCount; i++)
        {
            _inputGate.SendElement(new StreamRecord<long>(i), i % 2);
        }

        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        Assert.Equal([0L, 1L, 2L], _output.Values.Order());

        // Test for records are processed in batches during processing event
        _inputGate.SendEvent(EndOfPartitionEvent.Instance, 0);
        for (int i = 0; i < expectedElementCount; i++)
        {
            _inputGate.SendElement(new StreamRecord<long>(i), 1);
        }

        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        Assert.Equal([0L, 1L, 2L], _output.Values.Skip(expectedElementCount));
    }

    [Fact]
    public void TestBatchProcessingRecordsCanBeInterrupted()
    {
        bool canEmitBatchOfRecords = false;
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate),
            canEmitBatchOfRecords: () => canEmitBatchOfRecords);

        // Test for batch processing records can be interrupted and can be recovered
        const int expectedElementCount = 5;
        for (int i = 0; i < expectedElementCount; i++)
        {
            _inputGate.SendElement(new StreamRecord<long>(i), i % 2);
        }

        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        Assert.Single(_output.Values);
        canEmitBatchOfRecords = true;
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        Assert.Equal(expectedElementCount, _output.Values.Count());

        // Test for batch processing records can be interrupted and can be recovered during
        // processing event
        _inputGate.SendEvent(EndOfPartitionEvent.Instance, 0);
        for (int i = 0; i < expectedElementCount; i++)
        {
            _inputGate.SendElement(new StreamRecord<long>(i), 1);
        }

        // Just process the event
        canEmitBatchOfRecords = false;
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        Assert.Equal(expectedElementCount, _output.Values.Count());
        canEmitBatchOfRecords = true;
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        Assert.Equal(expectedElementCount * 2, _output.Values.Count());
    }

    [Fact]
    public void TestProcessRecordAttributes()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate), canEmitBatchOfRecords: () => true);

        RecordAttributes backlogRecordAttributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();
        RecordAttributes nonBacklogRecordAttributes =
            new RecordAttributesBuilder([]).SetBacklog(false).Build();

        var element1 = new StreamRecord<long>(0L, 0);
        var element2 = new StreamRecord<long>(1L, 1);
        var element3 = new StreamRecord<long>(2L, 2);
        _inputGate.SendElement(element1, 1);
        _inputGate.SendElement(backlogRecordAttributes, 0);
        input.EmitNext(_output);
        Assert.Equal([element1, backlogRecordAttributes], _output.Events);
        _output.Events.Clear();

        _inputGate.SendElement(backlogRecordAttributes, 1);
        _inputGate.SendElement(element2, 1);
        _inputGate.SendElement(element3, 1);
        input.EmitNext(_output);
        Assert.Empty(_output.Events);
        input.EmitNext(_output);
        Assert.Equal([element2, element3], _output.Events);
        _output.Events.Clear();

        _inputGate.SendElement(nonBacklogRecordAttributes, 0);
        _inputGate.SendElement(nonBacklogRecordAttributes, 1);
        input.EmitNext(_output);
        input.EmitNext(_output);
        Assert.Equal([nonBacklogRecordAttributes], _output.Events);
    }

    [Fact]
    public void TestCloseThrowsReleaseFailureFromChannelWithoutError()
    {
        TestRecordDeserializers deserializers = CreateDeserializers(_inputGate.InputGate);
        var copiedDeserializers = new TestRecordDeserializers(deserializers);
        var error = new IOException("something else broke");
        deserializers[new InputChannelInfo(0, 0)].ErrorOnClear = error;
        var input = new TestStreamTaskNetworkInput(_inputGate.InputGate, deserializers);

        Assert.Same(error, Assert.Throws<IOException>(input.Dispose));

        // Not in Java: the others are released anyway.
        Assert.True(copiedDeserializers[new InputChannelInfo(0, 1)].IsCleared);
    }

    // Not in Java.
    [Fact]
    public void TestDisposeAlsoClosesGateIfDeserializerCannotBeReleased()
    {
        CheckpointedInputGate checkpointedInputGate =
            CreateUnalignedCheckpointedInputGate(_inputGate.InputGate);
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(checkpointedInputGate);
        _inputGate.SendEvent(CreateUnalignedBarrier(1), 1);
        AssertHasNextElement(input);
        Task pendingCheckpoint = checkpointedInputGate.GetAllBarriersReceivedFuture(1);
        Assert.False(pendingCheckpoint.IsCompleted);

        var error = new IOException("The buffer can't be given back.");
        _inputGate.SendBuffer(CreateBuffer(new FailingRecycler(error)), 0);
        AssertHasNextElement(input);

        Assert.Same(error, Assert.Throws<IOException>(input.Dispose));

        Assert.True(pendingCheckpoint.IsCanceled);
    }

    // Not in Java.
    [Fact]
    public void TestPrepareSnapshotStoresUnconsumedBuffers()
    {
        const int checkpointId = 1;
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateUnalignedCheckpointedInputGate(_inputGate.InputGate));
        _inputGate.SendEvent(CreateUnalignedBarrier(checkpointId), 1);
        AssertHasNextElement(input);
        IBuffer buffer = CreateBuffer();
        int bufferSize = buffer.ReadableBytes;
        _inputGate.SendBuffer(buffer, 0);

        // The deserializer still has the second record of the buffer.
        AssertHasNextElement(input);
        Assert.Equal([42L], _output.Values);

        var stateWriter = new RecordingChannelStateWriter();
        stateWriter.Start(checkpointId, CreateUnalignedBarrier(checkpointId).CheckpointOptions);
        Task future = input.PrepareSnapshot(stateWriter, checkpointId);
        IBuffer unconsumed = Assert.Single(stateWriter.GetAddedInput(new InputChannelInfo(0, 0)));
        Assert.Equal(bufferSize / 2, unconsumed.ReadableBytes);
        Assert.Empty(stateWriter.GetAddedInput(new InputChannelInfo(0, 1)));

        // The snapshot is not complete until all channels have sent the barrier.
        Assert.False(future.IsCompleted);
        _inputGate.SendEvent(CreateUnalignedBarrier(checkpointId), 0);
        AssertHasNextElement(input);
        AssertHasNextElement(input);
        Assert.Equal([42L, 44L], _output.Values);
        Assert.True(future.IsCompletedSuccessfully);
    }

    // Not in Java.
    [Fact]
    public void TestCombinesWatermarksOfAllChannels()
    {
        // The channels of the second gate have the same indexes as those of the first one.
        var otherGate = new StreamTestSingleInputGate<long>(1, LongSerializer.Instance, gateIndex: 1);
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(new UnionInputGate(_inputGate.InputGate, otherGate.InputGate)),
            numInputChannels: 3);
        var latencyMarker = new LatencyMarker(3, new OperatorID(), 0);

        _inputGate.SendElement(new Watermark(5), 0);
        AssertHasNextElement(input);
        _inputGate.SendElement(new Watermark(7), 1);
        AssertHasNextElement(input);
        Assert.Empty(_output.Events);

        otherGate.SendElement(new Watermark(6), 0);
        AssertHasNextElement(input);
        Assert.Equal([new Watermark(5)], _output.Events);

        _inputGate.SendElement(WatermarkStatus.Idle, 0);
        AssertHasNextElement(input);
        Assert.Equal([new Watermark(5), new Watermark(6)], _output.Events);

        otherGate.SendElement(latencyMarker, 0);
        AssertHasNextElement(input);
        Assert.Equal([new Watermark(5), new Watermark(6), latencyMarker], _output.Events);
    }

    // Not in Java.
    [Fact]
    public void TestAllElementsAreProcessedInBatches()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate), canEmitBatchOfRecords: () => true);
        var latencyMarker = new LatencyMarker(3, new OperatorID(), 0);

        _inputGate.SendElement(WatermarkStatus.Idle, 1);
        _inputGate.SendElement(new Watermark(5), 0);
        _inputGate.SendElement(latencyMarker, 0);
        _inputGate.SendElement(WatermarkStatus.Idle, 0);
        _inputGate.SendElement(new StreamRecord<long>(42L), 0);
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        Assert.Equal(
            [new Watermark(5), latencyMarker, WatermarkStatus.Idle, new StreamRecord<long>(42L)],
            _output.Events);
    }

    // Not in Java.
    [Theory]
    [InlineData(StopMode.Drain, StopMode.Drain, DataInputStatus.EndOfData)]
    [InlineData(StopMode.Drain, StopMode.NoDrain, DataInputStatus.Stopped)]
    public void TestInputStatusAfterEndOfData(StopMode first, StopMode second, DataInputStatus expected)
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate));

        _inputGate.SendEvent(new EndOfData(first), 0);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        _inputGate.SendEvent(new EndOfData(second), 1);
        Assert.Equal(expected, input.EmitNext(_output));
        _inputGate.SendEvent(EndOfPartitionEvent.Instance, 0);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(_output));
        _inputGate.SendEvent(EndOfPartitionEvent.Instance, 1);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
        Assert.Equal(DataInputStatus.EndOfInput, input.EmitNext(_output));
    }

    // Not in Java.
    [Fact]
    public void TestDeserializationErrorNamesChannel()
    {
        TestRecordDeserializers deserializers = CreateDeserializers(_inputGate.InputGate);
        var error = new IOException("The record is broken.");
        deserializers[new InputChannelInfo(0, 1)].ErrorOnRead = error;
        var input = new TestStreamTaskNetworkInput(_inputGate.InputGate, deserializers);

        _inputGate.SendElement(new StreamRecord<long>(42L), 1);

        var exception = Assert.Throws<IOException>(() => input.EmitNext(_output));
        Assert.Equal(
            "Can't get next record for channel InputChannelInfo{gateIdx=0, inputChannelIdx=1}",
            exception.Message);
        Assert.Same(error, exception.InnerException);
    }

    // Not in Java: declared watermarks follow with the DataStream API v2.
    [Fact]
    public void TestDeclaredWatermarksAreNotSupported()
    {
        StreamTaskNetworkInput<long> input = CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(_inputGate.InputGate));
        _inputGate.SendEvent(new WatermarkEvent(new LongWatermark(1, "my-watermark"), false), 0);

        var exception = Assert.Throws<NotSupportedException>(() => input.EmitNext(_output));
        Assert.Contains("my-watermark", exception.Message);
    }

    private static BufferOrEvent CreateDataBuffer() => new(CreateBuffer(), new InputChannelInfo(0, 0));

    /// <summary>A buffer with the records 42 and 44.</summary>
    private static IBuffer CreateBuffer(IBufferRecycler? recycler = null)
    {
        using var bufferBuilder = new BufferBuilder(
            MemorySegmentFactory.AllocateUnpooledSegment(PageSize),
            recycler ?? FreeingBufferRecycler.Instance);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        SerializeRecord(42L, bufferBuilder);
        SerializeRecord(44L, bufferBuilder);
        return BufferBuilderTestUtils.BuildSingleBuffer(bufferConsumer);
    }

    private static void SerializeRecord(long value, BufferBuilder bufferBuilder)
    {
        var serializationDelegate = new SerializationDelegate<StreamElement>(
            new StreamElementSerializer<long>(LongSerializer.Instance))
        {
            Instance = new StreamRecord<long>(value),
        };
        bufferBuilder.AppendAndCommit(
            RecordWriter.SerializeRecord(new DataOutputSerializer(128), serializationDelegate));
        Assert.False(bufferBuilder.IsFull);
    }

    private static CheckpointBarrier CreateUnalignedBarrier(long checkpointId) =>
        new(checkpointId, 0L, CheckpointOptions.ForCheckpointWithDefaultLocation().ToUnaligned());

    private static StreamTaskNetworkInput<long> CreateStreamTaskNetworkInput(
        params BufferOrEvent[] buffers) =>
        CreateStreamTaskNetworkInput(
            CreateCheckpointedInputGate(new MockInputGate(1, buffers, finishAfterLastBuffer: false)),
            numInputChannels: 1);

    private static StreamTaskNetworkInput<long> CreateStreamTaskNetworkInput(
        CheckpointedInputGate inputGate,
        int numInputChannels = 2,
        Func<bool>? canEmitBatchOfRecords = null) =>
        new(
            inputGate,
            LongSerializer.Instance,
            TmpDirectories,
            new StatusWatermarkValve(numInputChannels),
            0,
            canEmitBatchOfRecords ?? (() => false));

    private static CheckpointedInputGate CreateCheckpointedInputGate(InputGate inputGate) =>
        new(
            inputGate,
            new CheckpointBarrierTracker(
                1,
                new TestCheckpointableTask(),
                SystemClock.Instance,
                enableCheckpointAfterTasksFinished: false),
            new SyncMailboxExecutor(),
            IUpstreamRecoveryTracker.ForInputGate(inputGate));

    private static CheckpointedInputGate CreateUnalignedCheckpointedInputGate(SingleInputGate inputGate) =>
        new(
            inputGate,
            SingleCheckpointBarrierHandler.CreateUnalignedCheckpointBarrierHandler(
                TestSubtaskCheckpointCoordinator.Instance,
                "test",
                new TestCheckpointableTask(),
                SystemClock.Instance,
                enableCheckpointsAfterTasksFinish: false,
                inputGate),
            new SyncMailboxExecutor());

    private static TestRecordDeserializers CreateDeserializers(ICheckpointableInput inputGate) =>
        inputGate.GetChannelInfos().ToDictionary(
            channelInfo => channelInfo, _ => new TestRecordDeserializer());

    private void AssertHasNextElement(StreamTaskNetworkInput<long> input)
    {
        Assert.True(input.GetAvailableFuture().IsCompleted);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(_output));
    }

    /// <summary>A deserializer that can fail.</summary>
    internal sealed class TestRecordDeserializer
        : IRecordDeserializer<IDeserializationDelegate<StreamElement>>
    {
        public Exception? ErrorOnRead { get; set; }

        public Exception? ErrorOnClear { get; set; }

        public bool IsCleared { get; private set; }

        public DeserializationResult GetNextRecord(IDeserializationDelegate<StreamElement> target) =>
            throw ErrorOnRead ?? new NotSupportedException();

        public void SetNextBuffer(IBuffer buffer) => buffer.RecycleBuffer();

        public IEnumerator<IBuffer> GetUnconsumedBuffer() => throw new NotSupportedException();

        public void Clear()
        {
            if (ErrorOnClear is not null)
            {
                throw ErrorOnClear;
            }

            IsCleared = true;
        }
    }

    private sealed class TestStreamTaskNetworkInput(
        SingleInputGate inputGate, TestRecordDeserializers deserializers)
        : AbstractStreamTaskNetworkInput<long, TestRecordDeserializer>(
            CreateCheckpointedInputGate(inputGate),
            LongSerializer.Instance,
            new StatusWatermarkValve(inputGate.NumberOfInputChannels),
            0,
            deserializers,
            () => false)
    {
        public override Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
            throw new NotSupportedException();
    }

    private sealed class FailingRecycler(Exception error) : IBufferRecycler
    {
        public void Recycle(MemorySegment memorySegment) => throw error;
    }
}
