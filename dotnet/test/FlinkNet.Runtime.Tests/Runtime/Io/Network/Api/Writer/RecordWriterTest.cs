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

using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Serialization.Types;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Tests for the <see cref="RecordWriter{T}"/>.</summary>
public class RecordWriterTest
{
    private static readonly CheckpointBarrier Barrier = new(
        int.MaxValue + 919192L,
        int.MaxValue + 18828228L,
        CheckpointOptions.ForCheckpointWithDefaultLocation());

    // ---------------------------------------------------------------------------------------------
    // Resource release tests
    // ---------------------------------------------------------------------------------------------

    /// <summary>Tests broadcasting events when no records have been emitted yet.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestBroadcastEventNoRecords(bool isBroadcastWriter)
    {
        const int numberOfSubpartitions = 4;
        ResultPartition partition = CreateResultPartition(32, numberOfSubpartitions);
        using RecordWriter<ByteArrayIO> writer = CreateRecordWriter<ByteArrayIO>(
            partition, isBroadcastWriter);

        // No records emitted yet, broadcast should not request a buffer
        writer.BroadcastEvent(Barrier);

        Assert.Equal(0, partition.BufferPool.BestEffortGetNumOfUsedBuffers());

        for (int i = 0; i < numberOfSubpartitions; i++)
        {
            Assert.Equal(1, partition.GetNumberOfQueuedBuffers(i));
            IResultSubpartitionView view = CreateView(partition, i);
            Assert.Equal(Barrier, ReadEvent(view));
            Assert.False(view.GetAvailabilityAndBacklog(true).IsAvailable);
        }
    }

    /// <summary>Tests broadcasting events when records have been emitted. The emitted records cover all three
    /// <c>SerializationResult</c> types.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestBroadcastEventMixedRecords(bool isBroadcastWriter)
    {
        const int numberOfSubpartitions = 4;
        const int bufferSize = 32;
        const int lenBytes = 4; // serialized length

        ResultPartition partition = CreateResultPartition(bufferSize, numberOfSubpartitions);
        using RecordWriter<ByteArrayIO> writer = CreateRecordWriter<ByteArrayIO>(
            partition, isBroadcastWriter);

        // Emit records on some subpartitions first (requesting buffers), then
        // broadcast the event. The record buffers should be emitted first, then
        // the event. After the event, no new buffer should be requested.

        // (i) Smaller than the buffer size, (ii) larger than the buffer size, (iii) exactly the buffer size
        foreach (int size in new[] { bufferSize / 2, bufferSize + 1, bufferSize - lenBytes })
        {
            writer.Emit(new ByteArrayIO(new byte[size]));
        }

        // (iv) Broadcast the event
        writer.BroadcastEvent(Barrier);

        // the number of buffers before the event, for each subpartition
        int[] numBuffers = isBroadcastWriter ? [3, 3, 3, 3] : [1, 2, 1, 0];
        Assert.Equal(isBroadcastWriter ? 3 : 4, partition.BufferPool.BestEffortGetNumOfUsedBuffers());

        for (int i = 0; i < numberOfSubpartitions; i++)
        {
            Assert.Equal(numBuffers[i] + 1, partition.GetNumberOfQueuedBuffers(i));
            IResultSubpartitionView view = CreateView(partition, i);
            for (int j = 0; j < numBuffers[i]; j++)
            {
                Assert.True(view.GetNextBuffer()!.Buffer.IsBuffer);
            }

            // every queue's last element should be the event
            Assert.Equal(Barrier, ReadEvent(view));
        }
    }

    /// <summary>Tests that event buffers are properly recycled when broadcasting events to multiple
    /// subpartitions.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestBroadcastEventBufferReferenceCounting(bool isBroadcastWriter)
    {
        const int numSubpartitions = 2;
        ResultPartition partition = CreateResultPartition(32 * 1024, numSubpartitions);
        using RecordWriter<IntValue> writer = CreateRecordWriter<IntValue>(partition, isBroadcastWriter);

        writer.BroadcastEvent(EndOfPartitionEvent.Instance);

        // process all collected events (recycles the buffer)
        var buffers = new IBuffer[numSubpartitions];
        for (int i = 0; i < numSubpartitions; i++)
        {
            Assert.Equal(1, partition.GetNumberOfQueuedBuffers(i));
            buffers[i] = CreateView(partition, i).GetNextBuffer()!.Buffer;
            Assert.Same(EndOfPartitionEvent.Instance, EventSerializer.FromBuffer(buffers[i]));
            buffers[i].RecycleBuffer();
        }

        Assert.All(buffers, buffer => Assert.True(buffer.IsRecycled));
    }

    /// <summary>Tests that broadcasted events' and records' buffers are independent (in their (reader)
    /// indices) once they are put into the queue for consumption when broadcasting events to multiple
    /// subpartitions.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void TestBroadcastBufferIndependence(bool isBroadcastWriter, bool broadcastEvent)
    {
        ResultPartition partition = CreateResultPartition(4096, 2);
        using RecordWriter<IntValue> writer = CreateRecordWriter<IntValue>(partition, isBroadcastWriter);

        if (broadcastEvent)
        {
            writer.BroadcastEvent(EndOfPartitionEvent.Instance);
        }
        else
        {
            writer.BroadcastEmit(new IntValue(0));
        }

        // verify added to all queues
        Assert.Equal(1, partition.GetNumberOfQueuedBuffers(0));
        Assert.Equal(1, partition.GetNumberOfQueuedBuffers(1));

        // these two buffers may share the memory but not the indices!
        IBuffer buffer1 = CreateView(partition, 0).GetNextBuffer()!.Buffer;
        IBuffer buffer2 = CreateView(partition, 1).GetNextBuffer()!.Buffer;
        Assert.Equal(0, buffer1.ReaderIndex);
        Assert.Equal(0, buffer2.ReaderIndex);
        buffer1.ReaderIndex = 1;
        Assert.Equal(0, buffer2.ReaderIndex);
    }

    /// <summary>The results of emitting records via BroadcastEmit with or without broadcast optimization
    /// enabled should be the same, that is all the target subpartitions can receive the whole
    /// outputs.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestBroadcastEmitRecord(bool isBroadcastWriter)
    {
        const int numberOfSubpartitions = 4;
        const int bufferSize = 32;
        const int numValues = 8;
        const int serializationLength = 4;

        ResultPartition partition = CreateResultPartition(bufferSize, numberOfSubpartitions);
        using RecordWriter<ISerializationTestType> writer =
            CreateRecordWriter<ISerializationTestType>(partition, isBroadcastWriter);

        List<ISerializationTestType> records = CreateRecords(numValues);
        records.ForEach(writer.BroadcastEmit);

        const int numRequiredBuffers = numValues / (bufferSize / (4 + serializationLength));
        Assert.Equal(
            isBroadcastWriter ? numRequiredBuffers : numRequiredBuffers * numberOfSubpartitions,
            partition.BufferPool.BestEffortGetNumOfUsedBuffers());

        for (int i = 0; i < numberOfSubpartitions; i++)
        {
            Assert.Equal(numRequiredBuffers, partition.GetNumberOfQueuedBuffers(i));
            VerifyDeserializationResults(CreateView(partition, i), records, numRequiredBuffers);
        }
    }

    /// <summary>Tests that <see cref="RecordWriter{T}.IsAvailable"/> depends on the buffer pool.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestIsAvailableOrNot(bool isBroadcastWriter)
    {
        var globalPool = new NetworkBufferPool(10, 128);
        IBufferPool localPool = globalPool.CreateBufferPool(1, 1, 1, int.MaxValue, 0);
        ResultPartition resultPartition =
            new ResultPartitionBuilder { BufferPoolFactory = () => localPool }.Build();
        resultPartition.Setup();

        using RecordWriter<IntValue> recordWriter = CreateRecordWriter<IntValue>(
            resultPartition, isBroadcastWriter);

        // record writer is available because of initial available global pool
        Assert.True(recordWriter.GetAvailableFuture().IsCompleted);
        Assert.True(recordWriter.IsAvailable());

        // request one buffer from the local pool to make it unavailable afterwards
        using (BufferBuilder? bufferBuilder = localPool.RequestBufferBuilder(0))
        {
            Assert.NotNull(bufferBuilder);
            Assert.False(recordWriter.GetAvailableFuture().IsCompleted);
            Assert.False(recordWriter.IsAvailable());

            // recycle the buffer to make the local pool available again
            BufferBuilderTestUtils.BuildSingleBuffer(bufferBuilder).RecycleBuffer();
        }
        Assert.True(recordWriter.GetAvailableFuture().IsCompleted);
        Assert.True(recordWriter.IsAvailable());

        localPool.LazyDestroy();
        globalPool.Destroy();
    }

    [Fact]
    public void TestRandomEmit()
    {
        const int numberOfSubpartitions = 4;
        ResultPartition partition = CreateResultPartition(1024, numberOfSubpartitions);
        using RecordWriter<IntValue> writer = CreateRecordWriter<IntValue>(
            partition, isBroadcastWriter: false);

        for (int i = 0; i < 1000; i++)
        {
            writer.RandomEmit(new IntValue(i));
        }

        // Each of them gets some of the records.
        Assert.All(
            Enumerable.Range(0, numberOfSubpartitions),
            subpartition => Assert.True(partition.GetNumberOfQueuedBuffers(subpartition) > 0));
    }

    // ---------------------------------------------------------------------------------------------
    // Flushing
    // ---------------------------------------------------------------------------------------------

    [Theory]
    [InlineData(0, true)]
    [InlineData(-1, false)]
    public void TestFlushAfterEveryRecord(long timeout, bool isFlushed)
    {
        ResultPartition partition = CreateResultPartition(1024, 2);
        using RecordWriter<IntValue> writer =
            new RecordWriterBuilder<IntValue>().SetTimeout(timeout).Build(partition);
        IResultSubpartitionView[] views = [CreateView(partition, 0), CreateView(partition, 1)];

        writer.Emit(new IntValue(1), 1);
        Assert.False(views[0].GetAvailabilityAndBacklog(true).IsAvailable);
        Assert.Equal(isFlushed, views[1].GetAvailabilityAndBacklog(true).IsAvailable);

        writer.BroadcastEmit(new IntValue(2));
        Assert.Equal(isFlushed, views[0].GetAvailabilityAndBacklog(true).IsAvailable);
        Assert.Equal(isFlushed, views[1].GetAvailabilityAndBacklog(true).IsAvailable);
    }

    [Fact]
    public async Task TestFlushAfterTimeout()
    {
        ResultPartition partition = CreateResultPartition(1024, 1);
        RecordWriter<IntValue> writer = new RecordWriterBuilder<IntValue>().SetTimeout(1).Build(partition);
        var listener = new DataAvailableListener();
        partition.CreateSubpartitionView(new ResultSubpartitionIndexSet(0), listener);

        writer.Emit(new IntValue(1));

        // Nobody else flushes the unfinished buffer.
        await listener.DataAvailable.OrTimeout();
        writer.Dispose();
        writer.Dispose();
    }

    [Fact]
    public async Task TestExceptionOfFlusher()
    {
        var partition = new FailingFlushResultPartitionWriter();
        using RecordWriter<IntValue> writer =
            new RecordWriterBuilder<IntValue>().SetTimeout(1).SetTaskName("task").Build(partition);
        Assert.Equal("OutputFlusher for task", await partition.FlushedBy.OrTimeout());

        void EmitUntilError()
        {
            // The writer doesn't check for an error at each record.
            while (true)
            {
                writer.Emit(new IntValue(1));
            }
        }
        IOException exception = Assert.Throws<IOException>(EmitUntilError);
        Assert.IsType<InvalidOperationException>(exception.InnerException);
    }

    [Fact]
    public void TestIllegalTimeout() =>
        Assert.ThrowsAny<ArgumentException>(
            () => new RecordWriterBuilder<IntValue>().SetTimeout(-2).Build(new MockResultPartitionWriter()));

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    internal static List<ISerializationTestType> CreateRecords(int numRecords)
    {
        var random = new Random(1);
        return Enumerable.Range(0, numRecords).Select(_ => new IntType().GetRandom(random)).ToList();
    }

    internal static void VerifyDeserializationResults(
        IResultSubpartitionView view,
        IReadOnlyCollection<ISerializationTestType> expectedRecords,
        int numBuffers)
    {
        var deserializer =
            new SpillingAdaptiveSpanningRecordDeserializer<ISerializationTestType>([Path.GetTempPath()]);
        var records = new Queue<ISerializationTestType>(expectedRecords);
        int assertRecords = 0;
        for (int j = 0; j < numBuffers; j++)
        {
            deserializer.SetNextBuffer(view.GetNextBuffer()!.Buffer);
            assertRecords += DeserializationUtils.DeserializeRecords(records, deserializer);
        }
        Assert.False(view.GetAvailabilityAndBacklog(true).IsAvailable);
        Assert.Equal(expectedRecords.Count, assertRecords);
    }

    internal static ResultPartition CreateResultPartition(int bufferSize, int numSubpartitions)
    {
        ResultPartition partition = PartitionTestUtils.CreatePartition(
            new NetworkBufferPool(1024, bufferSize), ResultPartitionType.Pipelined, numSubpartitions);
        partition.Setup();
        return partition;
    }

    internal static IResultSubpartitionView CreateView(ResultPartition partition, int subpartition) =>
        partition.CreateSubpartitionView(
            new ResultSubpartitionIndexSet(subpartition), new NoOpBufferAvailabilityListener());

    /// <summary>Reads an event and recycles its buffer.</summary>
    internal static AbstractEvent ReadEvent(IResultSubpartitionView view)
    {
        IBuffer buffer = view.GetNextBuffer()!.Buffer;
        Assert.False(buffer.IsBuffer);
        AbstractEvent @event = EventSerializer.FromBuffer(buffer);
        buffer.RecycleBuffer();
        return @event;
    }

    /// <summary>Creates the <see cref="RecordWriter{T}"/> instance based on whether it is a broadcast
    /// writer.</summary>
    private static RecordWriter<T> CreateRecordWriter<T>(
        IResultPartitionWriter writer, bool isBroadcastWriter)
        where T : IIOReadableWritable
    {
        var builder = new RecordWriterBuilder<T>();
        if (isBroadcastWriter)
        {
            builder.SetChannelSelector(new BroadcastChannelSelector<T>());
        }
        RecordWriter<T> recordWriter = builder.Build(writer);
        Assert.Equal(isBroadcastWriter, recordWriter is BroadcastRecordWriter<T>);
        return recordWriter;
    }

    private sealed class BroadcastChannelSelector<T> : IChannelSelector<T>
        where T : IIOReadableWritable
    {
        public bool IsBroadcast => true;

        public void Setup(int numberOfChannels)
        {
        }

        public int SelectChannel(T record) => throw new NotSupportedException();
    }

    private sealed class ByteArrayIO(byte[] bytes) : IIOReadableWritable
    {
        public void Write(IDataOutputView output) => output.Write(bytes);

        public void Read(IDataInputView input) => input.ReadFully(bytes);
    }

    private sealed class DataAvailableListener : IBufferAvailabilityListener
    {
        private readonly TaskCompletionSource _dataAvailable = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public Task DataAvailable => _dataAvailable.Task;

        public void NotifyDataAvailable(IResultSubpartitionView view) => _dataAvailable.TrySetResult();
    }

    private sealed class FailingFlushResultPartitionWriter : MockResultPartitionWriter
    {
        private readonly TaskCompletionSource<string?> _flushedBy =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<string?> FlushedBy => _flushedBy.Task;

        public override void FlushAll()
        {
            _flushedBy.TrySetResult(Thread.CurrentThread.Name);
            throw new InvalidOperationException("Expected test exception");
        }
    }
}
