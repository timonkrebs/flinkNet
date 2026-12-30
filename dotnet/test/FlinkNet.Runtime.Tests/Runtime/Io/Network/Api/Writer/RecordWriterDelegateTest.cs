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

using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Tests for the <see cref="SingleRecordWriter{T}"/> and
/// <see cref="MultipleRecordWriters{T}"/>.</summary>
public sealed class RecordWriterDelegateTest : IDisposable
{
    private const int RecordSize = 8;

    private const int NumberOfBuffers = 10;

    private const int MemorySegmentSize = 128;

    private readonly NetworkBufferPool _globalPool = new(NumberOfBuffers, MemorySegmentSize);

    public void Dispose()
    {
        _globalPool.DestroyAllBufferPools();
        _globalPool.Destroy();
    }

    [Fact]
    public async Task TestSingleRecordWriterAvailability()
    {
        RecordWriter<IntValue> recordWriter = CreateRecordWriter();
        using var writerDelegate = new SingleRecordWriter<IntValue>(recordWriter);

        Assert.Same(recordWriter, writerDelegate.GetRecordWriter(0));
        await VerifyAvailability(writerDelegate);
    }

    [Fact]
    public async Task TestMultipleRecordWritersAvailability()
    {
        RecordWriter<IntValue>[] recordWriters = [CreateRecordWriter(), CreateRecordWriter()];

        using var writerDelegate = new MultipleRecordWriters<IntValue>(recordWriters);
        Assert.Same(recordWriters[0], writerDelegate.GetRecordWriter(0));
        Assert.Same(recordWriters[1], writerDelegate.GetRecordWriter(1));

        await VerifyAvailability(writerDelegate);
    }

    [Fact]
    public void TestSingleRecordWriterBroadcastEvent()
    {
        ResultPartition partition = RecordWriterTest.CreateResultPartition(MemorySegmentSize, 2);
        using var writerDelegate =
            new SingleRecordWriter<IntValue>(new RecordWriterBuilder<IntValue>().Build(partition));

        VerifyBroadcastEvent(writerDelegate, partition);
    }

    [Fact]
    public void TestMultipleRecordWritersBroadcastEvent()
    {
        ResultPartition[] partitions =
        [
            RecordWriterTest.CreateResultPartition(MemorySegmentSize, 2),
            RecordWriterTest.CreateResultPartition(MemorySegmentSize, 2),
        ];
        using var writerDelegate = new MultipleRecordWriters<IntValue>(
            partitions.Select(partition => new RecordWriterBuilder<IntValue>().Build(partition)).ToList());

        VerifyBroadcastEvent(writerDelegate, partitions);
    }

    [Fact]
    public void TestNonRecordWriter()
    {
        using var writerDelegate = new NonRecordWriter<IntValue>();

        writerDelegate.BroadcastEvent(EndOfPartitionEvent.Instance);
        Assert.True(writerDelegate.IsAvailable());
        Assert.Throws<NotSupportedException>(() => writerDelegate.GetRecordWriter(0));
    }

    private RecordWriter<IntValue> CreateRecordWriter()
    {
        IBufferPool localPool = _globalPool.CreateBufferPool(1, 1, 1, int.MaxValue, 0);
        ResultPartition partition =
            new ResultPartitionBuilder { BufferPoolFactory = () => localPool }.Build();
        partition.Setup();

        return new RecordWriterBuilder<IntValue>().Build(partition);
    }

    private static async Task VerifyAvailability(IRecordWriterDelegate<IntValue> writerDelegate)
    {
        // writer is available at the beginning
        Assert.True(writerDelegate.IsAvailable());
        Assert.True(writerDelegate.GetAvailableFuture().IsCompleted);

        // request one buffer from the local pool to make it unavailable
        RecordWriter<IntValue> recordWriter = writerDelegate.GetRecordWriter(0);
        for (int i = 0; i < MemorySegmentSize / RecordSize; ++i)
        {
            recordWriter.Emit(new IntValue(i));
        }
        Assert.False(writerDelegate.IsAvailable());
        Task future = writerDelegate.GetAvailableFuture();
        Assert.False(future.IsCompleted);

        // recycle the buffer to make the local pool available again
        IResultSubpartitionView readView =
            RecordWriterTest.CreateView((ResultPartition)recordWriter.TargetPartition, 0);
        readView.GetNextBuffer()!.Buffer.RecycleBuffer();

        await future.OrTimeout();
        Assert.True(writerDelegate.IsAvailable());
        Assert.True(writerDelegate.GetAvailableFuture().IsCompleted);
    }

    private static void VerifyBroadcastEvent(
        IRecordWriterDelegate<IntValue> writerDelegate, params ResultPartition[] partitions)
    {
        var message = new CancelCheckpointMarker(1);
        writerDelegate.BroadcastEvent(message);

        // verify the added messages in all the queues
        foreach (ResultPartition partition in partitions)
        {
            for (int i = 0; i < partition.NumberOfSubpartitions; i++)
            {
                Assert.Equal(1, partition.GetNumberOfQueuedBuffers(i));
                Assert.Equal(message, RecordWriterTest.ReadEvent(RecordWriterTest.CreateView(partition, i)));
            }
        }
    }
}
