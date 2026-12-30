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

using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.TestUtils.Serialization.Types;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Tests for the <see cref="BroadcastRecordWriter{T}"/>.</summary>
public class BroadcastRecordWriterTest
{
    /// <summary>Tests the number of requested buffers and results are correct in the case of switching modes
    /// between broadcast and random emit.</summary>
    [Fact]
    public void TestBroadcastMixedRandomEmitRecord()
    {
        const int numberOfSubpartitions = 8;
        const int numberOfRecords = 8;
        const int bufferSize = 32;

        ResultPartition partition = RecordWriterTest.CreateResultPartition(bufferSize, numberOfSubpartitions);
        using var writer = new BroadcastRecordWriter<ISerializationTestType>(partition, -1, "test");

        // the corresponding records of every subpartition
        List<ISerializationTestType>[] serializedRecords =
        [
            .. Enumerable.Range(0, numberOfSubpartitions).Select(_ => new List<ISerializationTestType>()),
        ];

        // every record in global set would both emit into one random subpartition and broadcast to all the
        // subpartitions
        int index = 0;
        foreach (ISerializationTestType record in RecordWriterTest.CreateRecords(numberOfRecords))
        {
            int randomSubpartition = index++ % numberOfSubpartitions;
            writer.Emit(record, randomSubpartition);
            serializedRecords[randomSubpartition].Add(record);

            writer.BroadcastEmit(record);
            Assert.All(serializedRecords, records => records.Add(record));
        }

        // verify the expected number of requested buffers, and it would always request a new buffer while
        // random emitting
        Assert.Equal(2 * numberOfRecords, partition.BufferPool.BestEffortGetNumOfUsedBuffers());

        for (int i = 0; i < numberOfSubpartitions; i++)
        {
            // every subpartition would queue the number of above crated buffers
            Assert.Equal(numberOfRecords + 1, partition.GetNumberOfQueuedBuffers(i));

            // verify the data correctness in every subpartition queue
            RecordWriterTest.VerifyDeserializationResults(
                RecordWriterTest.CreateView(partition, i), serializedRecords[i], numberOfRecords + 1);
        }
    }

    /// <summary>FLINK-17780: Tests that a shared buffer(or memory segment) of a buffer builder is only freed
    /// when all consumers are closed.</summary>
    [Fact]
    public void TestRandomEmitAndBufferRecycling()
    {
        const int recordSize = 8;

        ResultPartition partition = RecordWriterTest.CreateResultPartition(2 * recordSize, 2);
        IBufferPool bufferPool = partition.BufferPool;
        using var writer = new BroadcastRecordWriter<IntValue>(partition, -1, "test");

        // force materialization of both buffers for easier availability tests
        IBuffer[] buffers = [bufferPool.RequestBuffer()!, bufferPool.RequestBuffer()!];
        Assert.All(buffers, buffer => buffer.RecycleBuffer());
        Assert.Equal(3, bufferPool.NumberOfAvailableMemorySegments);

        // fill first buffer
        writer.BroadcastEmit(new IntValue(1));
        writer.BroadcastEmit(new IntValue(2));
        Assert.Equal(2, bufferPool.NumberOfAvailableMemorySegments);

        // simulate consumption of first buffer consumer; this should not free buffers
        Assert.Equal(1, partition.GetNumberOfQueuedBuffers(0));
        CloseConsumer(RecordWriterTest.CreateView(partition, 0), 2 * recordSize);
        Assert.Equal(2, bufferPool.NumberOfAvailableMemorySegments);

        // use second buffer
        writer.Emit(new IntValue(3), 0);
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);

        // fully free first buffer
        Assert.Equal(1, partition.GetNumberOfQueuedBuffers(1));
        CloseConsumer(RecordWriterTest.CreateView(partition, 1), 2 * recordSize);
        Assert.Equal(2, bufferPool.NumberOfAvailableMemorySegments);
    }

    private static void CloseConsumer(IResultSubpartitionView view, int expectedSize)
    {
        IBuffer buffer = view.GetNextBuffer()!.Buffer;
        Assert.Equal(expectedSize, buffer.Size);
        buffer.RecycleBuffer();
    }
}
