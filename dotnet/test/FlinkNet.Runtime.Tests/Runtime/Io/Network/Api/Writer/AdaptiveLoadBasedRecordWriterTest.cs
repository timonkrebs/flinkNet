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
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Tests for <see cref="AdaptiveLoadBasedRecordWriter{T}"/>.</summary>
public class AdaptiveLoadBasedRecordWriterTest
{
    [Theory]
    [InlineData(2, new long[] { 1, 2, 3 }, new[] { 2, 3, 4 }, 0)]
    [InlineData(2, new long[] { 0, 0, 0 }, new[] { 2, 3, 4 }, 0)]
    [InlineData(2, new long[] { 0, 0, 0 }, new[] { 0, 0, 0 }, 0)]
    [InlineData(3, new long[] { 1, 2, 3 }, new[] { 2, 3, 4 }, 0)]
    [InlineData(3, new long[] { 0, 0, 0 }, new[] { 2, 3, 4 }, 0)]
    [InlineData(3, new long[] { 0, 0, 0 }, new[] { 0, 0, 0 }, 0)]
    [InlineData(2, new long[] { 1, 2, 3, 1, 2, 3 }, new[] { 2, 3, 4, 2, 3, 4 }, 0)]
    [InlineData(2, new long[] { 0, 0, 3, 1, 2, 3 }, new[] { 3, 2, 4, 2, 3, 4 }, 1)]
    [InlineData(2, new long[] { 0, 0, 3, 1, 2, 3 }, new[] { 0, 0, 4, 2, 3, 4 }, 0)]
    [InlineData(4, new long[] { 1, 2, 3, 0, 2, 3 }, new[] { 2, 3, 4, 2, 3, 4 }, 3)]
    [InlineData(4, new long[] { 1, 1, 1, 1, 2, 3 }, new[] { 2, 3, 4, 0, 3, 4 }, 3)]
    [InlineData(4, new long[] { 0, 0, 0, 0, 2, 3 }, new[] { 2, 3, 0, 2, 3, 4 }, 2)]
    [InlineData(4, new long[] { 5, 4, 3, 2 }, new[] { 1, 0, 0, 1 }, 1)] // not in Java
    public void TestGetIdlestChannelIndex(
        int maxTraverseSize,
        long[] bytesPerPartition,
        int[] buffersPerPartition,
        int targetResultPartitionIndex)
    {
        using var writer = new AdaptiveLoadBasedRecordWriter<IntValue>(
            new LoadedResultPartitionWriter(bytesPerPartition, buffersPerPartition),
            5,
            "testingTask",
            maxTraverseSize);

        Assert.Equal(targetResultPartitionIndex, writer.GetIdlestChannelIndex());
    }

    [Fact]
    public void TestContinuesAfterTheLastChannel()
    {
        var partition = new LoadedResultPartitionWriter([1, 1, 1], [1, 1, 1]);
        using RecordWriter<IntValue> writer = new RecordWriterBuilder<IntValue>()
            .SetEnabledAdaptivePartitioner(true)
            .SetMaxTraverseSize(2)
            .Build(partition);
        Assert.IsType<AdaptiveLoadBasedRecordWriter<IntValue>>(writer);

        for (int i = 0; i < 5; i++)
        {
            writer.Emit(new IntValue(i));
        }
        writer.BroadcastEmit(new IntValue(5));

        // one after the other as long as all have the same load, and all of them for a broadcast
        Assert.Equal([0, 1, 2, 0, 1, 0, 1, 2], partition.TargetSubpartitions);
    }

    [Theory]
    [InlineData(2, 1)]
    [InlineData(4, 3)]
    public void TestMaxTraverseSize(int maxTraverseSize, int channel)
    {
        var partition = new LoadedResultPartitionWriter([1, 1, 1, 1], [4, 3, 2, 1]);
        using RecordWriter<IntValue> writer = new RecordWriterBuilder<IntValue>()
            .SetEnabledAdaptivePartitioner(true)
            .SetMaxTraverseSize(maxTraverseSize)
            .Build(partition);

        writer.Emit(new IntValue(1));

        Assert.Equal(channel, Assert.Single(partition.TargetSubpartitions));
    }

    private sealed class LoadedResultPartitionWriter(long[] bytesPerPartition, int[] buffersPerPartition)
        : MockResultPartitionWriter
    {
        public List<int> TargetSubpartitions { get; } = [];

        public override int NumberOfSubpartitions => bytesPerPartition.Length;

        public override long GetBytesInQueueUnsafe(int targetSubpartition) =>
            bytesPerPartition[targetSubpartition];

        public override int GetBuffersCountUnsafe(int targetSubpartition) =>
            buffersPerPartition[targetSubpartition];

        public override void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition) =>
            TargetSubpartitions.Add(targetSubpartition);
    }
}
