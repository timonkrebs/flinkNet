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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for <see cref="PipelinedApproximateSubpartition"/>.</summary>
public class PipelinedApproximateSubpartitionTest : PipelinedSubpartitionTest
{
    private const int BufferSize = 4 * sizeof(int);

    protected override PipelinedSubpartition CreateSubpartition() => GetSubpartition(CreateResultPartition());

    /// <summary>This is one of the main differences between PipelinedApproximateSubpartition and
    /// PipelinedSubpartition: PipelinedApproximateSubpartition allows to recreate a view (release the old
    /// view first).</summary>
    [Fact]
    public override void TestIllegalReadViewRequest()
    {
        PipelinedApproximateSubpartition subpartition = GetSubpartition(CreateResultPartition());

        // first request
        PipelinedSubpartitionView first = subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
        Assert.False(subpartition.IsPartialBufferCleanupRequired);

        // reconnecting request
        PipelinedSubpartitionView second = subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
        Assert.True(subpartition.IsPartialBufferCleanupRequired);
        Assert.True(first.IsReleased);
        Assert.False(second.IsReleased);
    }

    /// <summary>Not in Java: a new reader starts from the beginning, also if the old one was
    /// blocked.</summary>
    [Fact]
    public void TestReconnectWhileBlocked()
    {
        PipelinedApproximateSubpartition subpartition = GetSubpartition(CreateResultPartition());
        PipelinedSubpartitionView view = subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
        subpartition.Add(CreateEventBufferConsumer(8, BufferDataType.AlignedCheckpointBarrier));
        subpartition.Add(CreateFilledFinishedBufferConsumer(8));
        Assert.Equal(0, view.GetNextBuffer()!.SequenceNumber);
        Assert.Null(view.GetNextBuffer());

        view = subpartition.CreateReadView(new NoOpBufferAvailabilityListener());

        Assert.Equal(0, view.GetNextBuffer()!.SequenceNumber);
    }

    [Fact]
    public void TestSkipPartialDataEndsInBufferWithNoMoreData()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 42), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);

        subpartition.IsPartialBufferCleanupRequired = true;
        Assert.Null(subpartition.PollBuffer());

        writer.EmitRecord(ToBytes(8, 9), 0);
        AssertNextBuffer(subpartition, 8, 9);
    }

    [Fact]
    public void TestSkipPartialDataEndsInBufferWithMoreData()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 42), 0);
        writer.EmitRecord(ToBytes(8, 9), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);

        subpartition.IsPartialBufferCleanupRequired = true;
        AssertNextBuffer(subpartition, 8, 9);
    }

    [Fact]
    public void TestSkipPartialDataStartWithFullRecord()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 42), 0);
        writer.EmitRecord(ToBytes(8, 9), 0);

        subpartition.IsPartialBufferCleanupRequired = true;
        AssertNextBuffer(subpartition, 0, 1, 2, 3);
        AssertNextBuffer(subpartition, 42, 8, 9);
    }

    [Fact]
    public void TestSkipPartialDataStartWithinBuffer()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 42), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);
        AssertNextBuffer(subpartition, 42);

        writer.EmitRecord(ToBytes(8, 9), 0);
        writer.EmitRecord(ToBytes(10, 11), 0);

        subpartition.IsPartialBufferCleanupRequired = true;
        AssertNextBuffer(subpartition, 8, 9, 10);
        AssertNextBuffer(subpartition, 11);
    }

    [Fact]
    public void TestSkipPartialDataLongRecordOccupyEntireBuffer()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 4, 5, 6, 7, 8, 42), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);

        subpartition.IsPartialBufferCleanupRequired = true;
        Assert.Null(subpartition.PollBuffer());
    }

    [Fact]
    public void TestSkipPartialDataLongRecordOccupyEntireBufferWithMoreData()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 4, 5, 6, 7, 8, 42), 0);
        writer.EmitRecord(ToBytes(100, 101, 102), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);

        subpartition.IsPartialBufferCleanupRequired = true;
        AssertNextBuffer(subpartition, 100, 101);

        // release again
        subpartition.IsPartialBufferCleanupRequired = true;
        // 102 is cleaned up
        Assert.Null(subpartition.PollBuffer());

        writer.EmitRecord(ToBytes(200, 201, 202, 203), 0);
        AssertNextBuffer(subpartition, 200, 201, 202);
        AssertNextBuffer(subpartition, 203);
    }

    [Fact]
    public void TestSkipPartialDataLongRecordEndWithBuffer()
    {
        ResultPartition writer = CreateResultPartition();
        PipelinedApproximateSubpartition subpartition = GetSubpartition(writer);

        writer.EmitRecord(ToBytes(0, 1, 2, 3, 4, 5, 6, 42), 0);
        writer.EmitRecord(ToBytes(100, 101, 102), 0);
        AssertNextBuffer(subpartition, 0, 1, 2, 3);

        subpartition.IsPartialBufferCleanupRequired = true;
        AssertNextBuffer(subpartition, 100, 101, 102);
    }

    private static void AssertNextBuffer(PipelinedApproximateSubpartition subpartition, params int[] expected)
    {
        BufferAndBacklog? buffer = subpartition.PollBuffer();
        Assert.NotNull(buffer);
        AssertContent(buffer.Buffer, null, expected);
    }

    private static PipelinedApproximateSubpartition GetSubpartition(ResultPartition resultPartition) =>
        (PipelinedApproximateSubpartition)((PipelinedResultPartition)resultPartition).AllPartitions[0];

    private static PipelinedResultPartition CreateResultPartition() =>
        PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, ResultPartitionType.PipelinedApproximate);
}
