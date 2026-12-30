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

using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Not in Java: tests for the properties of the <see cref="BufferDataType"/>s. The expected values
/// are those of Java's enum.</summary>
public class BufferDataTypesTest
{
    private static readonly CheckpointStorageLocationReference Location =
        CheckpointStorageLocationReference.Default;

    [Theory]
    [InlineData(BufferDataType.None, "")]
    [InlineData(BufferDataType.DataBuffer, "buffer, partial record")]
    [InlineData(BufferDataType.EventBuffer, "event")]
    [InlineData(BufferDataType.PrioritizedEventBuffer, "event, priority")]
    [InlineData(BufferDataType.AlignedCheckpointBarrier, "blocking, event")]
    [InlineData(BufferDataType.TimeoutableAlignedCheckpointBarrier, "announced, blocking, event")]
    [InlineData(BufferDataType.RecoveryCompletion, "blocking, event")]
    [InlineData(BufferDataType.EndOfSegment, "event")]
    [InlineData(BufferDataType.DataBufferWithClearEnd, "buffer")]
    [InlineData(BufferDataType.EndOfData, "event")]
    [InlineData(BufferDataType.EndOfPartition, "event")]
    [InlineData(BufferDataType.RecoveryMetadata, "event")]
    [InlineData(BufferDataType.AlignedWatermarkEvent, "blocking, event")]
    [InlineData(BufferDataType.UnalignedWatermarkEvent, "event")]
    public void TestProperties(BufferDataType type, string expected)
    {
        (string Name, bool HasProperty)[] properties =
        [
            ("announced", type.RequiresAnnouncement()),
            ("blocking", type.IsBlockingUpstream()),
            ("buffer", type.IsBuffer()),
            ("event", type.IsEvent()),
            ("partial record", type.IsPartialRecord()),
            ("priority", type.HasPriority()),
        ];

        Assert.Equal(
            expected,
            string.Join(
                ", ", properties.Where(property => property.HasProperty).Select(property => property.Name)));
    }

    public static TheoryData<AbstractEvent, BufferDataType> Events => new()
    {
        { EndOfOutputChannelStateEvent.Instance, BufferDataType.RecoveryCompletion },
        { new EndOfData(StopMode.Drain), BufferDataType.EndOfData },
        { EndOfPartitionEvent.Instance, BufferDataType.EndOfPartition },
        { new WatermarkEvent(new LongWatermark(1, "x"), true), BufferDataType.AlignedWatermarkEvent },
        { new WatermarkEvent(new LongWatermark(1, "x"), false), BufferDataType.UnalignedWatermarkEvent },
        { EndOfSuperstepEvent.Instance, BufferDataType.EventBuffer },
        {
            Barrier(CheckpointOptions.AlignedWithTimeout(CheckpointType.Checkpoint, Location, 10)),
            BufferDataType.TimeoutableAlignedCheckpointBarrier
        },
        {
            Barrier(CheckpointOptions.AlignedNoTimeout(CheckpointType.Checkpoint, Location)),
            BufferDataType.AlignedCheckpointBarrier
        },
        {
            Barrier(CheckpointOptions.Unaligned(CheckpointType.Checkpoint, Location)),
            BufferDataType.EventBuffer
        },
    };

    [Theory]
    [MemberData(nameof(Events))]
    public void TestTypeOfEvent(AbstractEvent @event, BufferDataType expected)
    {
        Assert.Equal(expected, BufferDataTypes.GetDataType(@event, hasPriority: false));
        Assert.Equal(
            BufferDataType.PrioritizedEventBuffer, BufferDataTypes.GetDataType(@event, hasPriority: true));
    }

    private static CheckpointBarrier Barrier(CheckpointOptions options) => new(1, 2, options);
}
