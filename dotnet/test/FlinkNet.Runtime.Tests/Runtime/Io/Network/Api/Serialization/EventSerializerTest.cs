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
using FlinkNet.Core.Execution;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Serialization;

/// <summary>Tests for the <see cref="EventSerializer"/>.</summary>
public class EventSerializerTest
{
    private static readonly AbstractEvent[] Events =
    [
        EndOfPartitionEvent.Instance,
        EndOfSuperstepEvent.Instance,
        new EndOfData(StopMode.Drain),
        new EndOfData(StopMode.NoDrain),
        CreateBarrier(CheckpointType.Checkpoint),
        CreateBarrier(CheckpointType.FullCheckpoint),
        CreateBarrier(SavepointType.Savepoint(SavepointFormatType.Canonical)),
        CreateBarrier(SavepointType.Suspend(SavepointFormatType.Canonical)),
        CreateBarrier(SavepointType.Terminate(SavepointFormatType.Canonical)),
        CreateBarrier(SavepointType.Savepoint(SavepointFormatType.Native)),
        CreateBarrier(SavepointType.Suspend(SavepointFormatType.Native)),
        CreateBarrier(SavepointType.Terminate(SavepointFormatType.Native)),
        new TestTaskEvent(0.3254, 12361231273L),
        new CancelCheckpointMarker(287087987329842L),
        new EventAnnouncement(
            new CheckpointBarrier(
                42L,
                1337L,
                CheckpointOptions.AlignedWithTimeout(
                    CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 10)),
            44),
        new SubtaskConnectionDescriptor(23, 42),
        EndOfSegmentEvent.Instance,
        new RecoveryMetadata(3),
        new WatermarkEvent(new LongWatermark(42L, "test"), isAligned: false),
        new WatermarkEvent(new BoolWatermark(true, "test"), isAligned: true),
        EndOfInputChannelStateEvent.Instance,
        EndOfOutputChannelStateEvent.Instance,
    ];

    /// <summary>The events and the bytes that Java writes for them.</summary>
    public static TheoryData<AbstractEvent, string> EventsWithBytes => new()
    {
        { EndOfPartitionEvent.Instance, "00000000" },
        { new EndOfData(StopMode.Drain), "0000000800" },
        { new CancelCheckpointMarker(5), "000000040000000000000005" },
        { new SubtaskConnectionDescriptor(1, 2), "000000070000000100000002" },
        { new RecoveryMetadata(3), "0000000a00000003" },
        {
            new WatermarkEvent(new LongWatermark(5, "x"), isAligned: false),
            "0000000b00017800000000000000000000000005"
        },
        {
            new CheckpointBarrier(7, 8, CheckpointOptions.ForCheckpointWithDefaultLocation()),
            "000000010000000000000007000000000000000800ffffffff017fffffffffffffff"
        },
        {
            new CheckpointBarrier(
                7,
                8,
                new CheckpointOptions(
                    SavepointType.Savepoint(SavepointFormatType.Canonical),
                    new CheckpointStorageLocationReference([1, 2, 3]))),
            "0000000100000000000000070000000000000008010000000003010203017fffffffffffffff"
        },
        {
            new EventAnnouncement(
                new CheckpointBarrier(7, 8, CheckpointOptions.ForCheckpointWithDefaultLocation()), 3),
            "0000000600000003000000010000000000000007000000000000000800ffffffff017fffffffffffffff"
        },
    };

    private static CheckpointBarrier CreateBarrier(ISnapshotType type) =>
        new(1678L, 4623784L, new CheckpointOptions(type, CheckpointStorageLocationReference.Default));

    [Fact]
    public void TestSerializeDeserializeEvent() =>
        Assert.All(
            Events,
            @event =>
            {
                byte[] serialized = EventSerializer.ToSerializedEvent(@event);
                Assert.NotEmpty(serialized);
                Assert.Equal(@event, EventSerializer.FromSerializedEvent(serialized));
            });

    [Theory]
    [MemberData(nameof(EventsWithBytes))]
    public void TestBytesOfJava(AbstractEvent @event, string bytes)
    {
        Assert.Equal(
            bytes, Convert.ToHexString(EventSerializer.ToSerializedEvent(@event)).ToLowerInvariant());
        Assert.Equal(@event, EventSerializer.FromSerializedEvent(Convert.FromHexString(bytes)));
    }

    [Fact]
    public void TestToBufferConsumer() =>
        Assert.All(
            Events,
            @event =>
            {
                using BufferConsumer bufferConsumer = EventSerializer.ToBufferConsumer(
                    @event, hasPriority: false);

                Assert.False(bufferConsumer.IsBuffer);
                Assert.True(bufferConsumer.IsFinished);
                Assert.True(bufferConsumer.IsDataAvailable);
                Assert.False(bufferConsumer.IsRecycled);

                IBuffer buffer = bufferConsumer.Build();
                AssertDataType(@event, buffer.DataType);
                buffer.RecycleBuffer();
            });

    [Fact]
    public void TestToBuffer() =>
        Assert.All(
            Events,
            @event =>
            {
                IBuffer buffer = EventSerializer.ToBuffer(@event, hasPriority: false);

                Assert.False(buffer.IsBuffer);
                Assert.True(buffer.ReadableBytes > 0);
                Assert.False(buffer.IsRecycled);
                AssertDataType(@event, buffer.DataType);
                buffer.RecycleBuffer();
            });

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestSerializationFails()
    {
        IOException exception =
            Assert.Throws<IOException>(() => EventSerializer.ToSerializedEvent(new BrokenEvent()));
        Assert.Equal("Error while serializing event.", exception.Message);
        Assert.Equal("test", exception.InnerException!.Message);

        Assert.Throws<IOException>(
            () => EventSerializer.ToSerializedEvent(CreateBarrier(new UnknownSnapshotType())));
        Assert.Throws<ArgumentException>(
            () => EventSerializer.ToSerializedEvent(new WatermarkEvent(new UnknownWatermark(), true)));
    }

    private static void AssertDataType(AbstractEvent @event, BufferDataType dataType)
    {
        if (@event is CheckpointBarrier)
        {
            Assert.True(dataType.IsBlockingUpstream());
            return;
        }

        Assert.Equal(
            @event switch
            {
                EndOfData => BufferDataType.EndOfData,
                EndOfPartitionEvent => BufferDataType.EndOfPartition,
                WatermarkEvent { IsAligned: true } => BufferDataType.AlignedWatermarkEvent,
                WatermarkEvent => BufferDataType.UnalignedWatermarkEvent,
                EndOfOutputChannelStateEvent => BufferDataType.RecoveryCompletion,
                _ => BufferDataType.EventBuffer,
            },
            dataType);
    }

    private sealed class BrokenEvent : TaskEvent
    {
        public override void Write(IDataOutputView output) => throw new IOException("test");

        public override void Read(IDataInputView input) => throw new IOException("test");
    }

    private sealed class UnknownSnapshotType : ISnapshotType
    {
        public bool IsSavepoint => false;

        public string Name => "unknown";

        public SharingFilesStrategy SharingFilesStrategy => SharingFilesStrategy.NoSharing;
    }

    private sealed class UnknownWatermark : IWatermark
    {
        public string Identifier => "unknown";
    }
}
