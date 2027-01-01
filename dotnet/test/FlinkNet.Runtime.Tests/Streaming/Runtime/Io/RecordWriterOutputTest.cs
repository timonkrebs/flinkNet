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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Util;
using Xunit;
using InternalWatermark = FlinkNet.Streaming.Api.Watermarks.InternalWatermark;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

using AlignmentType = CheckpointOptions.AlignmentType;

/// <summary>Test for <see cref="RecordWriterOutput{TOut}"/>.</summary>
public class RecordWriterOutputTest
{
    private static readonly StreamElementSerializer<long> LongElementSerializer =
        new(LongSerializer.Instance);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestDisableUnalignedCheckpoint(bool supportsUnalignedCheckpoints)
    {
        var partition = new EventRecordingPartition();
        RecordWriterOutput<long> writerOutput = CreateOutput(partition, null, supportsUnalignedCheckpoints);

        // Test unalignedBarrier
        var unalignedBarrier = new CheckpointBarrier(
            0,
            1L,
            CheckpointOptions.Unaligned(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));
        writerOutput.BroadcastEvent(unalignedBarrier, true);
        AssertAlignmentTypeAndIsPriorityEvent(
            partition,
            supportsUnalignedCheckpoints ? AlignmentType.Unaligned : AlignmentType.ForcedAligned,
            supportsUnalignedCheckpoints);

        // Test alignedTimeoutBarrier
        var alignedTimeoutBarrier = new CheckpointBarrier(
            0,
            1L,
            CheckpointOptions.AlignedWithTimeout(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 1000));
        writerOutput.BroadcastEvent(alignedTimeoutBarrier, false);
        AssertAlignmentTypeAndIsPriorityEvent(
            partition,
            supportsUnalignedCheckpoints ? AlignmentType.Aligned : AlignmentType.ForcedAligned,
            false);
    }

    private static void AssertAlignmentTypeAndIsPriorityEvent(
        EventRecordingPartition partition, AlignmentType expectedAlignmentType, bool isPriorityEvent)
    {
        (AbstractEvent @event, bool isPriority) = partition.Events.Dequeue();
        var barrier = Assert.IsType<CheckpointBarrier>(@event);
        Assert.Equal(expectedAlignmentType, barrier.CheckpointOptions.Alignment);
        Assert.Equal(isPriorityEvent, isPriority);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestElementsOfTheMainOutput()
    {
        List<object> elements = [];
        RecordWriterOutput<long> output = CreateOutput(Collect(elements));
        var counter = new SimpleCounter();
        output.NumRecordsOut = counter;
        var latencyMarker = new LatencyMarker(3, new OperatorID(), 0);
        RecordAttributes attributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();

        output.Collect(new StreamRecord<long>(1, 10));
        output.Collect(new OutputTag<string>("side"), new StreamRecord<string>("ignored"));
        output.EmitLatencyMarker(latencyMarker);
        output.EmitRecordAttributes(attributes);
        output.EmitWatermark(new Watermark(5));

        Assert.Equal(
            [new StreamRecord<long>(1, 10), latencyMarker, attributes, new Watermark(5)], elements);
        Assert.Equal(1, counter.Count);
        Assert.Equal(5, output.WatermarkGauge.GetValue());

        // the caller counts the record then
        Assert.True(output.CollectAndCheckIfChained(new StreamRecord<long>(2)));
        Assert.False(
            output.CollectAndCheckIfChained(new OutputTag<string>("side"), new StreamRecord<string>("a")));
        Assert.Equal(1, counter.Count);
        Assert.Equal(5, elements.Count);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestElementsOfASideOutput()
    {
        List<object> elements = [];
        var outputTag = new OutputTag<string>("side");
        var serializer = new StreamElementSerializer<string>(StringSerializer.Instance);
        var output = new RecordWriterOutput<long>(
            CreateWriter(new RecordOrEventCollectingResultPartitionWriter(elements, serializer)),
            serializer,
            outputTag,
            true);
        var counter = new SimpleCounter();
        output.NumRecordsOut = counter;

        output.Collect(new StreamRecord<long>(1));
        output.Collect(outputTag, new StreamRecord<string>("a", 3));
        output.Collect(new OutputTag<string>("other"), new StreamRecord<string>("b"));

        Assert.Equal([new StreamRecord<string>("a", 3)], elements);
        Assert.Equal(1, counter.Count);
        Assert.False(output.CollectAndCheckIfChained(new StreamRecord<long>(1)));

        // side outputs with the same id are the same, regardless of their types
        var e = Assert.Throws<InvalidCastException>(
            () => output.Collect(new OutputTag<int>("side"), new StreamRecord<int>(4)));
        Assert.StartsWith("Failed to push OutputTag with id 'side' to operator.", e.Message);
        Assert.Single(elements);
    }

    /// <summary>Not in Java: an idle output does not send watermarks, and it sends a status only
    /// once.</summary>
    [Fact]
    public void TestWatermarkStatus()
    {
        List<object> elements = [];
        RecordWriterOutput<long> output = CreateOutput(Collect(elements));

        output.EmitWatermarkStatus(WatermarkStatus.Active);
        output.EmitWatermark(new Watermark(1));
        output.EmitWatermarkStatus(WatermarkStatus.Idle);
        output.EmitWatermarkStatus(WatermarkStatus.Idle);
        output.EmitWatermark(new Watermark(2));
        Assert.Equal(1, output.WatermarkGauge.GetValue());
        output.EmitWatermarkStatus(WatermarkStatus.Active);
        output.EmitWatermark(new Watermark(3));

        Assert.Equal(
            [new Watermark(1), WatermarkStatus.Idle, WatermarkStatus.Active, new Watermark(3)], elements);
    }

    /// <summary>Not in Java: the other methods reach the writer.</summary>
    [Fact]
    public void TestForwardsToTheWriter()
    {
        var partition = new RecordingResultPartitionWriter();
        RecordWriterOutput<long> output = CreateOutput(partition);

        output.AlignedBarrierTimeout(3);
        output.AbortCheckpoint(4, new CheckpointException(CheckpointFailureReason.CheckpointSubsumed));
        output.EmitWatermark(new WatermarkEvent(new LongWatermark(2, "id"), false));
        output.Flush();
        output.Close();

        Assert.Equal(
            ["timeout 3", "abort 4: CheckpointSubsumed", "WatermarkEvent", "flush all"], partition.Calls);
    }

    /// <summary>Not in Java: the thread that flushes the output ends.</summary>
    [Fact]
    public void TestCloseStopsFlushing()
    {
        var partition = new FlushCountingResultPartitionWriter();
        var output = new RecordWriterOutput<long>(
            partition.CreateWriter<SerializationDelegate<StreamElement>>(),
            LongElementSerializer,
            null,
            true);
        partition.WaitForFlush();

        output.Close();

        partition.AssertNoMoreFlushes();
    }

    /// <summary>Not in Java: if it is not known how many tasks will read the partition, a watermark says from
    /// which subpartition it comes. Elements that can't tell this are not sent.</summary>
    [Fact]
    public void TestPartitionWithUnknownReaders()
    {
        ResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(128);
        partition.IsNumberOfPartitionConsumerUndefined = true;
        IResultSubpartitionView[] views =
        [
            .. Enumerable.Range(0, 2).Select(
                i => partition.CreateSubpartitionView(
                    new ResultSubpartitionIndexSet(i), new NoOpBufferAvailabilityListener())),
        ];
        var output = new RecordWriterOutput<long>(
            new RecordWriterBuilder<SerializationDelegate<StreamElement>>().Build(partition),
            LongElementSerializer,
            null,
            true);

        output.EmitRecordAttributes(new RecordAttributesBuilder([]).SetBacklog(true).Build());
        output.EmitWatermark(new WatermarkEvent(new LongWatermark(2, "id"), false));
        output.EmitWatermark(new Watermark(7));

        for (int i = 0; i < 2; i++)
        {
            IBuffer buffer = views[i].GetNextBuffer()!.Buffer;
            byte[] bytes = buffer.GetReadableSpan().ToArray();
            // the length of the record comes first
            StreamElement element = LongElementSerializer.Deserialize(new DataInputDeserializer(bytes[4..]));
            var watermark = Assert.IsType<InternalWatermark>(element);
            Assert.Equal((7, i), (watermark.Timestamp, watermark.SubpartitionIndex));
            buffer.RecycleBuffer();
            Assert.Null(views[i].GetNextBuffer());
        }

        Assert.Equal(7, output.WatermarkGauge.GetValue());
    }

    private static RecordOrEventCollectingResultPartitionWriter Collect(List<object> elements) =>
        new(elements, LongElementSerializer);

    private static RecordWriterOutput<long> CreateOutput(
        MockResultPartitionWriter partition,
        OutputTag? outputTag = null,
        bool supportsUnalignedCheckpoints = true) =>
        new(CreateWriter(partition), LongElementSerializer, outputTag, supportsUnalignedCheckpoints);

    private static RecordWriter<SerializationDelegate<StreamElement>> CreateWriter(
        MockResultPartitionWriter partition) =>
        new RecordWriterBuilder<SerializationDelegate<StreamElement>>().Build(partition);

    private sealed class EventRecordingPartition : MockResultPartitionWriter
    {
        public Queue<(AbstractEvent Event, bool IsPriority)> Events { get; } = [];

        public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent) =>
            Events.Enqueue((@event, isPriorityEvent));
    }
}
