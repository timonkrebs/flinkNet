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

using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Unit test for <see cref="SourceOperator{TOut,TSplit}"/>.</summary>
public class SourceOperatorTest
{
    private static AddSplitEvent<MockSourceSplit> AddSplits(params MockSourceSplit[] splits) =>
        new(splits, new MockSourceSplitSerializer());

    private static StateSnapshotContextSynchronousImpl CreateSnapshotContext(long checkpointId) =>
        new(
            checkpointId,
            checkpointId,
            new MemCheckpointStreamFactory(1024),
            KeyGroupRange.EmptyKeyGroupRange,
            new CloseableRegistry());

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestInitializeState(bool pauseSourcesUntilCheckpoint)
    {
        using var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
        };
        context.Operator.InitializeState(
            context.CreateStateContext(SourceOperatorTestContext.MockSplit));

        Assert.Equal([SourceOperatorTestContext.MockSplit], context.Operator.ReaderState!.Get());
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void TestOpen(bool pauseSourcesUntilCheckpoint, bool supportsSplitReassignmentOnRecovery)
    {
        using var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
            SupportsSplitReassignmentOnRecovery = supportsSplitReassignmentOnRecovery,
        };
        context.Open(SourceOperatorTestContext.MockSplit);

        MockSourceSplit[] restoredSplits = [SourceOperatorTestContext.MockSplit];
        // The source reader should have been assigned a split.
        Assert.Equal(
            supportsSplitReassignmentOnRecovery ? [] : restoredSplits, context.SourceReader.AssignedSplits);
        // The source reader should have started.
        Assert.True(context.SourceReader.IsStarted);

        // A ReaderRegistrationRequest should have been sent.
        var registrationEvent =
            Assert.IsType<ReaderRegistrationEvent>(Assert.Single(context.Gateway.EventsSent));
        Assert.Equal(SourceOperatorTestContext.SubtaskIndex, registrationEvent.SubtaskId);
        Assert.Equal("localhost", registrationEvent.Location);
        Assert.Equal(
            supportsSplitReassignmentOnRecovery ? restoredSplits : [],
            registrationEvent.GetSplits(new MockSourceSplitSerializer()));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestStop(bool pauseSourcesUntilCheckpoint)
    {
        using var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        // The source reader should have been assigned a split.
        Assert.Equal([SourceOperatorTestContext.MockSplit], context.SourceReader.AssignedSplits);

        var dataOutput = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(dataOutput));
        Task availableFuture = @operator.GetAvailableFuture();
        Assert.False(availableFuture.IsCompleted);

        Task sourceStopped = @operator.Stop(StopMode.Drain);
        Assert.True(availableFuture.IsCompleted);
        Assert.True(@operator.GetAvailableFuture().IsCompleted);
        Assert.False(sourceStopped.IsCompleted);

        Assert.Equal(DataInputStatus.EndOfData, @operator.EmitNext(dataOutput));
        @operator.Finish();
        Assert.True(sourceStopped.IsCompletedSuccessfully);
        Assert.Equal(DataInputStatus.EndOfInput, @operator.EmitNext(dataOutput));
    }

    [Fact]
    public void TestHandleAddSplitsEvent()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);

        var newSplit = new MockSourceSplit(2);
        @operator.HandleOperatorEvent(AddSplits(newSplit));

        // The source reader should have been assigned two splits.
        Assert.Equal([SourceOperatorTestContext.MockSplit, newSplit], context.SourceReader.AssignedSplits);
    }

    [Fact]
    public void TestHandleAddSourceEvent()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);

        var @event = new TestSourceEvent();
        @operator.HandleOperatorEvent(new SourceEventWrapper(@event));

        Assert.Same(@event, Assert.Single(context.SourceReader.ReceivedSourceEvents));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestSnapshotState(bool pauseSourcesUntilCheckpoint)
    {
        using var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        var newSplit = new MockSourceSplit(2);
        @operator.HandleOperatorEvent(AddSplits(newSplit));
        @operator.SnapshotState(CreateSnapshotContext(100));

        // Verify the splits in state.
        Assert.Equal([SourceOperatorTestContext.MockSplit, newSplit], @operator.ReaderState!.Get());
    }

    [Fact]
    public void TestNotifyCheckpointComplete()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        @operator.SnapshotState(CreateSnapshotContext(100));
        @operator.NotifyCheckpointComplete(100);

        Assert.Equal([100L], context.SourceReader.CompletedCheckpoints);
        Assert.Empty(context.SourceReader.AbortedCheckpoints);
    }

    [Fact]
    public void TestNotifyCheckpointAborted()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        @operator.SnapshotState(CreateSnapshotContext(100));
        @operator.NotifyCheckpointAborted(100);

        Assert.Equal([100L], context.SourceReader.AbortedCheckpoints);
        Assert.Empty(context.SourceReader.CompletedCheckpoints);
    }

    /// <summary>Creates a source that has been restored from a checkpoint without splits.</summary>
    private static SourceOperatorTestContext CreateRestored(
        bool pauseSourcesUntilCheckpoint, IWatermarkStrategy<int>? watermarkStrategy = null)
    {
        var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
            WatermarkStrategy = watermarkStrategy ?? CreateAlignedStrategy(),
        };
        // recover with some state, so the source will pause until a checkpoint to speedup recovery (if
        // pauseSourcesUntilCheckpoint)
        var snapshot = new TaskStateSnapshot();
        snapshot.PutSubtaskStateByOperatorID(context.OperatorID, new OperatorSubtaskState());
        ((TestTaskStateManager)context.Environment.TaskStateManager).JobManagerTaskRestore =
            new JobManagerTaskRestore(1, snapshot);
        context.Operator.Open();
        return context;
    }

    private static IWatermarkStrategy<int> CreateAlignedStrategy() =>
        WatermarkStrategy.ForMonotonousTimestamps<int>()
            .WithWatermarkAlignment("ag-1", TimeSpan.FromMilliseconds(50))
            .WithTimestampAssigner((element, _) => element);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestPausingUntilCheckpoint(bool pauseSourcesUntilCheckpoint)
    {
        using SourceOperatorTestContext context = CreateRestored(pauseSourcesUntilCheckpoint);
        SourceOperator<int, MockSourceSplit> @operator = context.Operator;
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(0).AddRecord(0)));
        var output = new CollectingDataOutput<int>();
        DataInputStatus status = @operator.EmitNext(output);
        if (pauseSourcesUntilCheckpoint)
        {
            Assert.Equal(DataInputStatus.NothingAvailable, status);
            Assert.Empty(output.Events);
            Task availableFuture = @operator.GetAvailableFuture();
            Assert.False(availableFuture.IsCompleted);
            // un-pause
            @operator.SnapshotState(
                2,
                2,
                CheckpointOptions.AlignedNoTimeout(
                    CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default),
                new MemCheckpointStreamFactory(10240));
            Assert.True(availableFuture.IsCompleted);
            @operator.EmitNext(output);
        }
        Assert.True(@operator.GetAvailableFuture().IsCompleted);
        Assert.Equal([0], output.Values);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestFinalSavepointRestoredSourceOperator(bool pauseSourcesUntilCheckpoint)
    {
        using SourceOperatorTestContext context = CreateRestored(pauseSourcesUntilCheckpoint);
        SourceOperator<int, MockSourceSplit> @operator = context.Operator;
        var output = new CollectingDataOutput<int>();
        // emulate stop with savepoint
        Assert.True(@operator.Stop(StopMode.NoDrain).IsCompletedSuccessfully);

        Assert.Equal(DataInputStatus.Stopped, @operator.EmitNext(output));
        Assert.Equal(DataInputStatus.EndOfInput, @operator.EmitNext(output));
        Assert.Empty(output.Events);
        // The other sources don't have to wait for this one.
        Assert.Equal(new ReportedWatermarkEvent(long.MaxValue), context.Gateway.EventsSent[^1]);
    }

    /// <summary>Not in Java, where the source reports the end of its data twice.</summary>
    [Fact]
    public void TestEndOfDataIsReportedOnceWhenDrainedBeforeFirstCheckpoint()
    {
        using SourceOperatorTestContext context = CreateRestored(pauseSourcesUntilCheckpoint: true);
        SourceOperator<int, MockSourceSplit> @operator = context.Operator;
        var output = new CollectingDataOutput<int>();
        Task stopped = @operator.Stop(StopMode.Drain);

        Assert.Equal(DataInputStatus.EndOfData, @operator.EmitNext(output));
        @operator.Finish();
        Assert.True(stopped.IsCompletedSuccessfully);
        @operator.SnapshotState(CreateSnapshotContext(2));
        Assert.Equal(DataInputStatus.EndOfInput, @operator.EmitNext(output));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestHandleBacklogEvent(bool pauseSourcesUntilCheckpoint)
    {
        using var context = new SourceOperatorTestContext
        {
            PauseSourcesUntilFirstCheckpoint = pauseSourcesUntilCheckpoint,
            WatermarkStrategy = WatermarkStrategy.ForMonotonousTimestamps<int>()
                .WithTimestampAssigner((element, _) => element),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(2).AddRecord(1).AddRecord(1001)));

        var output = new DataOutputToOutput<int>(context.Output);
        @operator.EmitNext(output);
        @operator.HandleOperatorEvent(new IsProcessingBacklogEvent(true));
        @operator.EmitNext(output);
        @operator.HandleOperatorEvent(new IsProcessingBacklogEvent(false));

        Assert.Equal(
            [
                new StreamRecord<int>(1, 1),
                new StreamWatermark(0),
                new RecordAttributes(true),
                new StreamRecord<int>(1001, 1001),
                new StreamWatermark(1000),
                new RecordAttributes(false),
            ],
            context.Output.Elements);
    }

    [Fact]
    public void TestMetricGroupIsCreatedForNewSplit()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        Assert.Null(@operator.GetSplitMetricGroup("2"));
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(2)));

        Assert.NotNull(@operator.GetSplitMetricGroup("2"));
    }

    [Fact]
    public void TestMetricGroupIsCreatedForRestoredSplit()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(new MockSourceSplit(1));

        Assert.NotNull(@operator.GetSplitMetricGroup("1"));
    }

    [Fact]
    public void TestMultipleMetricGroupsReturnWatermarkOrDefaultWatermark()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(19), new MockSourceSplit(11)));
        @operator.UpdateCurrentSplitWatermark("11", 1000);

        Assert.Equal(
            StreamWatermark.Uninitialized.Timestamp, @operator.GetSplitMetricGroup("19")!.CurrentWatermark);
        Assert.Equal(1000, @operator.GetSplitMetricGroup("11")!.CurrentWatermark);
    }

    private sealed class TestSourceEvent : ISourceEvent;

    private sealed class DataOutputToOutput<T>(IOutput<StreamRecord<T>> output) : IDataOutput<T>
    {
        public void EmitRecord(StreamRecord<T> streamRecord) => output.Collect(streamRecord);

        public void EmitWatermark(StreamWatermark watermark) => output.EmitWatermark(watermark);

        public void EmitWatermarkStatus(
            FlinkNet.Streaming.Runtime.WatermarkStatuses.WatermarkStatus watermarkStatus) =>
            output.EmitWatermarkStatus(watermarkStatus);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => output.EmitLatencyMarker(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            output.EmitRecordAttributes(recordAttributes);

        public void EmitWatermark(FlinkNet.Runtime.Event.WatermarkEvent watermark) =>
            output.EmitWatermark(watermark);
    }
}
