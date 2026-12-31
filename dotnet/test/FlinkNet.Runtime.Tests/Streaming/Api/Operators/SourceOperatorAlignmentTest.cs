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
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Unit test for <see cref="SourceOperator{TOut,TSplit}"/> watermark alignment.</summary>
public class SourceOperatorAlignmentTest
{
    private const int UpdateIntervalMillis = 1;

    private static SourceOperatorTestContext CreateContext(int watermarkBufferSize) =>
        new()
        {
            WatermarkStrategy = CreateStrategy(PunctuatedGenerator.GenerationMode.All),
            WatermarkBufferSize = watermarkBufferSize,
        };

    private static IWatermarkStrategy<int> CreateStrategy(PunctuatedGenerator.GenerationMode mode) =>
        WatermarkStrategy.ForGenerator(_ => new PunctuatedGenerator(mode))
            .WithTimestampAssigner((record, _) => record)
            .WithWatermarkAlignment(
                "group1", TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(UpdateIntervalMillis));

    private static AddSplitEvent<MockSourceSplit> AddSplits(params MockSourceSplit[] splits) =>
        new(splits, new MockSourceSplitSerializer());

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestWatermarkAlignment(int watermarkBufferSize)
    {
        using SourceOperatorTestContext context = CreateContext(watermarkBufferSize);
        RunUntilWaitingForAlignment(context, watermarkBufferSize);
    }

    private static void RunUntilWaitingForAlignment(
        SourceOperatorTestContext context, int watermarkBufferSize)
    {
        // how many steps to advance before all watermark samples are overwritten
        int sampleWatermarksStep1 = Math.Max(watermarkBufferSize - 1, 0);
        // advance one more step for the final sample to be overwritten (or don't advance if buffering is
        // disabled)
        int sampleWatermarksStep2 = Math.Min(1, watermarkBufferSize);
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        const int record1 = 1000;
        const int record2 = 2000;
        const int record3 = 3000;
        @operator.HandleOperatorEvent(
            AddSplits(new MockSourceSplit(2).AddRecord(record1).AddRecord(record2).AddRecord(record3)));

        var actualOutput = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record1);
        Assert.Equal([record1], actualOutput.Values);
        AssertIsAvailable(@operator);
        context.TimeService.Advance(
            UpdateIntervalMillis * (sampleWatermarksStep1 + sampleWatermarksStep2));
        // WatermarkAlignmentEvent hasn't been yet sent, so the operator is still available
        AssertIsAvailable(@operator);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record1 - 1));
        AssertIsNotAvailable(@operator);
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        AssertLatestReportedWatermarkEvent(context, record1);
        Assert.Equal([record1], actualOutput.Values);
        AssertIsNotAvailable(@operator);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record1 + 1));
        AssertIsAvailable(@operator);
        @operator.EmitNext(actualOutput);
        if (sampleWatermarksStep1 > 0)
        {
            context.TimeService.Advance(UpdateIntervalMillis * sampleWatermarksStep1);
            AssertIsAvailable(@operator);
        }
        context.TimeService.Advance(UpdateIntervalMillis * sampleWatermarksStep2);

        // Try to poll a record second time. Technically speaking previous EmitNext call could have already
        // switch the operator status to unavailable, but that's an implementation detail. However, this
        // second call can not emit anything and should after that second call operator must be unavailable.
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record2);
        Assert.Equal([record1, record2], actualOutput.Values);
        AssertIsNotAvailable(@operator);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestWatermarkAlignmentWithIdleness(bool allSubtasksIdle)
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(
                WaitingForSplits.WaitUntilAllSplitsAssigned, markIdleOnNoSplits: true),
            WatermarkStrategy = CreateStrategy(PunctuatedGenerator.GenerationMode.Odd),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        const int record1 = 1;
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(2).AddRecord(record1)));

        var actualOutput = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record1);
        // mock WatermarkAlignmentEvent from SourceCoordinator
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record1 + 100));
        Assert.Equal([record1], actualOutput.Values);
        AssertIsAvailable(@operator);

        // source becomes idle, it should report long.MaxValue as the watermark
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, long.MaxValue);
        // If all source subtasks of the watermark group are idle, then the coordinator will report
        // long.MaxValue. Otherwise, the watermark is increasing.
        @operator.HandleOperatorEvent(
            new WatermarkAlignmentEvent(allSubtasksIdle ? long.MaxValue : record1 + 150));

        // it is easier to create a new split than add records the old one. The old one is serialized, when
        // sending the AddSplitEvent, so it is not as easy as newSplit.AddRecord
        const int record2 = 2; // even timestamp -> no watermarks
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(3).AddRecord(record2)));
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        // becomes active again, should go back to the previously emitted watermark, as the record2 does not
        // emit watermarks
        AssertLatestReportedWatermarkEvent(context, record1);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record1 + 100));
        Assert.Equal([record1, record2], actualOutput.Values);
        AssertIsAvailable(@operator);
    }

    /// <summary>Not in Java: a source isn't idle while it waits for the others, but it can become idle
    /// afterwards.</summary>
    [Fact]
    public void TestIdlenessAfterWaitingForAlignment()
    {
        const int record = 1000;
        const int idleTimeout = 100;
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            WatermarkStrategy = CreateStrategy(PunctuatedGenerator.GenerationMode.All)
                .WithIdleness(TimeSpan.FromMilliseconds(idleTimeout)),
            WatermarkBufferSize = 0,
        };
        context.TimeService.SetCurrentTime(0);
        SourceOperator<int, MockSourceSplit> @operator =
            context.Open(new MockSourceSplit(2).AddRecord(record));
        var actualOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(actualOutput);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record - 1));
        AssertIsNotAvailable(@operator);
        AdvanceBeyondIdleTimeout();
        Assert.DoesNotContain(WatermarkStatus.Idle, actualOutput.Events);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(record));
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        AdvanceBeyondIdleTimeout();
        Assert.Contains(WatermarkStatus.Idle, actualOutput.Events);

        void AdvanceBeyondIdleTimeout()
        {
            for (int i = 0; i < 10; i++)
            {
                context.TimeService.Advance(idleTimeout);
            }
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestWatermarkAlignmentWithoutSplit(int watermarkBufferSize)
    {
        using SourceOperatorTestContext context = CreateContext(watermarkBufferSize);
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        var actualOutput = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        // Don't report any ReportedWatermarkEvent
        context.TimeService.Advance(UpdateIntervalMillis);
        Assert.Empty(GetReportedWatermarks(context));
        context.TimeService.Advance(UpdateIntervalMillis);
        Assert.Empty(GetReportedWatermarks(context));
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));

        const int record = 10;
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(2).AddRecord(record)));
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record);
        Assert.Equal([record], actualOutput.Values);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestStopWhileWaitingForWatermarkAlignment(int watermarkBufferSize)
    {
        using SourceOperatorTestContext context = CreateContext(watermarkBufferSize);
        RunUntilWaitingForAlignment(context, watermarkBufferSize);
        Task availableFuture = context.Operator.GetAvailableFuture();
        Assert.False(availableFuture.IsCompleted);
        context.Operator.Stop(StopMode.NoDrain);

        Assert.True(availableFuture.IsCompletedSuccessfully);
        AssertIsAvailable(context.Operator);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestReportedWatermarkDoNotDecrease(int watermarkBufferSize)
    {
        using SourceOperatorTestContext context = CreateContext(watermarkBufferSize);
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        const int record1 = 2000;
        const int record2 = 1000;
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(2).AddRecord(record1)));
        var actualOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(actualOutput);
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record1);

        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(3).AddRecord(record2)));
        @operator.EmitNext(actualOutput);
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, record1);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestWatermarkAlignmentWhileSubtaskFinished(int watermarkBufferSize)
    {
        using SourceOperatorTestContext context = CreateContext(watermarkBufferSize);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        const int record1 = 1;
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(1, 0, 1).AddRecord(record1)));
        var actualOutput = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal([record1], actualOutput.Values);

        // no more split event, verify that the final watermark is emitted
        @operator.HandleOperatorEvent(new NoMoreSplitsEvent());
        Assert.Equal(DataInputStatus.EndOfData, @operator.EmitNext(actualOutput));
        Assert.Equal(DataInputStatus.EndOfInput, @operator.EmitNext(actualOutput));
        AssertLatestReportedWatermarkEvent(context, long.MaxValue);
        context.TimeService.Advance(UpdateIntervalMillis);
        AssertLatestReportedWatermarkEvent(context, long.MaxValue);
    }

    /// <summary>Not in Java: a batch of records ends as soon as the source has to wait for others.</summary>
    [Fact]
    public void TestBatchOfRecordsEndsWhenSourceHasToWait()
    {
        using var context = new SourceOperatorTestContext
        {
            WatermarkStrategy = CreateStrategy(PunctuatedGenerator.GenerationMode.All),
            WatermarkBufferSize = 0,
            CanEmitBatchOfRecords = () => true,
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(
            AddSplits(new MockSourceSplit(2).AddRecord(1).AddRecord(2).AddRecord(3).AddRecord(4)));
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(2));
        var actualOutput = new CollectingDataOutput<int>();
        // The first call only emits one record.
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal([1], actualOutput.Values);

        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal([1, 2, 3], actualOutput.Values);
        AssertIsNotAvailable(@operator);
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal([1, 2, 3], actualOutput.Values);
    }

    private static void AssertIsAvailable(SourceOperator<int> @operator) =>
        Assert.True(@operator.GetAvailableFuture().IsCompletedSuccessfully);

    private static void AssertIsNotAvailable(SourceOperator<int> @operator) =>
        Assert.False(@operator.GetAvailableFuture().IsCompleted);

    private static void AssertLatestReportedWatermarkEvent(
        SourceOperatorTestContext context, long expectedWatermark) =>
        Assert.Equal(expectedWatermark, GetReportedWatermarks(context).Last());

    private static IEnumerable<long> GetReportedWatermarks(SourceOperatorTestContext context) =>
        context.Gateway.EventsSent.OfType<ReportedWatermarkEvent>().Select(@event => @event.Watermark);

    /// <summary>Emits a watermark for each record, or for every odd one.</summary>
    internal sealed class PunctuatedGenerator(PunctuatedGenerator.GenerationMode mode)
        : IWatermarkGenerator<int>
    {
        internal enum GenerationMode
        {
            All,
            Odd,
        }

        public void OnEvent(int @event, long eventTimestamp, IWatermarkOutput output)
        {
            if (mode == GenerationMode.All || eventTimestamp % 2 == 1)
            {
                output.EmitWatermark(new Watermark(eventTimestamp));
            }
        }

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }
}
