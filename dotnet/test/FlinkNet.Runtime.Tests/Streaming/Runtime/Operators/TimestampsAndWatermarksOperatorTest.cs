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
using FlinkNet.Api.Tuples;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Runtime.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util.Clocks;
using Xunit;
using LegacyWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Runtime.Operators;

/// <summary>Tests for <see cref="TimestampsAndWatermarksOperator{T}"/>.</summary>
public class TimestampsAndWatermarksOperatorTest
{
    private const long AutoWatermarkInterval = 50L;

    [Fact]
    public void InputWatermarksAreNotForwarded()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessWatermark(new LegacyWatermark(42L));
        testHarness.ProcessingTime = AutoWatermarkInterval;

        Assert.Empty(testHarness.Output);
    }

    [Fact]
    public void InputStatusesAreNotForwarded()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessWatermarkStatus(WatermarkStatus.Idle);
        testHarness.ProcessingTime = AutoWatermarkInterval;

        Assert.Empty(testHarness.Output);
    }

    [Fact]
    public void LongMaxInputWatermarkIsForwarded()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessWatermark(new LegacyWatermark(long.MaxValue));

        AssertOutput(testHarness, new LegacyWatermark(long.MaxValue));
    }

    [Fact]
    public void PeriodicWatermarksEmitOnPeriodicEmitStreamMode()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessElement(new StreamRecord<long>(2L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval;

        AssertOutput(testHarness, new StreamRecord<long>(2L, 2L), new LegacyWatermark(1L));

        testHarness.ProcessElement(new StreamRecord<long>(4L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval * 2;

        AssertOutput(testHarness, new StreamRecord<long>(4L, 4L), new LegacyWatermark(3L));
    }

    [Fact]
    public void PeriodicWatermarksBatchMode()
    {
        using var testHarness = CreateBatchHarness(PeriodicStrategy);

        testHarness.ProcessElement(new StreamRecord<long>(2L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval;

        AssertOutput(testHarness, new StreamRecord<long>(2L, 2L));

        testHarness.ProcessElement(new StreamRecord<long>(4L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval * 2;

        AssertOutput(testHarness, new StreamRecord<long>(4L, 4L));
    }

    [Fact]
    public void PeriodicWatermarksOnlyEmitOnPeriodicEmitStreamMode()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessElement(new StreamRecord<long>(2L, 1));

        AssertOutput(testHarness, new StreamRecord<long>(2L, 2L));
    }

    [Fact]
    public void PeriodicWatermarksDoNotRegressStreamMode()
    {
        using var testHarness = CreateTestHarness(PeriodicStrategy);

        testHarness.ProcessElement(new StreamRecord<long>(4L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval;

        AssertOutput(testHarness, new StreamRecord<long>(4L, 4L), new LegacyWatermark(3L));

        testHarness.ProcessElement(new StreamRecord<long>(2L, 1));
        testHarness.ProcessingTime = AutoWatermarkInterval * 2;

        AssertOutput(testHarness, new StreamRecord<long>(2L, 2L));
    }

    [Fact]
    public void PunctuatedWatermarksEmitImmediatelyStreamMode()
    {
        using var testHarness = CreateTestHarness(PunctuatedStrategy);

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 1));

        AssertOutput(
            testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 2L), new LegacyWatermark(2L));

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 1));

        AssertOutput(
            testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 4L), new LegacyWatermark(4L));
    }

    [Fact]
    public void PunctuatedWatermarksBatchMode()
    {
        using var testHarness = CreateBatchHarness(PunctuatedStrategy);

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 1));

        AssertOutput(testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 2L));

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 1));

        AssertOutput(testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 4L));
    }

    [Fact]
    public void PunctuatedWatermarksDoNotRegressStreamMode()
    {
        using var testHarness = CreateTestHarness(PunctuatedStrategy);

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 1));

        AssertOutput(
            testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 4L), 4L), new LegacyWatermark(4L));

        testHarness.ProcessElement(new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 1));

        AssertOutput(testHarness, new StreamRecord<Tuple2<bool, long>>(new(true, 2L), 2L));
    }

    /// <summary>Negative timestamps also must be correctly forwarded.</summary>
    [Fact]
    public void TestNegativeTimestamps()
    {
        using var testHarness = CreateTestHarness(
            WatermarkStrategy.ForGenerator<long>(_ => new NeverWatermarkGenerator())
                .WithTimestampAssigner((element, _) => element));

        long[] values = [long.MinValue, -1L, 0L, 1L, 2L, 3L, long.MaxValue];

        foreach (long value in values)
        {
            testHarness.ProcessElement(new StreamRecord<long>(value));
        }

        Assert.Equal(values, testHarness.GetRecordOutput().Select(record => record.Timestamp));
    }

    [Fact]
    public void TestGetMetricGroup()
    {
        IGauge<long>? lastTimestampGauge = null;
        using var testHarness = CreateTestHarness(
            WatermarkStrategy.ForGenerator<long>(ctx =>
                {
                    var generator = new WatermarkGeneratorWithMetrics(ctx.GetMetricGroup());
                    lastTimestampGauge = generator.LastTimestampGauge;
                    return generator;
                })
                .WithTimestampAssigner((element, _) => element));

        testHarness.ProcessElement(new StreamRecord<long>(42L));

        Assert.Equal(42L, lastTimestampGauge!.GetValue());
    }

    [Fact]
    public void WatermarksWithIdlenessUnderBackpressure()
    {
        const long idleTimeout = 100;

        using var testHarness = new OneInputStreamOperatorTestHarness<Tuple2<bool, long>, Tuple2<bool, long>>(
            new TimestampsAndWatermarksOperatorFactory<Tuple2<bool, long>>(
                PunctuatedStrategy.WithIdleness(TimeSpan.FromMilliseconds(idleTimeout)), true));
        testHarness.Open();

        TaskIOMetricGroup taskIOMetricGroup = testHarness.Environment.MetricGroup.IOMetricGroup;
        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkStart();
        AdvanceTimeTenTimes();
        Assert.Empty(testHarness.Output);

        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkEnd();
        taskIOMetricGroup.SoftBackPressuredTimePerSecond.MarkStart();
        AdvanceTimeTenTimes();
        Assert.Empty(testHarness.Output);

        taskIOMetricGroup.SoftBackPressuredTimePerSecond.MarkEnd();
        AdvanceTimeTenTimes();
        Assert.Equal([WatermarkStatus.Idle], testHarness.Output);

        void AdvanceTimeTenTimes()
        {
            for (int i = 0; i < 10; i++)
            {
                testHarness.AdvanceTime(idleTimeout);
            }
        }
    }

    /// <summary>Not in Java: an element makes the output active again before its watermark follows, and the
    /// last watermark is emitted at the end of the input.</summary>
    [Fact]
    public void TestActiveAfterIdlenessAndLastWatermark()
    {
        using var testHarness = CreateTestHarness(
            PeriodicStrategy.WithIdleness(TimeSpan.FromMilliseconds(AutoWatermarkInterval)));

        // the first check only starts the timer
        for (int i = 1; i <= 3; i++)
        {
            testHarness.ProcessingTime = i * AutoWatermarkInterval;
        }
        AssertOutput(testHarness, WatermarkStatus.Idle);

        testHarness.ProcessElement(new StreamRecord<long>(4L, 1));
        testHarness.ProcessingTime = 4 * AutoWatermarkInterval;
        AssertOutput(
            testHarness, new StreamRecord<long>(4L, 4L), WatermarkStatus.Active, new LegacyWatermark(3L));

        testHarness.ProcessElement(new StreamRecord<long>(6L, 1));
        testHarness.EndInput();
        testHarness.Close();
        AssertOutput(testHarness, new StreamRecord<long>(6L, 6L), new LegacyWatermark(5L));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFirstPeriodicWatermarkOnlyComesAfterTheInterval()
    {
        using var testHarness = new OneInputStreamOperatorTestHarness<long, long>(
            new TimestampsAndWatermarksOperatorFactory<long>(PeriodicStrategy, true));
        testHarness.ExecutionConfig.SetAutoWatermarkInterval(AutoWatermarkInterval);
        testHarness.ProcessingTime = 1000;
        testHarness.Open();
        testHarness.ProcessElement(new StreamRecord<long>(4L, 1));
        testHarness.Output.Clear();

        testHarness.ProcessingTime = 1000 + AutoWatermarkInterval - 1;
        Assert.Empty(testHarness.Output);

        testHarness.ProcessingTime = 1000 + AutoWatermarkInterval;
        AssertOutput(testHarness, new LegacyWatermark(3L));
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(0, true)]
    [InlineData(AutoWatermarkInterval, false)]
    public void TestThereIsNoTimerWithoutPeriodicWatermarks(long interval, bool emitProgressiveWatermarks)
    {
        using var testHarness = new OneInputStreamOperatorTestHarness<long, long>(
            new TimestampsAndWatermarksOperatorFactory<long>(PeriodicStrategy, emitProgressiveWatermarks));
        testHarness.ExecutionConfig.SetAutoWatermarkInterval(interval);

        testHarness.Open();

        Assert.Equal(0, testHarness.ProcessingTimeService.NumActiveTimers);
    }

    /// <summary>Not in Java: the clock of a closed operator does not listen to backpressure any
    /// more.</summary>
    [Fact]
    public void TestCloseRemovesTheBackpressureListener()
    {
        IRelativeClock clock = null!;
        using var testHarness = CreateTestHarness(WatermarkStrategy.ForGenerator<long>(context =>
        {
            clock = context.GetInputActivityClock();
            return new NeverWatermarkGenerator();
        }));
        TaskIOMetricGroup taskIOMetricGroup = testHarness.Environment.MetricGroup.IOMetricGroup;
        testHarness.ProcessingTime = 1;
        long start = clock.RelativeTimeMillis();

        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkStart();
        testHarness.ProcessingTime = 11;
        Assert.Equal(start, clock.RelativeTimeMillis());
        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkEnd();

        testHarness.Close();
        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkStart();
        taskIOMetricGroup.SoftBackPressuredTimePerSecond.MarkStart();
        testHarness.ProcessingTime = 31;
        Assert.Equal(start + 20, clock.RelativeTimeMillis());
    }

    /// <summary>Not in Java: a generator can say several times that it is idle or active.</summary>
    [Fact]
    public void TestStatusIsOnlyEmittedIfItChanges()
    {
        using var testHarness = CreateTestHarness(
            WatermarkStrategy.ForGenerator<long>(_ => new StatusGenerator()));

        testHarness.ProcessElement(new StreamRecord<long>(1L));
        testHarness.Output.Clear();
        testHarness.ProcessingTime = AutoWatermarkInterval;
        testHarness.ProcessingTime = 2 * AutoWatermarkInterval;
        AssertOutput(testHarness, WatermarkStatus.Idle);

        testHarness.ProcessElement(new StreamRecord<long>(1L, 5));
        testHarness.ProcessElement(new StreamRecord<long>(1L, 5));
        AssertOutput(
            testHarness,
            new StreamRecord<long>(1L, 5),
            WatermarkStatus.Active,
            new StreamRecord<long>(1L, 5));
    }

    /// <summary>Asserts that exactly these elements were emitted since the last call.</summary>
    private static void AssertOutput<T>(
        OneInputStreamOperatorTestHarness<T, T> testHarness, params object[] expected)
    {
        Assert.Equal(expected, testHarness.Output);
        testHarness.Output.Clear();
    }

    private static OneInputStreamOperatorTestHarness<T, T> CreateTestHarness<T>(
        IWatermarkStrategy<T> watermarkStrategy)
    {
        var testHarness = new OneInputStreamOperatorTestHarness<T, T>(
            new TimestampsAndWatermarksOperatorFactory<T>(watermarkStrategy, true));

        testHarness.ExecutionConfig.SetAutoWatermarkInterval(AutoWatermarkInterval);

        testHarness.Open();

        return testHarness;
    }

    private static OneInputStreamOperatorTestHarness<T, T> CreateBatchHarness<T>(
        IWatermarkStrategy<T> watermarkStrategy)
    {
        var testHarness = new OneInputStreamOperatorTestHarness<T, T>(
            new TimestampsAndWatermarksOperatorFactory<T>(watermarkStrategy, false));

        testHarness.Open();

        return testHarness;
    }

    private static IWatermarkStrategy<long> PeriodicStrategy =>
        WatermarkStrategy.ForGenerator<long>(_ => new PeriodicWatermarkGenerator())
            .WithTimestampAssigner((element, _) => element);

    private static IWatermarkStrategy<Tuple2<bool, long>> PunctuatedStrategy =>
        WatermarkStrategy.ForGenerator<Tuple2<bool, long>>(_ => new PunctuatedWatermarkGenerator())
            .WithTimestampAssigner((element, _) => element.F1);

    /// <summary>A <see cref="IWatermarkGenerator{T}"/> that doesn't enforce the watermark invariant by
    /// itself. If a record with a lower timestamp than the previous high timestamp comes in the output
    /// watermark regressed.</summary>
    private sealed class PeriodicWatermarkGenerator : IWatermarkGenerator<long>
    {
        private long _currentWatermark = long.MinValue;

        public void OnEvent(long @event, long eventTimestamp, IWatermarkOutput output) =>
            _currentWatermark = eventTimestamp;

        public void OnPeriodicEmit(IWatermarkOutput output) =>
            output.EmitWatermark(new Watermark(
                _currentWatermark == long.MinValue ? long.MinValue : _currentWatermark - 1));
    }

    /// <summary>A <see cref="IWatermarkGenerator{T}"/> that doesn't enforce the watermark invariant by
    /// itself. If a record with a lower timestamp than the previous high timestamp comes in the output
    /// watermark regressed.</summary>
    private sealed class PunctuatedWatermarkGenerator : IWatermarkGenerator<Tuple2<bool, long>>
    {
        public void OnEvent(Tuple2<bool, long> @event, long eventTimestamp, IWatermarkOutput output)
        {
            if (@event.F0)
            {
                output.EmitWatermark(new Watermark(@event.F1));
            }
        }

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }

    /// <summary>The output is active after an element, and idle after each interval.</summary>
    private sealed class StatusGenerator : IWatermarkGenerator<long>
    {
        public void OnEvent(long @event, long eventTimestamp, IWatermarkOutput output) => output.MarkActive();

        public void OnPeriodicEmit(IWatermarkOutput output) => output.MarkIdle();
    }

    private sealed class NeverWatermarkGenerator : IWatermarkGenerator<long>
    {
        public void OnEvent(long @event, long eventTimestamp, IWatermarkOutput output)
        {
        }

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }

    private sealed class WatermarkGeneratorWithMetrics : IWatermarkGenerator<long>
    {
        private long _lastTimestamp;

        public WatermarkGeneratorWithMetrics(IMetricGroup metricGroup)
        {
            LastTimestampGauge =
                metricGroup.Gauge("lastTimestamp", new FuncGauge<long>(() => _lastTimestamp));
        }

        public IGauge<long> LastTimestampGauge { get; }

        public void OnEvent(long @event, long eventTimestamp, IWatermarkOutput output) =>
            _lastTimestamp = eventTimestamp;

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }
}
