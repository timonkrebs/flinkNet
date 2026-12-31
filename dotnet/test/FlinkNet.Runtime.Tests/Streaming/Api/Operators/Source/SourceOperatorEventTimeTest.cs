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
using FlinkNet.Core.Io;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Streaming.Api.Operators.Source;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util.Clocks;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators.Source;

/// <summary>Tests that validate correct handling of watermark generation in the
/// <see cref="IReaderOutput{T}"/> as created by the
/// <see cref="ProgressiveTimestampsAndWatermarks{T}"/>.</summary>
public class SourceOperatorEventTimeTest
{
    private static readonly IWatermarkStrategy<int> PeriodicStrategy =
        WatermarkStrategy.ForGenerator(_ => new OnPeriodicTestWatermarkGenerator<int>());

    private static readonly IWatermarkStrategy<int> EventStrategy =
        WatermarkStrategy.ForGenerator(_ => new OnEventTestWatermarkGenerator<int>());

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestMainOutputPeriodicWatermarks(bool emitProgressiveWatermarks) =>
        AssertWatermarksOrEmpty(
            emitProgressiveWatermarks,
            PeriodicStrategy,
            [
                output => output.Collect(0, 100),
                output => output.Collect(0, 120),
                output => output.Collect(0, 110),
            ],
            [100, 120]);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestMainOutputEventWatermarks(bool emitProgressiveWatermarks) =>
        AssertWatermarksOrEmpty(
            emitProgressiveWatermarks,
            EventStrategy,
            [
                output => output.Collect(0, 100),
                output => output.Collect(0, 120),
                output => output.Collect(0, 110),
            ],
            [100, 120]);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestPerSplitOutputPeriodicWatermarks(bool emitProgressiveWatermarks) =>
        AssertWatermarksOrEmpty(
            emitProgressiveWatermarks,
            PeriodicStrategy,
            [
                output =>
                {
                    output.CreateOutputForSplit("A");
                    output.CreateOutputForSplit("B");
                },
                output => output.CreateOutputForSplit("A").Collect(0, 100),
                output => output.CreateOutputForSplit("B").Collect(0, 200),
                output => output.CreateOutputForSplit("A").Collect(0, 150),
                output => output.ReleaseOutputForSplit("A"),
                output => output.CreateOutputForSplit("B").Collect(0, 200),
            ],
            [100, 150, 200],
            "A",
            "B");

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestPerSplitOutputEventWatermarks(bool emitProgressiveWatermarks) =>
        AssertWatermarksOrEmpty(
            emitProgressiveWatermarks,
            EventStrategy,
            [
                output =>
                {
                    output.CreateOutputForSplit("one");
                    output.CreateOutputForSplit("two");
                },
                output => output.CreateOutputForSplit("one").Collect(0, 100),
                output => output.CreateOutputForSplit("two").Collect(0, 200),
                output => output.CreateOutputForSplit("one").Collect(0, 150),
                output => output.ReleaseOutputForSplit("one"),
                output => output.CreateOutputForSplit("two").Collect(0, 200),
            ],
            [100, 150, 200],
            "one",
            "two");

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCreatingPerSplitOutputOnSplitAddition(bool emitProgressiveWatermarks)
    {
        using SourceOperatorTestContext context = Create(
            emitProgressiveWatermarks,
            EventStrategy,
            [
                // No watermark (no record from split 2, whose watermark is long.MinValue)
                output => output.CreateOutputForSplit("1").Collect(0, 100),
                output => output.CreateOutputForSplit("1").Collect(0, 200),
                output => output.CreateOutputForSplit("1").Collect(0, 300),
                // Emit watermark 150 (from the 1st record of split 2)
                output => output.CreateOutputForSplit("2").Collect(0, 150),
                // Emit watermark 300 (from the 3rd record in split 1)
                output => output.CreateOutputForSplit("2").Collect(0, 400),
            ]);
        // Add two splits to SourceOperator. Output for two splits should be created during event handling.
        context.Operator.HandleOperatorEvent(
            new AddSplitEvent<MockSourceSplit>(
                [new MockSourceSplit(1), new MockSourceSplit(2)], new MockSourceSplitSerializer()));

        Assert.Equal(
            emitProgressiveWatermarks ? [150L, 300L] : [], GetWatermarks(CollectEvents(context)));
    }

    [Fact]
    public void TestMainAndPerSplitWatermarkIdleness()
    {
        using SourceOperatorTestContext context = Create(
            true,
            EventStrategy,
            [
                // Emit from main output
                output => output.Collect(0, 100),
                // Mark main output as idle
                output => output.MarkIdle(),
                // Emit from per-split output
                output => output.CreateOutputForSplit("1").Collect(0, 150),
                output => output.CreateOutputForSplit("2").Collect(0, 200),
                // Mark output of split 1 as idle
                // This should not generate IDLE event as output of split 2 is active
                output => output.CreateOutputForSplit("1").MarkIdle(),
                // Mark output of split 2 as idle
                // Expect to have an IDLE event as all outputs (main, split 1 and split 2) are idle
                output => output.CreateOutputForSplit("2").MarkIdle(),
                // Emit from main output
                // Expect to have an ACTIVE event
                output => output.Collect(0, 250),
                // Mark output 1 and 2 as idle again
                // This should not generate IDLE event as main output is active
                output => output.CreateOutputForSplit("1").MarkIdle(),
                output => output.CreateOutputForSplit("2").MarkIdle(),
                // Mark main output as idle again to test active from per-split output
                // Expect to have an IDLE event
                output => output.MarkIdle(),
                // Emit from per-split output
                // Expect to have an ACTIVE event
                output => output.CreateOutputForSplit("1").Collect(0, 300),
            ]);
        context.Operator.UpdateCurrentSplitIdle("1", false);
        context.Operator.UpdateCurrentSplitIdle("2", false);

        Assert.Equal(
            [
                // Record and watermark from main output
                new StreamRecord<int>(0, 100),
                new StreamWatermark(100),
                WatermarkStatus.Idle,
                // Record and watermark from split 1
                new StreamRecord<int>(0, 150),
                WatermarkStatus.Active,
                new StreamWatermark(150),
                // Record and watermark from split 2
                new StreamRecord<int>(0, 200),
                new StreamWatermark(200),
                // IDLE event as output of main, split 1 and split 2 are idle
                WatermarkStatus.Idle,
                // Record and watermark from main output, together with an ACTIVE event
                new StreamRecord<int>(0, 250),
                WatermarkStatus.Active,
                new StreamWatermark(250),
                // IDLE event as output of main, split 1 and split 2 are idle
                WatermarkStatus.Idle,
                // Record and watermark from split 1, together with an ACTIVE event
                new StreamRecord<int>(0, 300),
                WatermarkStatus.Active,
                new StreamWatermark(300),
            ],
            CollectEvents(context));
    }

    /// <summary>Not in Java: an output is active without records if the reader says so.</summary>
    [Fact]
    public void TestOutputThatIsMarkedActive()
    {
        using SourceOperatorTestContext context = Create(
            true,
            EventStrategy,
            [
                output => output.CreateOutputForSplit("1").Collect(0, 100),
                output => output.MarkActive(),
                // This should not generate IDLE event as the main output is active
                output => output.CreateOutputForSplit("1").MarkIdle(),
                output => output.Collect(0, 200),
                output => output.MarkIdle(),
                output => output.MarkActive(),
            ]);
        context.Operator.UpdateCurrentSplitIdle("1", false);

        Assert.Equal(
            [
                new StreamRecord<int>(0, 100),
                new StreamWatermark(100),
                new StreamRecord<int>(0, 200),
                new StreamWatermark(200),
                WatermarkStatus.Idle,
                WatermarkStatus.Active,
            ],
            CollectEvents(context));
    }

    /// <summary>Not in Java: the clock of a split stops while the task can't send its records, and while the
    /// split is paused. When the split is finished, nothing holds the clock any more.</summary>
    [Fact]
    public void TestInputActivityClockOfSplit()
    {
        var clocks = new List<IRelativeClock>();
        using SourceOperatorTestContext context = Create(
            true,
            WatermarkStrategy.ForGenerator(
                generatorContext =>
                {
                    clocks.Add(generatorContext.GetInputActivityClock());
                    return new OnEventTestWatermarkGenerator<int>();
                }),
            [
                output => output.CreateOutputForSplit("1"),
                output => output.ReleaseOutputForSplit("1"),
            ]);
        var output = new CollectingDataOutput<int>();
        context.Operator.EmitNext(output);
        Assert.Equal(2, clocks.Count); // of the main output, and of the split
        IRelativeClock clock = clocks[1];
        TimerGauge backPressure =
            context.Environment.MetricGroup.IOMetricGroup.HardBackPressuredTimePerSecond;
        Assert.True(IsRunning());
        backPressure.MarkStart();
        Assert.False(IsRunning());
        backPressure.MarkEnd();
        Assert.True(IsRunning());

        context.Operator.EmitNext(output);
        backPressure.MarkStart();
        Assert.True(IsRunning());

        bool IsRunning()
        {
            long before = clock.RelativeTimeMillis();
            context.TimeService.Advance(10);
            return clock.RelativeTimeMillis() > before;
        }
    }

    /// <summary>Not in Java: an interval of 0 turns off the periodic calls of the generators.</summary>
    [Theory]
    [InlineData(100, 1)]
    [InlineData(0, 0)]
    public void TestPeriodicWatermarksCanBeTurnedOff(long interval, int numTimers)
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new InterpretingSourceReader([]),
            WatermarkStrategy = PeriodicStrategy,
        };
        context.TimeService.SetCurrentTime(0);
        context.Environment.ExecutionConfig.SetAutoWatermarkInterval(interval);
        context.Open();
        Assert.Equal(numTimers, context.TimeService.NumActiveTimers);

        context.Operator.Finish();
        Assert.Equal(0, context.TimeService.NumActiveTimers);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOnlyOneMainOutput()
    {
        ITimestampsAndWatermarks<int> logic = CreateProgressiveLogic();
        var output = new CollectingDataOutput<int>();
        using var context = new SourceOperatorTestContext();
        logic.CreateMainOutput(output, context.Operator);

        Assert.Throws<InvalidOperationException>(() => logic.CreateMainOutput(output, context.Operator));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestPeriodicWatermarksAreStartedOnce()
    {
        ITimestampsAndWatermarks<int> logic = CreateProgressiveLogic();
        logic.StartPeriodicWatermarkEmits();
        Assert.Throws<InvalidOperationException>(logic.StartPeriodicWatermarkEmits);
        logic.StopPeriodicWatermarkEmits();
        logic.StopPeriodicWatermarkEmits();
        logic.StartPeriodicWatermarkEmits();
        // Nothing has been emitted yet.
        logic.EmitImmediateWatermark();
    }

    private static ITimestampsAndWatermarks<int> CreateProgressiveLogic()
    {
        using var context = new SourceOperatorTestContext();
        context.TimeService.SetCurrentTime(0);
        return TimestampsAndWatermarks.CreateProgressiveEventTimeLogic(
            PeriodicStrategy,
            context.Environment.MetricGroup,
            context.TimeService,
            100,
            context.TimeService.Clock,
            context.TimeService.Clock,
            context.Environment.MetricGroup.IOMetricGroup);
    }

    // ------------------------------------------------------------------------
    //   test execution helpers
    // ------------------------------------------------------------------------

    /// <summary>Asserts that the given expected watermarks are present in the actual watermarks in STREAMING
    /// mode. Otherwise, asserts that the list of actual watermarks is empty in BATCH mode.</summary>
    private static void AssertWatermarksOrEmpty(
        bool emitProgressiveWatermarks,
        IWatermarkStrategy<int> watermarkStrategy,
        Action<IReaderOutput<int>>[] actions,
        long[] expectedWatermarks,
        params string[] splits)
    {
        using SourceOperatorTestContext context =
            Create(emitProgressiveWatermarks, watermarkStrategy, actions);
        foreach (string split in splits)
        {
            // The operator has to know the splits.
            context.Operator.UpdateCurrentSplitIdle(split, false);
        }

        Assert.Equal(
            emitProgressiveWatermarks ? expectedWatermarks : [], GetWatermarks(CollectEvents(context)));
    }

    private static SourceOperatorTestContext Create(
        bool emitProgressiveWatermarks,
        IWatermarkStrategy<int> watermarkStrategy,
        Action<IReaderOutput<int>>[] actions)
    {
        var context = new SourceOperatorTestContext
        {
            Reader = new InterpretingSourceReader(actions),
            WatermarkStrategy = watermarkStrategy,
            EmitProgressiveWatermarks = emitProgressiveWatermarks,
        };
        context.TimeService.SetCurrentTime(int.MaxValue); // start somewhere that is not zero
        context.Open();
        return context;
    }

    private static List<object> CollectEvents(SourceOperatorTestContext context)
    {
        var output = new CollectingDataOutput<int>();
        while (context.Operator.EmitNext(output) != DataInputStatus.EndOfInput)
        {
            context.TimeService.Advance(100);
        }
        return output.Events;
    }

    private static IEnumerable<long> GetWatermarks(List<object> events) =>
        events.OfType<StreamWatermark>().Select(watermark => watermark.Timestamp);

    // ------------------------------------------------------------------------
    //   test mocks
    // ------------------------------------------------------------------------

    private sealed class InterpretingSourceReader(Action<IReaderOutput<int>>[] actions)
        : ISourceReader<int, MockSourceSplit>
    {
        private int _next;

        public void Start()
        {
        }

        public InputStatus PollNext(IReaderOutput<int> output)
        {
            if (_next == actions.Length)
            {
                return InputStatus.EndOfInput;
            }

            actions[_next++](output);
            return InputStatus.MoreAvailable;
        }

        public IList<MockSourceSplit> SnapshotState(long checkpointId) => throw new NotSupportedException();

        public Task IsAvailable() => Task.CompletedTask;

        public void AddSplits(IList<MockSourceSplit> splits)
        {
        }

        public void NotifyNoMoreSplits()
        {
        }

        public void Dispose()
        {
        }
    }
}
