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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests <see cref="KeyedProcessOperator{TKey, TIn, TOut}"/>.</summary>
public class KeyedProcessOperatorTest
{
    [Fact]
    public void TestKeyQuerying()
    {
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, Tuple2<int, string>, string>(
            new KeyedProcessOperator<int, Tuple2<int, string>, string>(new KeyQueryingProcessFunction()),
            input => input.F0,
            BasicTypeInfo.IntTypeInfo);

        testHarness.Setup();
        testHarness.Open();

        testHarness.ProcessElement(new Tuple2<int, string>(5, "5"), 12L);
        testHarness.ProcessElement(new Tuple2<int, string>(42, "42"), 13L);

        TestHarnessUtil.AssertOutputEquals(
            [new StreamRecord<string>("5", 12L), new StreamRecord<string>("42", 13L)], testHarness.Output);
    }

    private sealed class KeyQueryingProcessFunction : KeyedProcessFunction<int, Tuple2<int, string>, string>
    {
        public override void ProcessElement(
            Tuple2<int, string> value, Context ctx, ICollector<string> output)
        {
            Assert.Equal(value.F0, ctx.CurrentKey);

            // we check that we receive this output, to ensure that the assert was actually checked
            output.Collect(value.F1!);
        }
    }

    [Fact]
    public void TestTimestampAndWatermarkQuerying()
    {
        using var testHarness = NewTestHarness(new QueryingFlatMapFunction(TimeDomain.EventTime));

        testHarness.ProcessWatermark(new Watermark(17));
        testHarness.ProcessElement(new StreamRecord<int>(5, 12L));

        testHarness.ProcessWatermark(new Watermark(42));
        testHarness.ProcessElement(new StreamRecord<int>(6, 13L));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(17L),
                new StreamRecord<string>("5TIME:17 TS:12", 12L),
                new Watermark(42L),
                new StreamRecord<string>("6TIME:42 TS:13", 13L),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestTimestampAndProcessingTimeQuerying()
    {
        using var testHarness = NewTestHarness(new QueryingFlatMapFunction(TimeDomain.ProcessingTime));

        testHarness.ProcessingTime = 17;
        testHarness.ProcessElement(new StreamRecord<int>(5));

        testHarness.ProcessingTime = 42;
        testHarness.ProcessElement(new StreamRecord<int>(6));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("5TIME:17 TS:null"),
                new StreamRecord<string>("6TIME:42 TS:null"),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestEventTimeTimers()
    {
        const int expectedKey = 17;

        using var testHarness =
            NewTestHarness(new TriggeringFlatMapFunction(TimeDomain.EventTime, expectedKey));

        testHarness.ProcessWatermark(new Watermark(0));

        testHarness.ProcessElement(new StreamRecord<int>(expectedKey, 42L));

        testHarness.ProcessWatermark(new Watermark(5));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(0L),
                new StreamRecord<int>(expectedKey, 42L),
                new StreamRecord<int>(1777, 5L),
                new Watermark(5L),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestProcessingTimeTimers()
    {
        const int expectedKey = 17;

        using var testHarness =
            NewTestHarness(new TriggeringFlatMapFunction(TimeDomain.ProcessingTime, expectedKey));

        testHarness.ProcessElement(new StreamRecord<int>(expectedKey));

        testHarness.ProcessingTime = 5;

        TestHarnessUtil.AssertOutputEquals(
            [new StreamRecord<int>(expectedKey), new StreamRecord<int>(1777)], testHarness.Output);
    }

    /// <summary>Verifies that we don't have leakage between different keys.</summary>
    [Fact]
    public void TestEventTimeTimerWithState()
    {
        using var testHarness = NewTestHarness(new TriggeringStatefulFlatMapFunction(TimeDomain.EventTime));

        testHarness.ProcessWatermark(new Watermark(1));
        testHarness.ProcessElement(new StreamRecord<int>(17, 0L)); // should set timer for 6
        testHarness.ProcessElement(new StreamRecord<int>(13, 0L)); // should set timer for 6

        testHarness.ProcessWatermark(new Watermark(2));
        testHarness.ProcessElement(new StreamRecord<int>(42, 1L)); // should set timer for 7
        testHarness.ProcessElement(new StreamRecord<int>(13, 1L)); // should delete timer

        testHarness.ProcessWatermark(new Watermark(6));
        testHarness.ProcessWatermark(new Watermark(7));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(1L),
                new StreamRecord<string>("INPUT:17", 0L),
                new StreamRecord<string>("INPUT:13", 0L),
                new Watermark(2L),
                new StreamRecord<string>("INPUT:42", 1L),
                new StreamRecord<string>("STATE:17", 6L),
                new Watermark(6L),
                new StreamRecord<string>("STATE:42", 7L),
                new Watermark(7L),
            ],
            testHarness.Output);
    }

    /// <summary>Verifies that we don't have leakage between different keys.</summary>
    [Fact]
    public void TestProcessingTimeTimerWithState()
    {
        using var testHarness =
            NewTestHarness(new TriggeringStatefulFlatMapFunction(TimeDomain.ProcessingTime));

        testHarness.ProcessingTime = 1;
        testHarness.ProcessElement(new StreamRecord<int>(17)); // should set timer for 6
        testHarness.ProcessElement(new StreamRecord<int>(13)); // should set timer for 6

        testHarness.ProcessingTime = 2;
        testHarness.ProcessElement(new StreamRecord<int>(13)); // should delete timer
        testHarness.ProcessElement(new StreamRecord<int>(42)); // should set timer for 7

        testHarness.ProcessingTime = 6;
        testHarness.ProcessingTime = 7;

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("INPUT:17"),
                new StreamRecord<string>("INPUT:13"),
                new StreamRecord<string>("INPUT:42"),
                new StreamRecord<string>("STATE:17"),
                new StreamRecord<string>("STATE:42"),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestSnapshotAndRestore()
    {
        const int expectedKey = 5;

        OperatorSubtaskState snapshot;
        using (var testHarness = NewTestHarness(new BothTriggeringFlatMapFunction(expectedKey)))
        {
            testHarness.ProcessElement(new StreamRecord<int>(expectedKey, 12L));

            // snapshot and restore from scratch
            snapshot = testHarness.Snapshot(0, 0);
        }

        using var restoredHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, string>(
            new KeyedProcessOperator<int, int, string>(new BothTriggeringFlatMapFunction(expectedKey)),
            value => value,
            BasicTypeInfo.IntTypeInfo);

        restoredHarness.Setup();
        restoredHarness.InitializeState(snapshot);
        restoredHarness.Open();

        restoredHarness.ProcessingTime = 5;
        restoredHarness.ProcessWatermark(new Watermark(6));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("PROC:1777"),
                new StreamRecord<string>("EVENT:1777", 6L),
                new Watermark(6),
            ],
            restoredHarness.Output);
    }

    [Fact]
    public void TestNullOutputTagRefusal()
    {
        using var testHarness = NewTestHarness(new NullOutputTagEmittingProcessFunction());

        testHarness.ProcessingTime = 17;
        Assert.Throws<ArgumentNullException>(() => testHarness.ProcessElement(new StreamRecord<int>(5)));
    }

    /// <summary>This also verifies that the timestamps ouf side-emitted records is correct.</summary>
    [Fact]
    public void TestSideOutput()
    {
        using var testHarness = NewTestHarness(new SideOutputProcessFunction());

        testHarness.ProcessElement(new StreamRecord<int>(42, 17L /* timestamp */));

        TestHarnessUtil.AssertOutputEquals(
            [new StreamRecord<string>("IN:42", 17L /* timestamp */)], testHarness.Output);
        Assert.Equal(
            [new StreamRecord<int>(42, 17L /* timestamp */)],
            testHarness.GetSideOutput(SideOutputProcessFunction.IntegerOutputTag));
        Assert.Equal(
            [new StreamRecord<long>(42L, 17L /* timestamp */)],
            testHarness.GetSideOutput(SideOutputProcessFunction.LongOutputTag));
    }

    private static KeyedOneInputStreamOperatorTestHarness<int, int, TOut> NewTestHarness<TOut>(
        KeyedProcessFunction<int, int, TOut> function)
    {
        var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, TOut>(
            new KeyedProcessOperator<int, int, TOut>(function), value => value, BasicTypeInfo.IntTypeInfo);
        testHarness.Setup();
        testHarness.Open();
        return testHarness;
    }

    private sealed class NullOutputTagEmittingProcessFunction : KeyedProcessFunction<int, int, string>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<string> output) =>
            ctx.Output(null!, value);
    }

    private sealed class SideOutputProcessFunction : KeyedProcessFunction<int, int, string>
    {
        public static readonly OutputTag<int> IntegerOutputTag = new("int-out");
        public static readonly OutputTag<long> LongOutputTag = new("long-out");

        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            output.Collect("IN:" + value);

            ctx.Output(IntegerOutputTag, value);
            ctx.Output(LongOutputTag, value);
        }
    }

    private sealed class QueryingFlatMapFunction(TimeDomain expectedTimeDomain)
        : KeyedProcessFunction<int, int, string>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            long time = expectedTimeDomain == TimeDomain.EventTime
                ? ctx.TimerService.CurrentWatermark()
                : ctx.TimerService.CurrentProcessingTime();
            output.Collect($"{value}TIME:{time} TS:{ctx.Timestamp?.ToString() ?? "null"}");
        }
    }

    private sealed class TriggeringFlatMapFunction(TimeDomain expectedTimeDomain, int expectedKey)
        : KeyedProcessFunction<int, int, int>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<int> output)
        {
            output.Collect(value);
            if (expectedTimeDomain == TimeDomain.EventTime)
            {
                ctx.TimerService.RegisterEventTimeTimer(ctx.TimerService.CurrentWatermark() + 5);
            }
            else
            {
                ctx.TimerService.RegisterProcessingTimeTimer(ctx.TimerService.CurrentProcessingTime() + 5);
            }
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<int> output)
        {
            Assert.Equal(expectedKey, ctx.CurrentKey);
            Assert.Equal(expectedTimeDomain, ctx.TimeDomain);
            output.Collect(1777);
        }
    }

    private sealed class TriggeringStatefulFlatMapFunction(TimeDomain expectedTimeDomain)
        : KeyedProcessFunction<int, int, string>
    {
        private readonly ValueStateDescriptor<int?> _state = new("seen-element");

        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            ITimerService timerService = ctx.TimerService;
            IValueState<int?> state = RuntimeContext.GetState(_state);
            if (state.Value() is null)
            {
                output.Collect("INPUT:" + value);
                state.Update(value);
                if (expectedTimeDomain == TimeDomain.EventTime)
                {
                    timerService.RegisterEventTimeTimer(timerService.CurrentWatermark() + 5);
                }
                else
                {
                    timerService.RegisterProcessingTimeTimer(timerService.CurrentProcessingTime() + 5);
                }
            }
            else
            {
                state.Clear();
                if (expectedTimeDomain == TimeDomain.EventTime)
                {
                    timerService.DeleteEventTimeTimer(timerService.CurrentWatermark() + 4);
                }
                else
                {
                    timerService.DeleteProcessingTimeTimer(timerService.CurrentProcessingTime() + 4);
                }
            }
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(expectedTimeDomain, ctx.TimeDomain);
            output.Collect("STATE:" + RuntimeContext.GetState(_state).Value());
        }
    }

    private sealed class BothTriggeringFlatMapFunction(int expectedKey)
        : KeyedProcessFunction<int, int, string>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            ITimerService timerService = ctx.TimerService;

            timerService.RegisterProcessingTimeTimer(3);
            timerService.RegisterEventTimeTimer(4);
            timerService.RegisterProcessingTimeTimer(5);
            timerService.RegisterEventTimeTimer(6);
            timerService.DeleteProcessingTimeTimer(3);
            timerService.DeleteEventTimeTimer(4);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(expectedKey, ctx.CurrentKey);
            output.Collect(ctx.TimeDomain == TimeDomain.EventTime ? "EVENT:1777" : "PROC:1777");
        }
    }
}
