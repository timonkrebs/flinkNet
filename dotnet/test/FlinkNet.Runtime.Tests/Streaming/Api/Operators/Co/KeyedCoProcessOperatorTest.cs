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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>Tests <see cref="KeyedCoProcessOperator{TKey, TIn1, TIn2, TOut}"/>.</summary>
public class KeyedCoProcessOperatorTest
{
    [Fact]
    public void TestTimestampAndWatermarkQuerying()
    {
        using var testHarness = NewTestHarness(new QueryingProcessFunction(TimeDomain.EventTime));

        testHarness.ProcessWatermark1(new Watermark(17));
        testHarness.ProcessWatermark2(new Watermark(17));
        testHarness.ProcessElement1(new StreamRecord<int>(5, 12L));

        testHarness.ProcessWatermark1(new Watermark(42));
        testHarness.ProcessWatermark2(new Watermark(42));
        testHarness.ProcessElement2(new StreamRecord<string>("6", 13L));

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
        using var testHarness = NewTestHarness(new QueryingProcessFunction(TimeDomain.ProcessingTime));

        testHarness.ProcessingTime = 17;
        testHarness.ProcessElement1(new StreamRecord<int>(5));

        testHarness.ProcessingTime = 42;
        testHarness.ProcessElement2(new StreamRecord<string>("6"));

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
        using var testHarness = NewTestHarness(new TriggeringProcessFunction(TimeDomain.EventTime));

        testHarness.ProcessElement1(new StreamRecord<int>(17, 42L));
        testHarness.ProcessElement2(new StreamRecord<string>("18", 42L));

        testHarness.ProcessWatermark1(new Watermark(5));
        testHarness.ProcessWatermark2(new Watermark(5));

        testHarness.ProcessWatermark1(new Watermark(6));
        testHarness.ProcessWatermark2(new Watermark(6));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("INPUT1:17", 42L),
                new StreamRecord<string>("INPUT2:18", 42L),
                new StreamRecord<string>("17:1777", 5L),
                new Watermark(5L),
                new StreamRecord<string>("18:1777", 6L),
                new Watermark(6L),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestProcessingTimeTimers()
    {
        using var testHarness = NewTestHarness(new TriggeringProcessFunction(TimeDomain.ProcessingTime));

        testHarness.ProcessElement1(new StreamRecord<int>(17));
        testHarness.ProcessElement2(new StreamRecord<string>("18"));

        testHarness.ProcessingTime = 5;
        testHarness.ProcessingTime = 6;

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("INPUT1:17"),
                new StreamRecord<string>("INPUT2:18"),
                new StreamRecord<string>("17:1777"),
                new StreamRecord<string>("18:1777"),
            ],
            testHarness.Output);
    }

    /// <summary>Verifies that we don't have leakage between different keys.</summary>
    [Fact]
    public void TestEventTimeTimerWithState()
    {
        using var testHarness = NewTestHarness(new TriggeringStatefulProcessFunction(TimeDomain.EventTime));

        testHarness.ProcessWatermark1(new Watermark(1));
        testHarness.ProcessWatermark2(new Watermark(1));
        testHarness.ProcessElement1(new StreamRecord<int>(17, 0L)); // should set timer for 6
        testHarness.ProcessElement1(new StreamRecord<int>(13, 0L)); // should set timer for 6

        testHarness.ProcessWatermark1(new Watermark(2));
        testHarness.ProcessWatermark2(new Watermark(2));
        testHarness.ProcessElement1(new StreamRecord<int>(13, 1L)); // should delete timer
        testHarness.ProcessElement2(new StreamRecord<string>("42", 1L)); // should set timer for 7

        testHarness.ProcessWatermark1(new Watermark(6));
        testHarness.ProcessWatermark2(new Watermark(6));

        testHarness.ProcessWatermark1(new Watermark(7));
        testHarness.ProcessWatermark2(new Watermark(7));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(1L),
                new StreamRecord<string>("INPUT1:17", 0L),
                new StreamRecord<string>("INPUT1:13", 0L),
                new Watermark(2L),
                new StreamRecord<string>("INPUT2:42", 1L),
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
            NewTestHarness(new TriggeringStatefulProcessFunction(TimeDomain.ProcessingTime));

        testHarness.ProcessingTime = 1;
        testHarness.ProcessElement1(new StreamRecord<int>(17)); // should set timer for 6
        testHarness.ProcessElement1(new StreamRecord<int>(13)); // should set timer for 6

        testHarness.ProcessingTime = 2;
        testHarness.ProcessElement1(new StreamRecord<int>(13)); // should delete timer again
        testHarness.ProcessElement2(new StreamRecord<string>("42")); // should set timer for 7

        testHarness.ProcessingTime = 6;
        testHarness.ProcessingTime = 7;

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("INPUT1:17"),
                new StreamRecord<string>("INPUT1:13"),
                new StreamRecord<string>("INPUT2:42"),
                new StreamRecord<string>("STATE:17"),
                new StreamRecord<string>("STATE:42"),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestSnapshotAndRestore()
    {
        OperatorSubtaskState snapshot;
        using (var testHarness = NewTestHarness(new BothTriggeringProcessFunction()))
        {
            testHarness.ProcessElement1(new StreamRecord<int>(5, 12L));
            testHarness.ProcessElement2(new StreamRecord<string>("5", 12L));

            // snapshot and restore from scratch
            snapshot = testHarness.Snapshot(0, 0);
        }

        using var restoredHarness = NewTestHarness(new BothTriggeringProcessFunction(), snapshot);

        restoredHarness.ProcessingTime = 5;
        restoredHarness.ProcessWatermark1(new Watermark(6));
        restoredHarness.ProcessWatermark2(new Watermark(6));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("PROC:1777"),
                new StreamRecord<string>("EVENT:1777", 6L),
                new Watermark(6),
            ],
            restoredHarness.Output);
    }

    [Fact]
    public void TestGetCurrentKeyFromContext()
    {
        using var testHarness = NewTestHarness(new AppendCurrentKeyProcessFunction());

        testHarness.ProcessElement1(new StreamRecord<int>(5));
        testHarness.ProcessElement1(new StreamRecord<int>(6));
        testHarness.ProcessElement2(new StreamRecord<string>("hello"));
        testHarness.ProcessElement2(new StreamRecord<string>("world"));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("5,5"),
                new StreamRecord<string>("6,6"),
                new StreamRecord<string>("hello,hello"),
                new StreamRecord<string>("world,world"),
            ],
            testHarness.Output);
    }

    private static KeyedTwoInputStreamOperatorTestHarness<string, int, string, string> NewTestHarness(
        KeyedCoProcessFunction<string, int, string, string> function, OperatorSubtaskState? initState = null)
    {
        var testHarness = new KeyedTwoInputStreamOperatorTestHarness<string, int, string, string>(
            new KeyedCoProcessOperator<string, int, string, string>(function),
            value => value.ToString(),
            value => value,
            BasicTypeInfo.StringTypeInfo);
        testHarness.Setup();
        testHarness.InitializeState(initState);
        testHarness.Open();
        return testHarness;
    }

    private sealed class QueryingProcessFunction(TimeDomain timeDomain)
        : KeyedCoProcessFunction<string, int, string, string>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<string> output) =>
            ProcessElement2(value.ToString(), ctx, output);

        public override void ProcessElement2(string value, Context ctx, ICollector<string> output)
        {
            long time = timeDomain == TimeDomain.EventTime
                ? ctx.TimerService.CurrentWatermark()
                : ctx.TimerService.CurrentProcessingTime();
            output.Collect($"{value}TIME:{time} TS:{ctx.Timestamp?.ToString() ?? "null"}");
        }
    }

    private sealed class TriggeringProcessFunction(TimeDomain timeDomain)
        : KeyedCoProcessFunction<string, int, string, string>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<string> output)
        {
            output.Collect("INPUT1:" + value);
            RegisterTimer(ctx.TimerService, 5);
        }

        public override void ProcessElement2(string value, Context ctx, ICollector<string> output)
        {
            output.Collect("INPUT2:" + value);
            RegisterTimer(ctx.TimerService, 6);
        }

        private void RegisterTimer(ITimerService timerService, long time)
        {
            if (timeDomain == TimeDomain.EventTime)
            {
                timerService.RegisterEventTimeTimer(time);
            }
            else
            {
                timerService.RegisterProcessingTimeTimer(time);
            }
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(timeDomain, ctx.TimeDomain);
            output.Collect(ctx.CurrentKey + ":" + 1777);
        }
    }

    private sealed class TriggeringStatefulProcessFunction(TimeDomain timeDomain)
        : KeyedCoProcessFunction<string, int, string, string>
    {
        private readonly ValueStateDescriptor<string> _state = new("seen-element", StringSerializer.Instance);

        public override void ProcessElement1(int value, Context ctx, ICollector<string> output) =>
            HandleValue(value.ToString(), output, ctx.TimerService, 1);

        public override void ProcessElement2(string value, Context ctx, ICollector<string> output) =>
            HandleValue(value, output, ctx.TimerService, 2);

        private void HandleValue(
            string value, ICollector<string> output, ITimerService timerService, int channel)
        {
            IValueState<string> state = RuntimeContext.GetState(_state);
            if (state.Value() is null)
            {
                output.Collect("INPUT" + channel + ":" + value);
                state.Update(value);
                if (timeDomain == TimeDomain.EventTime)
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
                if (timeDomain == TimeDomain.EventTime)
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
            Assert.Equal(timeDomain, ctx.TimeDomain);
            output.Collect("STATE:" + RuntimeContext.GetState(_state).Value());
        }
    }

    private sealed class BothTriggeringProcessFunction : KeyedCoProcessFunction<string, int, string, string>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<string> output)
        {
            ctx.TimerService.RegisterProcessingTimeTimer(3);
            ctx.TimerService.RegisterEventTimeTimer(6);
            ctx.TimerService.DeleteProcessingTimeTimer(3);
        }

        public override void ProcessElement2(string value, Context ctx, ICollector<string> output)
        {
            ctx.TimerService.RegisterEventTimeTimer(4);
            ctx.TimerService.RegisterProcessingTimeTimer(5);
            ctx.TimerService.DeleteEventTimeTimer(4);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output) =>
            output.Collect(ctx.TimeDomain == TimeDomain.EventTime ? "EVENT:1777" : "PROC:1777");
    }

    private sealed class AppendCurrentKeyProcessFunction : KeyedCoProcessFunction<string, int, string, string>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<string> output) =>
            output.Collect(value + "," + ctx.CurrentKey);

        public override void ProcessElement2(string value, Context ctx, ICollector<string> output) =>
            output.Collect(value + "," + ctx.CurrentKey);
    }
}
