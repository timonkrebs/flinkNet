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

using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests <see cref="ProcessOperator{TIn, TOut}"/>.</summary>
public class ProcessOperatorTest
{
    [Fact]
    public void TestTimestampAndWatermarkQuerying()
    {
        var @operator = new ProcessOperator<int, string>(new QueryingProcessFunction(TimeDomain.EventTime));

        using var testHarness = new OneInputStreamOperatorTestHarness<int, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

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
        var @operator =
            new ProcessOperator<int, string>(new QueryingProcessFunction(TimeDomain.ProcessingTime));

        using var testHarness = new OneInputStreamOperatorTestHarness<int, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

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
    public void TestNullOutputTagRefusal()
    {
        var @operator = new ProcessOperator<int, string>(new NullOutputTagEmittingProcessFunction());

        using var testHarness = new OneInputStreamOperatorTestHarness<int, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

        testHarness.ProcessingTime = 17;
        Assert.Throws<ArgumentNullException>(() => testHarness.ProcessElement(new StreamRecord<int>(5)));
    }

    /// <summary>This also verifies that the timestamps ouf side-emitted records is correct.</summary>
    [Fact]
    public void TestSideOutput()
    {
        var @operator = new ProcessOperator<int, string>(new SideOutputProcessFunction());

        using var testHarness = new OneInputStreamOperatorTestHarness<int, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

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

    /// <summary>Not in Java: without keys, there are no timers.</summary>
    [Fact]
    public void TestTimersNeedKeys()
    {
        var function = new TimerFunction();
        using var testHarness = new OneInputStreamOperatorTestHarness<int, string>(
            new ProcessOperator<int, string>(function));
        testHarness.Open();

        testHarness.ProcessElement(1, 1);

        Assert.True(function.Checked);
    }

    private sealed class TimerFunction : ProcessFunction<int, string>
    {
        public bool Checked { get; private set; }

        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            foreach (Action<long> register in new Action<long>[]
            {
                ctx.TimerService.RegisterEventTimeTimer, ctx.TimerService.RegisterProcessingTimeTimer,
            })
            {
                Assert.Equal(
                    "Setting timers is only supported on a keyed streams.",
                    Assert.Throws<NotSupportedException>(() => register(1)).Message);
            }

            foreach (Action<long> delete in new Action<long>[]
            {
                ctx.TimerService.DeleteEventTimeTimer, ctx.TimerService.DeleteProcessingTimeTimer,
            })
            {
                Assert.Equal(
                    "Deleting timers is only supported on a keyed streams.",
                    Assert.Throws<NotSupportedException>(() => delete(1)).Message);
            }

            Checked = true;
        }
    }

    private sealed class NullOutputTagEmittingProcessFunction : ProcessFunction<int, string>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<string> output) =>
            ctx.Output(null!, value);
    }

    private sealed class SideOutputProcessFunction : ProcessFunction<int, string>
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

    private sealed class QueryingProcessFunction(TimeDomain timeDomain) : ProcessFunction<int, string>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            long time = timeDomain == TimeDomain.EventTime
                ? ctx.TimerService.CurrentWatermark()
                : ctx.TimerService.CurrentProcessingTime();
            output.Collect($"{value}TIME:{time} TS:{ctx.Timestamp?.ToString() ?? "null"}");
        }
    }
}
