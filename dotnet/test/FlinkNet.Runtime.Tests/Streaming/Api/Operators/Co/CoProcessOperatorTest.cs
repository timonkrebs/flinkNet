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
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>Tests <see cref="CoProcessOperator{TIn1, TIn2, TOut}"/>.</summary>
public class CoProcessOperatorTest
{
    [Fact]
    public void TestTimestampAndWatermarkQuerying()
    {
        var @operator =
            new CoProcessOperator<int, string, string>(new QueryingProcessFunction(TimeDomain.EventTime));

        using var testHarness = new TwoInputStreamOperatorTestHarness<int, string, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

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
        var @operator = new CoProcessOperator<int, string, string>(
            new QueryingProcessFunction(TimeDomain.ProcessingTime));

        using var testHarness = new TwoInputStreamOperatorTestHarness<int, string, string>(@operator);

        testHarness.Setup();
        testHarness.Open();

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

    private sealed class QueryingProcessFunction(TimeDomain timeDomain)
        : CoProcessFunction<int, string, string>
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
}
