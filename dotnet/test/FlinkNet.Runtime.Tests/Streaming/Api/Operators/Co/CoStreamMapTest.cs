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

using System.Globalization;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>
/// Tests for <see cref="CoStreamMap{TIn1, TIn2, TOut}"/>. These test that:
///
/// <list type="bullet">
/// <item>RichFunction methods are called correctly</item>
/// <item>Timestamps of processed elements match the input timestamp</item>
/// <item>Watermarks are correctly forwarded</item>
/// </list>
/// </summary>
public class CoStreamMapTest
{
    private sealed class MyCoMap : ICoMapFunction<double, int, string>
    {
        public string Map1(double value) => value.ToString(CultureInfo.InvariantCulture);

        public string Map2(int value) => value.ToString(CultureInfo.InvariantCulture);
    }

    [Fact]
    public void TestCoMap()
    {
        using var testHarness = new TwoInputStreamOperatorTestHarness<double, int, string>(
            new CoStreamMap<double, int, string>(new MyCoMap()));

        testHarness.Open();

        testHarness.ProcessElement1(1.1d, 1);
        testHarness.ProcessElement1(1.2d, 2);
        testHarness.ProcessElement1(1.3d, 3);
        testHarness.ProcessWatermark1(new Watermark(3));
        testHarness.ProcessElement1(1.4d, 4);
        testHarness.ProcessElement1(1.5d, 5);

        testHarness.ProcessElement2(1, 1);
        testHarness.ProcessElement2(2, 2);
        testHarness.ProcessWatermark2(new Watermark(2));
        testHarness.ProcessElement2(3, 3);
        testHarness.ProcessElement2(4, 4);
        testHarness.ProcessElement2(5, 5);

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("1.1", 1),
                new StreamRecord<string>("1.2", 2),
                new StreamRecord<string>("1.3", 3),
                new StreamRecord<string>("1.4", 4),
                new StreamRecord<string>("1.5", 5),
                new StreamRecord<string>("1", 1),
                new StreamRecord<string>("2", 2),
                new Watermark(2),
                new StreamRecord<string>("3", 3),
                new StreamRecord<string>("4", 4),
                new StreamRecord<string>("5", 5),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestOpenClose()
    {
        var function = new TestOpenCloseCoMapFunction();
        using var testHarness = new TwoInputStreamOperatorTestHarness<double, int, string>(
            new CoStreamMap<double, int, string>(function));

        testHarness.Open();

        testHarness.ProcessElement1(74d, 0);
        testHarness.ProcessElement2(42, 0);

        testHarness.Close();

        Assert.True(function.LifeCycle.CloseCalled, "RichFunction methods where not called.");
        Assert.NotEmpty(testHarness.Output);
    }

    private sealed class TestOpenCloseCoMapFunction
        : AbstractRichFunction, ICoMapFunction<double, int, string>
    {
        public LifeCycleChecker LifeCycle { get; } = new();

        public override void Open(IOpenContext openContext)
        {
            base.Open(openContext);
            LifeCycle.Open();
        }

        public override void Close()
        {
            base.Close();
            LifeCycle.Close();
        }

        public string Map1(double value)
        {
            LifeCycle.Use();
            return "1";
        }

        public string Map2(int value)
        {
            LifeCycle.Use();
            return "2";
        }
    }
}
