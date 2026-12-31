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
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>
/// Tests for <see cref="CoStreamFlatMap{TIn1, TIn2, TOut}"/>. These test that:
///
/// <list type="bullet">
/// <item>RichFunction methods are called correctly</item>
/// <item>Timestamps of processed elements match the input timestamp</item>
/// <item>Watermarks are correctly forwarded</item>
/// </list>
/// </summary>
public class CoStreamFlatMapTest
{
    private sealed class MyCoFlatMap : ICoFlatMapFunction<string, int, string>
    {
        public void FlatMap1(string value, ICollector<string> output)
        {
            foreach (char character in value)
            {
                output.Collect(character.ToString());
            }
        }

        public void FlatMap2(int value, ICollector<string> output) =>
            output.Collect(value.ToString(CultureInfo.InvariantCulture));
    }

    [Fact]
    public void TestCoFlatMap()
    {
        using var testHarness = new TwoInputStreamOperatorTestHarness<string, int, string>(
            new CoStreamFlatMap<string, int, string>(new MyCoFlatMap()));

        testHarness.Open();

        testHarness.ProcessElement1("abc", 1);
        testHarness.ProcessElement1("def", 2);
        testHarness.ProcessWatermark1(new Watermark(2));
        testHarness.ProcessElement1("ghi", 3);

        testHarness.ProcessElement2(1, 1);
        testHarness.ProcessElement2(2, 2);
        testHarness.ProcessWatermark2(new Watermark(3));
        testHarness.ProcessElement2(3, 3);
        testHarness.ProcessElement2(4, 4);
        testHarness.ProcessElement2(5, 5);

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("a", 1),
                new StreamRecord<string>("b", 1),
                new StreamRecord<string>("c", 1),
                new StreamRecord<string>("d", 2),
                new StreamRecord<string>("e", 2),
                new StreamRecord<string>("f", 2),
                new StreamRecord<string>("g", 3),
                new StreamRecord<string>("h", 3),
                new StreamRecord<string>("i", 3),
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
        var function = new TestOpenCloseCoFlatMapFunction();
        using var testHarness = new TwoInputStreamOperatorTestHarness<string, int, string>(
            new CoStreamFlatMap<string, int, string>(function));

        testHarness.Open();

        testHarness.ProcessElement1("Hello", 0);
        testHarness.ProcessElement2(42, 0);

        testHarness.Close();

        Assert.True(function.LifeCycle.CloseCalled, "RichFunction methods where not called.");
        Assert.NotEmpty(testHarness.Output);
    }

    private sealed class TestOpenCloseCoFlatMapFunction
        : AbstractRichFunction, ICoFlatMapFunction<string, int, string>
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

        public void FlatMap1(string value, ICollector<string> output)
        {
            LifeCycle.Use();
            output.Collect(value);
        }

        public void FlatMap2(int value, ICollector<string> output)
        {
            LifeCycle.Use();
            output.Collect("2");
        }
    }
}
