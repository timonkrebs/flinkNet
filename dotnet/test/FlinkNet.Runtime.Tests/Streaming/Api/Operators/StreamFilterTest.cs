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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>
/// Tests for <see cref="StreamFilter{T}"/>. These test that:
///
/// <list type="bullet">
/// <item>RichFunction methods are called correctly</item>
/// <item>Timestamps of processed elements match the input timestamp</item>
/// <item>Watermarks are correctly forwarded</item>
/// </list>
/// </summary>
public class StreamFilterTest
{
    [Fact]
    public void TestFilter()
    {
        var @operator = new StreamFilter<int>(new MyFilter());
        using var testHarness = new OneInputStreamOperatorTestHarness<int, int>(@operator);

        const long initialTime = 0L;

        testHarness.Open();

        testHarness.ProcessElement(new StreamRecord<int>(1, initialTime + 1));
        testHarness.ProcessElement(new StreamRecord<int>(2, initialTime + 2));
        testHarness.ProcessWatermark(new Watermark(initialTime + 2));
        testHarness.ProcessElement(new StreamRecord<int>(3, initialTime + 3));
        testHarness.ProcessElement(new StreamRecord<int>(4, initialTime + 4));
        testHarness.ProcessElement(new StreamRecord<int>(5, initialTime + 5));
        testHarness.ProcessElement(new StreamRecord<int>(6, initialTime + 6));
        testHarness.ProcessElement(new StreamRecord<int>(7, initialTime + 7));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<int>(2, initialTime + 2),
                new Watermark(initialTime + 2),
                new StreamRecord<int>(4, initialTime + 4),
                new StreamRecord<int>(6, initialTime + 6),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestOpenClose()
    {
        var function = new TestOpenCloseFilterFunction();
        var @operator = new StreamFilter<string>(function);

        using var testHarness = new OneInputStreamOperatorTestHarness<string, string>(@operator);

        const long initialTime = 0L;

        testHarness.Open();

        testHarness.ProcessElement(new StreamRecord<string>("fooHello", initialTime));
        testHarness.ProcessElement(new StreamRecord<string>("bar", initialTime));

        testHarness.Close();

        Assert.True(function.LifeCycle.CloseCalled, "RichFunction methods where not called.");
        Assert.NotEmpty(testHarness.Output);
    }

    private sealed class MyFilter : IFilterFunction<int>
    {
        public bool Filter(int value) => value % 2 == 0;
    }

    private sealed class TestOpenCloseFilterFunction : RichFilterFunction<string>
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

        public override bool Filter(string value)
        {
            LifeCycle.Use();
            return value.StartsWith("foo", StringComparison.Ordinal);
        }
    }
}
