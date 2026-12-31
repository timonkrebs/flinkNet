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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>
/// Tests for <see cref="StreamGroupedReduceOperator{T}"/>. These test that:
///
/// <list type="bullet">
/// <item>RichFunction methods are called correctly</item>
/// <item>Timestamps of processed elements match the input timestamp</item>
/// <item>Watermarks are correctly forwarded</item>
/// </list>
/// </summary>
public class StreamGroupedReduceOperatorTest
{
    [Fact]
    public void TestGroupedReduce()
    {
        var @operator = new StreamGroupedReduceOperator<int>(new MyReducer(), IntSerializer.Instance);

        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, int>(
            @operator, value => value, BasicTypeInfo.IntTypeInfo);

        const long initialTime = 0L;

        testHarness.Open();

        testHarness.ProcessElement(new StreamRecord<int>(1, initialTime + 1));
        testHarness.ProcessElement(new StreamRecord<int>(1, initialTime + 2));
        testHarness.ProcessWatermark(new Watermark(initialTime + 2));
        testHarness.ProcessElement(new StreamRecord<int>(2, initialTime + 3));
        testHarness.ProcessElement(new StreamRecord<int>(2, initialTime + 4));
        testHarness.ProcessElement(new StreamRecord<int>(3, initialTime + 5));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<int>(1, initialTime + 1),
                new StreamRecord<int>(2, initialTime + 2),
                new Watermark(initialTime + 2),
                new StreamRecord<int>(2, initialTime + 3),
                new StreamRecord<int>(4, initialTime + 4),
                new StreamRecord<int>(3, initialTime + 5),
            ],
            testHarness.Output);
    }

    [Fact]
    public void TestOpenClose()
    {
        var function = new TestOpenCloseReduceFunction();
        var @operator = new StreamGroupedReduceOperator<int>(function, IntSerializer.Instance);
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, int>(
            @operator, value => value, BasicTypeInfo.IntTypeInfo);

        const long initialTime = 0L;

        testHarness.Open();

        testHarness.ProcessElement(new StreamRecord<int>(1, initialTime));
        testHarness.ProcessElement(new StreamRecord<int>(2, initialTime));

        testHarness.Close();

        Assert.True(function.LifeCycle.CloseCalled, "RichFunction methods where not called.");
        Assert.NotEmpty(testHarness.Output);
    }

    /// <summary>Not in Java: a value that equals the default value of its type is a value, too.</summary>
    [Fact]
    public void TestReduceToDefaultValue()
    {
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, int>(
            new StreamGroupedReduceOperator<int>(new ResetIfOneDigit(), IntSerializer.Instance),
            value => value % 10,
            BasicTypeInfo.IntTypeInfo);
        testHarness.Open();

        testHarness.ProcessElement(13, 0);
        testHarness.ProcessElement(3, 0);
        testHarness.ProcessElement(23, 0);
        testHarness.ProcessElement(0, 0);
        testHarness.ProcessElement(20, 0);

        Assert.Equal(new[] { 13, 0, 23, 0, 20 }, testHarness.ExtractOutputValues());
    }

    /// <summary>The sum, but 0 if the second value has only one digit.</summary>
    private sealed class ResetIfOneDigit : IReduceFunction<int>
    {
        public int Reduce(int value1, int value2) => value2 < 10 ? 0 : value1 + value2;
    }

    private sealed class TestOpenCloseReduceFunction : RichReduceFunction<int>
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

        public override int Reduce(int value1, int value2)
        {
            LifeCycle.Use();
            return value1 + value2;
        }
    }

    private sealed class MyReducer : IReduceFunction<int>
    {
        public int Reduce(int value1, int value2) => value1 + value2;
    }
}
