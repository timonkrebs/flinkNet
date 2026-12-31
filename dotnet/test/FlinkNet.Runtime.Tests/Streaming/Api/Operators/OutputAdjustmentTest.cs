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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for <see cref="OutputAdjustment"/>.</summary>
public class OutputAdjustmentTest
{
    private readonly RecordingOutput<int> _output = new();

    [Fact]
    public void TestNoAdjustment() =>
        Assert.Same(_output, OutputAdjustment.NoAdjustment<int>().Apply(_output));

    [Fact]
    public void TestDelayedWatermarks()
    {
        IOutput<StreamRecord<int>> delayed = OutputAdjustment.DelayedWatermarkOutput<int>(5).Apply(_output);

        delayed.Collect(new StreamRecord<int>(1, 10));
        delayed.EmitWatermark(new Watermark(10));

        Assert.Equal([new StreamRecord<int>(1, 10), new Watermark(5)], _output.Elements);
        _output.AssertForwardsOtherElements(delayed, delayed.Close);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void TestDelayMustBePositive(long delay) =>
        Assert.Throws<ArgumentException>(() => OutputAdjustment.DelayedWatermarkOutput<int>(delay));

    [Fact]
    public void TestOperatorUsesTheAdjustedOutput()
    {
        using var testHarness = new OneInputStreamOperatorTestHarness<int, int>(new DelayingOperator());
        testHarness.Open();

        testHarness.ProcessElement(1, 10);
        testHarness.ProcessWatermark(10);

        Assert.Equal([new StreamRecord<int>(1, 10), new Watermark(7)], testHarness.Output);
    }

    private sealed class DelayingOperator()
        : AbstractStreamOperator<int>(null, OutputAdjustment.DelayedWatermarkOutput<int>(3)),
            IOneInputStreamOperator<int, int>
    {
        public void ProcessElement(StreamRecord<int> element) => Output.Collect(element);
    }
}
