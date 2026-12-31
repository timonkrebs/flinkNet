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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Tests for <see cref="ProcessFunctionTestHarnesses"/>. Java's two tests with asynchronous state
/// follow with this kind of state.</summary>
public class ProcessFunctionTestHarnessesTest
{
    [Fact]
    public void TestHarnessForProcessFunction()
    {
        using var harness = ProcessFunctionTestHarnesses.ForProcessFunction(new PassThrough());

        harness.ProcessElement(1, 10);

        Assert.Equal(new[] { 1 }, harness.ExtractOutputValues());
    }

    private sealed class PassThrough : ProcessFunction<int, int>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<int> output) =>
            output.Collect(value);
    }

    [Fact]
    public void TestHarnessForKeyedProcessFunction()
    {
        using var harness = ProcessFunctionTestHarnesses.ForKeyedProcessFunction(
            new KeyedPassThrough(), x => x, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement(1, 10);

        Assert.Equal(new[] { 1 }, harness.ExtractOutputValues());
    }

    private sealed class KeyedPassThrough : KeyedProcessFunction<int, int, int>
    {
        public override void ProcessElement(int value, Context ctx, ICollector<int> output) =>
            output.Collect(value);
    }

    [Fact]
    public void TestHarnessForCoProcessFunction()
    {
        using var harness = ProcessFunctionTestHarnesses.ForCoProcessFunction(new CoPassThrough());

        harness.ProcessElement2("0", 1);
        harness.ProcessElement1(1, 10);

        Assert.Equal(new[] { 0, 1 }, harness.ExtractOutputValues());
    }

    private sealed class CoPassThrough : CoProcessFunction<int, string, int>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<int> output) =>
            output.Collect(value);

        public override void ProcessElement2(string value, Context ctx, ICollector<int> output) =>
            output.Collect(int.Parse(value, CultureInfo.InvariantCulture));
    }

    [Fact]
    public void TestHarnessForKeyedCoProcessFunction()
    {
        using var harness = ProcessFunctionTestHarnesses.ForKeyedCoProcessFunction(
            new KeyedCoPassThrough(), x => x, x => x, TypeInformation.Of<int>());

        harness.ProcessElement1(0, 1);
        harness.ProcessElement2(1, 10);

        Assert.Equal(new[] { 0, 1 }, harness.ExtractOutputValues());
    }

    private sealed class KeyedCoPassThrough : KeyedCoProcessFunction<int, int, int, int>
    {
        public override void ProcessElement1(int value, Context ctx, ICollector<int> output) =>
            output.Collect(value);

        public override void ProcessElement2(int value, Context ctx, ICollector<int> output) =>
            output.Collect(value);
    }

    [Fact]
    public void TestHarnessForBroadcastProcessFunction()
    {
        using var harness =
            ProcessFunctionTestHarnesses.ForBroadcastProcessFunction(new BroadcastPassThrough());

        harness.ProcessBroadcastElement("0", 1);
        harness.ProcessElement(1, 10);

        Assert.Equal(new[] { 0, 1 }, harness.ExtractOutputValues());
    }

    private sealed class BroadcastPassThrough : BroadcastProcessFunction<int, string, int>
    {
        public override void ProcessElement(int value, ReadOnlyContext ctx, ICollector<int> output) =>
            output.Collect(value);

        public override void ProcessBroadcastElement(string value, Context ctx, ICollector<int> output) =>
            output.Collect(int.Parse(value, CultureInfo.InvariantCulture));
    }

    [Fact]
    public void TestHarnessForKeyedBroadcastProcessFunction()
    {
        var stateDescriptor = new MapStateDescriptor<int, string>(
            "keys", BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        using var harness = ProcessFunctionTestHarnesses.ForKeyedBroadcastProcessFunction(
            new KeyedBroadcastPassThrough(), x => x, TypeInformation.Of<int>(), stateDescriptor);

        harness.ProcessBroadcastElement("0", 1);
        harness.ProcessElement(1, 10);

        Assert.Equal(new[] { 0, 1 }, harness.ExtractOutputValues());
    }

    private sealed class KeyedBroadcastPassThrough : KeyedBroadcastProcessFunction<int, int, string, int>
    {
        public override void ProcessElement(int value, ReadOnlyContext ctx, ICollector<int> output) =>
            output.Collect(value);

        public override void ProcessBroadcastElement(string value, Context ctx, ICollector<int> output) =>
            output.Collect(int.Parse(value, CultureInfo.InvariantCulture));
    }
}
