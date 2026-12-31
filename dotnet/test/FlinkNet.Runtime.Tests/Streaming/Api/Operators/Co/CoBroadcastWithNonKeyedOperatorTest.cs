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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>Tests for the <see cref="CoBroadcastWithNonKeyedOperator{TIn1, TIn2, TOut}"/>.</summary>
public class CoBroadcastWithNonKeyedOperatorTest
{
    private static readonly MapStateDescriptor<string, int> StateDescriptor =
        new("broadcast-state", BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo);

    private static readonly MapStateDescriptor<int, string> StateDescriptorA =
        new("broadcast-state-A", BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);

    [Fact]
    public void TestMultiStateSupport()
    {
        using var testHarness =
            GetInitializedTestHarness(new FunctionWithMultipleStates(), [StateDescriptor, StateDescriptorA]);

        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));
        testHarness.ProcessElement2(new StreamRecord<int>(6, 13L));

        testHarness.ProcessElement1(new StreamRecord<string>("9", 15L));

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<string>("9:5->value.5", 15L),
                new StreamRecord<string>("9:6->value.6", 15L),
                new StreamRecord<string>("9:key.5->5", 15L),
                new StreamRecord<string>("9:key.6->6", 15L),
            ],
            testHarness.GetRecordOutput().OrderBy(record => record.Value, StringComparer.Ordinal));
    }

    /// <summary><see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/> that puts elements on multiple
    /// broadcast states.</summary>
    private sealed class FunctionWithMultipleStates : BroadcastProcessFunction<string, int, string>
    {
        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output)
        {
            ctx.GetBroadcastState(StateDescriptor).Put("key." + value, value);
            ctx.GetBroadcastState(StateDescriptorA).Put(value, "value." + value);
        }

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            foreach (KeyValuePair<string, int> entry in
                ctx.GetBroadcastState(StateDescriptor).ImmutableEntries())
            {
                output.Collect(value + ":" + entry.Key + "->" + entry.Value);
            }

            foreach (KeyValuePair<int, string> entry in
                ctx.GetBroadcastState(StateDescriptorA).ImmutableEntries())
            {
                output.Collect(value + ":" + entry.Key + "->" + entry.Value);
            }
        }
    }

    [Fact]
    public void TestBroadcastState()
    {
        HashSet<string> keysToRegister = ["test1", "test2", "test3"];

        using var testHarness =
            GetInitializedTestHarness(new TestFunction(keysToRegister), [StateDescriptor]);

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));

        testHarness.ProcessWatermark1(new Watermark(40L));
        testHarness.ProcessWatermark2(new Watermark(40L));
        testHarness.ProcessElement1(new StreamRecord<string>("6", 13L));
        testHarness.ProcessElement1(new StreamRecord<string>("6", 15L));

        testHarness.ProcessWatermark1(new Watermark(50L));
        testHarness.ProcessWatermark2(new Watermark(50L));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(10L),
                new StreamRecord<string>("5WM:10 TS:12", 12L),
                new Watermark(40L),
                new StreamRecord<string>("6WM:40 TS:13", 13L),
                new StreamRecord<string>("6WM:40 TS:15", 15L),
                new Watermark(50L),
            ],
            testHarness.Output);
    }

    private sealed class TestFunction(HashSet<string> keysToRegister)
        : BroadcastProcessFunction<string, int, string>
    {
        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output)
        {
            // put an element in the broadcast state
            foreach (string key in keysToRegister)
            {
                ctx.GetBroadcastState(StateDescriptor).Put(key, value);
            }

            output.Collect(value + "WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);
        }

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            Assert.Equal(
                keysToRegister,
                ctx.GetBroadcastState(StateDescriptor)
                    .ImmutableEntries()
                    .Select(entry => entry.Key)
                    .ToHashSet());

            output.Collect(value + "WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);
        }
    }

    [Fact]
    public void TestSideOutput()
    {
        using var testHarness = GetInitializedTestHarness(new FunctionWithSideOutput(), [StateDescriptor]);

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));

        testHarness.ProcessWatermark1(new Watermark(40L));
        testHarness.ProcessWatermark2(new Watermark(40L));
        testHarness.ProcessElement1(new StreamRecord<string>("6", 13L));
        testHarness.ProcessElement1(new StreamRecord<string>("6", 15L));

        testHarness.ProcessWatermark1(new Watermark(50L));
        testHarness.ProcessWatermark2(new Watermark(50L));

        Assert.Equal(
            [new StreamRecord<string>("BR:5 WM:10 TS:12", 12L)],
            testHarness.GetSideOutput(FunctionWithSideOutput.BroadcastTag));
        Assert.Equal(
            [
                new StreamRecord<string>("NON-BR:6 WM:40 TS:13", 13L),
                new StreamRecord<string>("NON-BR:6 WM:40 TS:15", 15L),
            ],
            testHarness.GetSideOutput(FunctionWithSideOutput.NonBroadcastTag));
    }

    /// <summary><see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/> that emits elements on side
    /// outputs.</summary>
    private sealed class FunctionWithSideOutput : BroadcastProcessFunction<string, int, string>
    {
        public static readonly OutputTag<string> BroadcastTag = new("br-out");

        public static readonly OutputTag<string> NonBroadcastTag = new("non-br-out");

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            ctx.Output(
                BroadcastTag, "BR:" + value + " WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output) =>
            ctx.Output(
                NonBroadcastTag,
                "NON-BR:" + value + " WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);
    }

    [Fact]
    public void TestScaleUp() => TestRescaling(2, 3);

    [Fact]
    public void TestScaleDown() => TestRescaling(3, 2);

    private static void TestRescaling(int oldParallelism, int newParallelism)
    {
        string[] keysToRegister = ["test1", "test2", "test3"];

        // make sure all operators have the same state
        OperatorSubtaskState mergedSnapshot = AbstractStreamOperatorTestHarness.RepackageState(
        [
            .. Enumerable.Range(0, oldParallelism).Select(subtask =>
            {
                using var testHarness = GetInitializedTestHarness(
                    new TestFunctionWithOutput(keysToRegister),
                    [StateDescriptor],
                    10,
                    oldParallelism,
                    subtask);
                testHarness.ProcessElement2(new StreamRecord<int>(3));
                return testHarness.Snapshot(0L, 0L);
            }),
        ]);

        for (int subtask = 0; subtask < newParallelism; subtask++)
        {
            OperatorSubtaskState initState = AbstractStreamOperatorTestHarness.RepartitionOperatorState(
                mergedSnapshot, 10, oldParallelism, newParallelism, subtask);
            using var testHarness = GetInitializedTestHarness(
                new TestFunctionWithOutput(keysToRegister),
                [StateDescriptor],
                10,
                newParallelism,
                subtask,
                initState);

            testHarness.ProcessElement1(new StreamRecord<string>("trigger"));

            Assert.Equal(
                new[] { "test1=3", "test2=3", "test3=3" },
                testHarness.ExtractOutputValues().Order(StringComparer.Ordinal));
        }
    }

    private sealed class TestFunctionWithOutput(IEnumerable<string> keysToRegister)
        : BroadcastProcessFunction<string, int, string>
    {
        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output)
        {
            // put an element in the broadcast state
            foreach (string key in keysToRegister)
            {
                ctx.GetBroadcastState(StateDescriptor).Put(key, value);
            }
        }

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            foreach ((string key, int entryValue) in
                ctx.GetBroadcastState(StateDescriptor).ImmutableEntries())
            {
                output.Collect(key + "=" + entryValue);
            }
        }
    }

    [Fact]
    public void TestNoKeyedStateOnBroadcastSide()
    {
        var function = new KeyedStateFunction();
        using var testHarness = GetInitializedTestHarness(function, []);

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));

        Assert.True(function.Checked);
    }

    [Fact]
    public void TestNoKeyedStateOnNonBroadcastSide()
    {
        var function = new KeyedStateFunction();
        using var testHarness = GetInitializedTestHarness(function, []);

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement1(new StreamRecord<string>("5", 12L));

        Assert.True(function.Checked);
    }

    /// <summary>Not in Java: state that the operator doesn't know can't be used.</summary>
    [Fact]
    public void TestUnknownBroadcastState()
    {
        using var testHarness =
            GetInitializedTestHarness(new FunctionWithMultipleStates(), [StateDescriptor]);

        var exception = Assert.Throws<ArgumentException>(
            () => testHarness.ProcessElement2(new StreamRecord<int>(5, 12L)));

        Assert.StartsWith("The requested state does not exist. Check for typos", exception.Message);
    }

    private sealed class KeyedStateFunction : BroadcastProcessFunction<string, int, string>
    {
        private readonly ValueStateDescriptor<string> _valueState = new("any", BasicTypeInfo.StringTypeInfo);

        public bool Checked { get; private set; }

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            CheckKeyedState();

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output) =>
            CheckKeyedState();

        private void CheckKeyedState()
        {
            Assert.Equal(
                $"Keyed state '{_valueState.Name}' with type {_valueState.Type} can only be used on a 'keyed "
                    + "stream', i.e., after a 'KeyBy()' operation.",
                Assert.Throws<NotSupportedException>(
                    () => RuntimeContext.GetState(_valueState).Value()).Message);
            Checked = true;
        }
    }

    private static TwoInputStreamOperatorTestHarness<string, int, string> GetInitializedTestHarness(
        BroadcastProcessFunction<string, int, string> function,
        IReadOnlyList<IMapStateDescriptor> descriptors,
        int maxParallelism = 1,
        int numTasks = 1,
        int taskIdx = 0,
        OperatorSubtaskState? initState = null)
    {
        var testHarness = new TwoInputStreamOperatorTestHarness<string, int, string>(
            new CoBroadcastWithNonKeyedOperator<string, int, string>(function, descriptors),
            maxParallelism,
            numTasks,
            taskIdx);
        testHarness.Setup();
        testHarness.InitializeState(initState);
        testHarness.Open();

        return testHarness;
    }
}
