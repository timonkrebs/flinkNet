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
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

/// <summary>Tests for the <see cref="CoBroadcastWithKeyedOperator{TKey, TIn1, TIn2, TOut}"/>.</summary>
public class CoBroadcastWithKeyedOperatorTest
{
    private static readonly MapStateDescriptor<string, int> StateDescriptor =
        new("broadcast-state", BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo);

    [Fact]
    public void TestKeyQuerying()
    {
        var @operator = new CoBroadcastWithKeyedOperator<int, Tuple2<int, string>, string, string>(
            new KeyQueryingProcessFunction(), []);

        using var testHarness =
            new KeyedTwoInputStreamOperatorTestHarness<int, Tuple2<int, string>, string, string>(
                @operator, input => input.F0, null, BasicTypeInfo.IntTypeInfo);

        testHarness.Setup();
        testHarness.Open();

        testHarness.ProcessElement1(new Tuple2<int, string>(5, "5"), 12L);
        testHarness.ProcessElement1(new Tuple2<int, string>(42, "42"), 13L);

        TestHarnessUtil.AssertOutputEquals(
            [new StreamRecord<string>("5", 12L), new StreamRecord<string>("42", 13L)], testHarness.Output);
    }

    private sealed class KeyQueryingProcessFunction
        : KeyedBroadcastProcessFunction<int, Tuple2<int, string>, string, string>
    {
        public override void ProcessElement(
            Tuple2<int, string> value, ReadOnlyContext ctx, ICollector<string> output)
        {
            Assert.Equal(value.F0, ctx.CurrentKey);

            // we check that we receive this output, to ensure that the assert was actually checked
            output.Collect(value.F1!);
        }

        public override void ProcessBroadcastElement(string value, Context ctx, ICollector<string> output)
        {
        }
    }

    /// <summary>Test the iteration over the keyed state on the broadcast side.</summary>
    [Fact]
    public void TestAccessToKeyedStateIt()
    {
        var expectedState = new Dictionary<string, List<string>>
        {
            ["test1"] = ["test1", "test1"],
            ["test2"] = ["test2", "test2", "test2", "test2"],
            ["test3"] = ["test3", "test3", "test3"],
        };
        var function = new StatefulFunctionWithKeyedStateAccessedOnBroadcast();

        using var testHarness = GetInitializedTestHarness(function);

        // send elements to the keyed state
        testHarness.ProcessElement1(new StreamRecord<string>("test1", 12L));
        testHarness.ProcessElement1(new StreamRecord<string>("test1", 12L));

        testHarness.ProcessElement1(new StreamRecord<string>("test2", 13L));
        testHarness.ProcessElement1(new StreamRecord<string>("test2", 13L));
        testHarness.ProcessElement1(new StreamRecord<string>("test2", 13L));

        testHarness.ProcessElement1(new StreamRecord<string>("test3", 14L));
        testHarness.ProcessElement1(new StreamRecord<string>("test3", 14L));
        testHarness.ProcessElement1(new StreamRecord<string>("test3", 14L));

        testHarness.ProcessElement1(new StreamRecord<string>("test2", 13L));

        // this is the element on the broadcast side that will trigger the verification
        testHarness.ProcessElement2(new StreamRecord<int>(1, 13L));

        Assert.Equal(expectedState, function.KeyedStates);
    }

    /// <summary>Simple <see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/> that adds all
    /// incoming elements in the non-broadcast side to a listState and at the broadcast side it reads the
    /// stored data.</summary>
    private sealed class StatefulFunctionWithKeyedStateAccessedOnBroadcast
        : KeyedBroadcastProcessFunction<string, string, int, string>
    {
        private readonly ListStateDescriptor<string> _listStateDesc =
            new("listStateTest", BasicTypeInfo.StringTypeInfo);

        public Dictionary<string, List<string>> KeyedStates { get; } = [];

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            ctx.ApplyToKeyedState(_listStateDesc, (key, state) => KeyedStates.Add(key, [.. state.Get()!]));

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output) =>
            RuntimeContext.GetListState(_listStateDesc).Add(value);
    }

    [Fact]
    public void TestFunctionWithTimer()
    {
        const string expectedKey = "6";

        using var testHarness = GetInitializedTestHarness(new FunctionWithTimerOnKeyed(41L, expectedKey));
        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));

        testHarness.ProcessWatermark1(new Watermark(40L));
        testHarness.ProcessWatermark2(new Watermark(40L));
        testHarness.ProcessElement1(new StreamRecord<string>(expectedKey, 13L));
        testHarness.ProcessElement1(new StreamRecord<string>(expectedKey, 15L));

        testHarness.ProcessWatermark1(new Watermark(50L));
        testHarness.ProcessWatermark2(new Watermark(50L));

        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(10L),
                new StreamRecord<string>("BR:5 WM:10 TS:12", 12L),
                new Watermark(40L),
                new StreamRecord<string>("NON-BR:6 WM:40 TS:13", 13L),
                new StreamRecord<string>("NON-BR:6 WM:40 TS:15", 15L),
                new StreamRecord<string>("TIMER:41", 41L),
                new Watermark(50L),
            ],
            testHarness.Output);
    }

    /// <summary><see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/> that registers a timer
    /// and emits for every element the watermark and the timestamp of the element.</summary>
    private sealed class FunctionWithTimerOnKeyed(long timerTs, string expectedKey)
        : KeyedBroadcastProcessFunction<string, string, int, string>
    {
        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            output.Collect("BR:" + value + " WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            ctx.TimerService.RegisterEventTimeTimer(timerTs);
            output.Collect("NON-BR:" + value + " WM:" + ctx.CurrentWatermark() + " TS:" + ctx.Timestamp);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(expectedKey, ctx.CurrentKey);
            Assert.Equal(TimeDomain.EventTime, ctx.TimeDomain);
            Assert.Equal(timestamp, ctx.Timestamp);
            output.Collect("TIMER:" + timestamp);
        }
    }

    [Fact]
    public void TestSideOutput()
    {
        using var testHarness = GetInitializedTestHarness(new FunctionWithSideOutput());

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

    /// <summary><see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/> that emits elements on
    /// side outputs.</summary>
    private sealed class FunctionWithSideOutput : KeyedBroadcastProcessFunction<string, string, int, string>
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
    public void TestFunctionWithBroadcastState()
    {
        var expectedBroadcastState = new Dictionary<string, int>
        {
            ["5.key"] = 5,
            ["34.key"] = 34,
            ["53.key"] = 53,
            ["12.key"] = 12,
            ["98.key"] = 98,
        };

        const string expectedKey = "trigger";

        using var testHarness = GetInitializedTestHarness(new FunctionWithBroadcastState(
            "key", new Dictionary<string, int>(expectedBroadcastState), 41L, expectedKey));

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 10L));
        testHarness.ProcessElement2(new StreamRecord<int>(34, 12L));
        testHarness.ProcessElement2(new StreamRecord<int>(53, 15L));
        testHarness.ProcessElement2(new StreamRecord<int>(12, 16L));
        testHarness.ProcessElement2(new StreamRecord<int>(98, 19L));

        testHarness.ProcessElement1(new StreamRecord<string>(expectedKey, 13L));

        testHarness.ProcessElement2(new StreamRecord<int>(51, 21L));

        testHarness.ProcessWatermark1(new Watermark(50L));
        testHarness.ProcessWatermark2(new Watermark(50L));

        expectedBroadcastState.Add("51.key", 51);
        TestHarnessUtil.AssertOutputEquals(
            [
                new Watermark(10L),
                new StreamRecord<string>("TS:41 " + MapToString(expectedBroadcastState), 41L),
                new Watermark(50L),
            ],
            testHarness.Output);
    }

    private sealed class FunctionWithBroadcastState(
        string keyPostfix, Dictionary<string, int> expectedBroadcastState, long timerTs, string expectedKey)
        : KeyedBroadcastProcessFunction<string, string, int, string>
    {
        // put an element in the broadcast state
        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            ctx.GetBroadcastState(StateDescriptor).Put(value + "." + keyPostfix, value);

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            Assert.Equal(
                expectedBroadcastState,
                new Dictionary<string, int>(ctx.GetBroadcastState(StateDescriptor).ImmutableEntries()));

            ctx.TimerService.RegisterEventTimeTimer(timerTs);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(expectedKey, ctx.CurrentKey);

            string mapToStr = MapToString(ctx.GetBroadcastState(StateDescriptor).ImmutableEntries());
            output.Collect("TS:" + timestamp + " " + mapToStr);
        }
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
                    new TestFunctionWithOutput(keysToRegister), 10, oldParallelism, subtask);
                testHarness.ProcessElement2(new StreamRecord<int>(3));
                return testHarness.Snapshot(0L, 0L);
            }),
        ]);

        for (int subtask = 0; subtask < newParallelism; subtask++)
        {
            OperatorSubtaskState initState = AbstractStreamOperatorTestHarness.RepartitionOperatorState(
                mergedSnapshot, 10, oldParallelism, newParallelism, subtask);
            using var testHarness = GetInitializedTestHarness(
                new TestFunctionWithOutput(keysToRegister), 10, newParallelism, subtask, initState);

            // Since there is a keyed operator, we should follow the key partition rules.
            testHarness.ProcessElement1(
                new StreamRecord<string>(FindValidTriggerKey(10, newParallelism, subtask)));

            Assert.Equal(
                new[] { "test1=3", "test2=3", "test3=3" },
                testHarness.ExtractOutputValues().Order(StringComparer.Ordinal));
        }
    }

    /// <summary>Find a valid key for a subtask of a keyed stream, following the key partition
    /// rules.</summary>
    /// <returns>a valid key for the subtask.</returns>
    private static string FindValidTriggerKey(int maxParallelism, int parallelism, int subtask) =>
        Enumerable.Range(0, int.MaxValue)
            .Select(element => element.ToString())
            .First(key => subtask
                == KeyGroupRangeAssignment.AssignKeyToParallelOperator(key, maxParallelism, parallelism));

    private sealed class TestFunctionWithOutput(IEnumerable<string> keysToRegister)
        : KeyedBroadcastProcessFunction<string, string, int, string>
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
        var function = new KeyedStateOnBroadcastSide();
        using var testHarness = GetInitializedTestHarness(function);

        testHarness.ProcessWatermark1(new Watermark(10L));
        testHarness.ProcessWatermark2(new Watermark(10L));
        testHarness.ProcessElement2(new StreamRecord<int>(5, 12L));

        Assert.True(function.Checked);
    }

    private sealed class KeyedStateOnBroadcastSide
        : KeyedBroadcastProcessFunction<string, string, int, string>
    {
        private readonly ValueStateDescriptor<string> _valueState = new("any", BasicTypeInfo.StringTypeInfo);

        public bool Checked { get; private set; }

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output)
        {
            Assert.Equal(
                "No key set. This method should not be called outside of a keyed context.",
                Assert.Throws<InvalidOperationException>(
                    () => RuntimeContext.GetState(_valueState).Value()).Message);
            Checked = true;
        }

        public override void ProcessElement(string value, ReadOnlyContext ctx, ICollector<string> output)
        {
            // do nothing
        }
    }

    private static KeyedTwoInputStreamOperatorTestHarness<string, string, int, string>
        GetInitializedTestHarness(
            KeyedBroadcastProcessFunction<string, string, int, string> function,
            int maxParallelism = 1,
            int numTasks = 1,
            int taskIdx = 0,
            OperatorSubtaskState? initState = null)
    {
        var testHarness = new KeyedTwoInputStreamOperatorTestHarness<string, string, int, string>(
            new CoBroadcastWithKeyedOperator<string, string, int, string>(function, [StateDescriptor]),
            value => value,
            null,
            BasicTypeInfo.StringTypeInfo,
            maxParallelism,
            numTasks,
            taskIdx);

        testHarness.Setup();
        testHarness.InitializeState(initState);
        testHarness.Open();

        return testHarness;
    }

    private static string MapToString(IEnumerable<KeyValuePair<string, int>> entries) =>
        string.Concat(entries
            .OrderBy(entry => entry.Key, StringComparer.Ordinal)
            .Select(entry => $" {entry.Key}={entry.Value}"));
}
