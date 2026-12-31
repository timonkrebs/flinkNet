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
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for what a function gets from its operator. An element without a timestamp has
/// none in all operators, and neither have its results. A function can only use its context during the
/// call.</summary>
public class ProcessedElementTest
{
    private static readonly OutputTag<string> SideOutput = new("side");

    private static readonly StreamRecord<int> WithoutTimestamp = new(5);

    [Fact]
    public void TestProcessFunction()
    {
        var function = new Function();
        using var harness = ProcessFunctionTestHarnesses.ForProcessFunction(function);

        harness.ProcessElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement(6, 10);

        AssertResults(harness, function.Usage, "5@null", "6@10");
    }

    [Fact]
    public void TestKeyedProcessFunction()
    {
        var function = new KeyedFunction();
        using var harness = ProcessFunctionTestHarnesses.ForKeyedProcessFunction(
            function, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement(6, 10);

        AssertResults(harness, function.Usage, "5@null", "6@10");
    }

    [Fact]
    public void TestCoProcessFunction()
    {
        var function = new CoFunction();
        using var harness = ProcessFunctionTestHarnesses.ForCoProcessFunction(function);

        harness.ProcessElement1(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement2(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement1(6, 10);
        harness.ProcessElement2(7, 20);

        AssertResults(harness, function.Usage, "5@null", "5@null", "6@10", "7@20");
    }

    [Fact]
    public void TestKeyedCoProcessFunction()
    {
        var function = new KeyedCoFunction();
        using var harness = ProcessFunctionTestHarnesses.ForKeyedCoProcessFunction(
            function, value => value, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement1(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement2(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement1(6, 10);
        harness.ProcessElement2(7, 20);

        AssertResults(harness, function.Usage, "5@null", "5@null", "6@10", "7@20");
    }

    [Fact]
    public void TestBroadcastProcessFunction()
    {
        var function = new BroadcastFunction();
        using var harness = ProcessFunctionTestHarnesses.ForBroadcastProcessFunction(function);

        harness.ProcessElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessBroadcastElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement(6, 10);
        harness.ProcessBroadcastElement(7, 20);

        AssertResults(harness, function.Usage, "5@null", "5@null", "6@10", "7@20");
    }

    [Fact]
    public void TestKeyedBroadcastProcessFunction()
    {
        var function = new KeyedBroadcastFunction();
        using var harness = ProcessFunctionTestHarnesses.ForKeyedBroadcastProcessFunction(
            function, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessBroadcastElement(WithoutTimestamp);
        AssertContextIsInvalid(function.Usage);
        harness.ProcessElement(6, 10);
        harness.ProcessBroadcastElement(7, 20);

        AssertResults(harness, function.Usage, "5@null", "5@null", "6@10", "7@20");
    }

    [Fact]
    public void TestTimersOfKeyedProcessFunction()
    {
        var function = new KeyedFunction { RegistersTimers = true };
        using var harness = ProcessFunctionTestHarnesses.ForKeyedProcessFunction(
            function, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement(WithoutTimestamp);

        AssertTimers(harness, function.Usage, () => harness.ProcessWatermark(100));
    }

    [Fact]
    public void TestTimersOfKeyedCoProcessFunction()
    {
        var function = new KeyedCoFunction { RegistersTimers = true };
        using var harness = ProcessFunctionTestHarnesses.ForKeyedCoProcessFunction(
            function, value => value, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement2(WithoutTimestamp);

        AssertTimers(harness, function.Usage, () => harness.ProcessBothWatermarks(new(100)));
    }

    [Fact]
    public void TestTimersOfKeyedBroadcastProcessFunction()
    {
        var function = new KeyedBroadcastFunction { RegistersTimers = true };
        using var harness = ProcessFunctionTestHarnesses.ForKeyedBroadcastProcessFunction(
            function, value => value, BasicTypeInfo.IntTypeInfo);

        harness.ProcessElement(WithoutTimestamp);

        AssertTimers(
            harness,
            function.Usage,
            () =>
            {
                harness.ProcessWatermark(100);
                harness.ProcessBroadcastWatermark(100);
            });
    }

    /// <summary>A function must not keep the context for later.</summary>
    [Fact]
    public void TestContextIsOnlyValidDuringElement()
    {
        var function = new Function();
        using var harness = ProcessFunctionTestHarnesses.ForProcessFunction(function);
        harness.ProcessElement(5, 10);
        ProcessFunction<int, string>.Context context = function.LastContext!;

        Assert.Throws<InvalidOperationException>(() => context.Timestamp);
        Assert.Throws<InvalidOperationException>(() => context.Output(SideOutput, "late"));
        Assert.Throws<ArgumentNullException>(() => context.Output(null!, "late"));
    }

    /// <summary>The same is true of a timer.</summary>
    [Fact]
    public void TestTimerIsOnlyValidDuringTheCall()
    {
        var output = new RecordingOutput<string>();
        var timer = new FiringTimer<int>(output);
        timer.Set(
            new TimerHeapInternalTimer<int, VoidNamespace>(5, 7, VoidNamespace.Instance),
            TimeDomain.ProcessingTime);
        Assert.Equal(
            (5, 7, TimeDomain.ProcessingTime), (timer.Timestamp, timer.Key, timer.TimeDomain));

        timer.Clear();

        Assert.Throws<InvalidOperationException>(() => timer.Timestamp);
        Assert.Throws<InvalidOperationException>(() => timer.Key);
        Assert.Throws<InvalidOperationException>(() => timer.TimeDomain);
        Assert.Throws<InvalidOperationException>(() => timer.Output(SideOutput, "late"));
        Assert.Empty(output.Elements);
    }

    private static void AssertContextIsInvalid(ContextUsage usage) =>
        Assert.Throws<InvalidOperationException>(usage.UseContextAgain!);

    /// <summary>Checks the results, and that the operator opens and closes the function.</summary>
    private static void AssertResults(
        AbstractStreamOperatorTestHarness<string> harness, ContextUsage usage, params string[] expected)
    {
        StreamRecord<string>[] records = expected
            .Select(text => text.EndsWith("@null", StringComparison.Ordinal)
                ? new StreamRecord<string>(text)
                : new StreamRecord<string>(text, long.Parse(text[(text.IndexOf('@') + 1)..])))
            .ToArray();
        Assert.Equal(records, harness.GetRecordOutput());
        Assert.Equal(records, harness.GetSideOutput(SideOutput));

        Assert.Equal(new[] { "Open" }, usage.LifeCycle);
        harness.Close();
        Assert.Equal(new[] { "Open", "Close" }, usage.LifeCycle);
    }

    /// <summary>The side output of a timer has its timestamp, also for a timer in processing time. On the
    /// main output, only the results of timers in event time have one.</summary>
    private static void AssertTimers(
        AbstractStreamOperatorTestHarness<string> harness, ContextUsage usage, Action processWatermarks)
    {
        harness.Output.Clear();
        processWatermarks();

        List<StreamRecord<string>> results = [new("event time of key 5", 50)];
        Assert.Equal(results, harness.GetRecordOutput());
        Assert.Equal(results, harness.GetSideOutput(SideOutput)!.Skip(1));
        AssertContextIsInvalid(usage);

        harness.Output.Clear();
        harness.ProcessingTime = 100;

        Assert.Equal([new StreamRecord<string>("processing time of key 5")], harness.GetRecordOutput());
        results.Add(new StreamRecord<string>("processing time of key 5", 60));
        Assert.Equal(results, harness.GetSideOutput(SideOutput)!.Skip(1));
        AssertContextIsInvalid(usage);
    }

    /// <summary>What a function does with its context, and when it was opened and closed.</summary>
    private sealed class ContextUsage
    {
        public List<string> LifeCycle { get; } = [];

        /// <summary>Uses the last context after the call of the function.</summary>
        public Action? UseContextAgain { get; private set; }

        /// <summary>Emits an element with its timestamp on both outputs.</summary>
        public void Emit(
            int value,
            long? timestamp,
            Action<OutputTag<string>, string> sideOutput,
            ICollector<string> output) =>
            Emit($"{value}@{timestamp?.ToString() ?? "null"}", sideOutput, output);

        public void EmitTimer(
            TimeDomain timeDomain,
            int key,
            Action<OutputTag<string>, string> sideOutput,
            ICollector<string> output) =>
            Emit(
                $"{(timeDomain == TimeDomain.EventTime ? "event" : "processing")} time of key {key}",
                sideOutput,
                output);

        private void Emit(
            string text, Action<OutputTag<string>, string> sideOutput, ICollector<string> output)
        {
            output.Collect(text);
            sideOutput(SideOutput, text);
            UseContextAgain = () => sideOutput(SideOutput, "late");
        }
    }

    private sealed class Function : ProcessFunction<int, string>
    {
        public ContextUsage Usage { get; } = new();

        [field: NonSerialized]
        public Context? LastContext { get; private set; }

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            LastContext = ctx;
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
        }
    }

    private sealed class KeyedFunction : KeyedProcessFunction<int, int, string>
    {
        public ContextUsage Usage { get; } = new();

        public bool RegistersTimers { get; init; }

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement(int value, Context ctx, ICollector<string> output)
        {
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
            RegisterTimers(RegistersTimers, ctx.TimerService);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(timestamp, ctx.Timestamp);
            Usage.EmitTimer(ctx.TimeDomain, ctx.CurrentKey, ctx.Output, output);
        }
    }

    private sealed class CoFunction : CoProcessFunction<int, int, string>
    {
        public ContextUsage Usage { get; } = new();

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement1(int value, Context ctx, ICollector<string> output) =>
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);

        public override void ProcessElement2(int value, Context ctx, ICollector<string> output) =>
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
    }

    private sealed class KeyedCoFunction : KeyedCoProcessFunction<int, int, int, string>
    {
        public ContextUsage Usage { get; } = new();

        public bool RegistersTimers { get; init; }

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement1(int value, Context ctx, ICollector<string> output)
        {
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
            RegisterTimers(RegistersTimers, ctx.TimerService);
        }

        public override void ProcessElement2(int value, Context ctx, ICollector<string> output) =>
            ProcessElement1(value, ctx, output);

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(timestamp, ctx.Timestamp);
            Usage.EmitTimer(ctx.TimeDomain, ctx.CurrentKey, ctx.Output, output);
        }
    }

    private sealed class BroadcastFunction : BroadcastProcessFunction<int, int, string>
    {
        public ContextUsage Usage { get; } = new();

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement(int value, ReadOnlyContext ctx, ICollector<string> output) =>
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
    }

    private sealed class KeyedBroadcastFunction : KeyedBroadcastProcessFunction<int, int, int, string>
    {
        public ContextUsage Usage { get; } = new();

        public bool RegistersTimers { get; init; }

        public override void Open(IOpenContext openContext) => Usage.LifeCycle.Add("Open");

        public override void Close() => Usage.LifeCycle.Add("Close");

        public override void ProcessElement(int value, ReadOnlyContext ctx, ICollector<string> output)
        {
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);
            RegisterTimers(RegistersTimers, ctx.TimerService);
        }

        public override void ProcessBroadcastElement(int value, Context ctx, ICollector<string> output) =>
            Usage.Emit(value, ctx.Timestamp, ctx.Output, output);

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            Assert.Equal(timestamp, ctx.Timestamp);
            Usage.EmitTimer(ctx.TimeDomain, ctx.CurrentKey, ctx.Output, output);
        }
    }

    private static void RegisterTimers(bool isEnabled, ITimerService timerService)
    {
        if (isEnabled)
        {
            timerService.RegisterEventTimeTimer(50);
            timerService.RegisterProcessingTimeTimer(60);
        }
    }
}
