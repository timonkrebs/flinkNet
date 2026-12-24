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

using FlinkNet.Api.Common.EventTime;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for <see cref="IWatermarkStrategy{T}"/> and <see cref="WatermarkStrategy"/>. Java's tests
/// also run the closure cleaner, which has no counterpart in .NET.</summary>
public class WatermarkStrategyTest
{
    [Fact]
    public void TestDefaultTimeStampAssigner()
    {
        IWatermarkStrategy<object> wmStrategy = WatermarkStrategy.ForMonotonousTimestamps<object>();

        Assert.IsType<RecordTimestampAssigner<object>>(wmStrategy.CreateTimestampAssigner(new Context()));
    }

    [Fact]
    public void TestLambdaTimestampAssigner()
    {
        IWatermarkStrategy<object?> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<object?>()
            .WithTimestampAssigner((element, timestamp) => 42L);

        ITimestampAssigner<object?> timestampAssigner = wmStrategy.CreateTimestampAssigner(new Context());
        Assert.Equal(42L, timestampAssigner.ExtractTimestamp(null, 13L));
    }

    [Fact]
    public void TestLambdaTimestampAssignerSupplier()
    {
        IWatermarkStrategy<object?> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<object?>()
            .WithTimestampAssigner(TimestampAssignerSupplier.Of<object?>((element, timestamp) => 42L));

        ITimestampAssigner<object?> timestampAssigner = wmStrategy.CreateTimestampAssigner(new Context());
        Assert.Equal(42L, timestampAssigner.ExtractTimestamp(null, 13L));
    }

    [Fact]
    public void TestAnonymousInnerTimestampAssigner()
    {
        IWatermarkStrategy<object?> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<object?>()
            .WithTimestampAssigner(new TestTimestampAssigner());

        ITimestampAssigner<object?> timestampAssigner = wmStrategy.CreateTimestampAssigner(new Context());
        Assert.Equal(42L, timestampAssigner.ExtractTimestamp(null, 13L));
    }

    [Fact]
    public void TestClassTimestampAssigner()
    {
        IWatermarkStrategy<object?> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<object?>()
            .WithTimestampAssigner(ctx => new TestTimestampAssigner());

        ITimestampAssigner<object?> timestampAssigner = wmStrategy.CreateTimestampAssigner(new Context());
        Assert.Equal(42L, timestampAssigner.ExtractTimestamp(null, 13L));
    }

    [Fact]
    public void TestClassTimestampAssignerUsingSupplier()
    {
        IWatermarkStrategy<object?> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<object?>()
            .WithTimestampAssigner(new TestTimestampAssignerSupplier());

        ITimestampAssigner<object?> timestampAssigner = wmStrategy.CreateTimestampAssigner(new Context());
        Assert.Equal(42L, timestampAssigner.ExtractTimestamp(null, 13L));
    }

    [Fact]
    public void TestWithIdlenessHelper()
    {
        IWatermarkStrategy<string> wmStrategy = WatermarkStrategy
            .ForMonotonousTimestamps<string>()
            .WithIdleness(TimeSpan.FromDays(7));

        Assert.IsType<RecordTimestampAssigner<string>>(wmStrategy.CreateTimestampAssigner(new Context()));
        Assert.IsType<WatermarksWithIdleness<string>>(wmStrategy.CreateWatermarkGenerator(new Context()));
    }

    [Fact]
    public void TestWithWatermarkAlignment()
    {
        const string watermarkGroup = "group-1";
        TimeSpan maxAllowedWatermarkDrift = TimeSpan.FromMilliseconds(200);
        IWatermarkStrategy<string> strategy = WatermarkStrategy
            .ForMonotonousTimestamps<string>()
            .WithWatermarkAlignment(watermarkGroup, maxAllowedWatermarkDrift)
            // we call a different builder method on top of watermark alignment
            // to make sure it can be properly mixed
            .WithIdleness(TimeSpan.FromMilliseconds(200));

        WatermarkAlignmentParams alignmentParameters = strategy.GetAlignmentParameters();
        Assert.Equal(watermarkGroup, alignmentParameters.WatermarkGroup);
        Assert.Equal(200, alignmentParameters.MaxAllowedWatermarkDrift);
        Assert.Equal(1000, alignmentParameters.UpdateInterval);
        Assert.True(alignmentParameters.IsEnabled);
        Assert.IsType<RecordTimestampAssigner<string>>(strategy.CreateTimestampAssigner(new Context()));
        Assert.IsType<WatermarksWithIdleness<string>>(strategy.CreateWatermarkGenerator(new Context()));
    }

    // ------------------------------------------------------------------------

    /// <summary>Each builder method keeps what the others have set, in any order.</summary>
    [Fact]
    public void TestBuilderMethodsKeepOtherSettings()
    {
        IWatermarkStrategy<string> assigner = WatermarkStrategy
            .ForBoundedOutOfOrderness<string>(TimeSpan.FromMilliseconds(3))
            .WithWatermarkAlignment("group", TimeSpan.Zero, TimeSpan.FromSeconds(5))
            .WithIdleness(TimeSpan.FromMinutes(1))
            .WithTimestampAssigner((element, timestamp) => element.Length);
        IWatermarkStrategy<string> alignment = WatermarkStrategy
            .ForBoundedOutOfOrderness<string>(TimeSpan.FromMilliseconds(3))
            .WithTimestampAssigner((element, timestamp) => element.Length)
            .WithIdleness(TimeSpan.FromMinutes(1))
            .WithWatermarkAlignment("group", TimeSpan.Zero, TimeSpan.FromSeconds(5));

        foreach (IWatermarkStrategy<string> strategy in new[] { assigner, alignment })
        {
            Assert.Equal(4, strategy.CreateTimestampAssigner(new Context()).ExtractTimestamp("four", 1));

            WatermarkAlignmentParams parameters = strategy.GetAlignmentParameters();
            Assert.Equal("group", parameters.WatermarkGroup);
            Assert.Equal(0, parameters.MaxAllowedWatermarkDrift);
            Assert.Equal(5000, parameters.UpdateInterval);

            var clock = new ManualClock(1);
            var output = new TestingWatermarkOutput();
            IWatermarkGenerator<string> generator =
                strategy.CreateWatermarkGenerator(new Context { Clock = clock });
            generator.OnEvent("event", 10, output);
            generator.OnPeriodicEmit(output);
            generator.OnPeriodicEmit(output); // starts the timer
            clock.AdvanceTime(TimeSpan.FromMinutes(2));
            generator.OnPeriodicEmit(output);
            Assert.Equal(["6", "6", "idle"], output.Calls);
        }
    }

    [Fact]
    public void TestLastTimestampAssignerWins()
    {
        IWatermarkStrategy<string> strategy = WatermarkStrategy
            .NoWatermarks<string>()
            .WithTimestampAssigner((element, timestamp) => 1)
            .WithTimestampAssigner((element, timestamp) => timestamp + 1);

        Assert.Equal(8, strategy.CreateTimestampAssigner(new Context()).ExtractTimestamp("", 7));
    }

    [Fact]
    public void TestBuiltInStrategies()
    {
        IWatermarkStrategy<string> monotonous = WatermarkStrategy.ForMonotonousTimestamps<string>();
        IWatermarkStrategy<string> noWatermarks = WatermarkStrategy.NoWatermarks<string>();

        var generator = Assert.IsType<AscendingTimestampsWatermarks<string>>(
            monotonous.CreateWatermarkGenerator(new Context()));
        Assert.NotSame(generator, monotonous.CreateWatermarkGenerator(new Context()));

        var output = new TestingWatermarkOutput();
        IWatermarkGenerator<string> silent = noWatermarks.CreateWatermarkGenerator(new Context());
        silent.OnEvent("a", 1, output);
        silent.OnPeriodicEmit(output);
        Assert.IsType<NoWatermarksGenerator<string>>(silent);
        Assert.Empty(output.Calls);
    }

    /// <summary>As in Java, the bound is only checked when the generator is created.</summary>
    [Fact]
    public void TestNegativeBound()
    {
        IWatermarkStrategy<string> strategy =
            WatermarkStrategy.ForBoundedOutOfOrderness<string>(TimeSpan.FromMilliseconds(-1));

        Assert.Throws<ArgumentException>(() => strategy.CreateWatermarkGenerator(new Context()));
    }

    [Fact]
    public void TestCustomGenerator()
    {
        var context = new Context();
        IWatermarkStrategy<string> function = WatermarkStrategy.ForGenerator(ctx => new TestGenerator(ctx));
        IWatermarkStrategy<string> supplier = WatermarkStrategy.ForGenerator(new TestGeneratorSupplier());

        foreach (IWatermarkStrategy<string> strategy in new[] { function, supplier })
        {
            var generator = Assert.IsType<TestGenerator>(strategy.CreateWatermarkGenerator(context));
            Assert.Same(context, generator.Context);
        }
    }

    /// <summary>A strategy only has to create a generator.</summary>
    [Fact]
    public void TestCustomStrategy()
    {
        IWatermarkStrategy<string> strategy = new TestStrategy();

        Assert.IsType<RecordTimestampAssigner<string>>(strategy.CreateTimestampAssigner(new Context()));
        WatermarkAlignmentParams parameters = strategy.GetAlignmentParameters();
        Assert.Same(WatermarkAlignmentParams.WatermarkAlignmentDisabled, parameters);
        Assert.False(parameters.IsEnabled);
        Assert.Equal(long.MaxValue, parameters.MaxAllowedWatermarkDrift);
        Assert.Equal("", parameters.WatermarkGroup);
        Assert.Equal(0, parameters.UpdateInterval);

        IWatermarkStrategy<string> withIdleness = strategy.WithIdleness(TimeSpan.FromSeconds(1));
        Assert.IsType<WatermarksWithIdleness<string>>(withIdleness.CreateWatermarkGenerator(new Context()));
    }

    [Fact]
    public void TestTimestampAssignerPerCall()
    {
        var context = new Context();
        TimestampAssignerSupplier.IContext? passed = null;
        IWatermarkStrategy<object?> strategy = WatermarkStrategy
            .NoWatermarks<object?>()
            .WithTimestampAssigner(ctx =>
            {
                passed = ctx;
                return new TestTimestampAssigner();
            });

        ITimestampAssigner<object?> created = strategy.CreateTimestampAssigner(context);
        Assert.Same(context, passed);
        Assert.NotSame(created, strategy.CreateTimestampAssigner(context));

        var assigner = new TestTimestampAssigner();
        ITimestampAssignerSupplier<object?> supplier = TimestampAssignerSupplier.Of(assigner);
        Assert.Same(assigner, supplier.CreateTimestampAssigner(context));
        Assert.Same(assigner, supplier.CreateTimestampAssigner(context));
    }

    [Fact]
    public void TestInvalidArguments()
    {
        IWatermarkStrategy<string> strategy = WatermarkStrategy.ForMonotonousTimestamps<string>();
        TimeSpan second = TimeSpan.FromSeconds(1);

        AssertInvalid("idleTimeout must be greater than zero", () => strategy.WithIdleness(TimeSpan.Zero));
        AssertInvalid("idleTimeout must be greater than zero", () => strategy.WithIdleness(-second));
        AssertInvalid(
            "maxAllowedWatermarkDrift must be greater than or equal to zero",
            () => strategy.WithWatermarkAlignment("group", TimeSpan.FromTicks(-1)));
        AssertInvalid(
            "updateInterval must be positive",
            () => strategy.WithWatermarkAlignment("group", second, TimeSpan.Zero));
        AssertInvalid(
            "updateInterval must be positive",
            () => strategy.WithWatermarkAlignment("group", second, -second));
    }

    [Fact]
    public void TestNullArguments()
    {
        IWatermarkStrategy<string> strategy = WatermarkStrategy.ForMonotonousTimestamps<string>();

        Assert.Throws<ArgumentNullException>(
            "watermarkGroup", () => strategy.WithWatermarkAlignment(null!, TimeSpan.FromSeconds(1)));
        Assert.Throws<ArgumentNullException>(
            "timestampAssigner",
            () => strategy.WithTimestampAssigner((ITimestampAssignerSupplier<string>)null!));
        Assert.Throws<ArgumentNullException>(
            "timestampAssigner", () => strategy.WithTimestampAssigner((ITimestampAssigner<string>)null!));
        Assert.Throws<ArgumentNullException>(
            "timestampAssigner", () => strategy.WithTimestampAssigner((Func<string, long, long>)null!));
        Assert.Throws<ArgumentNullException>(
            "timestampAssigner",
            () => strategy.WithTimestampAssigner(
                (Func<TimestampAssignerSupplier.IContext, ITimestampAssigner<string>>)null!));
        Assert.Throws<ArgumentNullException>(
            "assigner", () => TimestampAssignerSupplier.Of((ITimestampAssigner<string>)null!));
        Assert.Throws<ArgumentNullException>(
            "generatorSupplier",
            () => WatermarkStrategy.ForGenerator((IWatermarkGeneratorSupplier<string>)null!));
        Assert.Throws<ArgumentNullException>(
            "generatorSupplier",
            () => WatermarkStrategy.ForGenerator(
                (Func<WatermarkGeneratorSupplier.IContext, IWatermarkGenerator<string>>)null!));
    }

    private static void AssertInvalid(string message, Func<object> action)
    {
        var e = Assert.Throws<ArgumentException>(action);
        Assert.StartsWith(message, e.Message);
    }

    private sealed class Context : TimestampAssignerSupplier.IContext, WatermarkGeneratorSupplier.IContext
    {
        public IRelativeClock Clock { get; init; } = SystemClock.Instance;

        public IMetricGroup GetMetricGroup() => new UnregisteredMetricsGroup();

        public IRelativeClock GetInputActivityClock() => Clock;
    }

    private sealed class TestTimestampAssigner : ITimestampAssigner<object?>
    {
        public long ExtractTimestamp(object? element, long recordTimestamp) => 42L;
    }

    private sealed class TestTimestampAssignerSupplier : ITimestampAssignerSupplier<object?>
    {
        public ITimestampAssigner<object?> CreateTimestampAssigner(
            TimestampAssignerSupplier.IContext context) => new TestTimestampAssigner();
    }

    private sealed class TestGenerator(WatermarkGeneratorSupplier.IContext context)
        : IWatermarkGenerator<string>
    {
        public WatermarkGeneratorSupplier.IContext Context => context;

        public void OnEvent(string @event, long eventTimestamp, IWatermarkOutput output)
        {
        }

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }

    private sealed class TestGeneratorSupplier : IWatermarkGeneratorSupplier<string>
    {
        public IWatermarkGenerator<string> CreateWatermarkGenerator(
            WatermarkGeneratorSupplier.IContext context) => new TestGenerator(context);
    }

    private sealed class TestStrategy : IWatermarkStrategy<string>
    {
        public IWatermarkGenerator<string> CreateWatermarkGenerator(
            WatermarkGeneratorSupplier.IContext context) => new TestGenerator(context);
    }
}
