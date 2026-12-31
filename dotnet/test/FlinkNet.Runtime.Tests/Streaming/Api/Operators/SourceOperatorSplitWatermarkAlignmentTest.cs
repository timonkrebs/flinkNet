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

using System.Collections.Concurrent;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Runtime.Metrics.Util;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Unit test for split alignment in <see cref="SourceOperator{TOut,TSplit}"/>.</summary>
public class SourceOperatorSplitWatermarkAlignmentTest
{
    private const int UpdateIntervalMillis = 1;

    private const long IdleTimeout = 100;

    private static AddSplitEvent<MockSourceSplit> AddSplits(params MockSourceSplit[] splits) =>
        new(splits, new MockSourceSplitSerializer());

    private static MockSourceSplit CreateSplit(int id, params int[] records)
    {
        var split = new MockSourceSplit(id, id * 10, (id + 1) * 10);
        foreach (int record in records)
        {
            split.AddRecord(record);
        }
        return split;
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void TestSplitWatermarkAlignment(int watermarkRingBufferCapacity)
    {
        // how many steps to advance before all watermark samples are overwritten
        int sampleWatermarksStep1 = Math.Max(watermarkRingBufferCapacity - 1, 0);
        // advance one more step for the final sample to be overwritten (or don't advance if buffering is
        // disabled)
        int sampleWatermarksStep2 = Math.Min(1, watermarkRingBufferCapacity);
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: true), 0, watermarkRingBufferCapacity);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        HashSet<string> pausedSplits = context.SourceReader.PausedSplits;
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 5, 11), CreateSplit(1, 3, 12)));
        var dataOutput = new CollectingDataOutput<int>();

        @operator.EmitNext(dataOutput); // split 0 emits 5
        Assert.Empty(pausedSplits);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4)); // pause by coordinator message
        if (sampleWatermarksStep1 > 0)
        {
            SampleWatermarks(context.TimeService, sampleWatermarksStep1);
            Assert.Empty(pausedSplits);
        }
        SampleWatermarks(context.TimeService, sampleWatermarksStep2);
        Assert.Equal(["0"], pausedSplits);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(5));
        Assert.Empty(pausedSplits);
        @operator.EmitNext(dataOutput); // split 0 emits 11
        @operator.EmitNext(dataOutput); // split 1 emits 3
        if (sampleWatermarksStep1 > 0)
        {
            SampleWatermarks(context.TimeService, sampleWatermarksStep1);
            Assert.Empty(pausedSplits);
        }
        SampleWatermarks(context.TimeService, sampleWatermarksStep2);
        Assert.Equal(["0"], pausedSplits);

        @operator.EmitNext(dataOutput); // split 1 emits 12
        if (sampleWatermarksStep1 > 0)
        {
            SampleWatermarks(context.TimeService, sampleWatermarksStep1);
            Assert.Equal(["0"], pausedSplits);
        }
        SampleWatermarks(context.TimeService, sampleWatermarksStep2);
        Assert.Equal(["0", "1"], pausedSplits.Order());
        Assert.Equal([5, 11, 3, 12], dataOutput.Values);
    }

    /// <summary>The intention behind this setup is that split0 emits a couple of records, while we keep
    /// advancing processing time and keep firing timers. Normally split1 would switch to idle first (it
    /// hasn't emitted any records), which would cause a watermark from split0 to be emitted and then
    /// WatermarkStatus.Idle should be emitted after split0 also switches to idle. However, we assert neither
    /// watermark nor idle status have been emitted; this doesn't happen due to the back pressure
    /// status.</summary>
    [Fact]
    public void TestBackpressureAndIdleness()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: true));
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 42, 44), CreateSplit(1)));
        var dataOutput = new CollectingDataOutput<int>();
        // Output is initialised by the SourceOperator on the first EmitNext invocation
        @operator.EmitNext(dataOutput);
        TaskIOMetricGroup taskIOMetricGroup = context.Environment.MetricGroup.IOMetricGroup;

        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkStart();
        for (int i = 0; i < 10; i++)
        {
            context.TimeService.Advance(IdleTimeout);
            @operator.EmitNext(dataOutput);
        }
        Assert.DoesNotContain(WatermarkStatus.Idle, dataOutput.Events);
        Assert.Empty(GetWatermarks(dataOutput));
        taskIOMetricGroup.HardBackPressuredTimePerSecond.MarkEnd();

        taskIOMetricGroup.SoftBackPressuredTimePerSecond.MarkStart();
        AdvanceBeyondIdleTimeout(context);
        Assert.DoesNotContain(WatermarkStatus.Idle, dataOutput.Events);
        Assert.Empty(GetWatermarks(dataOutput));
        taskIOMetricGroup.SoftBackPressuredTimePerSecond.MarkEnd();

        AdvanceBeyondIdleTimeout(context);
        Assert.Contains(WatermarkStatus.Idle, dataOutput.Events);
        Assert.Contains(44, GetWatermarks(dataOutput));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestSingleSplitWatermarkAlignmentAndIdleness(bool usePerSplitOutputs)
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: usePerSplitOutputs));
        context.TimeService.SetCurrentTime(1);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        const int maxAllowedWatermark = 4;
        const int maxEmittedWatermark = maxAllowedWatermark + 1;
        // enough records should emit from split0 to make the mainSplit or perSplit is idle, then split0 gets
        // blocked and record (maxEmittedWatermark + 100) is never emitted from split0
        @operator.HandleOperatorEvent(
            AddSplits(CreateSplit(0, 1, 1, 1, 1, maxEmittedWatermark, maxEmittedWatermark + 100)));
        var dataOutput = new CollectingDataOutput<int>();
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(maxAllowedWatermark)); // blocks split0
        for (int i = 0; i < 10; i++)
        {
            @operator.EmitNext(dataOutput);
            context.TimeService.Advance(IdleTimeout);
        }

        Assert.Equal([1, 1, 1, 1, maxEmittedWatermark], dataOutput.Values);
        Assert.DoesNotContain(WatermarkStatus.Idle, dataOutput.Events);
    }

    [Fact]
    public void TestMultiSplitWatermarkAlignmentAndIdleness()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: true));
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        const int maxAllowedWatermark = 4;
        const int maxEmittedWatermark = maxAllowedWatermark + 1;
        // the intention is that only first record from split0 gets emitted, then split0 gets blocked and
        // record (maxEmittedWatermark + 100) is never emitted from split0
        @operator.HandleOperatorEvent(
            AddSplits(
                CreateSplit(0, maxEmittedWatermark, maxEmittedWatermark + 100),
                CreateSplit(1, 3, 3, 3, 3, 3, 3, 3, maxEmittedWatermark + 100)));
        var dataOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(dataOutput); // split0 emits first (and only) record (maxEmittedWatermark)
        SampleAllWatermarks(context.TimeService);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(maxAllowedWatermark)); // blocks split0
        Assert.Equal(["0"], context.SourceReader.PausedSplits);

        while (@operator.GetAvailableFuture().IsCompleted)
        {
            // We are advancing a couple of times by (IdleTimeout - 1) to make sure the active input never
            // switches idle, while giving plenty of time for the blocked split0 to evaluate it's idle state
            context.TimeService.Advance(IdleTimeout - 1);
            @operator.EmitNext(dataOutput); // split1 keeps emitting records
        }

        // in the end, all records are emitted from split1. This shouldn't cause the watermark to get bumped
        // above maxEmittedWatermark, as split0 shouldn't be idle and it is still blocked.
        Assert.Equal(["0", "1"], context.SourceReader.PausedSplits.Order());
        Assert.Equal(maxEmittedWatermark + 100, dataOutput.Values.Last());
        Assert.All(
            GetWatermarks(dataOutput), watermark => Assert.InRange(watermark, 0, maxEmittedWatermark));
    }

    [Fact]
    public void TestSplitWatermarkAlignmentWithFinishedSplit()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: true));
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        const int maxAllowedWatermark = 4;
        const int maxEmittedWatermark = maxAllowedWatermark + 1;
        @operator.HandleOperatorEvent(
            AddSplits(new MockSourceSplit(0, 0, 1).AddRecord(maxEmittedWatermark), CreateSplit(1, 3)));
        var dataOutput = new CollectingDataOutput<int>();
        while (@operator.EmitNext(dataOutput) == DataInputStatus.MoreAvailable)
        {
            // split0 emits its only record and is finished/released
        }
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(maxAllowedWatermark));

        Assert.Empty(context.SourceReader.PausedSplits);
    }

    /// <summary>Not in Java, where a split that comes back is never paused again.</summary>
    [Fact]
    public void TestSplitThatComesBackIsPausedAgain()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned, usePerSplitOutputs: true),
            0,
            watermarkBufferSize: 0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4));
        HashSet<string> pausedSplits = context.SourceReader.PausedSplits;
        var dataOutput = new CollectingDataOutput<int>();
        // The other split keeps the watermark of the source low.
        @operator.HandleOperatorEvent(
            AddSplits(CreateSplit(1, 1), new MockSourceSplit(0, 0, 1).AddRecord(5)));
        @operator.EmitNext(dataOutput);
        @operator.EmitNext(dataOutput);
        Assert.Equal([1, 5], dataOutput.Values);
        Assert.Equal(["0"], pausedSplits);

        // The reader releases the split.
        @operator.EmitNext(dataOutput);
        Assert.Empty(pausedSplits);
        Assert.Null(@operator.GetSplitMetricGroup("0"));
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(0, 1, 5).AddRecord(6).AddRecord(7)));
        @operator.EmitNext(dataOutput);

        Assert.Equal([1, 5, 6], dataOutput.Values);
        Assert.Equal(["0"], pausedSplits);
        Assert.True(@operator.GetSplitMetricGroup("0")!.IsPaused);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestReaderThatCannotPauseSplits(bool allowUnalignedSourceSplits)
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new UnpausableReader(),
            WatermarkStrategy = CreateStrategy(0),
            WatermarkBufferSize = 0,
        };
        context.Configuration.Set(PipelineOptions.AllowUnalignedSourceSplits, allowUnalignedSourceSplits);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 5), CreateSplit(1, 3)));
        var dataOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(dataOutput);

        if (!allowUnalignedSourceSplits)
        {
            Assert.Throws<NotSupportedException>(
                () => @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4)));
            return;
        }

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4));
        Assert.True(@operator.GetSplitMetricGroup("0")!.IsActive);
        @operator.EmitNext(dataOutput);
        Assert.Equal([5, 3], dataOutput.Values);
    }

    [Fact]
    public void TestMetricGroupIsClosedForFinishedSplitAndMetricsAreUnregistered()
    {
        string[] expectedMetricNames =
        [
            MetricNames.SplitIdleTime,
            MetricNames.AccSplitIdleTime,
            MetricNames.SplitActiveTime,
            MetricNames.AccSplitActiveTime,
            MetricNames.SplitPausedTime,
            MetricNames.AccSplitPausedTime,
            MetricNames.SplitCurrentWatermark,
        ];
        var metrics = new ConcurrentDictionary<string, IMetric>();
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, name, _) => metrics[name] = metric,
            UnregisterConsumer = (_, name, _) => metrics.TryRemove(name, out _),
        };
        TaskMetricGroup? taskMetricGroup = new TaskManagerJobMetricGroup(
                registry,
                UnregisteredMetricGroups.CreateUnregisteredTaskManagerMetricGroup(),
                new JobID(),
                "job")
            .AddTask(ExecutionAttemptID.RandomId(), "test");
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(usePerSplitOutputs: true),
            WatermarkStrategy = CreateStrategy(IdleTimeout),
            Environment = SourceOperatorTestContext.CreateEnvironment(metricGroup: taskMetricGroup),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(new MockSourceSplit(0, 0, 1).AddRecord(5)));
        var dataOutput = new CollectingDataOutput<int>();
        var metricGroup = Assert.IsAssignableFrom<AbstractMetricGroup>(
            @operator.GetSplitMetricGroup("0")!.SplitWatermarkMetricGroup);
        Assert.All(expectedMetricNames, name => Assert.Contains(name, metrics.Keys));
        while (@operator.EmitNext(dataOutput) == DataInputStatus.MoreAvailable)
        {
            // split0 emits records until finished/released
        }

        Assert.True(metricGroup.IsClosed);
        Assert.All(expectedMetricNames, name => Assert.DoesNotContain(name, metrics.Keys));
    }

    [Fact]
    public void TestStateReportingForMultiSplitWatermarkAlignmentAndIdleness()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(usePerSplitOutputs: true));
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 5, 6), CreateSplit(1, 3, 8)));
        var dataOutput = new CollectingDataOutput<int>();
        InternalSourceSplitMetricGroup split0 = @operator.GetSplitMetricGroup("0")!;
        InternalSourceSplitMetricGroup split1 = @operator.GetSplitMetricGroup("1")!;
        // at this point, both splits are neither paused nor idle
        Assert.True(split0.IsActive);
        Assert.True(split1.IsActive);

        @operator.EmitNext(dataOutput); // split0 emits 5
        @operator.EmitNext(dataOutput); // split0 emits 6
        SampleAllWatermarks(context.TimeService);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4)); // blocks split0
        Assert.True(split0.IsPaused);
        Assert.True(split1.IsActive);

        context.TimeService.Advance(IdleTimeout - 1);
        @operator.EmitNext(dataOutput); // split1 emits 3
        AdvanceBeyondIdleTimeout(context); // split1 eventually turns idle
        Assert.True(split0.IsPaused);
        Assert.True(split1.IsIdle);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(7)); // unblocks split0
        Assert.True(split0.IsActive);
        Assert.True(split1.IsIdle);

        @operator.EmitNext(dataOutput); // split1 emits 8
        SampleAllWatermarks(context.TimeService);
        Assert.True(split1.IsPaused);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(10)); // unblocks split1
        Assert.True(split0.IsActive);
        Assert.True(split1.IsActive);
    }

    [Fact]
    public void TestStateReportingForSingleSplitWatermarkAlignmentAndIdleness()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(markIdleOnNoSplits: true, usePerSplitOutputs: true));
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 5, 6, 7)));
        InternalSourceSplitMetricGroup split0 = @operator.GetSplitMetricGroup("0")!;
        var actualOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(actualOutput);
        SampleAllWatermarks(context.TimeService);
        Assert.Equal([5], actualOutput.Values);
        Assert.True(split0.IsActive);

        // testing transition active -> paused
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4));
        Assert.True(split0.IsPaused);
        // Testing the split doesn't become idle after idle timeout if paused
        AdvanceBeyondIdleTimeout(context);
        Assert.False(split0.IsIdle);
        Assert.True(split0.IsPaused);

        // testing transition paused -> active
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(5)); // unblocks split0
        Assert.True(split0.IsActive);
        // testing transition active -> idle
        AdvanceBeyondIdleTimeout(context);
        Assert.True(split0.IsIdle);

        // testing transition idle -> paused
        @operator.EmitNext(actualOutput);
        SampleAllWatermarks(context.TimeService);
        Assert.Equal([5, 6], actualOutput.Values);
        Assert.True(split0.IsPaused);
        Assert.False(split0.IsIdle);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(7)); // unblocks split0
        Assert.True(split0.IsActive);

        // testing transition idle -> active
        AdvanceBeyondIdleTimeout(context);
        Assert.True(split0.IsIdle);
        @operator.EmitNext(actualOutput);
        Assert.Equal([5, 6, 7], actualOutput.Values);
        Assert.True(split0.IsActive);
    }

    [Fact]
    public void TestAlignmentCheckIsDeferredForIdleSplits()
    {
        using SourceOperatorTestContext context = CreateContext(
            new MockSourceReader(markIdleOnNoSplits: true, usePerSplitOutputs: true));
        // Split states math assumes non-negative time
        context.TimeService.SetCurrentTime(0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0, 5, 6, 7, 8)));
        InternalSourceSplitMetricGroup split0 = @operator.GetSplitMetricGroup("0")!;
        var actualOutput = new CollectingDataOutput<int>();
        // Emit enough record to fill the sampler buffer
        @operator.EmitNext(actualOutput);
        @operator.EmitNext(actualOutput);
        @operator.EmitNext(actualOutput);
        SampleAllWatermarks(context.TimeService);
        // Transition the split to idle state:
        AdvanceBeyondIdleTimeout(context);
        Assert.True(split0.IsIdle);

        // Alignment check fires but doesn't pause the idle split
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(4));
        Assert.True(split0.IsIdle);
        // While the split is idle, we advance the allowed watermark to keep the source active
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(7));
        SampleAllWatermarks(context.TimeService);
        // The split is still idle:
        Assert.True(split0.IsIdle);
        // updating timers values manually (in reality this is done by ViewUpdater)
        split0.UpdateTimers();
        // Ensure the idle timer ticked, but not pause timer
        Assert.NotEqual(0, split0.AccumulatedIdleTime);
        Assert.Equal(0, split0.AccumulatedPausedTime);

        // The split emits a record to break out of idleness
        @operator.EmitNext(actualOutput);
        SampleAllWatermarks(context.TimeService);
        // The split is marked not idle, then immediately paused by the deferred alignment check
        Assert.True(split0.IsPaused);
        // Make pause timer tick
        context.TimeService.Advance(10);
        split0.UpdateTimers();
        Assert.NotEqual(0, split0.AccumulatedPausedTime);
    }

    private static void SampleAllWatermarks(TestProcessingTimeService timeService) =>
        SampleWatermarks(timeService, PipelineOptions.WatermarkAlignmentBufferSize.DefaultValue);

    private static void SampleWatermarks(TestProcessingTimeService timeService, int times)
    {
        for (int i = 0; i < times; i++)
        {
            timeService.Advance(UpdateIntervalMillis);
        }
    }

    private static void AdvanceBeyondIdleTimeout(SourceOperatorTestContext context)
    {
        for (int i = 0; i < 10; i++)
        {
            context.TimeService.Advance(IdleTimeout);
        }
    }

    private static IEnumerable<long> GetWatermarks(CollectingDataOutput<int> output) =>
        output.Events.OfType<StreamWatermark>().Select(watermark => watermark.Timestamp);

    private static SourceOperatorTestContext CreateContext(
        MockSourceReader reader, long idleTimeout = IdleTimeout, int watermarkBufferSize = 3) =>
        new()
        {
            Reader = reader,
            WatermarkStrategy = CreateStrategy(idleTimeout),
            WatermarkBufferSize = watermarkBufferSize,
        };

    private static IWatermarkStrategy<int> CreateStrategy(long idleTimeout)
    {
        IWatermarkStrategy<int> strategy = WatermarkStrategy.ForGenerator(_ => new TestWatermarkGenerator())
            .WithTimestampAssigner((record, _) => record)
            .WithWatermarkAlignment(
                "group-1", TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(UpdateIntervalMillis));
        return idleTimeout > 0 ? strategy.WithIdleness(TimeSpan.FromMilliseconds(idleTimeout)) : strategy;
    }

    /// <summary>Not in Java: a split is only paused if it is ahead of the others, only once, and not while it
    /// is idle.</summary>
    [Fact]
    public void TestWhenSplitsArePaused()
    {
        var reader = new RecordingReader();
        using SourceOperatorTestContext context = CreateContext(reader, 0, watermarkBufferSize: 0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0), CreateSplit(1)));
        @operator.EmitNext(new CollectingDataOutput<int>());
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(10));

        @operator.UpdateCurrentSplitWatermark("0", 10);
        Assert.Empty(reader.Calls);
        @operator.UpdateCurrentSplitWatermark("0", 11);
        @operator.UpdateCurrentSplitWatermark("0", 12);
        Assert.Equal(["pause 0"], reader.Calls);

        @operator.UpdateCurrentSplitIdle("1", true);
        @operator.UpdateCurrentSplitWatermark("1", 11);
        Assert.Equal(["pause 0"], reader.Calls);
        @operator.UpdateCurrentSplitIdle("1", false);
        Assert.Equal(["pause 0", "pause 1"], reader.Calls);

        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(11));
        Assert.Equal(["pause 0", "pause 1", "resume 1"], reader.Calls);
    }

    /// <summary>Not in Java: the source can get a split again that was idle at its end.</summary>
    [Fact]
    public void TestSplitThatComesBackIsNotIdle()
    {
        var reader = new RecordingReader();
        using SourceOperatorTestContext context = CreateContext(reader, 0, watermarkBufferSize: 0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(10));
        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0)));
        @operator.EmitNext(new CollectingDataOutput<int>());
        @operator.UpdateCurrentSplitIdle("0", true);
        @operator.SplitFinished("0");

        @operator.HandleOperatorEvent(AddSplits(CreateSplit(0)));
        @operator.UpdateCurrentSplitWatermark("0", 11);
        Assert.Equal(["pause 0"], reader.Calls);
    }

    /// <summary>Not in Java: the generator of a split says again and again that the split is idle.</summary>
    [Fact]
    public void TestIdleSplitIsLoggedOnce()
    {
        string splitId = Guid.NewGuid().ToString();
        using SourceOperatorTestContext context = CreateContext(new MockSourceReader());
        using var logger = new LoggerAuditing(typeof(AbstractStreamOperator<>), LogLevel.Information);
        foreach (bool idle in new[] { false, true, true, false, false })
        {
            context.Operator.UpdateCurrentSplitIdle(splitId, idle);
        }

        Assert.Equal(
            [$"[{splitId}] Marking split idle", $"[{splitId}] Marking split not idle"],
            logger.Messages.Where(message => message.StartsWith($"[{splitId}]", StringComparison.Ordinal)));
    }

    /// <summary>Not in Java: how far the source is ahead of what the coordinator allows.</summary>
    [Fact]
    public void TestWatermarkAlignmentDrift()
    {
        var metrics = new TestTaskMetrics();
        using var context = new SourceOperatorTestContext
        {
            Environment = SourceOperatorTestContext.CreateEnvironment(metricGroup: metrics.Group),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.SourceMetricGroup.WatermarkEmitted(1010);
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(1000));
        Assert.Equal(10, GetDrift());
        @operator.HandleOperatorEvent(new WatermarkAlignmentEvent(1015));
        Assert.Equal(-5, GetDrift());

        long GetDrift() => metrics.GetGauge(MetricNames.WatermarkAlignmentDrift, context.OperatorName);
    }

    private sealed class TestWatermarkGenerator : IWatermarkGenerator<int>
    {
        private long _maxWatermark = long.MinValue;

        public void OnEvent(int @event, long eventTimestamp, IWatermarkOutput output)
        {
            if (eventTimestamp > _maxWatermark)
            {
                _maxWatermark = eventTimestamp;
                output.EmitWatermark(new Watermark(_maxWatermark));
            }
        }

        public void OnPeriodicEmit(IWatermarkOutput output) =>
            output.EmitWatermark(new Watermark(_maxWatermark));
    }

    private sealed class RecordingReader()
        : MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned, usePerSplitOutputs: true)
    {
        public List<string> Calls { get; } = [];

        public override void PauseOrResumeSplits(
            ICollection<string> splitsToPause, ICollection<string> splitsToResume)
        {
            Calls.AddRange(splitsToPause.Select(splitId => $"pause {splitId}"));
            Calls.AddRange(splitsToResume.Select(splitId => $"resume {splitId}"));
        }
    }

    private sealed class UnpausableReader() : MockSourceReader(usePerSplitOutputs: true)
    {
        public override void PauseOrResumeSplits(
            ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
            throw new NotSupportedException("can't pause");
    }
}
