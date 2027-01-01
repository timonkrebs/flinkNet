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

using System.Text;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Core.Io;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Api.Operators.Source;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using static FlinkNet.Tests.Streaming.Runtime.Tasks.StreamTaskTest;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using CreateReader = Func<ISourceReaderContext, ISourceReader<int, MockSourceSplit>>;
using TestHarness = StreamTaskMailboxTestHarness<SourceOperatorStreamTask<int>>;

/// <summary>Tests for verifying that the <see cref="SourceOperator{TOut,TSplit}"/> as a task input can be
/// integrated well with <c>StreamOneInputProcessor</c>.</summary>
public class SourceOperatorStreamTaskTest
{
    private const int NumRecords = 10;

    private static readonly OperatorID OperatorId = new();

    private static readonly CheckpointStorageLocationReference SavepointLocation =
        new(Encoding.UTF8.GetBytes("Savepoint"));

    private static readonly CheckpointStorageLocationReference CheckpointLocation =
        new(Encoding.UTF8.GetBytes("Checkpoint"));

    [Fact]
    public void TestMetrics()
    {
        const long SleepTime = 42;
        // the clock has a resolution of one millisecond
        const long MinDelay = (SleepTime - 2) * 1_000_000;
        var metrics = new TestTaskMetrics();
        using TestHarness testHarness = CreateBuilder(metrics: metrics).Build(CreateTask);
        Task<bool> triggered = testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(1, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
            CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.False(triggered.IsCompleted);
        Thread.Sleep((int)SleepTime);
        RunMailsUntil(testHarness.Task, triggered);

        Assert.InRange(metrics.GetGauge(MetricNames.CheckpointStartDelayTime), MinDelay, long.MaxValue);
        Assert.InRange(
            Assert.IsAssignableFrom<IGauge<double>>(metrics.Get(MetricNames.TaskBusyTime)).GetValue(),
            0,
            1_000_000);
        WaitForReport(testHarness);
        Assert.InRange(
            Assert.Single(testHarness.TaskStateManager.Reports).Value.Metrics.CheckpointStartDelayNanos,
            MinDelay,
            long.MaxValue);
    }

    /// <summary>Tests that the stream operator can snapshot and restore the operator state of chained
    /// operators.</summary>
    [Fact]
    public void TestSnapshotAndRestore()
    {
        // process NumRecords records and take a snapshot.
        TaskStateSnapshot taskStateSnapshot =
            ExecuteAndWaitForCheckpoint(1, null, Enumerable.Range(0, NumRecords));

        // Resume from the snapshot and continue to process another NumRecords records.
        ExecuteAndWaitForCheckpoint(2, taskStateSnapshot, Enumerable.Range(NumRecords, NumRecords));
    }

    [Fact]
    public void TestSnapshotAndAdvanceToEndOfEventTime()
    {
        const int CheckpointId = 1;
        using TestHarness testHarness = CreateTestHarness();
        GetAndMaybeAssignSplit(testHarness);
        var checkpointOptions = new CheckpointOptions(
            SavepointType.Terminate(SavepointFormatType.Canonical),
            CheckpointStorageLocationReference.Default);
        TriggerCheckpointWaitForFinish(testHarness, CheckpointId, checkpointOptions);

        Assert.Equal(
            [
                Watermark.MaxWatermark,
                new EndOfData(StopMode.Drain),
                new CheckpointBarrier(CheckpointId, CheckpointId, checkpointOptions),
            ],
            testHarness.Output);
    }

    /// <summary>Not in Java: a job that will go on later stops without the end of its time. This needs a
    /// thread for the task, since only its own loop reads the source between two mails.</summary>
    [Fact]
    public async Task TestSnapshotAndStop()
    {
        RunningTask<SourceOperatorStreamTask<int>> task = CreateBuilder(
                _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned))
            .Run(CreateTask);
        task.WaitUntilRunning();
        task.TaskStateManager.OnReported = id => task.Task.NotifyCheckpointCompleteAsync(id);
        CheckpointOptions checkpointOptions = CheckpointOptions.AlignedNoTimeout(
            SavepointType.Suspend(SavepointFormatType.Canonical), SavepointLocation);
        Assert.True(
            await task.Task.TriggerCheckpointAsync(new CheckpointMetaData(1, 1), checkpointOptions)
                .OrTimeout());
        await task.Completion.OrTimeout();

        Assert.Equal(
            [new EndOfData(StopMode.NoDrain), new CheckpointBarrier(1, 1, checkpointOptions)], task.Output);
    }

    [Fact]
    public void TestEmittingMaxWatermarkAfterReadingAllRecords()
    {
        using TestHarness testHarness = CreateTestHarness();
        testHarness.ProcessAll();
        testHarness.FinishProcessing();

        Assert.Equal([Watermark.MaxWatermark, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    [Fact]
    public void TestNotEmittingMaxWatermarkAfterCancelling()
    {
        using TestHarness testHarness = CreateTestHarness();
        testHarness.Task.Cancel();
        testHarness.FinishProcessing();

        Assert.Empty(testHarness.Output);
    }

    public static TheoryData<CheckpointOptions, bool> ProvideExternallyInducedParameters()
    {
        CheckpointOptions[] checkpointOptions =
        [
            CheckpointOptions.AlignedNoTimeout(
                SavepointType.Savepoint(SavepointFormatType.Canonical), SavepointLocation),
            CheckpointOptions.AlignedNoTimeout(
                SavepointType.Terminate(SavepointFormatType.Canonical), SavepointLocation),
            CheckpointOptions.AlignedNoTimeout(
                SavepointType.Suspend(SavepointFormatType.Canonical), SavepointLocation),
            CheckpointOptions.AlignedNoTimeout(CheckpointType.Checkpoint, CheckpointLocation),
            CheckpointOptions.AlignedWithTimeout(CheckpointType.Checkpoint, CheckpointLocation, 123),
            CheckpointOptions.Unaligned(CheckpointType.Checkpoint, CheckpointLocation),
            CheckpointOptions.NotExactlyOnce(CheckpointType.Checkpoint, CheckpointLocation),
        ];
        var parameters = new TheoryData<CheckpointOptions, bool>();
        foreach (CheckpointOptions options in checkpointOptions)
        {
            parameters.Add(options, true);
            parameters.Add(options, false);
        }
        return parameters;
    }

    [Theory]
    [MemberData(nameof(ProvideExternallyInducedParameters))]
    public void TestExternallyInducedSource(CheckpointOptions checkpointOptions, bool rpcFirst)
    {
        const long CheckpointId = 1234;
        const int NumEventsBeforeCheckpoint = 10;
        const int TotalNumEvents = 20;
        using TestHarness testHarness = CreateTestHarness(
            _ => new ExternallyInducedReader(TotalNumEvents, (CheckpointId, NumEventsBeforeCheckpoint)));
        ExternallyInducedReader reader = GetReader<ExternallyInducedReader>(testHarness);
        var checkpointMetaData = new CheckpointMetaData(CheckpointId, 2);

        if (rpcFirst)
        {
            testHarness.Task.TriggerCheckpointAsync(checkpointMetaData, checkpointOptions);
            // The savepoint of a source that stops doesn't have to be in the mailbox yet when the source has
            // ended.
            testHarness.ProcessUntil(() => reader.Checkpoints.Count > 0);
            testHarness.ProcessAll();
        }
        else
        {
            do
            {
                testHarness.ProcessSingleStep();
            }
            while (reader.ShouldTriggerCheckpoint() is null);
            // stream task should block when trigger received but no RPC
            Assert.False(IsInputAvailable(testHarness));
            Task<bool> triggered =
                testHarness.Task.TriggerCheckpointAsync(checkpointMetaData, checkpointOptions);
            // process mails until checkpoint has been processed
            while (!triggered.IsCompleted)
            {
                testHarness.ProcessSingleStep();
            }
            // stream task should be unblocked now
            Assert.True(IsInputAvailable(testHarness));
            testHarness.ProcessAll();
        }

        int expectedEvents = checkpointOptions.CheckpointType is SavepointType { IsSynchronous: true }
            ? NumEventsBeforeCheckpoint
            : TotalNumEvents;
        Assert.Equal(expectedEvents, reader.NumEmittedEvents);
        Assert.Equal([(CheckpointId, NumEventsBeforeCheckpoint)], reader.Checkpoints);
        Assert.Contains(
            new CheckpointBarrier(
                checkpointMetaData.CheckpointId, checkpointMetaData.Timestamp, checkpointOptions),
            testHarness.Output);
    }

    /// <summary>Not in Java: a source that has induced a checkpoint must not wait forever for the coordinator
    /// if that one has given up the checkpoint.</summary>
    [Theory]
    [InlineData("aborted")]
    [InlineData("subsumed")]
    [InlineData("a later one was aborted")]
    public void TestSourceGoesOnWithoutCheckpoint(string reason)
    {
        const long Id = 1234;
        using TestHarness testHarness = CreateTestHarness(_ => new ExternallyInducedReader(20, (Id, 10)));
        ExternallyInducedReader reader = GetReader<ExternallyInducedReader>(testHarness);
        testHarness.ProcessAll();
        Assert.Equal(10, reader.NumEmittedEvents);
        Assert.False(IsInputAvailable(testHarness));

        bool isStillWaiting = reason == "a later one was aborted";
        if (reason == "subsumed")
        {
            testHarness.Task.NotifyCheckpointSubsumedAsync(Id);
        }
        else
        {
            testHarness.Task.NotifyCheckpointAbortAsync(isStillWaiting ? Id + 1 : Id, Id - 1);
        }
        testHarness.ProcessAll();
        Assert.Equal(isStillWaiting ? 10 : 20, reader.NumEmittedEvents);
        Assert.Empty(reader.Checkpoints);
        Assert.Empty(GetBarriers(testHarness));
    }

    /// <summary>Not in Java, which never reads the source again in this case: the coordinator gives up a
    /// checkpoint before the source gets to it, for example because that has taken too long.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCheckpointIsAbortedBeforeSourceGetsToIt(bool hasReceivedRpc)
    {
        using TestHarness testHarness =
            CreateTestHarness(_ => new ExternallyInducedReader(20, (1, 10), (2, 15)));
        ExternallyInducedReader reader = GetReader<ExternallyInducedReader>(testHarness);
        if (hasReceivedRpc)
        {
            TriggerCheckpoint(1);
        }
        testHarness.Task.NotifyCheckpointAbortAsync(1, 0);
        TriggerCheckpoint(2);
        Assert.Equal(0, reader.NumEmittedEvents);
        testHarness.ProcessAll();

        Assert.Equal(20, reader.NumEmittedEvents);
        Assert.Equal([2], GetBarriers(testHarness));
        Assert.DoesNotContain(testHarness.Output, element => element is CancelCheckpointMarker);

        void TriggerCheckpoint(long id) => testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(id, id), CheckpointOptions.ForCheckpointWithDefaultLocation());
    }

    /// <summary>Not in Java: the source has to wait for each checkpoint that the coordinator hasn't started
    /// yet.</summary>
    [Fact]
    public void TestSourceWaitsAgain()
    {
        using TestHarness testHarness =
            CreateTestHarness(_ => new ExternallyInducedReader(20, (1, 10), (2, 15)));
        ExternallyInducedReader reader = GetReader<ExternallyInducedReader>(testHarness);
        foreach ((long id, int numEvents) in new[] { (1L, 10), (2L, 15) })
        {
            testHarness.ProcessAll();
            Assert.Equal(numEvents, reader.NumEmittedEvents);
            Assert.False(IsInputAvailable(testHarness));
            testHarness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(id, id), CheckpointOptions.ForCheckpointWithDefaultLocation());
        }
        testHarness.ProcessAll();

        Assert.Equal(20, reader.NumEmittedEvents);
        Assert.Equal([1, 2], GetBarriers(testHarness));
    }

    /// <summary>Not in Java: the source doesn't have to induce all checkpoints that the coordinator has
    /// started. It forgets those that are older than the one that it has induced.</summary>
    [Fact]
    public void TestOrphanedCheckpointsAreForgotten()
    {
        using TestHarness testHarness =
            CreateTestHarness(_ => new ExternallyInducedReader(20, (2, 10), (3, 13), (1, 16)));
        ExternallyInducedReader reader = GetReader<ExternallyInducedReader>(testHarness);
        Task<bool>[] triggered =
        [
            .. new long[] { 1, 2, 3 }.Select(id => testHarness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(id, id), CheckpointOptions.ForCheckpointWithDefaultLocation())),
        ];
        testHarness.ProcessAll();
        Assert.All(triggered, triggeredCheckpoint => Assert.True(triggeredCheckpoint.WaitOrTimeout()));
        Assert.Equal([2, 3], GetBarriers(testHarness));
        Assert.Equal([(2, 10), (3, 13)], reader.Checkpoints);
        // Nothing is known any more about the first one.
        Assert.Equal(16, reader.NumEmittedEvents);
        Assert.False(IsInputAvailable(testHarness));

        // The coordinator starts a later one instead, but the source still waits.
        testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(4, 4), CheckpointOptions.ForCheckpointWithDefaultLocation());
        testHarness.ProcessAll();
        Assert.Equal(16, reader.NumEmittedEvents);
        testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(1, 1), CheckpointOptions.ForCheckpointWithDefaultLocation());
        testHarness.ProcessAll();
        Assert.Equal(20, reader.NumEmittedEvents);
    }

    [Fact]
    public void TestSkipExecutionIfFinishedOnRestore()
    {
        var readers = new SharedReference<List<string>>([]);
        var chain = new TestChain();
        chain.Main(
                CreateFactory(
                    _ =>
                    {
                        readers.Value.Add("created");
                        return new MockSourceReader();
                    },
                    Boundedness.ContinuousUnbounded),
                IntSerializer.Instance,
                OperatorId)
            .Chain(new UnusedOperator(), IntSerializer.Instance)
            .Send();
        using TestHarness testHarness = new StreamTaskTestHarnessBuilder(chain)
        {
            CollectNetworkEvents = true,
            TaskStateManager = new TestTaskStateManager(
                new JobManagerTaskRestore(1, TaskStateSnapshot.FinishedOnRestore)),
        }.BuildUnrestored(CreateTask);
        testHarness.Task.Invoke(); // should result in end-of-input and task closing
        testHarness.CleanUp(); // close output writer

        Assert.Equal([Watermark.MaxWatermark, new EndOfData(StopMode.Drain)], testHarness.Output);
        // Java creates a reader, but doesn't use it.
        Assert.Empty(readers.Value);
    }

    [Fact]
    public void TestTriggeringStopWithSavepointWithDrain()
    {
        using TestHarness testHarness = CreateBuilder(
                _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned))
            .Build(CreateTask);
        testHarness.TaskStateManager.OnReported =
            checkpointId => testHarness.Task.NotifyCheckpointCompleteAsync(checkpointId);
        Task<bool> triggered = testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(2, 2),
            CheckpointOptions.AlignedNoTimeout(
                SavepointType.Terminate(SavepointFormatType.Canonical), SavepointLocation));
        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();

        Assert.True(triggered.WaitOrTimeout());
        WaitForReport(testHarness);
        Assert.Equal(2, testHarness.TaskStateManager.NotifiedCompletedCheckpointId);
    }

    /// <summary>Not in Java, which tests this with a cluster: if the user wants it, a restored source only
    /// starts to read after the first checkpoint. Without checkpoints, it would wait forever.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void TestRestoredSourceWaitsForFirstCheckpoint(bool isCheckpointingEnabled, bool isPaused)
    {
        TaskStateSnapshot state = ExecuteAndWaitForCheckpoint(1, null, Enumerable.Range(0, NumRecords));
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.PauseSourcesUntilFirstCheckpoint, isPaused);
        if (isCheckpointingEnabled)
        {
            jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromHours(1));
        }
        using TestHarness testHarness = CreateBuilder(
                restore: new JobManagerTaskRestore(1, state), jobConfiguration: jobConfiguration)
            .Build(CreateTask);
        AddRecords(GetAndMaybeAssignSplit(testHarness), 3);
        testHarness.ProcessAll();
        bool isWaiting = isCheckpointingEnabled && isPaused;
        Assert.Equal(!isWaiting, IsRead());

        CheckpointOptions checkpointOptions = CheckpointOptions.ForCheckpointWithDefaultLocation();
        TriggerCheckpointWaitForFinish(testHarness, 2, checkpointOptions);
        testHarness.ProcessAll();
        Assert.True(IsRead());
        object first = isWaiting
            ? new CheckpointBarrier(2, 2, checkpointOptions)
            : new StreamRecord<int>(NumRecords, TimestampAssigner.NoTimestamp);
        Assert.Equal(first, testHarness.Output[0]);

        bool IsRead() => testHarness.Output.OfType<StreamRecord<int>>().Count() == 3;
    }

    /// <summary>Not in Java, where the operators are finished twice: a job that has just been restored stops,
    /// and its source still waits for the first checkpoint.</summary>
    [Fact]
    public async Task TestDrainedWhileWaitingForFirstCheckpoint()
    {
        TaskStateSnapshot state = ExecuteAndWaitForCheckpoint(1, null, Enumerable.Range(0, NumRecords));
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromHours(1));
        jobConfiguration.Set(CheckpointingOptions.PauseSourcesUntilFirstCheckpoint, true);
        var calls = new SharedReference<List<string>>([]);
        var chain = new TestChain();
        chain.Main(
                CreateFactory(_ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned)),
                IntSerializer.Instance,
                OperatorId)
            .Chain(new LifeCycleOperator(calls), IntSerializer.Instance)
            .Send();
        RunningTask<SourceOperatorStreamTask<int>> task = new StreamTaskTestHarnessBuilder(chain)
        {
            JobConfiguration = jobConfiguration,
            CollectNetworkEvents = true,
            TaskStateManager = new TestTaskStateManager(new JobManagerTaskRestore(1, state)),
        }.Run(CreateTask);
        task.WaitUntilRunning();
        task.TaskStateManager.OnReported = id => task.Task.NotifyCheckpointCompleteAsync(id);
        CheckpointOptions options = CheckpointOptions.AlignedNoTimeout(
            SavepointType.Terminate(SavepointFormatType.Canonical), SavepointLocation);
        Assert.True(
            await task.Task.TriggerCheckpointAsync(new CheckpointMetaData(2, 2), options).OrTimeout());
        await task.Completion.OrTimeout();

        Assert.Equal(["open", "watermark", "finish", "snapshot 2", "completed 2", "close"], calls.Value);
        Assert.Equal(
            [Watermark.MaxWatermark, new EndOfData(StopMode.Drain), new CheckpointBarrier(2, 2, options)],
            task.Output);
    }

    /// <summary>Not in Java, where the whole TaskManager process ends: a reader fails while it has nothing to
    /// read.</summary>
    [Fact]
    public async Task TestReaderFailsWhileTaskWaits()
    {
        var available = new SharedReference<TaskCompletionSource>(new());
        var failure = new IOException("connection lost");
        RunningTask<SourceOperatorStreamTask<int>> task =
            CreateBuilder(_ => new WaitingReader(available)).Run(CreateTask);
        task.WaitUntilRunning();
        await Task.Delay(20);
        Assert.True(task.IsAlive);

        available.Value.SetException(failure);
        Assert.Same(failure, await Record.ExceptionAsync(() => task.Completion.OrTimeout()));
        Assert.Empty(task.Output);
    }

    /// <summary>Not in Java: the records that a source task has read are those that its reader has
    /// counted.</summary>
    [Fact]
    public void TestMetricsOfSource()
    {
        var metrics = new TestTaskMetrics();
        using TestHarness testHarness =
            CreateBuilder(context => new CountingReader(context.GetMetricGroup()), metrics: metrics)
                .Build(CreateTask);
        AddRecords(GetAndMaybeAssignSplit(testHarness, endIndex: NumRecords), NumRecords);
        testHarness.ProcessAll();
        testHarness.FinishProcessing();

        Assert.Equal(NumRecords, metrics.GetCounter(MetricNames.IoNumRecordsIn));
        Assert.Equal(NumRecords, metrics.GetCounter(MetricNames.IoNumRecordsOut));
        Assert.Equal(
            Watermark.MaxWatermark.Timestamp,
            metrics.GetGauge(MetricNames.IoCurrentOutputWatermark, SourceName));
    }

    /// <summary>Not in Java: how far the source is behind the time of the clock.</summary>
    [Fact]
    public void TestEventTimeMetricsOfSource()
    {
        var metrics = new TestTaskMetrics();
        using TestHarness testHarness = CreateBuilder(
                metrics: metrics,
                watermarkStrategy: WatermarkStrategy
                    .ForGenerator(_ => new OnEventTestWatermarkGenerator<int>())
                    .WithTimestampAssigner((record, _) => 1000 * (long)record))
            .Build(CreateTask);
        AddRecords(GetAndMaybeAssignSplit(testHarness), 3);
        testHarness.ProcessAll();

        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (string gauge in new[] { MetricNames.CurrentEmitEventTimeLag, MetricNames.WatermarkLag })
        {
            // The last record is two seconds after the epoch.
            Assert.InRange(metrics.GetGauge(gauge, SourceName), now - 60_000 - 2000, now - 2000);
        }
    }

    /// <summary>Not in Java: a source without records tells the other tasks that it is idle.</summary>
    [Fact]
    public void TestIdleSource()
    {
        using TestHarness testHarness = CreateTestHarness(
            _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned, markIdleOnNoSplits: true));
        testHarness.ProcessAll();

        Assert.Equal([WatermarkStatus.Idle], testHarness.Output);
    }

    /// <summary>Not in Java: a source regularly emits markers with which the job measures its latency.
    /// </summary>
    [Fact]
    public void TestLatencyMarkers()
    {
        using TestHarness testHarness = CreateBuilder(
                _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
                executionConfig: new ExecutionConfig().SetLatencyTrackingInterval(1))
            .Build(CreateTask);
        testHarness.ProcessUntil(() => testHarness.Output.OfType<LatencyMarker>().Count() > 1);

        Assert.All(
            testHarness.Output,
            element => Assert.Equal(OperatorId, Assert.IsType<LatencyMarker>(element).OperatorId));
    }

    /// <summary>Not in Java: a batch job doesn't need the watermarks before the end of the source.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestProgressiveWatermarks(bool emitProgressiveWatermarks)
    {
        using TestHarness testHarness = CreateBuilder(
                watermarkStrategy: WatermarkStrategy
                    .ForGenerator(_ => new OnEventTestWatermarkGenerator<int>())
                    .WithTimestampAssigner((record, _) => record),
                emitProgressiveWatermarks: emitProgressiveWatermarks)
            .Build(CreateTask);
        AddRecords(GetAndMaybeAssignSplit(testHarness, endIndex: 2), 2);
        testHarness.ProcessAll();
        testHarness.FinishProcessing();

        Assert.Equal(
            emitProgressiveWatermarks
                ? [new Watermark(0), new Watermark(1), Watermark.MaxWatermark]
                : [Watermark.MaxWatermark],
            testHarness.Output.OfType<Watermark>());
    }

    /// <summary>Not in Java: a task declines a checkpoint that starts while the task is being
    /// cancelled.</summary>
    [Fact]
    public void TestCheckpointStartsWhileTaskIsCancelled()
    {
        using TestHarness testHarness = CreateBuilder(
                _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned))
            .Build<SourceOperatorStreamTask<int>>(environment => new SlowlyCancelledTask(environment));
        testHarness.ProcessAll();
        Task<bool> triggered = testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(1, 1), CheckpointOptions.ForCheckpointWithDefaultLocation());
        testHarness.Task.Cancel();

        Assert.False(triggered.WaitOrTimeout());
        Assert.Equal(1, Assert.Single(testHarness.Environment.DeclinedCheckpoints).CheckpointId);
        Assert.Equal([new CancelCheckpointMarker(1)], testHarness.Output);
    }

    /// <summary>Not in Java: the task fails as soon as it should stop for a second time with another
    /// savepoint.</summary>
    [Fact]
    public void TestOnlyOneStopWithSavepoint()
    {
        TestHarness testHarness = CreateTestHarness(
            _ => new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned));
        foreach (long checkpointId in new[] { 1, 2 })
        {
            testHarness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(checkpointId, checkpointId),
                CheckpointOptions.AlignedNoTimeout(
                    SavepointType.Terminate(SavepointFormatType.Canonical), SavepointLocation));
        }
        var failure = Assert.Throws<InvalidOperationException>(testHarness.ProcessAll);

        Assert.Equal("at most one stop-with-savepoint checkpoint at a time is allowed", failure.Message);
        Assert.Empty(testHarness.Output);
        testHarness.CleanUp(failure);
    }

    // ------------------------------------------------------------------------

    private static TaskStateSnapshot ExecuteAndWaitForCheckpoint(
        long checkpointId, TaskStateSnapshot? initialSnapshot, IEnumerable<int> expectedRecords)
    {
        using TestHarness testHarness = CreateBuilder(
                restore: initialSnapshot is null
                    ? null
                    : new JobManagerTaskRestore(checkpointId - 1, initialSnapshot))
            .Build(CreateTask);
        // Add records to the split
        AddRecords(GetAndMaybeAssignSplit(testHarness), NumRecords);

        // Process all the records.
        testHarness.ProcessAll();

        CheckpointOptions checkpointOptions = CheckpointOptions.ForCheckpointWithDefaultLocation();
        TriggerCheckpointWaitForFinish(testHarness, checkpointId, checkpointOptions);

        // Build expected output to verify the results
        Assert.Equal(
            [
                .. expectedRecords.Select(
                    record => new StreamRecord<int>(record, TimestampAssigner.NoTimestamp)),
                // Add barrier to the expected output.
                new CheckpointBarrier(checkpointId, checkpointId, checkpointOptions),
            ],
            testHarness.Output);
        Assert.Equal(checkpointId, testHarness.TaskStateManager.ReportedCheckpointId);
        return testHarness.TaskStateManager.LastReport.AcknowledgedState!;
    }

    private static void TriggerCheckpointWaitForFinish(
        TestHarness testHarness, long checkpointId, CheckpointOptions checkpointOptions)
    {
        // Trigger a checkpoint.
        Task<bool> triggered = testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(checkpointId, checkpointId), checkpointOptions);

        // Wait until the checkpoint finishes.
        // We have to mark the source reader as available here, otherwise the RunMailboxStep() call after
        // checkpoint is completed will block.
        GetReader<MockSourceReader>(testHarness).MarkAvailable();
        ProcessUntil(testHarness, triggered);
        Assert.True(triggered.WaitOrTimeout());
        ProcessUntil(testHarness, testHarness.Task.NotifyCheckpointCompleteAsync(checkpointId));
        WaitForReport(testHarness);
    }

    private static void WaitForReport(TestHarness testHarness) =>
        Assert.True(
            SpinWait.SpinUntil(() => testHarness.TaskStateManager.FirstReport.IsCompleted, 60_000));

    private static void ProcessUntil(TestHarness testHarness, Task condition)
    {
        do
        {
            testHarness.Task.RunMailboxStep();
        }
        while (!condition.IsCompleted);
    }

    private const string SourceName = "operator 0";

    private static SourceOperatorStreamTask<int> CreateTask(
        FlinkNet.Runtime.Execution.IEnvironment environment) => new(environment);

    private static SourceOperatorFactory<int, MockSourceSplit, HashSet<MockSourceSplit>> CreateFactory(
        CreateReader? createReader,
        Boundedness boundedness = Boundedness.Bounded,
        IWatermarkStrategy<int>? watermarkStrategy = null,
        bool emitProgressiveWatermarks = true) =>
        SourceOperatorFactory.Create(
            new MockSource(boundedness, createReader),
            watermarkStrategy ?? WatermarkStrategy.NoWatermarks<int>(),
            emitProgressiveWatermarks);

    private static StreamTaskTestHarnessBuilder CreateBuilder(
        CreateReader? createReader = null,
        JobManagerTaskRestore? restore = null,
        TestTaskMetrics? metrics = null,
        Configuration? jobConfiguration = null,
        ExecutionConfig? executionConfig = null,
        IWatermarkStrategy<int>? watermarkStrategy = null,
        bool emitProgressiveWatermarks = true)
    {
        var chain = new TestChain();
        chain.Main(
                CreateFactory(
                    createReader, Boundedness.Bounded, watermarkStrategy, emitProgressiveWatermarks),
                IntSerializer.Instance,
                OperatorId)
            .Send();
        return new StreamTaskTestHarnessBuilder(chain)
        {
            CollectNetworkEvents = true,
            TaskStateManager = new TestTaskStateManager(restore),
            MetricGroup = (metrics ?? new TestTaskMetrics()).Group,
            JobConfiguration = jobConfiguration ?? new Configuration(),
            ExecutionConfig = executionConfig ?? new ExecutionConfig(),
        };
    }

    private static TestHarness CreateTestHarness(CreateReader? createReader = null) =>
        CreateBuilder(createReader).Build(CreateTask);

    private static MockSourceSplit GetAndMaybeAssignSplit(
        TestHarness testHarness, int endIndex = int.MaxValue)
    {
        List<MockSourceSplit> assignedSplits = GetReader<MockSourceReader>(testHarness).AssignedSplits;
        if (assignedSplits.Count == 0)
        {
            // Prepare the source split and assign it to the source reader.
            testHarness.Task.DispatchOperatorEvent(
                OperatorId,
                new AddSplitEvent<MockSourceSplit>(
                    [new MockSourceSplit(0, 0, endIndex)], new MockSourceSplitSerializer()));
            // Run the task until the split assignment is done.
            while (assignedSplits.Count == 0)
            {
                testHarness.Task.RunMailboxStep();
            }
            // Need to mark the source reader as available for further processing.
            GetReader<MockSourceReader>(testHarness).MarkAvailable();
        }
        // The source reader already has an assigned split, just return it
        return assignedSplits[0];
    }

    private static void AddRecords(MockSourceSplit split, int numRecords)
    {
        int startingIndex = split.Index;
        for (int i = startingIndex; i < startingIndex + numRecords; i++)
        {
            split.AddRecord(i);
        }
    }

    private static T GetReader<T>(TestHarness testHarness) =>
        Assert.IsAssignableFrom<T>(
            Assert.IsType<SourceOperator<int, MockSourceSplit>>(testHarness.Task.MainOperator).SourceReader);

    private static bool IsInputAvailable(TestHarness testHarness) =>
        ((IAvailabilityProvider)testHarness.Task.InputProcessor!).IsAvailable();

    private static IEnumerable<long> GetBarriers(TestHarness testHarness) =>
        testHarness.Output.OfType<CheckpointBarrier>().Select(barrier => barrier.Id);

    // ------------- private testing classes ----------

    /// <summary>A reader that starts checkpoints itself.</summary>
    /// <param name="totalNumEvents">The number of events until the end.</param>
    /// <param name="checkpoints">The checkpoints, with the number of events before them.</param>
    private sealed class ExternallyInducedReader(
        int totalNumEvents, params (long Id, int NumEvents)[] checkpoints)
        : IExternallyInducedSourceReader<int, MockSourceSplit>
    {
        public int NumEmittedEvents { get; private set; }

        /// <summary>The checkpoints of the task, with the number of events before them.</summary>
        public List<(long Id, int NumEvents)> Checkpoints { get; } = [];

        /// <summary>The next checkpoint, or the one that the reader has just induced. The reader forgets it
        /// with the next event.</summary>
        private (long Id, int NumEvents) NextCheckpoint =>
            Array.Find(checkpoints, checkpoint => checkpoint.NumEvents >= NumEmittedEvents);

        public long? ShouldTriggerCheckpoint() =>
            NumEmittedEvents == NextCheckpoint.NumEvents && !Checkpoints.Contains(NextCheckpoint)
                ? NextCheckpoint.Id
                : null;

        public void Start()
        {
        }

        public InputStatus PollNext(IReaderOutput<int> output)
        {
            if (NumEmittedEvents == NextCheckpoint.NumEvents - 1)
            {
                NumEmittedEvents++;
                return InputStatus.NothingAvailable;
            }
            if (NumEmittedEvents < totalNumEvents)
            {
                NumEmittedEvents++;
                return InputStatus.MoreAvailable;
            }
            return InputStatus.EndOfInput;
        }

        public IList<MockSourceSplit> SnapshotState(long checkpointId)
        {
            Checkpoints.Add((checkpointId, NumEmittedEvents));
            return [];
        }

        public Task IsAvailable() => Task.CompletedTask;

        public void AddSplits(IList<MockSourceSplit> splits)
        {
        }

        public void NotifyNoMoreSplits()
        {
        }

        public void Dispose()
        {
        }
    }

    /// <summary>Still runs a mail while it is being cancelled. In a job, this can happen because another
    /// thread cancels the task.</summary>
    private sealed class SlowlyCancelledTask(FlinkNet.Runtime.Execution.IEnvironment environment)
        : SourceOperatorStreamTask<int>(environment)
    {
        protected override void CancelTask() => RunMailboxStep();
    }

    private sealed class CountingReader(ISourceReaderMetricGroup metricGroup) : MockSourceReader
    {
        public override InputStatus PollNext(IReaderOutput<int> output)
        {
            InputStatus status = base.PollNext(output);
            if (status == InputStatus.MoreAvailable)
            {
                metricGroup.IOMetricGroup.NumRecordsInCounter.Inc();
            }
            return status;
        }
    }

    /// <summary>A reader that has nothing to read.</summary>
    private sealed class WaitingReader(SharedReference<TaskCompletionSource> available) : MockSourceReader
    {
        public override InputStatus PollNext(IReaderOutput<int> output) => InputStatus.NothingAvailable;

        public override Task IsAvailable() => available.Value.Task;
    }

    /// <summary>An operator that had already finished in the checkpoint from which its task starts.</summary>
    private sealed class UnusedOperator : AbstractStreamOperator<int>, IOneInputStreamOperator<int, int>
    {
        public void ProcessElement(StreamRecord<int> element) => throw new NotSupportedException();

        public override void ProcessWatermark(Watermark mark) => throw new NotSupportedException();

        public override void Open() => throw new NotSupportedException();

        public override void Finish() => throw new NotSupportedException();

        public override void Close() => throw new NotSupportedException();
    }

    private sealed class LifeCycleOperator(SharedReference<List<string>> calls)
        : AbstractStreamOperator<int>, IOneInputStreamOperator<int, int>
    {
        public void ProcessElement(StreamRecord<int> element) => calls.Value.Add($"{element.Value}");

        public override void ProcessWatermark(Watermark mark)
        {
            calls.Value.Add("watermark");
            base.ProcessWatermark(mark);
        }

        public override void Open()
        {
            base.Open();
            calls.Value.Add("open");
        }

        public override void Finish() => calls.Value.Add("finish");

        public override void SnapshotState(IStateSnapshotContext context) =>
            calls.Value.Add($"snapshot {context.CheckpointId}");

        public override void NotifyCheckpointComplete(long checkpointId) =>
            calls.Value.Add($"completed {checkpointId}");

        public override void Close()
        {
            calls.Value.Add("close");
            base.Close();
        }
    }
}
