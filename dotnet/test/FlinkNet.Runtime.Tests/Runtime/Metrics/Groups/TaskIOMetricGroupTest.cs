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

using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

/// <summary>Tests for the <see cref="TaskIOMetricGroup"/>.</summary>
public class TaskIOMetricGroupTest
{
    private readonly ManualClock _clock = new(42_000_000);

    private readonly TaskIOMetricGroup _taskIO;

    public TaskIOMetricGroupTest() =>
        _taskIO = new TaskIOMetricGroup(
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup(), _clock);

    [Fact]
    public void TestTaskIOMetricGroup()
    {
        // test initializing time
        const long InitializationTime = 100L;
        Assert.Equal(0L, _taskIO.TaskInitializationDuration);
        _taskIO.MarkTaskInitializationStarted();
        AdvanceTime(InitializationTime);
        Assert.Equal(InitializationTime, _taskIO.TaskInitializationDuration);
        _taskIO.MarkTaskStart();
        Assert.Equal(InitializationTime, _taskIO.TaskInitializationDuration);

        // not in Java: without the setting or before the start, the busy time is unknown
        Assert.Equal(double.NaN, _taskIO.BusyTimePerSecond);
        Assert.Equal(double.NaN, _taskIO.AccumulatedBusyTime);
        _taskIO.SetEnableBusyTime(true);
        _taskIO.MarkTaskStart();
        long startTime = _clock.AbsoluteTimeMillis();

        // test initializing time remains unchanged after running
        AdvanceTime(200);
        Assert.Equal(InitializationTime, _taskIO.TaskInitializationDuration);

        // test counter forwarding
        var c1 = new SimpleCounter();
        c1.Inc(32L);
        var c2 = new SimpleCounter();
        c2.Inc(64L);
        _taskIO.ReuseRecordsInputCounter(c1);
        _taskIO.ReuseRecordsOutputCounter(c2);
        Assert.Equal(32L, _taskIO.NumRecordsInCounter.Count);
        Assert.Equal(64L, _taskIO.NumRecordsOutCounter.Count);

        _taskIO.NumBytesInCounter.Inc(100L);
        _taskIO.NumBytesOutCounter.Inc(250L);
        _taskIO.NumBuffersOutCounter.Inc(3L);
        // not in Java
        _taskIO.ReuseBytesInputCounter(c1);
        _taskIO.ReuseBytesOutputCounter(c2);
        Assert.Equal(132L, _taskIO.NumBytesInCounter.Count);
        Assert.Equal(314L, _taskIO.NumBytesOutCounter.Count);
        Assert.Equal(3L, _taskIO.NumBuffersOutCounter.Count);

        const long SoftSleepTime = 2L;
        _taskIO.IdleTimeMsPerSecond.MarkStart();
        Measure(_taskIO.SoftBackPressuredTimePerSecond, SoftSleepTime);
        _taskIO.IdleTimeMsPerSecond.MarkEnd();
        const long HardSleepTime = 4L;
        Measure(_taskIO.HardBackPressuredTimePerSecond, HardSleepTime);
        const long IOSleepTime = 3L;
        Measure(_taskIO.ChangelogBusyTimeMsPerSecond, IOSleepTime);

        Assert.Equal(SoftSleepTime + HardSleepTime, _taskIO.AccumulatedBackPressuredTimeMs);
        Assert.Equal(
            _clock.AbsoluteTimeMillis()
                - startTime
                - _taskIO.IdleTimeMsPerSecond.AccumulatedCount
                - _taskIO.AccumulatedBackPressuredTimeMs,
            _taskIO.AccumulatedBusyTime);
        Assert.Equal(SoftSleepTime, _taskIO.IdleTimeMsPerSecond.Count);
        Assert.Equal(SoftSleepTime, _taskIO.SoftBackPressuredTimePerSecond.Count);
        Assert.Equal(HardSleepTime, _taskIO.HardBackPressuredTimePerSecond.Count);
        Assert.Equal(IOSleepTime, _taskIO.ChangelogBusyTimeMsPerSecond.Count);

        // test IOMetrics instantiation
        IOMetrics io = _taskIO.CreateSnapshot();
        Assert.Equal(32L, io.NumRecordsIn);
        Assert.Equal(64L, io.NumRecordsOut);
        Assert.Equal(132L, io.NumBytesIn);
        Assert.Equal(314L, io.NumBytesOut);
        Assert.Equal(SoftSleepTime, io.AccumulateIdleTime);
        Assert.Equal(SoftSleepTime + HardSleepTime, io.AccumulateBackPressuredTime);
        Assert.Equal(_taskIO.AccumulatedBusyTime, io.AccumulateBusyTime);
        Assert.Empty(io.ResultPartitionBytes!);
    }

    [Fact]
    public void TestResultPartitionBytesMetrics()
    {
        var c1 = new ResultPartitionBytesCounter(2);
        var c2 = new ResultPartitionBytesCounter(2);
        c1.Inc(0, 32L);
        c1.Inc(1, 64L);
        c2.IncAll(128L);

        var resultPartitionID1 = new IntermediateResultPartitionID();
        var resultPartitionID2 = new IntermediateResultPartitionID();
        _taskIO.RegisterResultPartitionBytesCounter(resultPartitionID1, c1);
        _taskIO.RegisterResultPartitionBytesCounter(resultPartitionID2, c2);

        IReadOnlyDictionary<IntermediateResultPartitionID, ResultPartitionBytes> resultPartitionBytes =
            _taskIO.CreateSnapshot().ResultPartitionBytes!;

        Assert.Equal(2, resultPartitionBytes.Count);
        Assert.Equal(new[] { 32L, 64L }, resultPartitionBytes[resultPartitionID1].SubpartitionBytes);
        Assert.Equal(new[] { 128L, 128L }, resultPartitionBytes[resultPartitionID2].SubpartitionBytes);
    }

    [Fact]
    public void TestConsistencyOfTime()
    {
        _taskIO.SetEnableBusyTime(true);
        _taskIO.MarkTaskStart();

        Measure(_taskIO.SoftBackPressuredTimePerSecond, 100L);
        Measure(_taskIO.HardBackPressuredTimePerSecond, 200L);
        Measure(_taskIO.ChangelogBusyTimeMsPerSecond, 300L);
        Measure(_taskIO.IdleTimeMsPerSecond, 200L);

        Assert.Equal(100L, _taskIO.SoftBackPressuredTimePerSecond.AccumulatedCount);
        Assert.Equal(200L, _taskIO.HardBackPressuredTimePerSecond.AccumulatedCount);
        Assert.Equal(300L, _taskIO.ChangelogBusyTimeMsPerSecond.AccumulatedCount);
        Assert.Equal(200L, _taskIO.IdleTimeMsPerSecond.AccumulatedCount);

        // busy time = total time - idle time - backpressure time.
        Assert.Equal(800L - 300L - 200L, _taskIO.AccumulatedBusyTime);
    }

    /// <summary>Not in Java: the metrics that a reporter gets.</summary>
    [Fact]
    public void TestRegisteredMetrics()
    {
        var task = new RecordingTaskMetricGroup();
        Dictionary<string, IMetric> metrics = task.Metrics;
        var taskIO = new TaskIOMetricGroup(task, _clock);
        taskIO.SetEnableBusyTime(true);
        taskIO.MarkTaskInitializationStarted();
        AdvanceTime(7);
        taskIO.MarkTaskStart();
        Measure(taskIO.IdleTimeMsPerSecond, 500);
        Measure(taskIO.SoftBackPressuredTimePerSecond, 1000);
        Measure(taskIO.HardBackPressuredTimePerSecond, 1500);
        AdvanceTime(2000);
        foreach (TimerGauge timer in metrics.Values.OfType<TimerGauge>())
        {
            timer.Update();
        }
        taskIO.NumRecordsInCounter.Inc(5);
        taskIO.MailboxLatency.Update(6);
        int mailboxSize = 0;
        Assert.Equal(0, taskIO.MailboxSize.GetValue());
        taskIO.RegisterMailboxSizeSupplier(() => mailboxSize);
        mailboxSize = 8;
        taskIO.NumMailsProcessedCounter.Inc(9);
        Assert.Equal(9, taskIO.MailboxThroughput.Count);

        Assert.Equal(
            [
                "accumulateBackPressuredTimeMs=2500",
                "accumulateBusyTimeMs=2000",
                "accumulateIdleTimeMs=500",
                "backPressuredTimeMsPerSecond=500",
                "busyTimeMsPerSecond=400",
                "changelogBusyTimeMsPerSecond=0",
                "hardBackPressuredTimeMsPerSecond=300",
                "idleTimeMsPerSecond=100",
                "initializationTime=7",
                "mailboxLatencyMs=1",
                "mailboxMailsPerSecond=0",
                "mailboxQueueSize=8",
                "maxHardBackPressureTimeMs=1500",
                "maxSoftBackPressureTimeMs=1000",
                "numBuffersOut=0",
                "numBuffersOutPerSecond=0",
                "numBytesIn=0",
                "numBytesInPerSecond=0",
                "numBytesOut=0",
                "numBytesOutPerSecond=0",
                "numFiredTimers=0",
                "numFiredTimersPerSecond=0",
                "numRecordsIn=5",
                "numRecordsInPerSecond=0",
                "numRecordsOut=0",
                "numRecordsOutPerSecond=0",
                "softBackPressuredTimeMsPerSecond=200",
            ],
            metrics.OrderBy(metric => metric.Key, StringComparer.Ordinal).Select(metric =>
                FormattableString.Invariant($"{metric.Key}={GetValue(metric.Value)}")).ToList());
    }

    /// <summary>Not in Java: only the first initialization counts.</summary>
    [Fact]
    public void TestInitializationStartedTwice()
    {
        _taskIO.MarkTaskInitializationStarted();
        AdvanceTime(5);
        _taskIO.MarkTaskInitializationStarted();
        AdvanceTime(3);
        Assert.Equal(8L, _taskIO.TaskInitializationDuration);
    }

    /// <summary>Not in Java: a listener is told about both kinds of back pressure.</summary>
    [Fact]
    public void TestBackPressureListener()
    {
        var recorder = new RecordingListener();
        _taskIO.RegisterBackPressureListener(recorder);

        Measure(_taskIO.SoftBackPressuredTimePerSecond, 1);
        Measure(_taskIO.IdleTimeMsPerSecond, 1);
        Assert.Equal(["start", "end"], recorder.Calls);
        Measure(_taskIO.HardBackPressuredTimePerSecond, 1);
        Assert.Equal(["start", "end", "start", "end"], recorder.Calls);

        _taskIO.UnregisterBackPressureListener(recorder);
        Measure(_taskIO.SoftBackPressuredTimePerSecond, 1);
        Measure(_taskIO.HardBackPressuredTimePerSecond, 1);
        Assert.Equal(4, recorder.Calls.Count);
    }

    /// <summary>Not in Java: a counter that contains others can also be used itself.</summary>
    [Fact]
    public void TestSumOfCounters()
    {
        var contained = new SimpleCounter();
        contained.Inc(100);
        ICounter counter = _taskIO.NumRecordsInCounter;
        _taskIO.ReuseRecordsInputCounter(contained);

        counter.Inc(10);
        counter.Inc();
        counter.Dec(5);
        counter.Dec();

        Assert.Equal(105, counter.Count);
        Assert.Equal(100, contained.Count);
    }

    private static object? GetValue(IMetric metric) => metric switch
    {
        ICounter counter => counter.Count,
        IMeter meter => meter.Rate,
        IGauge<long> gauge => gauge.GetValue(),
        IGauge<double> gauge => gauge.GetValue(),
        IGauge<int> gauge => gauge.GetValue(),
        IHistogram histogram => histogram.Count,
        _ => null,
    };

    private void Measure(TimerGauge timer, long milliseconds)
    {
        timer.MarkStart();
        AdvanceTime(milliseconds);
        timer.MarkEnd();
    }

    private void AdvanceTime(long milliseconds) =>
        _clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));

    private sealed class RecordingTaskMetricGroup()
        : TaskMetricGroup(
            NoOpMetricRegistry.Instance,
            UnregisteredMetricGroups.CreateUnregisteredTaskManagerJobMetricGroup(),
            ExecutionAttemptID.RandomId(),
            "task")
    {
        public Dictionary<string, IMetric> Metrics { get; } = [];

        protected override void AddMetric(string name, IMetric? metric) => Metrics[name] = metric!;
    }

    private sealed class RecordingListener : TimerGauge.IStartStopListener
    {
        public List<string> Calls { get; } = [];

        public void MarkStart() => Calls.Add("start");

        public void MarkEnd() => Calls.Add("end");
    }
}
