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

using FlinkNet.Annotations;
using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Metric group that contains shareable pre-defined IO-related metrics. The metrics registration is forwarded
/// to the parent task metric group.
/// </summary>
public class TaskIOMetricGroup : ProxyMetricGroup<TaskMetricGroup>
{
    private const long InvalidTimestamp = -1L;

    private readonly Clock _clock;

    private readonly SumCounter _numBytesIn;

    private readonly SumCounter _numBytesOut;

    private readonly SumCounter _numRecordsIn;

    private readonly SumCounter _numRecordsOut;

    private readonly Dictionary<IntermediateResultPartitionID, ResultPartitionBytesCounter>
        _resultPartitionBytes = [];

    private volatile bool _busyTimeEnabled;

    private long _taskStartTime = InvalidTimestamp;

    private long _taskInitializeTime = InvalidTimestamp;

    private Func<int>? _mailboxSizeSupplier;

    /// <param name="parent">the group to register the metrics with</param>
    /// <param name="clock">the clock to measure with, or null for the clock of the system</param>
    public TaskIOMetricGroup(TaskMetricGroup parent, Clock? clock = null)
        : base(parent)
    {
        _clock = clock ?? SystemClock.Instance;
        _numBytesIn = Counter(MetricNames.IoNumBytesIn, new SumCounter());
        _numBytesOut = Counter(MetricNames.IoNumBytesOut, new SumCounter());
        Meter(MetricNames.IoNumBytesInRate, new MeterView(_numBytesIn));
        Meter(MetricNames.IoNumBytesOutRate, new MeterView(_numBytesOut));

        _numRecordsIn = Counter(MetricNames.IoNumRecordsIn, new SumCounter());
        _numRecordsOut = Counter(MetricNames.IoNumRecordsOut, new SumCounter());
        Meter(MetricNames.IoNumRecordsInRate, new MeterView(_numRecordsIn));
        Meter(MetricNames.IoNumRecordsOutRate, new MeterView(_numRecordsOut));

        NumBuffersOutCounter = Counter(MetricNames.IoNumBuffersOut);
        Meter(MetricNames.IoNumBuffersOutRate, new MeterView(NumBuffersOutCounter));

        IdleTimeMsPerSecond = Timer(MetricNames.TaskIdleTime);
        SoftBackPressuredTimePerSecond = Timer(MetricNames.TaskSoftBackPressuredTime);
        HardBackPressuredTimePerSecond = Timer(MetricNames.TaskHardBackPressuredTime);
        Gauge(MetricNames.TaskBackPressuredTime, () => BackPressuredTimeMsPerSecond);

        Gauge(
            MetricNames.TaskMaxSoftBackPressuredTime,
            () => SoftBackPressuredTimePerSecond.MaxSingleMeasurement);
        Gauge(
            MetricNames.TaskMaxHardBackPressuredTime,
            () => HardBackPressuredTimePerSecond.MaxSingleMeasurement);

        Gauge(MetricNames.TaskBusyTime, () => BusyTimePerSecond);

        ChangelogBusyTimeMsPerSecond = Timer(MetricNames.ChangelogBusyTime);

        Gauge(MetricNames.AccTaskBusyTime, () => AccumulatedBusyTime);
        Gauge(MetricNames.AccTaskBackPressuredTime, () => AccumulatedBackPressuredTimeMs);
        Gauge(MetricNames.AccTaskIdleTime, () => IdleTimeMsPerSecond.AccumulatedCount);

        NumFiredTimers = Counter(MetricNames.NumFiredTimers, new SimpleCounter());
        Meter(MetricNames.NumFiredTimersRate, new MeterView(NumFiredTimers));

        NumMailsProcessedCounter = new SimpleCounter();
        MailboxThroughput = Meter(MetricNames.MailboxThroughput, new MeterView(NumMailsProcessedCounter));
        MailboxLatency = Histogram(MetricNames.MailboxLatency, new DescriptiveStatisticsHistogram(60));
        MailboxSize = Gauge(
            MetricNames.MailboxSize, new FuncGauge<int>(() => _mailboxSizeSupplier?.Invoke() ?? 0));

        Counter(MetricNames.InitializationTime, new InitializationTimeCounter(this));
    }

    public IOMetrics CreateSnapshot() =>
        new(
            _numBytesIn.Count,
            _numBytesOut.Count,
            _numRecordsIn.Count,
            _numRecordsOut.Count,
            IdleTimeMsPerSecond.AccumulatedCount,
            AccumulatedBusyTime,
            AccumulatedBackPressuredTimeMs,
            _resultPartitionBytes.ToDictionary(entry => entry.Key, entry => entry.Value.CreateSnapshot()));

    // ============================================================================================
    // Getters
    // ============================================================================================

    public ICounter NumBytesInCounter => _numBytesIn;

    public ICounter NumBytesOutCounter => _numBytesOut;

    public ICounter NumRecordsInCounter => _numRecordsIn;

    public ICounter NumRecordsOutCounter => _numRecordsOut;

    public ICounter NumBuffersOutCounter { get; }

    public ICounter NumFiredTimers { get; }

    public ICounter NumMailsProcessedCounter { get; }

    public IMeter MailboxThroughput { get; }

    public IHistogram MailboxLatency { get; }

    /// <summary>The number of mails that wait, or 0 as long as there is no mailbox.</summary>
    public IGauge<int> MailboxSize { get; }

    public TimerGauge IdleTimeMsPerSecond { get; }

    public TimerGauge SoftBackPressuredTimePerSecond { get; }

    public TimerGauge HardBackPressuredTimePerSecond { get; }

    public TimerGauge ChangelogBusyTimeMsPerSecond { get; }

    public long BackPressuredTimeMsPerSecond =>
        SoftBackPressuredTimePerSecond.GetValue() + HardBackPressuredTimePerSecond.GetValue();

    public long AccumulatedBackPressuredTimeMs =>
        SoftBackPressuredTimePerSecond.AccumulatedCount + HardBackPressuredTimePerSecond.AccumulatedCount;

    /// <summary>The duration of time in milliseconds required for a task's restoring/initialization, which
    /// reaches its maximum when the task begins running and remains constant throughout the task's running.
    /// It is 0 when the task is not in initialization/running status.</summary>
    [VisibleForTesting]
    public long TaskInitializationDuration
    {
        get
        {
            if (_taskInitializeTime == InvalidTimestamp)
            {
                return 0L;
            }

            long end = _taskStartTime == InvalidTimestamp ? _clock.AbsoluteTimeMillis() : _taskStartTime;
            return end - _taskInitializeTime;
        }
    }

    [VisibleForTesting]
    internal double BusyTimePerSecond
    {
        get
        {
            double notBusyTime = IdleTimeMsPerSecond.GetValue() + BackPressuredTimeMsPerSecond;
            return _busyTimeEnabled ? 1000.0 - Math.Min(notBusyTime, 1000.0) : double.NaN;
        }
    }

    [VisibleForTesting]
    internal double AccumulatedBusyTime
    {
        get
        {
            if (!_busyTimeEnabled || _taskStartTime == InvalidTimestamp)
            {
                return double.NaN;
            }

            return Math.Max(
                _clock.AbsoluteTimeMillis()
                    - _taskStartTime
                    - IdleTimeMsPerSecond.AccumulatedCount
                    - AccumulatedBackPressuredTimeMs,
                0);
        }
    }

    public void MarkTaskStart() => _taskStartTime = _clock.AbsoluteTimeMillis();

    public void MarkTaskInitializationStarted()
    {
        if (_taskInitializeTime == InvalidTimestamp)
        {
            _taskInitializeTime = _clock.AbsoluteTimeMillis();
        }
    }

    public void SetEnableBusyTime(bool enabled) => _busyTimeEnabled = enabled;

    public void RegisterBackPressureListener(TimerGauge.IStartStopListener backPressureListener)
    {
        HardBackPressuredTimePerSecond.RegisterListener(backPressureListener);
        SoftBackPressuredTimePerSecond.RegisterListener(backPressureListener);
    }

    public void UnregisterBackPressureListener(TimerGauge.IStartStopListener backPressureListener)
    {
        HardBackPressuredTimePerSecond.UnregisterListener(backPressureListener);
        SoftBackPressuredTimePerSecond.UnregisterListener(backPressureListener);
    }

    // ============================================================================================
    // Metric Reuse
    // ============================================================================================

    public void ReuseBytesInputCounter(ICounter numBytesInCounter) =>
        _numBytesIn.AddCounter(numBytesInCounter);

    public void ReuseBytesOutputCounter(ICounter numBytesOutCounter) =>
        _numBytesOut.AddCounter(numBytesOutCounter);

    public void ReuseRecordsInputCounter(ICounter numRecordsInCounter) =>
        _numRecordsIn.AddCounter(numRecordsInCounter);

    public void ReuseRecordsOutputCounter(ICounter numRecordsOutCounter) =>
        _numRecordsOut.AddCounter(numRecordsOutCounter);

    public void RegisterResultPartitionBytesCounter(
        IntermediateResultPartitionID resultPartitionId,
        ResultPartitionBytesCounter resultPartitionBytesCounter) =>
        _resultPartitionBytes[resultPartitionId] = resultPartitionBytesCounter;

    public void RegisterMailboxSizeSupplier(Func<int> supplier) => _mailboxSizeSupplier = supplier;

    private TimerGauge Timer(string name)
    {
        var timer = new TimerGauge(_clock);
        Gauge(name, timer);
        return timer;
    }

    private void Gauge<T>(string name, Func<T> value) => Gauge(name, new FuncGauge<T>(value));

    /// <summary>A <see cref="SimpleCounter"/> that can contain other <see cref="ICounter"/>s. Its count is
    /// the sum of this counters and all contained counters.</summary>
    private sealed class SumCounter : ICounter
    {
        private readonly SimpleCounter _counter = new();

        private readonly List<ICounter> _internalCounters = [];

        public long Count
        {
            get
            {
                long sum = _counter.Count;
                foreach (ICounter counter in _internalCounters)
                {
                    sum += counter.Count;
                }
                return sum;
            }
        }

        public void AddCounter(ICounter toAdd) => _internalCounters.Add(toAdd);

        public void Inc() => _counter.Inc();

        public void Inc(long n) => _counter.Inc(n);

        public void Dec() => _counter.Dec();

        public void Dec(long n) => _counter.Dec(n);
    }

    private sealed class InitializationTimeCounter(TaskIOMetricGroup metrics) : ICounter
    {
        public long Count => metrics.TaskInitializationDuration;

        public void Inc()
        {
        }

        public void Inc(long n)
        {
        }

        public void Dec()
        {
        }

        public void Dec(long n)
        {
        }
    }
}
