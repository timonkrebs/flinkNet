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
using FlinkNet.Metrics.Groups;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Special <see cref="IMetricGroup"/> representing a split of a source.</summary>
[Internal]
public class InternalSourceSplitMetricGroup : ProxyMetricGroup<IMetricGroup>, ISourceSplitMetricGroup
{
    private const string Split = "split";

    private const string Watermark = "watermark";

    private const long SplitNotStarted = -1;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(InternalSourceSplitMetricGroup));

    private readonly TimerGauge _pausedTimePerSecond;

    private readonly TimerGauge _idleTimePerSecond;

    private readonly Func<long> _currentWatermark;

    private readonly Clock _clock;

    private readonly string _splitId;

    /// <summary>Is also read by the threads that report metrics.</summary>
    private long _splitStartTime = SplitNotStarted;

    private InternalSourceSplitMetricGroup(
        IMetricGroup parentMetricGroup, Clock clock, string splitId, Func<long> currentWatermark)
        : base(parentMetricGroup)
    {
        _clock = clock;
        _splitId = splitId;
        _currentWatermark = currentWatermark;
        _pausedTimePerSecond = new TimerGauge(clock);
        _idleTimePerSecond = new TimerGauge(clock);

        IMetricGroup group = parentMetricGroup.AddGroup(Split, splitId).AddGroup(Watermark);
        SplitWatermarkMetricGroup = group;
        group.Gauge(MetricNames.SplitPausedTime, _pausedTimePerSecond);
        group.Gauge(MetricNames.SplitIdleTime, _idleTimePerSecond);
        group.Gauge(MetricNames.SplitActiveTime, new FuncGauge<double>(() => ActiveTimePerSecond));
        group.Gauge(MetricNames.AccSplitPausedTime, new FuncGauge<long>(() => AccumulatedPausedTime));
        group.Gauge(MetricNames.AccSplitActiveTime, new FuncGauge<double>(() => AccumulatedActiveTime));
        group.Gauge(MetricNames.AccSplitIdleTime, new FuncGauge<long>(() => AccumulatedIdleTime));
        group.Gauge(MetricNames.SplitCurrentWatermark, new FuncGauge<long>(currentWatermark));
    }

    /// <summary>Creates the group for a split.</summary>
    /// <param name="operatorMetricGroup">The group of the operator that reads the split.</param>
    /// <param name="clock">The clock to measure times.</param>
    /// <param name="splitId">The ID of the split.</param>
    /// <param name="currentWatermark">Returns the current watermark of the split. It is called by the threads
    /// that report metrics.</param>
    public static InternalSourceSplitMetricGroup Wrap(
        IOperatorMetricGroup operatorMetricGroup, Clock clock, string splitId, Func<long> currentWatermark) =>
        new(operatorMetricGroup, clock, splitId, currentWatermark);

    public void MarkSplitStart() => _splitStartTime = _clock.AbsoluteTimeMillis();

    public void MaybeMarkSplitStart()
    {
        if (_splitStartTime == SplitNotStarted)
        {
            MarkSplitStart();
        }
    }

    public long CurrentWatermark => _currentWatermark();

    public void MarkPaused()
    {
        MaybeMarkSplitStart();
        if (IsIdle)
        {
            // If a split got paused it means it emitted records, hence it shouldn't be considered idle
            // anymore
            MarkNotIdle();
            Log.LogWarning("[{SplitId}] Split marked paused while still idle", _splitId);
        }
        _pausedTimePerSecond.MarkStart();
    }

    public void MarkIdle()
    {
        MaybeMarkSplitStart();
        if (IsPaused)
        {
            // If a split is marked idle, it has no records to emit. hence it shouldn't be considered paused
            // anymore
            MarkNotPaused();
            Log.LogWarning("[{SplitId}] Split marked idle while still paused", _splitId);
        }
        _idleTimePerSecond.MarkStart();
    }

    public void MarkNotPaused()
    {
        MaybeMarkSplitStart();
        _pausedTimePerSecond.MarkEnd();
    }

    public void MarkNotIdle()
    {
        MaybeMarkSplitStart();
        _idleTimePerSecond.MarkEnd();
    }

    public double ActiveTimePerSecond =>
        _splitStartTime == SplitNotStarted
            ? 0
            : Math.Max(1000.0 - PausedTimePerSecond - IdleTimePerSecond, 0);

    public double AccumulatedActiveTime
    {
        get
        {
            long splitStartTime = _splitStartTime;
            return splitStartTime == SplitNotStarted
                ? 0
                : Math.Max(
                    _clock.AbsoluteTimeMillis()
                        - splitStartTime
                        - AccumulatedPausedTime
                        - AccumulatedIdleTime,
                    0);
        }
    }

    public long AccumulatedIdleTime => _idleTimePerSecond.AccumulatedCount;

    public long IdleTimePerSecond => _idleTimePerSecond.GetValue();

    public long PausedTimePerSecond => _pausedTimePerSecond.GetValue();

    public long AccumulatedPausedTime => _pausedTimePerSecond.AccumulatedCount;

    public bool IsPaused => _pausedTimePerSecond.IsMeasuring;

    public bool IsIdle => _idleTimePerSecond.IsMeasuring;

    public bool IsActive => !IsPaused && !IsIdle;

    public void OnSplitFinished()
    {
        if (SplitWatermarkMetricGroup is AbstractMetricGroup group)
        {
            group.Close();
        }
        else
        {
            Log.LogWarning(
                "Split watermark metric group can not be closed, expecting an instance of "
                    + "AbstractMetricGroup but got: {MetricGroup}",
                SplitWatermarkMetricGroup.GetType());
        }
    }

    [VisibleForTesting]
    internal IMetricGroup SplitWatermarkMetricGroup { get; }

    [VisibleForTesting]
    internal void UpdateTimers()
    {
        _idleTimePerSecond.Update();
        _pausedTimePerSecond.Update();
    }
}
