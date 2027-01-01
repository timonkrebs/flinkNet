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
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Special <see cref="IMetricGroup"/> representing the reader of a source.</summary>
[Internal]
public class InternalSourceReaderMetricGroup : ProxyMetricGroup<IMetricGroup>, ISourceReaderMetricGroup
{
    public const long Undefined = -1L;

    private const long Active = long.MaxValue;

    private readonly Clock _clock;

    private long _lastWatermark;

    private long _lastEventTime = TimestampAssigner.NoTimestamp;

    private long _idleStartTime = Active;

    private bool _firstWatermark = true;

    private long _currentMaxDesiredWatermark;

    private bool _firstDesiredWatermark = true;

    [VisibleForTesting]
    internal InternalSourceReaderMetricGroup(
        IMetricGroup parentMetricGroup, IOperatorIOMetricGroup operatorIOMetricGroup, Clock clock)
        : base(parentMetricGroup)
    {
        NumRecordsInErrorsCounter = parentMetricGroup.Counter(MetricNames.NumRecordsInErrors);
        IOMetricGroup = operatorIOMetricGroup;
        _clock = clock;
        parentMetricGroup.Gauge(MetricNames.SourceIdleTime, new FuncGauge<long>(GetIdleTime));
        parentMetricGroup.Gauge(MetricNames.CurrentEmitEventTimeLag, new FuncGauge<long>(GetEmitTimeLag));
    }

    public static InternalSourceReaderMetricGroup Wrap(IOperatorMetricGroup operatorMetricGroup) =>
        new(operatorMetricGroup, operatorMetricGroup.IOMetricGroup, SystemClock.Instance);

    public ICounter NumRecordsInErrorsCounter { get; }

    public void SetPendingBytesGauge(IGauge<long> pendingBytesGauge) =>
        Gauge(MetricNames.PendingBytes, pendingBytesGauge);

    public void SetPendingRecordsGauge(IGauge<long> pendingRecordsGauge) =>
        Gauge(MetricNames.PendingRecords, pendingRecordsGauge);

    public IOperatorIOMetricGroup IOMetricGroup { get; }

    /// <summary>
    /// Called when a new record was emitted with the given timestamp.
    /// <see cref="TimestampAssigner.NoTimestamp"/> should be indicated that the record did not have a
    /// timestamp.
    ///
    /// <para>Note this function should be called before the actual record is emitted such that chained
    /// processing does not influence the statistics.</para>
    /// </summary>
    public void RecordEmitted(long timestamp)
    {
        _idleStartTime = Active;
        _lastEventTime = timestamp;
    }

    public void IdlingStarted()
    {
        if (_idleStartTime == Active)
        {
            _idleStartTime = _clock.AbsoluteTimeMillis();
        }
    }

    /// <summary>
    /// Called when a watermark was emitted.
    ///
    /// <para>Note this function should be called before the actual watermark is emitted such that chained
    /// processing does not influence the statistics.</para>
    /// </summary>
    public void WatermarkEmitted(long watermark)
    {
        if (watermark == Watermark.MaxWatermark.Timestamp)
        {
            return;
        }
        _lastWatermark = watermark;
        if (_firstWatermark)
        {
            ParentMetricGroup.Gauge(MetricNames.WatermarkLag, new FuncGauge<long>(GetWatermarkLag));
            _firstWatermark = false;
        }
    }

    public void UpdateMaxDesiredWatermark(long currentMaxDesiredWatermark)
    {
        _currentMaxDesiredWatermark = currentMaxDesiredWatermark;
        if (_firstDesiredWatermark)
        {
            ParentMetricGroup.Gauge(
                MetricNames.WatermarkAlignmentDrift,
                new FuncGauge<long>(() => _lastWatermark - _currentMaxDesiredWatermark));
            _firstDesiredWatermark = false;
        }
    }

    private long GetIdleTime()
    {
        long idleStartTime = _idleStartTime;
        return idleStartTime == Active ? 0 : _clock.AbsoluteTimeMillis() - idleStartTime;
    }

    /// <summary>This is a rough approximation. If the source is busy, we assume that <c>emit time ==
    /// now()</c>. If it's idling, we just take the time it started idling as the last emit time.</summary>
    private long GetLastEmitTime()
    {
        long idleStartTime = _idleStartTime;
        return idleStartTime == Active ? _clock.AbsoluteTimeMillis() : idleStartTime;
    }

    private long GetEmitTimeLag()
    {
        long lastEventTime = _lastEventTime;
        return lastEventTime == TimestampAssigner.NoTimestamp ? Undefined : GetLastEmitTime() - lastEventTime;
    }

    private long GetWatermarkLag() => GetLastEmitTime() - _lastWatermark;
}
