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
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

/// <summary>Tests for the <see cref="InternalSourceReaderMetricGroup"/>. Java tests it together with the
/// sources of whole jobs.</summary>
public class InternalSourceReaderMetricGroupTest
{
    private readonly Dictionary<string, IMetric> _metrics = [];

    private readonly ManualClock _clock = new(1_000_000_000_000);

    private readonly InternalSourceReaderMetricGroup _metricGroup;

    public InternalSourceReaderMetricGroupTest() =>
        _metricGroup = new InternalSourceReaderMetricGroup(
            new RecordingMetricGroup(_metrics),
            UnregisteredMetricsGroup.CreateOperatorIOMetricGroup(),
            _clock);

    private void Advance(long milliseconds) => _clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));

    private long GetGauge(string name) =>
        Assert.IsAssignableFrom<IGauge<long>>(_metrics[name]).GetValue();

    [Fact]
    public void TestIdleTime()
    {
        Assert.Equal(0, GetGauge(MetricNames.SourceIdleTime));
        _metricGroup.IdlingStarted();
        Advance(5);
        // The source is still idle.
        _metricGroup.IdlingStarted();
        Advance(7);
        Assert.Equal(12, GetGauge(MetricNames.SourceIdleTime));

        _metricGroup.RecordEmitted(1);
        Advance(3);
        Assert.Equal(0, GetGauge(MetricNames.SourceIdleTime));
        _metricGroup.IdlingStarted();
        Advance(2);
        Assert.Equal(2, GetGauge(MetricNames.SourceIdleTime));
    }

    [Fact]
    public void TestEmitTimeLag()
    {
        long now = _clock.AbsoluteTimeMillis();
        Assert.Equal(
            InternalSourceReaderMetricGroup.Undefined, GetGauge(MetricNames.CurrentEmitEventTimeLag));
        _metricGroup.RecordEmitted(TimestampAssigner.NoTimestamp);
        Assert.Equal(
            InternalSourceReaderMetricGroup.Undefined, GetGauge(MetricNames.CurrentEmitEventTimeLag));

        _metricGroup.RecordEmitted(now - 100);
        Advance(10);
        Assert.Equal(110, GetGauge(MetricNames.CurrentEmitEventTimeLag));
        // The lag doesn't grow while the source has no records.
        _metricGroup.IdlingStarted();
        Advance(50);
        Assert.Equal(110, GetGauge(MetricNames.CurrentEmitEventTimeLag));
    }

    [Fact]
    public void TestWatermarkLag()
    {
        long now = _clock.AbsoluteTimeMillis();
        _metricGroup.WatermarkEmitted(long.MaxValue);
        Assert.DoesNotContain(MetricNames.WatermarkLag, _metrics.Keys);

        _metricGroup.WatermarkEmitted(now - 100);
        Assert.Equal(100, GetGauge(MetricNames.WatermarkLag));
        _metricGroup.WatermarkEmitted(now - 20);
        Assert.Equal(20, GetGauge(MetricNames.WatermarkLag));
        _metricGroup.WatermarkEmitted(long.MaxValue);
        Assert.Equal(20, GetGauge(MetricNames.WatermarkLag));
    }

    [Fact]
    public void TestWatermarkAlignmentDrift()
    {
        Assert.DoesNotContain(MetricNames.WatermarkAlignmentDrift, _metrics.Keys);
        _metricGroup.WatermarkEmitted(100);
        _metricGroup.UpdateMaxDesiredWatermark(90);
        Assert.Equal(10, GetGauge(MetricNames.WatermarkAlignmentDrift));
        _metricGroup.UpdateMaxDesiredWatermark(120);
        Assert.Equal(-20, GetGauge(MetricNames.WatermarkAlignmentDrift));
    }

    [Fact]
    public void TestMetricsOfReader()
    {
        _metricGroup.NumRecordsInErrorsCounter.Inc(3);
        _metricGroup.SetPendingBytesGauge(new FuncGauge<long>(() => 4));
        _metricGroup.SetPendingRecordsGauge(new FuncGauge<long>(() => 5));

        Assert.Equal(3, Assert.IsAssignableFrom<ICounter>(_metrics[MetricNames.NumRecordsInErrors]).Count);
        Assert.Equal(4, GetGauge(MetricNames.PendingBytes));
        Assert.Equal(5, GetGauge(MetricNames.PendingRecords));
    }
}
