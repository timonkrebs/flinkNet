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

using FlinkNet.Streaming.Runtime.Metrics;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Metrics;

/// <summary>Tests for the <see cref="WatermarkGauge"/> and the <see cref="MinWatermarkGauge"/>.</summary>
public class WatermarkGaugeTest
{
    [Fact]
    public void TestSetCurrentLowWatermark()
    {
        var metric = new WatermarkGauge();
        Assert.Equal(long.MinValue, metric.GetValue());

        metric.SetCurrentWatermark(64);
        Assert.Equal(64L, metric.GetValue());
    }

    /// <summary>In Java in <c>MinWatermarkGaugeTest</c>.</summary>
    [Fact]
    public void TestMinWatermarkGauge()
    {
        var metric1 = new WatermarkGauge();
        var metric2 = new WatermarkGauge();
        var metric = new MinWatermarkGauge(metric1, metric2);
        Assert.Equal(long.MinValue, metric.GetValue());

        metric1.SetCurrentWatermark(1);
        Assert.Equal(long.MinValue, metric.GetValue());

        metric2.SetCurrentWatermark(2);
        Assert.Equal(1L, metric.GetValue());

        metric1.SetCurrentWatermark(3);
        Assert.Equal(2L, metric.GetValue());

        Assert.Throws<ArgumentOutOfRangeException>(() => new MinWatermarkGauge());
    }
}
