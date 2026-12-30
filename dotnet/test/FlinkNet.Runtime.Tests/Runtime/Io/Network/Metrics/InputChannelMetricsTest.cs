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
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Metrics;

/// <summary>Not in Java: tests for <see cref="InputChannelMetrics"/>.</summary>
public class InputChannelMetricsTest
{
    /// <summary>There are two groups with the same metrics, the current ones and those of older
    /// versions.</summary>
    [Fact]
    public void TestSeveralGroups()
    {
        var metrics = new Dictionary<string, IMetric>[] { [], [] };
        var channelMetrics = new InputChannelMetrics(
            new RecordingMetricGroup(metrics[0]), new RecordingMetricGroup(metrics[1]));

        channelMetrics.NumBytesInLocalCounter.Inc(10);
        channelMetrics.NumBytesInLocalCounter.Inc();
        channelMetrics.NumBytesInLocalCounter.Dec(5);
        channelMetrics.NumBytesInLocalCounter.Dec();

        Assert.Equal(5, channelMetrics.NumBytesInLocalCounter.Count);
        Assert.All(metrics, group => Assert.Equal(5, ((ICounter)group["numBytesInLocal"]).Count));
        Assert.All(metrics, group => Assert.IsType<MeterView>(group["numBytesInLocalPerSecond"]));
    }

    [Fact]
    public void TestWithoutGroup() => Assert.Throws<ArgumentException>(() => new InputChannelMetrics());
}
