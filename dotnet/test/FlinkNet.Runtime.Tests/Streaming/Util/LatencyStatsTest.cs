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

using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Util;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Tests for the <see cref="LatencyStats"/>.</summary>
public class LatencyStatsTest
{
    private readonly OperatorID _operatorId = new();

    private readonly OperatorID _sourceId1 = new();

    private readonly OperatorID _sourceId2 = new();

    [Fact]
    public void TestLatencyStatsSingle() =>
        TestLatencyStats(LatencyStats.Granularity.Single, ("", 5));

    [Fact]
    public void TestLatencyStatsOperator() =>
        TestLatencyStats(
            LatencyStats.Granularity.Operator,
            ($"source_id.{_sourceId1}.", 3),
            ($"source_id.{_sourceId2}.", 2));

    [Fact]
    public void TestLatencyStatsSubtask() =>
        TestLatencyStats(
            LatencyStats.Granularity.Subtask,
            ($"source_id.{_sourceId1}.source_subtask_index.0.", 2),
            ($"source_id.{_sourceId1}.source_subtask_index.1.", 1),
            ($"source_id.{_sourceId2}.source_subtask_index.2.", 1),
            ($"source_id.{_sourceId2}.source_subtask_index.3.", 1));

    private void TestLatencyStats(
        LatencyStats.Granularity granularity, params (string Source, long Count)[] expected)
    {
        var histograms = new List<(string Name, IHistogram Histogram)>();
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, metricName, group) =>
                histograms.Add((group.GetMetricIdentifier(metricName), (IHistogram)metric)),
        };
        var parentGroup = new GenericMetricGroup(registry, null, "parent");
        var latencyStats = new LatencyStats(
            parentGroup, MetricOptions.LatencyHistorySize.DefaultValue, 64, _operatorId, granularity);

        long markedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1000;
        latencyStats.ReportLatency(new LatencyMarker(markedTime, _sourceId1, 0));
        latencyStats.ReportLatency(new LatencyMarker(markedTime, _sourceId1, 0));
        latencyStats.ReportLatency(new LatencyMarker(markedTime, _sourceId1, 1));
        latencyStats.ReportLatency(new LatencyMarker(markedTime, _sourceId2, 2));
        latencyStats.ReportLatency(new LatencyMarker(markedTime, _sourceId2, 3));

        Assert.Equal(
            expected.Select(source => (
                $"parent.{source.Source}operator_id.{_operatorId}.operator_subtask_index.64.latency",
                source.Count)),
            histograms.Select(histogram => (histogram.Name, histogram.Histogram.Count)));
        Assert.All(
            histograms,
            histogram => Assert.InRange(histogram.Histogram.GetStatistics().Min, 1000, 600_000));
    }
}
