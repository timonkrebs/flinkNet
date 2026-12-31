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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util.Clocks;
using static System.FormattableString;

namespace FlinkNet.Streaming.Util;

/// <summary>
/// The <see cref="LatencyStats"/> objects are used to track and report on the behavior of latencies across
/// measurements.
/// </summary>
/// <param name="metricGroup">the group to register the histograms with</param>
/// <param name="historySize">the number of latencies that a histogram keeps</param>
/// <param name="subtaskIndex">the index of the subtask that measures the latencies</param>
/// <param name="operatorId">the operator that measures the latencies</param>
/// <param name="granularity">which latencies belong to the same histogram</param>
public class LatencyStats(
    IMetricGroup metricGroup,
    int historySize,
    int subtaskIndex,
    OperatorID operatorId,
    LatencyStats.Granularity granularity)
{
    /// <summary>The histograms by the operator and the subtask of the source, as far as they are
    /// distinguished.</summary>
    private readonly Dictionary<(OperatorID?, int), DescriptiveStatisticsHistogram> _latencyStats = [];

    /// <summary>
    /// Granularity for latency metrics.
    ///
    /// <para>PORT NOTE: Java's names contain capital letters only. The names of the option are not case
    /// sensitive.</para>
    /// </summary>
    public enum Granularity
    {
        /// <summary>One histogram for all sources.</summary>
        Single,

        /// <summary>One histogram for each source.</summary>
        Operator,

        /// <summary>One histogram for each subtask of each source.</summary>
        Subtask,
    }

    public void ReportLatency(LatencyMarker marker)
    {
        (OperatorID?, int) source = granularity switch
        {
            Granularity.Single => (null, 0),
            Granularity.Operator => (marker.OperatorId, 0),
            _ => (marker.OperatorId, marker.SubtaskIndex),
        };

        if (!_latencyStats.TryGetValue(source, out DescriptiveStatisticsHistogram? latencyHistogram))
        {
            latencyHistogram = new DescriptiveStatisticsHistogram(historySize);
            _latencyStats.Add(source, latencyHistogram);
            CreateSourceMetricGroups(marker)
                .AddGroup("operator_id", operatorId.ToString())
                .AddGroup("operator_subtask_index", Invariant($"{subtaskIndex}"))
                .Histogram("latency", latencyHistogram);
        }

        latencyHistogram.Update(SystemClock.Instance.AbsoluteTimeMillis() - marker.MarkedTime);
    }

    private IMetricGroup CreateSourceMetricGroups(LatencyMarker marker)
    {
        if (granularity == Granularity.Single)
        {
            return metricGroup;
        }
        IMetricGroup sourceGroup = metricGroup.AddGroup("source_id", marker.OperatorId.ToString());
        return granularity == Granularity.Operator
            ? sourceGroup
            : sourceGroup.AddGroup("source_subtask_index", Invariant($"{marker.SubtaskIndex}"));
    }
}
