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

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Metric group that contains shareable pre-defined IO-related metrics. The metrics registration is
/// forwarded to the parent operator metric group.</summary>
[Internal]
public class InternalOperatorIOMetricGroup
    : ProxyMetricGroup<InternalOperatorMetricGroup>, IOperatorIOMetricGroup
{
    public InternalOperatorIOMetricGroup(InternalOperatorMetricGroup parentMetricGroup)
        : base(parentMetricGroup)
    {
        NumRecordsInCounter = Counter(MetricNames.IoNumRecordsIn);
        NumRecordsOutCounter = Counter(MetricNames.IoNumRecordsOut);
        NumRecordsInRateMeter = Meter(MetricNames.IoNumRecordsInRate, new MeterView(NumRecordsInCounter));
        NumRecordsOutRate = Meter(MetricNames.IoNumRecordsOutRate, new MeterView(NumRecordsOutCounter));
        NumBytesInCounter = Counter(MetricNames.IoNumBytesIn);
        NumBytesOutCounter = Counter(MetricNames.IoNumBytesOut);
        Meter(MetricNames.IoNumBytesInRate, new MeterView(NumBytesInCounter));
        Meter(MetricNames.IoNumBytesOutRate, new MeterView(NumBytesOutCounter));
    }

    public ICounter NumRecordsInCounter { get; }

    public ICounter NumRecordsOutCounter { get; }

    public IMeter NumRecordsInRateMeter { get; }

    public IMeter NumRecordsOutRate { get; }

    public ICounter NumBytesInCounter { get; }

    public ICounter NumBytesOutCounter { get; }

    /// <summary>Causes the containing task to use this operators input record counter.</summary>
    public void ReuseInputMetricsForTask() =>
        ParentMetricGroup.TaskIOMetricGroup.ReuseRecordsInputCounter(NumRecordsInCounter);

    /// <summary>Causes the containing task to use this operators output record counter.</summary>
    public void ReuseOutputMetricsForTask() =>
        ParentMetricGroup.TaskIOMetricGroup.ReuseRecordsOutputCounter(NumRecordsOutCounter);

    /// <summary>Causes the containing task to use this operators input bytes counter.</summary>
    public void ReuseBytesInputMetricsForTask() =>
        ParentMetricGroup.TaskIOMetricGroup.ReuseBytesInputCounter(NumBytesInCounter);

    /// <summary>Causes the containing task to use this operators output bytes counter.</summary>
    public void ReuseBytesOutputMetricsForTask() =>
        ParentMetricGroup.TaskIOMetricGroup.ReuseBytesOutputCounter(NumBytesOutCounter);
}
