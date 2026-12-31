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
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Metrics.Scope;

namespace FlinkNet.Tests.Runtime.Metrics.Util;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Metric registry whose behavior can be set.</summary>
public class TestingMetricRegistry : IMetricRegistry
{
    public TestingMetricRegistry()
        : this(new Configuration())
    {
    }

    public TestingMetricRegistry(Configuration configuration) =>
        ScopeFormats = ScopeFormats.FromConfig(configuration);

    public char Delimiter { get; init; } = '.';

    public int NumberReporters { get; init; }

    public ScopeFormats ScopeFormats { get; }

    public Action<IMetric, string, AbstractMetricGroup> RegisterConsumer { get; set; } = (_, _, _) => { };

    public Action<IMetric, string, AbstractMetricGroup> UnregisterConsumer { get; set; } = (_, _, _) => { };

    public void Register(IMetric metric, string metricName, AbstractMetricGroup group) =>
        RegisterConsumer(metric, metricName, group);

    public void Unregister(IMetric metric, string metricName, AbstractMetricGroup group) =>
        UnregisterConsumer(metric, metricName, group);
}
