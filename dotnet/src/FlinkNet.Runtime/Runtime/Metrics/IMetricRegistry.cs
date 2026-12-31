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
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Metrics.Scope;

namespace FlinkNet.Runtime.Metrics;

/// <summary>
/// Interface for a metric registry.
///
/// <para>PORT NOTE: the registry that passes the metrics to reporters isn't ported yet, nor are Java's spans
/// and events.</para>
/// </summary>
public interface IMetricRegistry
{
    /// <summary>The global delimiter.</summary>
    char Delimiter { get; }

    /// <summary>The number of registered reporters.</summary>
    int NumberReporters { get; }

    /// <summary>The scope formats.</summary>
    ScopeFormats ScopeFormats { get; }

    /// <summary>The address of the gateway of the MetricQueryService or null, if none is started.</summary>
    string? MetricQueryServiceGatewayRpcAddress => null;

    /// <summary>Registers a new <see cref="IMetric"/> with this registry.</summary>
    /// <param name="metric">the metric that was added</param>
    /// <param name="metricName">the name of the metric</param>
    /// <param name="group">the group that contains the metric</param>
    void Register(IMetric metric, string metricName, AbstractMetricGroup group);

    /// <summary>Un-registers the given <see cref="IMetric"/> with this registry.</summary>
    /// <param name="metric">the metric that should be removed</param>
    /// <param name="metricName">the name of the metric</param>
    /// <param name="group">the group that contains the metric</param>
    void Unregister(IMetric metric, string metricName, AbstractMetricGroup group);
}
