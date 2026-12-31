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

using System.Collections.Concurrent;
using FlinkNet.Api.Common;
using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Records the metrics of a task and of its operators.</summary>
public sealed class TestTaskMetrics
{
    private readonly ConcurrentDictionary<(string Operator, string Metric), IMetric> _metrics = [];

    public TestTaskMetrics()
    {
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, name, group) =>
            {
                group.GetAllVariables().TryGetValue("<operator_name>", out string? @operator);
                _metrics[(@operator ?? "", name)] = metric;
            },
        };
        Group = new TaskManagerJobMetricGroup(
                registry,
                UnregisteredMetricGroups.CreateUnregisteredTaskManagerMetricGroup(),
                new JobID(),
                "job")
            .AddTask(ExecutionAttemptID.RandomId(), "task")!;
    }

    /// <summary>The group in which the task has to register its metrics.</summary>
    public TaskMetricGroup Group { get; }

    /// <summary>Returns a metric.</summary>
    /// <param name="name">The name of the metric.</param>
    /// <param name="operator">The name of the operator, or an empty text for the metrics of the task.</param>
    public IMetric Get(string name, string @operator = "") => _metrics[(@operator, name)];

    /// <summary>Returns the value of a gauge that returns a number.</summary>
    /// <param name="name">The name of the metric.</param>
    /// <param name="operator">The name of the operator, or an empty text for the metrics of the task.</param>
    public long GetGauge(string name, string @operator = "") =>
        Assert.IsAssignableFrom<IGauge<long>>(Get(name, @operator)).GetValue();

    /// <summary>Returns the value of a counter.</summary>
    /// <param name="name">The name of the metric.</param>
    /// <param name="operator">The name of the operator, or an empty text for the metrics of the task.</param>
    public long GetCounter(string name, string @operator = "") =>
        Assert.IsAssignableFrom<ICounter>(Get(name, @operator)).Count;
}
