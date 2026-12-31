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
using FlinkNet.Api.Common;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// Configuration options for metrics and metric reporters.
///
/// <para>PORT NOTE: only the options of <see cref="ExecutionConfig"/>, of the scopes on the TaskManager and
/// of the latency statistics are ported so far; the others follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class MetricOptions
{
    /// <summary>The scope format string that is applied to all metrics scoped to a TaskManager.</summary>
    public static readonly ConfigOption<string> ScopeNamingTm =
        ConfigOptions.Key("metrics.scope.tm")
            .StringType()
            .DefaultValue("<host>.taskmanager.<tm_id>")
            .WithDescription(
                "Defines the scope format string that is applied to all metrics scoped to a TaskManager."
                    + " Only effective when a identifier-based reporter is configured");

    /// <summary>The scope format string that is applied to all metrics scoped to a job on a
    /// TaskManager.</summary>
    public static readonly ConfigOption<string> ScopeNamingTmJob =
        ConfigOptions.Key("metrics.scope.tm-job")
            .StringType()
            .DefaultValue("<host>.taskmanager.<tm_id>.<job_name>")
            .WithDeprecatedKeys("metrics.scope.tm.job")
            .WithDescription(
                "Defines the scope format string that is applied to all metrics scoped to a job on a"
                    + " TaskManager. Only effective when a identifier-based reporter is configured");

    /// <summary>The scope format string that is applied to all metrics scoped to a task.</summary>
    public static readonly ConfigOption<string> ScopeNamingTask =
        ConfigOptions.Key("metrics.scope.task")
            .StringType()
            .DefaultValue("<host>.taskmanager.<tm_id>.<job_name>.<task_name>.<subtask_index>")
            .WithDescription(
                "Defines the scope format string that is applied to all metrics scoped to a task. Only"
                    + " effective when a identifier-based reporter is configured");

    /// <summary>The scope format string that is applied to all metrics scoped to an operator.</summary>
    public static readonly ConfigOption<string> ScopeNamingOperator =
        ConfigOptions.Key("metrics.scope.operator")
            .StringType()
            .DefaultValue("<host>.taskmanager.<tm_id>.<job_name>.<operator_name>.<subtask_index>")
            .WithDescription(
                "Defines the scope format string that is applied to all metrics scoped to an operator. Only"
                    + " effective when a identifier-based reporter is configured");

    public static readonly ConfigOption<TimeSpan> LatencyInterval =
        ConfigOptions.Key("metrics.latency.interval")
            .DurationType()
            .DefaultValue(TimeSpan.Zero)
            .WithDescription(
                "Defines the interval at which latency tracking marks are emitted from the sources."
                    + " Disables latency tracking if set to 0 or a negative value. Enabling this feature can significantly"
                    + " impact the performance of the cluster.");

    public static readonly ConfigOption<string> LatencySourceGranularity =
        ConfigOptions.Key("metrics.latency.granularity")
            .StringType()
            .DefaultValue("operator")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Defines the granularity of latency metrics. Accepted values are:")
                    .List(
                        Text("single - Track latency without differentiating between sources and subtasks."),
                        Text(
                            "operator - Track latency while differentiating between sources, but not"
                                + " subtasks."),
                        Text("subtask - Track latency while differentiating between sources and subtasks."))
                    .Build());

    public static readonly ConfigOption<int> LatencyHistorySize =
        ConfigOptions.Key("metrics.latency.history-size")
            .IntType()
            .DefaultValue(128)
            .WithDescription("Defines the number of measured latencies to maintain at each operator.");
}
