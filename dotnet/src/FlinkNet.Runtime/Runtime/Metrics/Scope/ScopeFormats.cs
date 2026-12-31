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

namespace FlinkNet.Runtime.Metrics.Scope;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// A container for component scope formats.
///
/// <para>PORT NOTE: the formats of the JobManager follow with its metric groups.</para>
/// </summary>
public sealed class ScopeFormats
{
    private ScopeFormats(
        string taskManagerFormat, string taskManagerJobFormat, string taskFormat, string operatorFormat)
    {
        TaskManagerFormat = new TaskManagerScopeFormat(taskManagerFormat);
        TaskManagerJobFormat = new TaskManagerJobScopeFormat(taskManagerJobFormat, TaskManagerFormat);
        TaskFormat = new TaskScopeFormat(taskFormat, TaskManagerJobFormat);
        OperatorFormat = new OperatorScopeFormat(operatorFormat, TaskFormat);
    }

    public TaskManagerScopeFormat TaskManagerFormat { get; }

    public TaskManagerJobScopeFormat TaskManagerJobFormat { get; }

    public TaskScopeFormat TaskFormat { get; }

    public OperatorScopeFormat OperatorFormat { get; }

    /// <summary>Creates the scope formats as defined in the given configuration.</summary>
    /// <param name="config">The configuration that defines the formats.</param>
    /// <returns>The ScopeFormats parsed from the configuration.</returns>
    public static ScopeFormats FromConfig(Configuration config) =>
        new(
            config.Get(MetricOptions.ScopeNamingTm)!,
            config.Get(MetricOptions.ScopeNamingTmJob)!,
            config.Get(MetricOptions.ScopeNamingTask)!,
            config.Get(MetricOptions.ScopeNamingOperator)!);
}
