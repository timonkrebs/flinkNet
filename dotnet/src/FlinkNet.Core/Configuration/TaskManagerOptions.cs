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
using FlinkNet.Annotations.Docs;
using FlinkNet.Api.Common;

namespace FlinkNet.Configuration;

/// <summary>
/// The set of configuration options relating to TaskManager and Task settings.
///
/// <para>PORT NOTE: only the options that <see cref="ExecutionConfig"/> reads are ported so far;
/// the others follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class TaskManagerOptions
{
    /// <summary>Time interval in milliseconds between two successive task cancellation attempts.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<TimeSpan> TaskCancellationInterval =
        ConfigOptions.Key("task.cancellation.interval")
            .DurationType()
            .DefaultValue(TimeSpan.FromSeconds(30))
            .WithDeprecatedKeys("task.cancellation-interval")
            .WithDescription("Time interval between two successive task cancellation attempts.");

    /// <summary>
    /// Timeout in milliseconds after which a task cancellation times out and leads to a fatal
    /// TaskManager error. A value of <c>0</c> deactivates the watch dog. Notice that a task
    /// cancellation is different from both a task failure and a clean shutdown. Task cancellation
    /// timeout only applies to task cancellation and does not apply to task closing/clean-up caused
    /// by a task failure or a clean shutdown.
    /// </summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<TimeSpan> TaskCancellationTimeout =
        ConfigOptions.Key("task.cancellation.timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromMinutes(3))
            .WithDescription(
                "Timeout after which a task cancellation times out and"
                    + " leads to a fatal TaskManager error. A value of 0 deactivates"
                    + " the watch dog. Notice that a task cancellation is different from"
                    + " both a task failure and a clean shutdown. "
                    + " Task cancellation timeout only applies to task cancellation and does not apply to"
                    + " task closing/clean-up caused by a task failure or a clean shutdown.");
}
