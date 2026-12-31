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

using FlinkNet.Api.Common;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Execution;

/// <summary>
/// The Environment gives the code executed in a task access to the task's properties (such as name,
/// parallelism), the configurations, the data stream readers and writers, as well as the various components
/// that are provided by the TaskManager, such as memory manager, I/O manager, ...
///
/// <para>PORT NOTE: it only has what operators need, since the port has no tasks yet.</para>
/// </summary>
public interface IEnvironment
{
    /// <summary>The job specific <see cref="FlinkNet.Api.Common.ExecutionConfig"/>.</summary>
    ExecutionConfig ExecutionConfig { get; }

    /// <summary>The ID of the job that the task belongs to.</summary>
    JobID JobID { get; }

    /// <summary>Information about the task.</summary>
    ITaskInfo TaskInfo { get; }

    /// <summary>The task specific <see cref="TaskMetricGroup"/>.</summary>
    TaskMetricGroup MetricGroup { get; }

    /// <summary>Gives access to the state that the task restores.</summary>
    ITaskStateManager TaskStateManager { get; }
}
