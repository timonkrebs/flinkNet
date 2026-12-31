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
using FlinkNet.Runtime.Accumulators;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.Execution;

using Configuration = FlinkNet.Configuration.Configuration;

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

    /// <summary>The ID of the job that the task belongs to, from the original job graph.</summary>
    JobID JobID { get; }

    JobType JobType { get; }

    /// <summary>The ID of the JobVertex for which this task executes a parallel subtask.</summary>
    JobVertexID JobVertexId { get; }

    /// <summary>The ID of the task execution attempt.</summary>
    ExecutionAttemptID ExecutionId { get; }

    /// <summary>The task-wide configuration object, originally attached to the job vertex.</summary>
    Configuration TaskConfiguration { get; }

    /// <summary>The task manager info, with configuration and hostname.</summary>
    ITaskManagerRuntimeInfo TaskManagerInfo { get; }

    /// <summary>The task specific <see cref="TaskMetricGroup"/>.</summary>
    TaskMetricGroup MetricGroup { get; }

    /// <summary>The job-wide configuration object that was attached to the JobGraph.</summary>
    Configuration JobConfiguration { get; }

    /// <summary>The <see cref="IJobInfo"/> object associated with current job.</summary>
    IJobInfo JobInfo { get; }

    /// <summary>The <see cref="ITaskInfo"/> object associated with this subtask.</summary>
    ITaskInfo TaskInfo { get; }

    /// <summary>The files of the distributed cache by their names.</summary>
    IReadOnlyDictionary<string, Task<Path>> DistributedCacheEntries { get; }

    /// <summary>Gives access to the state that the task restores.</summary>
    ITaskStateManager TaskStateManager { get; }

    /// <summary>The <see cref="IExternalResourceInfoProvider"/> which contains infos of available external
    /// resources.</summary>
    IExternalResourceInfoProvider ExternalResourceInfoProvider { get; }

    /// <summary>The registry for accumulators which are periodically sent to the job manager.</summary>
    AccumulatorRegistry AccumulatorRegistry { get; }

    /// <summary>The gateway through which operators can send events to the operator coordinators.</summary>
    ITaskOperatorEventGateway OperatorCoordinatorEventGateway { get; }

    /// <summary>
    /// Is cancelled as soon as the task is cancelled or has failed.
    ///
    /// <para>PORT NOTE: an addition of the port, for functions
    /// (<see cref="FlinkNet.Api.Common.Functions.IRuntimeContext.CancellationToken"/>).</para>
    /// </summary>
    CancellationToken CancellationToken { get; }
}
