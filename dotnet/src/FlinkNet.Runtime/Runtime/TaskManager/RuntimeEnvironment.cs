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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;
using Path = FlinkNet.Core.Fs.Path;

/// <summary>In implementation of the <see cref="IEnvironment"/>.</summary>
/// <param name="containingTask">The task that has this environment.</param>
/// <param name="checkpointResponder">Tells the JobManager about checkpoints.</param>
public class RuntimeEnvironment(RuntimeTask containingTask, ICheckpointResponder checkpointResponder)
    : IEnvironment
{
    public required ExecutionConfig ExecutionConfig { get; init; }

    public required JobID JobID { get; init; }

    public required JobType JobType { get; init; }

    public required JobVertexID JobVertexId { get; init; }

    public required ExecutionAttemptID ExecutionId { get; init; }

    public required Configuration TaskConfiguration { get; init; }

    public required ITaskManagerRuntimeInfo TaskManagerInfo { get; init; }

    public required TaskMetricGroup MetricGroup { get; init; }

    public required Configuration JobConfiguration { get; init; }

    public required IJobInfo JobInfo { get; init; }

    public required ITaskInfo TaskInfo { get; init; }

    public required IReadOnlyDictionary<string, Task<Path>> DistributedCacheEntries { get; init; }

    public required ITaskStateManager TaskStateManager { get; init; }

    public required IExternalResourceInfoProvider ExternalResourceInfoProvider { get; init; }

    public required AccumulatorRegistry AccumulatorRegistry { get; init; }

    public required ITaskOperatorEventGateway OperatorCoordinatorEventGateway { get; init; }

    public required IReadOnlyList<IResultPartitionWriter> AllWriters { get; init; }

    public required IReadOnlyList<IndexedInputGate> AllInputGates { get; init; }

    public required ITaskManagerActions TaskManagerActions { get; init; }

    public required CancellationToken CancellationToken { get; init; }

    public void DeclineCheckpoint(long checkpointId, CheckpointException checkpointException) =>
        checkpointResponder.DeclineCheckpoint(JobID, ExecutionId, checkpointId, checkpointException);

    public void FailExternally(Exception cause) => containingTask.FailExternally(cause);
}
