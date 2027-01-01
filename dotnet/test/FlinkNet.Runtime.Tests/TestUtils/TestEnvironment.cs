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
using FlinkNet.Runtime.TaskManager;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.TestUtils;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>The environment of a task that does not exist. Port of Java's <c>DummyEnvironment</c> and
/// <c>MockEnvironment</c>.</summary>
public sealed class TestEnvironment : IEnvironment
{
    private readonly TaskCompletionSource<Exception> _externalFailure = new();

    public ExecutionConfig ExecutionConfig { get; init; } = new();

    public JobID JobID { get; init; } = new();

    public JobType JobType { get; init; } = JobType.Streaming;

    public JobVertexID JobVertexId => ExecutionId.JobVertexId;

    public ExecutionAttemptID ExecutionId { get; init; } = ExecutionAttemptID.RandomId();

    public Configuration TaskConfiguration { get; init; } = new();

    public ITaskManagerRuntimeInfo TaskManagerInfo { get; init; } = new TestTaskManagerRuntimeInfo();

    public TaskMetricGroup MetricGroup { get; init; } =
        UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup();

    public Configuration JobConfiguration { get; init; } = new();

    public IJobInfo JobInfo => new JobInfoImpl(JobID, "Test Job");

    public ITaskInfo TaskInfo { get; init; } = new TaskInfoImpl("Test Task", 1, 0, 1, 0);

    public IReadOnlyDictionary<string, Task<Path>> DistributedCacheEntries { get; init; } =
        new Dictionary<string, Task<Path>>();

    public ITaskStateManager TaskStateManager { get; init; } = new TestTaskStateManager();

    public IExternalResourceInfoProvider ExternalResourceInfoProvider { get; init; } =
        FlinkNet.Runtime.ExternalResource.ExternalResourceInfoProvider.NoExternalResources;

    public AccumulatorRegistry AccumulatorRegistry { get; } =
        new(new JobID(), ExecutionAttemptID.RandomId());

    public ITaskOperatorEventGateway OperatorCoordinatorEventGateway { get; init; } =
        new RecordingTaskOperatorEventGateway();

    public CancellationToken CancellationToken { get; init; }

    public IReadOnlyList<IResultPartitionWriter> AllWriters { get; init; } = [];

    public IReadOnlyList<IndexedInputGate> AllInputGates { get; init; } = [];

    public ITaskManagerActions TaskManagerActions { get; init; } = new RecordingTaskManagerActions();

    /// <summary>The checkpoints that have been declined.</summary>
    public ConcurrentQueue<(long CheckpointId, CheckpointException Cause)> DeclinedCheckpoints { get; } =
        new();

    /// <summary>What happens when a checkpoint is declined, in addition to recording this.</summary>
    public Action<long, CheckpointException>? OnDeclineCheckpoint { get; init; }

    /// <summary>The first failure that has been reported by another thread.</summary>
    public Task<Exception> ExternalFailure => _externalFailure.Task;

    public void DeclineCheckpoint(long checkpointId, CheckpointException checkpointException)
    {
        DeclinedCheckpoints.Enqueue((checkpointId, checkpointException));
        OnDeclineCheckpoint?.Invoke(checkpointId, checkpointException);
    }

    public void FailExternally(Exception cause) => _externalFailure.TrySetResult(cause);
}
