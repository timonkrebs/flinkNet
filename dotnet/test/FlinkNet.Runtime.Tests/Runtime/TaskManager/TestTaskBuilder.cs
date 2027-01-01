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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;
using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>Util that helps building <see cref="RuntimeTask"/> objects for testing.</summary>
/// <param name="shuffleEnvironment">Creates the partitions and gates of the task.</param>
public sealed class TestTaskBuilder(
    IShuffleEnvironment<IResultPartitionWriter, IndexedInputGate> shuffleEnvironment)
{
    /// <summary>What a <see cref="TestInvokable"/> does.</summary>
    public InvokableBehavior Behavior { get; init; } = new();

    /// <summary>The class of the invokable.</summary>
    public Type Invokable { get; init; } = typeof(TestInvokable);

    /// <summary>The name of the class of the invokable, or null for that of
    /// <see cref="Invokable"/>.</summary>
    public string? InvokableClassName { get; init; }

    public string TaskName { get; init; } = "Test Task";

    public JobID JobId { get; init; } = new();

    public ExecutionAttemptID ExecutionAttemptId { get; init; } = ExecutionAttemptID.RandomId();

    public AllocationID AllocationId { get; init; } = new();

    public int NumberOfSubtasks { get; init; } = 1;

    public int MaxNumberOfSubtasks { get; init; } = 1;

    public ExecutionConfig ExecutionConfig { get; init; } = new();

    public Configuration JobConfiguration { get; init; } = new();

    public Configuration TaskConfiguration { get; init; } = new();

    public Configuration TaskManagerConfiguration
    {
        init => TaskManagerInfo = new TestTaskManagerRuntimeInfo(value);
    }

    public ITaskManagerRuntimeInfo TaskManagerInfo { get; init; } = new TestTaskManagerRuntimeInfo();

    public ITaskManagerActions TaskManagerActions { get; init; } = new RecordingTaskManagerActions();

    public IReadOnlyList<ResultPartitionDeploymentDescriptor> ResultPartitions { get; init; } = [];

    public IReadOnlyList<InputGateDeploymentDescriptor> InputGates { get; init; } = [];

    public TaskEventDispatcher TaskEventDispatcher { get; init; } = new();

    public IExternalResourceInfoProvider ExternalResourceInfoProvider { get; init; } =
        FlinkNet.Runtime.ExternalResource.ExternalResourceInfoProvider.NoExternalResources;

    /// <summary>The state to restore, or null for a task that starts without state.</summary>
    public JobManagerTaskRestore? TaskRestore { get; init; }

    /// <summary>Gives the task its state, or null for the one that a TaskManager uses.</summary>
    public ITaskStateManager? TaskStateManager { get; init; }

    public ICheckpointResponder CheckpointResponder { get; init; } = new TestCheckpointResponder();

    public ITaskOperatorEventGateway OperatorEventGateway { get; init; } =
        new RecordingTaskOperatorEventGateway();

    public TaskMetricGroup MetricGroup { get; init; } =
        UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup();

    public RuntimeTask Build()
    {
        Behavior.Register(ExecutionAttemptId);
        return new RuntimeTask(
            new JobInformation(JobId, JobType.Streaming, "Test Job", ExecutionConfig, JobConfiguration),
            new TaskInformation(
                ExecutionAttemptId.JobVertexId,
                TaskName,
                NumberOfSubtasks,
                MaxNumberOfSubtasks,
                InvokableClassName ?? InstantiationUtil.GetPortableTypeName(Invokable),
                TaskConfiguration),
            ExecutionAttemptId,
            AllocationId,
            ResultPartitions,
            InputGates,
            shuffleEnvironment,
            TaskEventDispatcher,
            ExternalResourceInfoProvider,
            TaskStateManager
                ?? new TaskStateManagerImpl(JobId, ExecutionAttemptId, TaskRestore, CheckpointResponder),
            TaskManagerActions,
            CheckpointResponder,
            OperatorEventGateway,
            TaskManagerInfo,
            MetricGroup);
    }
}

/// <summary>What tests do with tasks.</summary>
public static class TestTaskExtensions
{
    /// <summary>Waits until the thread of the task has ended.</summary>
    public static void WaitForEnd(this RuntimeTask task) =>
        Assert.True(task.ExecutingThread.Join(TaskExtensions.Limit), $"{task} does not end");
}
