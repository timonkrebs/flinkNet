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
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Checkpoint;
using FlinkNet.Tests.Runtime.TaskManager;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the <see cref="TaskStateManagerImpl"/>. PORT NOTE: Java's tests also deal with the
/// local copies of the state, which the port doesn't have yet.</summary>
public class TaskStateManagerImplTest
{
    private readonly JobID _jobId = new();
    private readonly ExecutionAttemptID _executionAttemptId = ExecutionAttemptID.RandomId();
    private readonly TestCheckpointResponder _checkpointResponder = new();

    /// <summary>Test reporting and retrieving state.</summary>
    [Fact]
    public void TestStateReportingAndRetrieving()
    {
        var checkpointMetaData = new CheckpointMetaData(74, 11);
        var checkpointMetrics = new CheckpointMetrics();
        var operatorId1 = new OperatorID(1, 1);
        var operatorId2 = new OperatorID(2, 2);
        var operatorId3 = new OperatorID(3, 3);
        ITaskStateManager taskStateManager = CreateTaskStateManager(null);
        Assert.All(
            [operatorId1, operatorId2, operatorId3],
            operatorId => Assert.False(taskStateManager.PrioritizedOperatorState(operatorId).IsRestored));

        // ---- test reporting ----
        // Operator 1 has only managed keyed state, and operator 2 has only raw keyed state.
        IKeyedStateHandle managedState = StateHandleDummyUtil.CreateKeyedStateHandleFromSeed(1);
        IKeyedStateHandle rawState = StateHandleDummyUtil.CreateKeyedStateHandleFromSeed(2);
        var taskStateSnapshot = new TaskStateSnapshot(new Dictionary<OperatorID, OperatorSubtaskState>
        {
            [operatorId1] = new() { ManagedKeyedState = StateObjectCollection.Singleton(managedState) },
            [operatorId2] = new() { RawKeyedState = StateObjectCollection.Singleton(rawState) },
        });
        taskStateManager.ReportTaskStateSnapshots(
            checkpointMetaData, checkpointMetrics, taskStateSnapshot, null);

        TestCheckpointResponder.Acknowledgement acknowledgement =
            Assert.Single(_checkpointResponder.Acknowledged);
        Assert.Equal(checkpointMetaData.CheckpointId, acknowledgement.CheckpointId);
        Assert.Same(checkpointMetrics, acknowledgement.Metrics);
        Assert.Equal(_executionAttemptId, acknowledgement.Task);
        Assert.Equal(_jobId, acknowledgement.JobId);
        Assert.Same(taskStateSnapshot, acknowledgement.State);

        // ---- test retrieving ----
        taskStateManager = CreateTaskStateManager(new JobManagerTaskRestore(74, acknowledgement.State!));
        PrioritizedOperatorSubtaskState prioritized1 = taskStateManager.PrioritizedOperatorState(operatorId1);
        PrioritizedOperatorSubtaskState prioritized2 = taskStateManager.PrioritizedOperatorState(operatorId2);
        // This operator has no state, but the job has been restored.
        PrioritizedOperatorSubtaskState prioritized3 = taskStateManager.PrioritizedOperatorState(operatorId3);
        Assert.All(
            [prioritized1, prioritized2, prioritized3],
            state => Assert.Equal(74, state.RestoredCheckpointId));
        Assert.Same(managedState, Assert.Single(Assert.Single(prioritized1.PrioritizedManagedKeyedState)));
        Assert.Same(rawState, Assert.Single(Assert.Single(prioritized2.PrioritizedRawKeyedState)));
        Assert.All(prioritized3.PrioritizedManagedKeyedState, Assert.Empty);
        Assert.All(prioritized3.PrioritizedRawKeyedState, Assert.Empty);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestReportingMetrics()
    {
        TaskStateManagerImpl taskStateManager = CreateTaskStateManager(null);
        SubTaskInitializationMetrics initializationMetrics =
            new SubTaskInitializationMetricsBuilder(1).SetStatus(InitializationStatus.Completed).Build(5);
        var checkpointMetrics = new CheckpointMetrics();

        taskStateManager.ReportInitializationMetrics(initializationMetrics);
        taskStateManager.ReportIncompleteTaskStateSnapshots(new CheckpointMetaData(7, 1), checkpointMetrics);

        Assert.Same(initializationMetrics, Assert.Single(_checkpointResponder.InitializationMetrics));
        TestCheckpointResponder.Acknowledgement report = Assert.Single(_checkpointResponder.ReportedMetrics);
        Assert.Equal((_jobId, _executionAttemptId, 7), (report.JobId, report.Task, report.CheckpointId));
        Assert.Same(checkpointMetrics, report.Metrics);
        Assert.Empty(_checkpointResponder.Acknowledged);
    }

    [Fact]
    public void TestStateRetrievingWithFinishedOperator()
    {
        var taskRestore = new JobManagerTaskRestore(2, TaskStateSnapshot.FinishedOnRestore);
        Assert.True(CreateTaskStateManager(taskRestore).IsTaskDeployedAsFinished);
        Assert.False(CreateTaskStateManager(null).IsTaskDeployedAsFinished);
    }

    [Fact]
    public void TestAcquringRestoreCheckpointId()
    {
        Assert.Null(CreateTaskStateManager(null).RestoreCheckpointId);
        var taskRestore = new JobManagerTaskRestore(2, new TaskStateSnapshot());
        Assert.Equal(2, CreateTaskStateManager(taskRestore).RestoreCheckpointId);
    }

    private TaskStateManagerImpl CreateTaskStateManager(JobManagerTaskRestore? taskRestore) =>
        new(_jobId, _executionAttemptId, taskRestore, _checkpointResponder);
}
