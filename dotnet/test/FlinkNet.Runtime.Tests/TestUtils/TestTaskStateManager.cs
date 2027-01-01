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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Gives operators the state of a checkpoint, and records the checkpoints that a task
/// reports.</summary>
/// <param name="jobManagerTaskRestore">The checkpoint to restore, or null for a task that starts without
/// state.</param>
/// <param name="localState">Local copies of the state.</param>
public class TestTaskStateManager(
    JobManagerTaskRestore? jobManagerTaskRestore = null, TaskStateSnapshot? localState = null)
    : ITaskStateManager
{
    private readonly TaskCompletionSource _firstReport = new();

    private long _reportedCheckpointId = -1;

    private long _notifiedCompletedCheckpointId = -1;

    private long _notifiedAbortedCheckpointId = -1;

    /// <summary>The checkpoint to restore, or null for a task that starts without state.</summary>
    public JobManagerTaskRestore? JobManagerTaskRestore { get; set; } = jobManagerTaskRestore;

    /// <summary>Local copies of the state.</summary>
    public TaskStateSnapshot? LocalState { get; set; } = localState;

    /// <summary>The checkpoints that the task has finished.</summary>
    public ConcurrentDictionary<long, Report> Reports { get; } = new();

    /// <summary>The checkpoints that the task has aborted.</summary>
    public ConcurrentDictionary<long, CheckpointMetrics> IncompleteReports { get; } = new();

    /// <summary>The checkpoint that the task has reported last, or -1.</summary>
    public long ReportedCheckpointId => Volatile.Read(ref _reportedCheckpointId);

    public long NotifiedCompletedCheckpointId => Volatile.Read(ref _notifiedCompletedCheckpointId);

    public long NotifiedAbortedCheckpointId => Volatile.Read(ref _notifiedAbortedCheckpointId);

    /// <summary>Is done as soon as the task has finished a checkpoint.</summary>
    public Task FirstReport => _firstReport.Task;

    /// <summary>Is called in the thread of the task's checkpoint, after this one has been reported.</summary>
    public Action<long>? OnReported { get; set; }

    public SubTaskInitializationMetrics? ReportedInitializationMetrics { get; private set; }

    public bool IsTaskDeployedAsFinished =>
        JobManagerTaskRestore?.TaskStateSnapshot.IsTaskDeployedAsFinished ?? false;

    public long? RestoreCheckpointId => JobManagerTaskRestore?.RestoreCheckpointId;

    /// <summary>What the task has reported last.</summary>
    public Report LastReport => Reports[ReportedCheckpointId];

    public virtual void ReportTaskStateSnapshots(
        CheckpointMetaData checkpointMetaData,
        CheckpointMetrics checkpointMetrics,
        TaskStateSnapshot? acknowledgedState,
        TaskStateSnapshot? localState)
    {
        Reports[checkpointMetaData.CheckpointId] =
            new Report(checkpointMetrics, acknowledgedState, localState);
        Volatile.Write(ref _reportedCheckpointId, checkpointMetaData.CheckpointId);
        _firstReport.TrySetResult();
        OnReported?.Invoke(checkpointMetaData.CheckpointId);
    }

    public virtual void ReportIncompleteTaskStateSnapshots(
        CheckpointMetaData checkpointMetaData, CheckpointMetrics checkpointMetrics)
    {
        IncompleteReports[checkpointMetaData.CheckpointId] = checkpointMetrics;
        Volatile.Write(ref _reportedCheckpointId, checkpointMetaData.CheckpointId);
    }

    public void ReportInitializationMetrics(SubTaskInitializationMetrics subTaskInitializationMetrics) =>
        ReportedInitializationMetrics = subTaskInitializationMetrics;

    public virtual void NotifyCheckpointComplete(long checkpointId) =>
        Volatile.Write(ref _notifiedCompletedCheckpointId, checkpointId);

    public virtual void NotifyCheckpointAborted(long checkpointId) =>
        Volatile.Write(ref _notifiedAbortedCheckpointId, checkpointId);

    public PrioritizedOperatorSubtaskState PrioritizedOperatorState(OperatorID operatorID)
    {
        if (JobManagerTaskRestore is null)
        {
            return PrioritizedOperatorSubtaskState.EmptyNotRestored;
        }

        OperatorSubtaskState? jobManagerSubtaskState =
            JobManagerTaskRestore.TaskStateSnapshot.GetSubtaskStateByOperatorID(operatorID);
        return jobManagerSubtaskState is null
            ? PrioritizedOperatorSubtaskState.Empty(JobManagerTaskRestore.RestoreCheckpointId)
            : PrioritizedOperatorSubtaskState.Create(
                jobManagerSubtaskState,
                [LocalState?.GetSubtaskStateByOperatorID(operatorID)],
                JobManagerTaskRestore.RestoreCheckpointId);
    }

    public bool IsDisposed { get; private set; }

    public void Dispose() => IsDisposed = true;

    /// <summary>What a task has reported about a checkpoint.</summary>
    /// <param name="Metrics">The numbers about the checkpoint.</param>
    /// <param name="AcknowledgedState">The state, or null if there is none.</param>
    /// <param name="LocalState">The local copy of the state, or null if there is none.</param>
    public sealed record Report(
        CheckpointMetrics Metrics, TaskStateSnapshot? AcknowledgedState, TaskStateSnapshot? LocalState);
}
