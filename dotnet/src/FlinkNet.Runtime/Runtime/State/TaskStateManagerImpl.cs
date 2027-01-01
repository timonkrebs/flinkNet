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
using FlinkNet.Runtime.TaskManager;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

/// <summary>
/// This class is the default implementation of <see cref="ITaskStateManager"/> and collaborates with the job
/// manager through <see cref="ICheckpointResponder"/>.
///
/// <para>PORT NOTE: doesn't keep local copies of the state, so it neither has to look for them, nor to delete
/// them after a checkpoint. In Java, this is also the default.</para>
/// </summary>
/// <param name="jobId">The id of the job for which this manager was created, can report, and recover.</param>
/// <param name="executionAttemptID">The execution attempt id that this manager reports for.</param>
/// <param name="jobManagerTaskRestore">The data given by the job manager to restore the job. This is null for
/// a new job without previous state.</param>
/// <param name="checkpointResponder">The checkpoint responder through which this manager can report to the
/// job manager.</param>
public class TaskStateManagerImpl(
    JobID jobId,
    ExecutionAttemptID executionAttemptID,
    JobManagerTaskRestore? jobManagerTaskRestore,
    ICheckpointResponder checkpointResponder)
    : ITaskStateManager
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(TaskStateManagerImpl));

    public bool IsTaskDeployedAsFinished =>
        jobManagerTaskRestore is not null && jobManagerTaskRestore.TaskStateSnapshot.IsTaskDeployedAsFinished;

    public long? RestoreCheckpointId => jobManagerTaskRestore?.RestoreCheckpointId;

    public void ReportInitializationMetrics(SubTaskInitializationMetrics subTaskInitializationMetrics) =>
        checkpointResponder.ReportInitializationMetrics(
            jobId, executionAttemptID, subTaskInitializationMetrics);

    public void ReportTaskStateSnapshots(
        CheckpointMetaData checkpointMetaData,
        CheckpointMetrics checkpointMetrics,
        TaskStateSnapshot? acknowledgedState,
        TaskStateSnapshot? localState) =>
        checkpointResponder.AcknowledgeCheckpoint(
            jobId, executionAttemptID, checkpointMetaData.CheckpointId, checkpointMetrics, acknowledgedState);

    public void ReportIncompleteTaskStateSnapshots(
        CheckpointMetaData checkpointMetaData, CheckpointMetrics checkpointMetrics) =>
        checkpointResponder.ReportCheckpointMetrics(
            jobId, executionAttemptID, checkpointMetaData.CheckpointId, checkpointMetrics);

    public PrioritizedOperatorSubtaskState PrioritizedOperatorState(OperatorID operatorID)
    {
        if (jobManagerTaskRestore is null)
        {
            return PrioritizedOperatorSubtaskState.EmptyNotRestored;
        }

        long restoreCheckpointId = jobManagerTaskRestore.RestoreCheckpointId;
        OperatorSubtaskState? jobManagerSubtaskState =
            jobManagerTaskRestore.TaskStateSnapshot.GetSubtaskStateByOperatorID(operatorID);
        if (jobManagerSubtaskState is null)
        {
            return PrioritizedOperatorSubtaskState.Empty(restoreCheckpointId);
        }

        Log.LogDebug(
            "Operator {OperatorID} has remote state {State} from job manager.",
            operatorID,
            jobManagerSubtaskState);
        return PrioritizedOperatorSubtaskState.Create(jobManagerSubtaskState, [], restoreCheckpointId);
    }

    public void NotifyCheckpointComplete(long checkpointId)
    {
    }

    public void NotifyCheckpointAborted(long checkpointId)
    {
    }

    public void Dispose()
    {
    }
}
