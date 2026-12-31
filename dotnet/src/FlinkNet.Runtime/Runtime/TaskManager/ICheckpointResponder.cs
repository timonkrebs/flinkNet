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
using FlinkNet.Api.Common;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.ExecutionGraphs;

namespace FlinkNet.Runtime.TaskManager;

/// <summary>Responder for checkpoint acknowledge and decline messages of a task.</summary>
[Internal]
public interface ICheckpointResponder
{
    /// <summary>Acknowledges the given checkpoint.</summary>
    /// <param name="jobID">Job ID of the running job</param>
    /// <param name="executionAttemptID">Execution attempt ID of the running task</param>
    /// <param name="checkpointId">The ID of the checkpoint</param>
    /// <param name="checkpointMetrics">Metrics of this checkpoint</param>
    /// <param name="subtaskState">State handles for the checkpoint, or null if the task has no state</param>
    void AcknowledgeCheckpoint(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointMetrics checkpointMetrics,
        TaskStateSnapshot? subtaskState);

    /// <summary>Report metrics for the given checkpoint. Can be used upon receiving abortion
    /// notification.</summary>
    /// <param name="jobID">Job ID of the running job</param>
    /// <param name="executionAttemptID">Execution attempt ID of the running task</param>
    /// <param name="checkpointId">The ID of the checkpoint</param>
    /// <param name="checkpointMetrics">Metrics of this checkpoint</param>
    void ReportCheckpointMetrics(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointMetrics checkpointMetrics);

    /// <summary>Declines the given checkpoint.</summary>
    /// <param name="jobID">Job ID of the running job</param>
    /// <param name="executionAttemptID">Execution attempt ID of the running task</param>
    /// <param name="checkpointId">The ID of the declined checkpoint</param>
    /// <param name="checkpointException">The exception why the checkpoint was declined</param>
    void DeclineCheckpoint(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointException checkpointException);

    void ReportInitializationMetrics(
        JobID jobId,
        ExecutionAttemptID executionAttemptId,
        SubTaskInitializationMetrics initializationMetrics);
}
