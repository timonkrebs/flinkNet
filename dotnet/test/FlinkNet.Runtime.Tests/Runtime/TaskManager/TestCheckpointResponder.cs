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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.TaskManager;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>Records what tasks tell the JobManager about checkpoints.</summary>
public sealed class TestCheckpointResponder : ICheckpointResponder
{
    public ConcurrentQueue<Acknowledgement> Acknowledged { get; } = new();

    public ConcurrentQueue<Decline> Declined { get; } = new();

    /// <summary>The numbers about checkpoints that have been aborted.</summary>
    public ConcurrentQueue<Acknowledgement> ReportedMetrics { get; } = new();

    public ConcurrentQueue<SubTaskInitializationMetrics> InitializationMetrics { get; } = new();

    /// <summary>Is called after a checkpoint has been acknowledged.</summary>
    public Action<long>? OnAcknowledged { get; set; }

    public void AcknowledgeCheckpoint(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointMetrics checkpointMetrics,
        TaskStateSnapshot? subtaskState)
    {
        Acknowledged.Enqueue(new(jobID, executionAttemptID, checkpointId, checkpointMetrics, subtaskState));
        OnAcknowledged?.Invoke(checkpointId);
    }

    public void ReportCheckpointMetrics(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointMetrics checkpointMetrics) =>
        ReportedMetrics.Enqueue(new(jobID, executionAttemptID, checkpointId, checkpointMetrics, null));

    public void DeclineCheckpoint(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        long checkpointId,
        CheckpointException checkpointException) =>
        Declined.Enqueue(new(jobID, executionAttemptID, checkpointId, checkpointException));

    public void ReportInitializationMetrics(
        JobID jobId,
        ExecutionAttemptID executionAttemptId,
        SubTaskInitializationMetrics initializationMetrics) =>
        InitializationMetrics.Enqueue(initializationMetrics);

    public sealed record Acknowledgement(
        JobID JobId,
        ExecutionAttemptID Task,
        long CheckpointId,
        CheckpointMetrics Metrics,
        TaskStateSnapshot? State);

    public sealed record Decline(
        JobID JobId, ExecutionAttemptID Task, long CheckpointId, CheckpointException Cause);
}
