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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.State;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Coordinates checkpointing-related work for a subtask (i.e. a <c>Task</c> and <see cref="StreamTask"/>).
/// Responsibilities:
///
/// <list type="number">
/// <item><description>build a snapshot (invokable)</description></item>
/// <item><description>report snapshot to the JobManager</description></item>
/// <item><description>action upon checkpoint notification</description></item>
/// <item><description>maintain storage locations</description></item>
/// </list>
/// </summary>
[Internal]
public interface ISubtaskCheckpointCoordinator : IDisposable
{
    /// <summary>Initialize new checkpoint.</summary>
    /// <exception cref="CheckpointException">If the checkpoint cannot be started.</exception>
    void InitInputsCheckpoint(long id, CheckpointOptions checkpointOptions);

    IChannelStateWriter ChannelStateWriter { get; }

    ICheckpointStorageWorkerView CheckpointStorage { get; }

    void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause, OperatorChain operatorChain);

    /// <summary>Must be called after <see cref="InitInputsCheckpoint"/>.</summary>
    void CheckpointState(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics,
        OperatorChain operatorChain,
        bool isTaskFinished,
        Func<bool> isRunning);

    /// <summary>Notified on the task side once a distributed checkpoint has been completed.</summary>
    /// <param name="checkpointId">The checkpoint id to notify as been completed.</param>
    /// <param name="operatorChain">The chain of operators executed by the task.</param>
    /// <param name="isRunning">Whether the task is running.</param>
    void NotifyCheckpointComplete(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning);

    /// <summary>Notified on the task side once a distributed checkpoint has been aborted.</summary>
    /// <param name="checkpointId">The checkpoint id to notify as been aborted.</param>
    /// <param name="operatorChain">The chain of operators executed by the task.</param>
    /// <param name="isRunning">Whether the task is running.</param>
    void NotifyCheckpointAborted(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning);

    /// <summary>Notified on the task side once a distributed checkpoint has been subsumed.</summary>
    /// <param name="checkpointId">The checkpoint id to notify as been subsumed.</param>
    /// <param name="operatorChain">The chain of operators executed by the task.</param>
    /// <param name="isRunning">Whether the task is running.</param>
    void NotifyCheckpointSubsumed(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning);

    /// <summary>Waits for all the pending checkpoints to finish their asynchronous step.</summary>
    void WaitForPendingCheckpoints();

    /// <summary>Cancel all resources.</summary>
    void Cancel();
}
