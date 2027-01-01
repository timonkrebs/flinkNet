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
using FlinkNet.Runtime.Io.Network.Api;

namespace FlinkNet.Runtime.JobGraphs.Tasks;

/// <summary>A task that participates in checkpointing.</summary>
/// <seealso cref="ITaskInvokable"/>
[Internal]
public interface ICheckpointableTask
{
    /// <summary>
    /// This method is called to trigger a checkpoint, asynchronously by the checkpoint coordinator.
    ///
    /// <para>This method is called for tasks that start the checkpoints by injecting the initial barriers,
    /// i.e., the source tasks. In contrast, checkpoints on downstream operators, which are the result of
    /// receiving checkpoint barriers, invoke the <see cref="TriggerCheckpointOnBarrier"/> method.</para>
    /// </summary>
    /// <param name="checkpointMetaData">Meta data for about this checkpoint</param>
    /// <param name="checkpointOptions">Options for performing this checkpoint</param>
    /// <returns>future with value of <c>false</c> if the checkpoint was not carried out, <c>true</c>
    /// otherwise</returns>
    Task<bool> TriggerCheckpointAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions);

    /// <summary>This method is called when a checkpoint is triggered as a result of receiving checkpoint
    /// barriers on all input streams.</summary>
    /// <param name="checkpointMetaData">Meta data for about this checkpoint</param>
    /// <param name="checkpointOptions">Options for performing this checkpoint</param>
    /// <param name="checkpointMetrics">Metrics about this checkpoint</param>
    /// <exception cref="IOException">Exceptions thrown as the result of triggering a checkpoint are
    /// forwarded.</exception>
    void TriggerCheckpointOnBarrier(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics);

    /// <summary>Invoked when a checkpoint has been completed, i.e., when the checkpoint coordinator has
    /// received the notification from all participating tasks.</summary>
    /// <param name="checkpointId">The ID of the checkpoint that is complete.</param>
    /// <returns>future that completes when the notification has been processed by the task.</returns>
    Task NotifyCheckpointCompleteAsync(long checkpointId);

    /// <summary>Invoked when a checkpoint has been aborted, i.e., when the checkpoint coordinator has
    /// received a decline message from one task and try to abort the targeted checkpoint by
    /// notification.</summary>
    /// <param name="checkpointId">The ID of the checkpoint that is aborted.</param>
    /// <param name="latestCompletedCheckpointId">The ID of the latest completed checkpoint.</param>
    /// <returns>future that completes when the notification has been processed by the task.</returns>
    Task NotifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId);

    /// <summary>Invoked when a checkpoint has been subsumed, i.e., when the checkpoint coordinator has
    /// confirmed one checkpoint has been finished, and try to remove the first previous
    /// checkpoint.</summary>
    /// <param name="checkpointId">The ID of the checkpoint that is subsumed.</param>
    /// <returns>future that completes when the notification has been processed by the task.</returns>
    Task NotifyCheckpointSubsumedAsync(long checkpointId);

    /// <summary>
    /// Aborts a checkpoint as the result of receiving possibly some checkpoint barriers, but at least one
    /// <see cref="CancelCheckpointMarker"/>.
    ///
    /// <para>This requires implementing tasks to forward a <see cref="CancelCheckpointMarker"/> to their
    /// outputs.</para>
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint to be aborted.</param>
    /// <param name="cause">The reason why the checkpoint was aborted during alignment</param>
    void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause);
}
