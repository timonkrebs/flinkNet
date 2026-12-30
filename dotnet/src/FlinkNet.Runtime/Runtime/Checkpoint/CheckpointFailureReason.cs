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

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>Various reasons why a checkpoint was failure.</summary>
public enum CheckpointFailureReason
{
    PeriodicSchedulerShutdown,
    TooManyCheckpointRequests,
    MinimumTimeBetweenCheckpoints,
    NotAllRequiredTasksRunning,
    IoException,
    BlockingOutputExist,
    CheckpointAsyncException,
    ChannelStateSharedStreamException,
    CheckpointExpired,
    CheckpointSubsumed,
    CheckpointDeclined,
    CheckpointDeclinedTaskNotReady,
    CheckpointDeclinedTaskClosing,
    CheckpointDeclinedSubsumed,
    CheckpointDeclinedOnCancellationBarrier,
    CheckpointDeclinedInputEndOfStream,
    CheckpointCoordinatorShutdown,
    CheckpointCoordinatorSuspend,
    JobFailoverRegion,
    TaskFailure,
    TaskCheckpointFailure,
    UnknownTaskCheckpointNotificationFailure,
    FinalizeCheckpointFailure,
    TriggerCheckpointFailure,
}

/// <summary>The messages of <see cref="CheckpointFailureReason"/>.</summary>
public static class CheckpointFailureReasons
{
    public static string Message(this CheckpointFailureReason reason) => reason switch
    {
        CheckpointFailureReason.PeriodicSchedulerShutdown => "Periodic checkpoint scheduler is shut down.",
        CheckpointFailureReason.TooManyCheckpointRequests =>
            "The maximum number of queued checkpoint requests exceeded",
        CheckpointFailureReason.MinimumTimeBetweenCheckpoints =>
            "The minimum time between checkpoints is still pending. "
                + "Checkpoint will be triggered after the minimum time.",
        CheckpointFailureReason.NotAllRequiredTasksRunning =>
            "Not all required tasks are currently running.",
        CheckpointFailureReason.IoException =>
            "An Exception occurred while triggering the checkpoint. IO-problem detected.",
        CheckpointFailureReason.BlockingOutputExist => "Blocking output edge exists in running tasks.",
        CheckpointFailureReason.CheckpointAsyncException => "Asynchronous task checkpoint failed.",
        CheckpointFailureReason.ChannelStateSharedStreamException =>
            "The checkpoint was aborted due to exception of other subtasks sharing the ChannelState file.",
        CheckpointFailureReason.CheckpointExpired => "Checkpoint expired before completing.",
        CheckpointFailureReason.CheckpointSubsumed => "Checkpoint has been subsumed.",
        CheckpointFailureReason.CheckpointDeclined => "Checkpoint was declined.",
        CheckpointFailureReason.CheckpointDeclinedTaskNotReady => "Checkpoint was declined (tasks not ready)",
        CheckpointFailureReason.CheckpointDeclinedTaskClosing => "Checkpoint was declined (task is closing)",
        CheckpointFailureReason.CheckpointDeclinedSubsumed =>
            "Checkpoint was canceled because a barrier from newer checkpoint was received.",
        CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier =>
            "Task received cancellation from one of its inputs",
        CheckpointFailureReason.CheckpointDeclinedInputEndOfStream =>
            "Checkpoint was declined because one input stream is finished",
        CheckpointFailureReason.CheckpointCoordinatorShutdown => "CheckpointCoordinator shutdown.",
        CheckpointFailureReason.CheckpointCoordinatorSuspend => "Checkpoint Coordinator is suspending.",
        CheckpointFailureReason.JobFailoverRegion => "FailoverRegion is restarting.",
        CheckpointFailureReason.TaskFailure => "Task has failed.",
        CheckpointFailureReason.TaskCheckpointFailure => "Task local checkpoint failure.",
        CheckpointFailureReason.UnknownTaskCheckpointNotificationFailure =>
            "Unknown task for the checkpoint to notify.",
        CheckpointFailureReason.FinalizeCheckpointFailure => "Failure to finalize checkpoint.",
        CheckpointFailureReason.TriggerCheckpointFailure => "Trigger checkpoint failure.",
        _ => throw new ArgumentOutOfRangeException(nameof(reason), reason, null),
    };

    /// <returns>true if this value indicates a failure reason happening before a checkpoint is passed to a
    /// job's tasks.</returns>
    public static bool IsPreFlight(this CheckpointFailureReason reason) =>
        reason <= CheckpointFailureReason.BlockingOutputExist;
}
