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

using System.Diagnostics;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// This runnable executes the asynchronous parts of all involved backend snapshots for the subtask.
///
/// <para>PORT NOTE: the records that a barrier has overtaken are not part of a checkpoint yet.</para>
/// </summary>
internal sealed class AsyncCheckpointRunnable : IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(AsyncCheckpointRunnable));

    private readonly string _taskName;

    private readonly Action<AsyncCheckpointRunnable> _unregister;

    private readonly bool _isTaskDeployedAsFinished;

    private readonly bool _isTaskFinished;

    private readonly Func<bool> _isTaskRunning;

    private readonly IEnvironment _taskEnvironment;

    private readonly TaskCompletionSource _finishedFuture = new();

    private readonly IAsyncExceptionHandler _asyncExceptionHandler;

    private readonly IReadOnlyDictionary<OperatorID, OperatorSnapshotFutures> _operatorSnapshotsInProgress;

    private readonly CheckpointMetaData _checkpointMetaData;

    private readonly CheckpointMetricsBuilder _checkpointMetrics;

    private readonly long _constructionTime = Stopwatch.GetTimestamp();

    private int _state = (int)AsyncCheckpointState.Running;

    /// <param name="operatorSnapshotsInProgress">The snapshots of all operators.</param>
    /// <param name="checkpointMetaData">The checkpoint.</param>
    /// <param name="checkpointMetrics">What is already known about the checkpoint.</param>
    /// <param name="taskName">The name of the task, for messages.</param>
    /// <param name="unregister">Is called at the end.</param>
    /// <param name="taskEnvironment">Gets the result.</param>
    /// <param name="asyncExceptionHandler">Is told if even the failure of the checkpoint can't be
    /// reported.</param>
    /// <param name="isTaskDeployedAsFinished">Whether all operators were already finished when the task was
    /// restored.</param>
    /// <param name="isTaskFinished">Whether all operators are finished now.</param>
    /// <param name="isTaskRunning">Whether the task is running.</param>
    public AsyncCheckpointRunnable(
        IReadOnlyDictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        CheckpointMetaData checkpointMetaData,
        CheckpointMetricsBuilder checkpointMetrics,
        string taskName,
        Action<AsyncCheckpointRunnable> unregister,
        IEnvironment taskEnvironment,
        IAsyncExceptionHandler asyncExceptionHandler,
        bool isTaskDeployedAsFinished,
        bool isTaskFinished,
        Func<bool> isTaskRunning)
    {
        _operatorSnapshotsInProgress = operatorSnapshotsInProgress;
        _checkpointMetaData = checkpointMetaData;
        _checkpointMetrics = checkpointMetrics;
        _taskName = taskName;
        _unregister = unregister;
        _taskEnvironment = taskEnvironment;
        _asyncExceptionHandler = asyncExceptionHandler;
        _isTaskDeployedAsFinished = isTaskDeployedAsFinished;
        _isTaskFinished = isTaskFinished;
        _isTaskRunning = isTaskRunning;
    }

    private enum AsyncCheckpointState
    {
        Running,

        Discarded,

        Completed,
    }

    public bool IsRunning => Volatile.Read(ref _state) == (int)AsyncCheckpointState.Running;

    public long CheckpointId => _checkpointMetaData.CheckpointId;

    /// <summary>Is done as soon as <see cref="Run"/> has ended, and has its exception if it has
    /// failed.</summary>
    public Task FinishedFuture => _finishedFuture.Task;

    /// <summary>
    /// Takes the snapshots, and reports the result.
    ///
    /// <para>PORT NOTE: when a task ends, it interrupts this thread. This may only end the work for the
    /// snapshots. In Java, hardly anything else can be interrupted anyway. In .NET, an interruption also
    /// breaks the locks inside of .NET's own classes. The state could get lost then, and an exception that
    /// leaves this method would end the whole process with all of its tasks.</para>
    /// </summary>
    public void Run()
    {
        using (Interruption.Delay())
        {
            Log.LogDebug(
                "{TaskName} - started executing asynchronous part of checkpoint {CheckpointId}. Asynchronous "
                    + "start delay: {Delay} ms",
                _taskName,
                CheckpointId,
                GetMillisSinceConstruction());

            FileSystemSafetyNet.InitializeSafetyNetForThread();
        }
        try
        {
            SnapshotsFinalizeResult result = _isTaskDeployedAsFinished
                ? new SnapshotsFinalizeResult(
                    TaskStateSnapshot.FinishedOnRestore, TaskStateSnapshot.FinishedOnRestore)
                : FinalizeNonFinishedSnapshots();

            using (Interruption.Delay())
            {
                Complete(result);
            }
        }
        catch (Exception e)
        {
            using (Interruption.Delay())
            {
                Log.LogInformation(
                    e,
                    "{TaskName} - asynchronous part of checkpoint {CheckpointId} could not be completed.",
                    _taskName,
                    CheckpointId);
                HandleExecutionException(e);
                FutureUtils.CompleteExceptionally(_finishedFuture, e);
            }
        }
        finally
        {
            using (Interruption.Delay())
            {
                _unregister(this);
                FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
            }
        }
    }

    private void Complete(SnapshotsFinalizeResult result)
    {
        long asyncDurationMillis = GetMillisSinceConstruction();
        _checkpointMetrics.SetBytesPersistedDuringAlignment(0);
        _checkpointMetrics.SetAsyncDurationMillis(asyncDurationMillis);

        if (TryChangeState(AsyncCheckpointState.Running, AsyncCheckpointState.Completed))
        {
            try
            {
                ReportCompletedSnapshotStates(result, asyncDurationMillis);
            }
            catch (Exception reportFailure)
            {
                // Upload already succeeded; JM is authoritative for state cleanup. Running Cleanup() here
                // could delete files referenced by a checkpoint the JM has already completed (ACK applied but
                // response RPC failed). Decline so JM aborts the still-pending checkpoint quickly; if the ACK
                // was actually applied, the decline arrives after the checkpoint moved to Completed and is
                // silently dropped by the coordinator.
                DeclineWithoutDiscard(reportFailure);
            }
        }
        else
        {
            Log.LogDebug(
                "{TaskName} - asynchronous part of checkpoint {CheckpointId} could not be completed because "
                    + "it was closed before.",
                _taskName,
                CheckpointId);
        }
        FutureUtils.Complete(_finishedFuture);
    }

    private long GetMillisSinceConstruction() =>
        (long)Stopwatch.GetElapsedTime(_constructionTime).TotalMilliseconds;

    private bool TryChangeState(AsyncCheckpointState from, AsyncCheckpointState to) =>
        Interlocked.CompareExchange(ref _state, (int)to, (int)from) == (int)from;

    private SnapshotsFinalizeResult FinalizeNonFinishedSnapshots()
    {
        var jobManagerTaskOperatorSubtaskStates = new TaskStateSnapshot(_isTaskFinished);
        var localTaskOperatorSubtaskStates = new TaskStateSnapshot(_isTaskFinished);
        foreach ((OperatorID operatorID, OperatorSnapshotFutures snapshotInProgress) in
            _operatorSnapshotsInProgress)
        {
            // finalize the async part of all by executing all snapshot runnables
            OperatorSnapshotFinalizer finalizedSnapshots =
                OperatorSnapshotFinalizer.Create(snapshotInProgress);
            jobManagerTaskOperatorSubtaskStates.PutSubtaskStateByOperatorID(
                operatorID, finalizedSnapshots.JobManagerOwnedState);
            localTaskOperatorSubtaskStates.PutSubtaskStateByOperatorID(
                operatorID, finalizedSnapshots.TaskLocalState);
        }
        return new SnapshotsFinalizeResult(
            jobManagerTaskOperatorSubtaskStates, localTaskOperatorSubtaskStates);
    }

    private void ReportCompletedSnapshotStates(SnapshotsFinalizeResult result, long asyncDurationMillis)
    {
        (TaskStateSnapshot acknowledgedTaskStateSnapshot, TaskStateSnapshot localTaskStateSnapshot) = result;

        // We signal stateless tasks by reporting null, so that there are no attempts to assign empty state to
        // stateless tasks on restore. This enables simple job modifications that only concern stateless
        // without the need to assign them uids to match their (always empty) states.
        _taskEnvironment.TaskStateManager.ReportTaskStateSnapshots(
            _checkpointMetaData,
            _checkpointMetrics
                .SetBytesPersistedOfThisCheckpoint(acknowledgedTaskStateSnapshot.CheckpointedSize)
                .SetTotalBytesPersisted(acknowledgedTaskStateSnapshot.StateSize)
                .Build(),
            acknowledgedTaskStateSnapshot.HasState ? acknowledgedTaskStateSnapshot : null,
            localTaskStateSnapshot.HasState ? localTaskStateSnapshot : null);

        Log.LogDebug(
            "{TaskName} - finished asynchronous part of checkpoint {CheckpointId}. Asynchronous duration: "
                + "{Duration} ms",
            _taskName,
            CheckpointId,
            asyncDurationMillis);
        Log.LogTrace(
            "{TaskName} - reported the following states in snapshot for checkpoint {CheckpointId}: "
                + "{Snapshot}.",
            _taskName,
            CheckpointId,
            acknowledgedTaskStateSnapshot);
    }

    private void ReportAbortedSnapshotStats(long stateSize, long checkpointedSize)
    {
        CheckpointMetrics metrics = _checkpointMetrics
            .SetTotalBytesPersisted(stateSize)
            .SetBytesPersistedOfThisCheckpoint(checkpointedSize)
            .BuildIncomplete();
        Log.LogTrace(
            "{TaskName} - report failed checkpoint stats: {CheckpointId} {Metrics}",
            _taskName,
            CheckpointId,
            metrics);
        _taskEnvironment.TaskStateManager.ReportIncompleteTaskStateSnapshots(_checkpointMetaData, metrics);
    }

    private void DeclineWithoutDiscard(Exception reportFailure)
    {
        Log.LogWarning(
            reportFailure,
            "{TaskName} - failed to report completed checkpoint {CheckpointId} to JobManager. Declining "
                + "without discarding uploaded state.",
            _taskName,
            CheckpointId);
        if (!_isTaskRunning())
        {
            return;
        }

        try
        {
            _taskEnvironment.DeclineCheckpoint(
                CheckpointId,
                new CheckpointException(CheckpointFailureReason.CheckpointAsyncException, reportFailure));
        }
        catch (Exception declineFailure)
        {
            Log.LogWarning(
                declineFailure,
                "{TaskName} - failed to decline checkpoint {CheckpointId} after report failure.",
                _taskName,
                CheckpointId);
        }
    }

    private void HandleExecutionException(Exception e)
    {
        if (!TryChangeState(AsyncCheckpointState.Running, AsyncCheckpointState.Discarded))
        {
            Log.LogTrace(
                e, "Caught followup exception from a failed checkpoint thread. This can be ignored.");
            return;
        }

        Exception failure = IOUtils.RunAfterFailure(e, () => Cleanup());
        var checkpointException = new FlinkException(
            $"Could not materialize checkpoint {CheckpointId} for operator {_taskName}.", failure);
        if (!_isTaskRunning())
        {
            // We never decline checkpoint after task is not running to avoid unexpected job failover, which
            // caused by exceeding checkpoint tolerable failure threshold.
            Log.LogInformation(
                "Ignore decline of checkpoint {CheckpointId} as task is not running anymore.", CheckpointId);
            return;
        }

        // We only report the exception for the original cause of fail and cleanup. Otherwise this followup
        // exception could race the original exception in failing the task.
        try
        {
            // If this failure is already a CheckpointException, do not overwrite the original
            // CheckpointFailureReason
            CheckpointFailureReason reportedFailureReason =
                ExceptionUtils.FindException<CheckpointException>(failure)?.CheckpointFailureReason
                    ?? CheckpointFailureReason.CheckpointAsyncException;
            _taskEnvironment.DeclineCheckpoint(
                CheckpointId, new CheckpointException(reportedFailureReason, checkpointException));
        }
        catch (Exception unhandled)
        {
            _asyncExceptionHandler.HandleAsyncException(
                "Failure in asynchronous checkpoint materialization", new AsynchronousException(unhandled));
        }
    }

    /// <summary>Discards the state, unless the checkpoint has already been reported. Like the end of
    /// <see cref="Run"/>, this can't be interrupted.</summary>
    public void Dispose()
    {
        using (Interruption.Delay())
        {
            if (TryChangeState(AsyncCheckpointState.Running, AsyncCheckpointState.Discarded))
            {
                try
                {
                    (long stateSize, long checkpointedSize) = Cleanup();
                    ReportAbortedSnapshotStats(stateSize, checkpointedSize);
                }
                catch (Exception cleanupException)
                {
                    Log.LogWarning(
                        cleanupException, "Could not properly clean up the async checkpoint runnable.");
                }
            }
            else
            {
                Log.LogDebug(
                    "{TaskName} - asynchronous checkpointing operation for checkpoint {CheckpointId} has "
                        + "already been completed. Thus, the state handles are not cleaned up.",
                    _taskName,
                    CheckpointId);
            }
        }
    }

    /// <summary>Cleans up ongoing operator snapshot results and non partitioned state handles.</summary>
    /// <returns>discarded full/incremental size (if available).</returns>
    private (long StateSize, long CheckpointedSize) Cleanup()
    {
        Log.LogDebug(
            "Cleanup AsyncCheckpointRunnable for checkpoint {CheckpointId} of {TaskName}.",
            CheckpointId,
            _taskName);

        long stateSize = 0;
        long checkpointedSize = 0;
        IOUtils.RunAll(_operatorSnapshotsInProgress.Values.Select(snapshot => (Action)(() =>
        {
            (long discardedSize, long discardedCheckpointedSize) = snapshot.Cancel();
            stateSize += discardedSize;
            checkpointedSize += discardedCheckpointedSize;
        })));
        return (stateSize, checkpointedSize);
    }

    private readonly record struct SnapshotsFinalizeResult(
        TaskStateSnapshot JobManagerTaskOperatorSubtaskStates,
        TaskStateSnapshot LocalTaskOperatorSubtaskStates);
}
