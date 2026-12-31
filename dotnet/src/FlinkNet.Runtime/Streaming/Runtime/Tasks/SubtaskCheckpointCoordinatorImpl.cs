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
using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Saves the state of a task in checkpoints: the synchronous part in the thread of the task, the rest in the
/// background.
///
/// <para>PORT NOTE: the records that a barrier has overtaken are not part of a checkpoint yet, and the state
/// of several tasks can't share a file.</para>
/// </summary>
internal sealed class SubtaskCheckpointCoordinatorImpl : ISubtaskCheckpointCoordinator
{
    private const int CheckpointExecutionDelayLogThresholdMs = 30_000;

    private static readonly ILogger Log =
        FlinkLogging.CreateLogger(typeof(SubtaskCheckpointCoordinatorImpl));

    private readonly bool _enableCheckpointAfterTasksFinished;

    private readonly CachingCheckpointStorageWorkerView _checkpointStorage;

    private readonly string _taskName;

    private readonly Action<Action> _executeAsync;

    private readonly IEnvironment _environment;

    private readonly IAsyncExceptionHandler _asyncExceptionHandler;

    private readonly Func<IChannelStateWriter, long, Task> _prepareInputSnapshot;

    /// <summary>The IDs of the checkpoint for which we are notified aborted.</summary>
    private readonly SortedSet<long> _abortedCheckpointIds = [];

    private readonly int _maxRecordAbortedCheckpoints;

    private readonly BarrierAlignmentUtil.DelayableTimer _registerTimer;

    /// <summary>Lock that guards state of the AsyncCheckpointRunnable registry.</summary>
    private readonly object _lock = new();

    private readonly Dictionary<long, AsyncCheckpointRunnable> _checkpoints = [];

    /// <summary>Indicates if this registry is closed.</summary>
    private bool _closed;

    private long _maxAbortedCheckpointId;

    private long _lastCheckpointId = -1L;

    /// <summary>Cancels the timer that turns the barrier into an unaligned one. It is only used in the thread
    /// of the task.</summary>
    private Action? _cancelAlignmentTimer;

    /// <summary>The checkpoint that the timer belongs to.</summary>
    private long _alignmentCheckpointId;

    /// <param name="checkpointStorage">Where the state is saved.</param>
    /// <param name="taskName">The name of the task, for messages.</param>
    /// <param name="executeAsync">Runs an action in the background.</param>
    /// <param name="environment">Gets the results.</param>
    /// <param name="asyncExceptionHandler">Is told if even the failure of a checkpoint can't be
    /// reported.</param>
    /// <param name="prepareInputSnapshot">Saves the records that a barrier has overtaken in the
    /// inputs.</param>
    /// <param name="maxRecordAbortedCheckpoints">How many aborted checkpoints are remembered.</param>
    /// <param name="channelStateWriter">Saves the records that a barrier has overtaken.</param>
    /// <param name="enableCheckpointAfterTasksFinished">Whether there are still checkpoints after some of the
    /// tasks have finished.</param>
    /// <param name="registerTimer">Registers a timer in the thread of the task.</param>
    public SubtaskCheckpointCoordinatorImpl(
        ICheckpointStorageWorkerView checkpointStorage,
        string taskName,
        Action<Action> executeAsync,
        IEnvironment environment,
        IAsyncExceptionHandler asyncExceptionHandler,
        Func<IChannelStateWriter, long, Task> prepareInputSnapshot,
        int maxRecordAbortedCheckpoints,
        IChannelStateWriter channelStateWriter,
        bool enableCheckpointAfterTasksFinished,
        BarrierAlignmentUtil.DelayableTimer registerTimer)
    {
        _checkpointStorage = new CachingCheckpointStorageWorkerView(checkpointStorage);
        _taskName = taskName;
        _executeAsync = executeAsync;
        _environment = environment;
        _asyncExceptionHandler = asyncExceptionHandler;
        _prepareInputSnapshot = prepareInputSnapshot;
        _maxRecordAbortedCheckpoints = maxRecordAbortedCheckpoints;
        ChannelStateWriter = channelStateWriter;
        _enableCheckpointAfterTasksFinished = enableCheckpointAfterTasksFinished;
        _registerTimer = registerTimer;
    }

    public ICheckpointStorageWorkerView CheckpointStorage => _checkpointStorage;

    public IChannelStateWriter ChannelStateWriter { get; }

    [VisibleForTesting]
    internal int AsyncCheckpointRunnableSize
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _checkpoints.Count;
            }
        }
    }

    [VisibleForTesting]
    internal int AbortedCheckpointSize => _abortedCheckpointIds.Count;

    public void AbortCheckpointOnBarrier(
        long checkpointId, CheckpointException cause, OperatorChain operatorChain)
    {
        Log.LogDebug(
            "Aborting checkpoint via cancel-barrier {CheckpointId} for task {TaskName}",
            checkpointId,
            _taskName);
        _lastCheckpointId = Math.Max(_lastCheckpointId, checkpointId);
        _abortedCheckpointIds.RemoveWhere(id => id < _lastCheckpointId);

        _checkpointStorage.ClearCacheFor(checkpointId);

        ChannelStateWriter.Abort(checkpointId, cause, cleanup: true);

        // notify the coordinator that we decline this checkpoint
        _environment.DeclineCheckpoint(checkpointId, cause);

        if (checkpointId == _alignmentCheckpointId)
        {
            CancelAlignmentTimer();
        }
        // notify all downstream operators that they should not wait for a barrier from us and abort
        // checkpoint.
        operatorChain.AbortCheckpoint(checkpointId, cause);
        operatorChain.BroadcastEvent(new CancelCheckpointMarker(checkpointId));
    }

    private void CancelAlignmentTimer()
    {
        _cancelAlignmentTimer?.Invoke();
        _cancelAlignmentTimer = null;
    }

    public void CheckpointState(
        CheckpointMetaData metadata,
        CheckpointOptions options,
        CheckpointMetricsBuilder metrics,
        OperatorChain operatorChain,
        bool isTaskFinished,
        Func<bool> isRunning)
    {
        long checkpointId = metadata.CheckpointId;

        // All of the following steps happen as an atomic step from the perspective of barriers and
        // records/watermarks/timers/callbacks. We generally try to emit the checkpoint barrier as soon as
        // possible to not affect downstream checkpoint alignments
        if (_lastCheckpointId >= checkpointId)
        {
            Log.LogInformation(
                "Out of order checkpoint barrier (aborted previously?): {LastCheckpointId} >= {CheckpointId}",
                _lastCheckpointId,
                checkpointId);
            ChannelStateWriter.Abort(checkpointId, new OperationCanceledException(), cleanup: true);
            CheckAndClearAbortedStatus(checkpointId);
            return;
        }

        LogCheckpointProcessingDelay(metadata);

        // Step (0): Record the last triggered checkpointId and abort the sync phase of checkpoint if
        // necessary.
        _lastCheckpointId = checkpointId;
        if (CheckAndClearAbortedStatus(checkpointId))
        {
            // broadcast cancel checkpoint marker to avoid downstream back-pressure due to checkpoint barrier
            // align.
            operatorChain.BroadcastEvent(new CancelCheckpointMarker(checkpointId));
            ChannelStateWriter.Abort(checkpointId, CreateAbortNotification(), cleanup: true);
            Log.LogInformation(
                "Checkpoint {CheckpointId} has been notified as aborted, would not trigger any checkpoint.",
                checkpointId);
            return;
        }

        // if checkpoint has been previously unaligned, but was forced to be aligned (pointwise connection),
        // revert it here so that it can jump over output data
        if (options.Alignment == CheckpointOptions.AlignmentType.ForcedAligned)
        {
            options = options.WithUnalignedSupported();
            InitInputsCheckpoint(checkpointId, options);
        }

        // Step (1): Prepare the checkpoint, allow operators to do some pre-barrier work.
        //           The pre-barrier work should be nothing or minimal in the common case.
        operatorChain.PrepareSnapshotPreBarrier(checkpointId);

        // Step (2): Send the checkpoint barrier downstream
        if (Log.IsEnabled(LogLevel.Debug))
        {
            long now = SystemClock.Instance.AbsoluteTimeMillis();
            Log.LogDebug(
                "Task {TaskName} broadcastEvent at {Now}, triggerTime {TriggerTime}, passed time "
                    + "{PassedTime}",
                _taskName,
                now,
                metadata.Timestamp,
                now - metadata.Timestamp);
        }
        var checkpointBarrier = new CheckpointBarrier(checkpointId, metadata.Timestamp, options);
        operatorChain.BroadcastEvent(checkpointBarrier, options.IsUnalignedCheckpoint);

        // Step (3): Register alignment timer to timeout aligned barrier to unaligned barrier
        RegisterAlignmentTimer(operatorChain, checkpointBarrier);

        // Step (4): Prepare to spill the in-flight buffers for input and output
        if (options.NeedsChannelState)
        {
            // output data already written while broadcasting event
            ChannelStateWriter.FinishOutput(checkpointId);
        }

        // Step (5): Take the state snapshot. This should be largely asynchronous, to not impact progress of
        // the streaming topology
        var snapshotFutures = new Dictionary<OperatorID, OperatorSnapshotFutures>(
            operatorChain.NumberOfOperators);
        try
        {
            TakeSnapshotSync(snapshotFutures, metadata, metrics, options, operatorChain, isRunning);
            FinishAndReportAsync(
                snapshotFutures,
                metadata,
                metrics,
                operatorChain.IsTaskDeployedAsFinished,
                isTaskFinished,
                isRunning);
        }
        catch (Exception e)
        {
            Cleanup(snapshotFutures, checkpointId, metrics, e);
            throw;
        }
    }

    private void RegisterAlignmentTimer(OperatorChain operatorChain, CheckpointBarrier checkpointBarrier)
    {
        // The timer isn't triggered when the checkpoint completes quickly, so cancel timer here.
        CancelAlignmentTimer();
        if (!checkpointBarrier.CheckpointOptions.IsTimeoutable)
        {
            return;
        }

        long checkpointId = checkpointBarrier.Id;
        long timerDelay = BarrierAlignmentUtil.GetTimerDelay(SystemClock.Instance, checkpointBarrier);
        _alignmentCheckpointId = checkpointId;
        _cancelAlignmentTimer = _registerTimer(
            () =>
            {
                operatorChain.AlignedBarrierTimeout(checkpointId);
                // PORT NOTE: Java's also forgets the timer of a newer checkpoint, if this one has already
                // been triggered when the newer checkpoint has started.
                if (checkpointId == _alignmentCheckpointId)
                {
                    _cancelAlignmentTimer = null;
                }
            },
            TimeSpan.FromMilliseconds(timerDelay));
    }

    public void NotifyCheckpointComplete(
        long checkpointId, OperatorChain operatorChain, Func<bool> isRunning) =>
        NotifyCheckpoint(checkpointId, operatorChain, isRunning, NotifyCheckpointOperation.Complete);

    public void NotifyCheckpointAborted(
        long checkpointId, OperatorChain operatorChain, Func<bool> isRunning) =>
        NotifyCheckpoint(checkpointId, operatorChain, isRunning, NotifyCheckpointOperation.Abort);

    public void NotifyCheckpointSubsumed(
        long checkpointId, OperatorChain operatorChain, Func<bool> isRunning) =>
        NotifyCheckpoint(checkpointId, operatorChain, isRunning, NotifyCheckpointOperation.Subsume);

    private void NotifyCheckpoint(
        long checkpointId,
        OperatorChain operatorChain,
        Func<bool> isRunning,
        NotifyCheckpointOperation operation) =>
        IOUtils.RunAll(
        [
            () => NotifyOperators(checkpointId, operatorChain, isRunning, operation),
            () =>
            {
                switch (operation)
                {
                    case NotifyCheckpointOperation.Abort:
                        _environment.TaskStateManager.NotifyCheckpointAborted(checkpointId);
                        break;
                    case NotifyCheckpointOperation.Complete:
                        _environment.TaskStateManager.NotifyCheckpointComplete(checkpointId);
                        break;
                }
            },
        ]);

    private void NotifyOperators(
        long checkpointId,
        OperatorChain operatorChain,
        Func<bool> isRunning,
        NotifyCheckpointOperation operation)
    {
        if (!isRunning())
        {
            Log.LogDebug(
                "Ignoring notification of checkpoint {Operation} {CheckpointId} for not-running task "
                    + "{TaskName}",
                operation,
                checkpointId,
                _taskName);
            return;
        }

        Log.LogDebug(
            "Notification of checkpoint {Operation} {CheckpointId} for task {TaskName}",
            operation,
            checkpointId,
            _taskName);
        switch (operation)
        {
            case NotifyCheckpointOperation.Abort:
                CancelAsyncCheckpointRunnable(checkpointId);
                if (checkpointId > _lastCheckpointId)
                {
                    // only record checkpoints that have not triggered on task side.
                    _abortedCheckpointIds.Add(checkpointId);
                    if (_abortedCheckpointIds.Count > _maxRecordAbortedCheckpoints)
                    {
                        _abortedCheckpointIds.Remove(_abortedCheckpointIds.Min);
                    }
                    _maxAbortedCheckpointId = Math.Max(_maxAbortedCheckpointId, checkpointId);
                }
                ChannelStateWriter.Abort(checkpointId, CreateAbortNotification(), cleanup: false);
                operatorChain.NotifyCheckpointAborted(checkpointId);
                break;
            case NotifyCheckpointOperation.Complete:
                operatorChain.NotifyCheckpointComplete(checkpointId);
                break;
            case NotifyCheckpointOperation.Subsume:
                operatorChain.NotifyCheckpointSubsumed(checkpointId);
                break;
        }
    }

    private static OperationCanceledException CreateAbortNotification() =>
        new("checkpoint aborted via notification");

    public void InitInputsCheckpoint(long id, CheckpointOptions checkpointOptions)
    {
        if (checkpointOptions.IsUnalignedCheckpoint)
        {
            ChannelStateWriter.Start(id, checkpointOptions);
            PrepareInflightDataSnapshot(id);
        }
        else if (checkpointOptions.IsTimeoutable)
        {
            // The output buffer may need to be snapshotted, so start the ChannelStateWriter here.
            ChannelStateWriter.Start(id, checkpointOptions);
            ChannelStateWriter.FinishInput(id);
        }
    }

    /// <summary>
    /// Waits for all the pending checkpoints to finish their asynchronous step.
    ///
    /// <para>PORT NOTE: if the thread is interrupted, this method ends. Java's ignores the interruption, and
    /// goes on with the next checkpoint.</para>
    /// </summary>
    public void WaitForPendingCheckpoints()
    {
        if (!_enableCheckpointAfterTasksFinished)
        {
            return;
        }

        foreach (AsyncCheckpointRunnable runnable in GetAsyncCheckpointRunnables())
        {
            // An exception of the checkpoint must not be confused with an interruption of this thread.
            runnable.FinishedFuture
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing)
                .GetAwaiter()
                .GetResult();
            if (runnable.FinishedFuture.Exception is { } e)
            {
                Log.LogDebug(
                    e,
                    "Async runnable for checkpoint {CheckpointId} throws exception and exit",
                    runnable.CheckpointId);
            }
        }
    }

    private List<AsyncCheckpointRunnable> GetAsyncCheckpointRunnables()
    {
        using (Synchronized.On(_lock))
        {
            return [.. _checkpoints.Values];
        }
    }

    public void Dispose()
    {
        CancelAlignmentTimer();
        Cancel();
    }

    public void Cancel()
    {
        List<AsyncCheckpointRunnable> asyncCheckpointRunnables;
        using (Synchronized.On(_lock))
        {
            _closed = true;
            asyncCheckpointRunnables = [.. _checkpoints.Values];
            _checkpoints.Clear();
        }
        IOUtils.CloseAllQuietly(asyncCheckpointRunnables);
    }

    private bool CheckAndClearAbortedStatus(long checkpointId) =>
        _abortedCheckpointIds.Remove(checkpointId)
            || checkpointId + _maxRecordAbortedCheckpoints < _maxAbortedCheckpointId;

    private void RegisterAsyncCheckpointRunnable(AsyncCheckpointRunnable asyncCheckpointRunnable)
    {
        using (Synchronized.On(_lock))
        {
            if (_closed)
            {
                Log.LogDebug(
                    "Cannot register Closeable, this subtaskCheckpointCoordinator is already closed. Closing "
                        + "argument.");
                asyncCheckpointRunnable.Dispose();
            }
            else
            {
                _checkpoints.Add(asyncCheckpointRunnable.CheckpointId, asyncCheckpointRunnable);
            }
        }
    }

    private void UnregisterAsyncCheckpointRunnable(AsyncCheckpointRunnable asyncCheckpointRunnable)
    {
        using (Synchronized.On(_lock))
        {
            _checkpoints.Remove(asyncCheckpointRunnable.CheckpointId);
        }
    }

    /// <summary>Cancel the async checkpoint runnable with given checkpoint id, if there is one.</summary>
    private void CancelAsyncCheckpointRunnable(long checkpointId)
    {
        AsyncCheckpointRunnable? asyncCheckpointRunnable;
        using (Synchronized.On(_lock))
        {
            _checkpoints.Remove(checkpointId, out asyncCheckpointRunnable);
        }
        if (asyncCheckpointRunnable is not null)
        {
            _executeAsync(asyncCheckpointRunnable.Dispose);
        }
    }

    private void Cleanup(
        Dictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        long checkpointId,
        CheckpointMetricsBuilder metrics,
        Exception cause)
    {
        ChannelStateWriter.Abort(checkpointId, cause, cleanup: true);

        foreach (OperatorSnapshotFutures operatorSnapshotResult in operatorSnapshotsInProgress.Values)
        {
            try
            {
                operatorSnapshotResult.Cancel();
            }
            catch (Exception e)
            {
                Log.LogWarning(e, "Could not properly cancel an operator snapshot result.");
            }
        }

        Log.LogDebug(
            "{TaskName} - did NOT finish synchronous part of checkpoint {CheckpointId}. Alignment duration: "
                + "{AlignmentDuration} ms, snapshot duration {SnapshotDuration} ms",
            _taskName,
            checkpointId,
            metrics.GetAlignmentDurationNanosOrDefault() / 1_000_000,
            metrics.SyncDurationMillis);
    }

    private void PrepareInflightDataSnapshot(long checkpointId)
    {
        Task inputSnapshot = _prepareInputSnapshot(ChannelStateWriter, checkpointId);
        FutureUtils.ThenRun(
            inputSnapshot,
            () =>
            {
                if (inputSnapshot.Exception?.InnerException is { } e)
                {
                    // the result is needed and cleaned up by the one who asks for it
                    ChannelStateWriter.Abort(checkpointId, e, cleanup: false);
                }
                else
                {
                    ChannelStateWriter.FinishInput(checkpointId);
                }
            });
    }

    private void FinishAndReportAsync(
        Dictionary<OperatorID, OperatorSnapshotFutures> snapshotFutures,
        CheckpointMetaData metadata,
        CheckpointMetricsBuilder metrics,
        bool isTaskDeployedAsFinished,
        bool isTaskFinished,
        Func<bool> isRunning)
    {
        var asyncCheckpointRunnable = new AsyncCheckpointRunnable(
            snapshotFutures,
            metadata,
            metrics,
            _taskName,
            UnregisterAsyncCheckpointRunnable,
            _environment,
            _asyncExceptionHandler,
            isTaskDeployedAsFinished,
            isTaskFinished,
            isRunning);
        RegisterAsyncCheckpointRunnable(asyncCheckpointRunnable);

        // we are transferring ownership over snapshotFutures for cleanup to the thread, active on submit
        _executeAsync(asyncCheckpointRunnable.Run);
    }

    private void TakeSnapshotSync(
        Dictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        CheckpointMetaData checkpointMetaData,
        CheckpointMetricsBuilder checkpointMetrics,
        CheckpointOptions checkpointOptions,
        OperatorChain operatorChain,
        Func<bool> isRunning)
    {
        if (operatorChain.IsClosed)
        {
            throw new InvalidOperationException(
                "OperatorChain and Task should never be closed at this point");
        }

        long checkpointId = checkpointMetaData.CheckpointId;
        long started = Stopwatch.GetTimestamp();

        ICheckpointStreamFactory storage = _checkpointStorage.ResolveCheckpointStorageLocation(
            checkpointId, checkpointOptions.TargetLocation);
        try
        {
            operatorChain.SnapshotState(
                operatorSnapshotsInProgress, checkpointMetaData, checkpointOptions, isRunning, storage);
        }
        finally
        {
            _checkpointStorage.ClearCacheFor(checkpointId);
        }

        checkpointMetrics.SetSyncDurationMillis((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);

        Log.LogDebug(
            "{TaskName} - finished synchronous part of checkpoint {CheckpointId}. Alignment duration: "
                + "{AlignmentDuration} ms, snapshot duration {SnapshotDuration} ms, is unaligned checkpoint "
                + ": {IsUnaligned}",
            _taskName,
            checkpointId,
            checkpointMetrics.GetAlignmentDurationNanosOrDefault() / 1_000_000,
            checkpointMetrics.SyncDurationMillis,
            checkpointOptions.IsUnalignedCheckpoint);
    }

    private static void LogCheckpointProcessingDelay(CheckpointMetaData checkpointMetaData)
    {
        long delay = SystemClock.Instance.AbsoluteTimeMillis() - checkpointMetaData.ReceiveTimestamp;
        if (delay >= CheckpointExecutionDelayLogThresholdMs)
        {
            Log.LogWarning(
                "Time from receiving all checkpoint barriers/RPC for checkpoint {CheckpointId} to executing "
                    + "it exceeded threshold: {Delay}ms",
                checkpointMetaData.CheckpointId,
                delay);
        }
    }

    /// <summary>Caches checkpoint output stream factories to prevent multiple output stream per checkpoint.
    /// This could result from requesting output stream by different entities (this and the channel state
    /// writer). We can't just pass a stream to the channel state writer because it can receive checkpoint
    /// call earlier than this class in some unaligned checkpoints scenarios.</summary>
    private sealed class CachingCheckpointStorageWorkerView(ICheckpointStorageWorkerView storage)
        : ICheckpointStorageWorkerView
    {
        private readonly Dictionary<long, ICheckpointStreamFactory> _cache = [];

        public void ClearCacheFor(long checkpointId)
        {
            using (Synchronized.On(_cache))
            {
                _cache.Remove(checkpointId);
            }
        }

        public ICheckpointStreamFactory ResolveCheckpointStorageLocation(
            long checkpointId, CheckpointStorageLocationReference reference)
        {
            using (Synchronized.On(_cache))
            {
                if (!_cache.TryGetValue(checkpointId, out ICheckpointStreamFactory? location))
                {
                    location = storage.ResolveCheckpointStorageLocation(checkpointId, reference);
                    _cache.Add(checkpointId, location);
                }
                return location;
            }
        }

        public CheckpointStateOutputStream CreateTaskOwnedStateStream() =>
            storage.CreateTaskOwnedStateStream();
    }
}
