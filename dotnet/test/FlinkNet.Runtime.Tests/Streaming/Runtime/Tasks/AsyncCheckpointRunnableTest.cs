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

using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Tests for <see cref="AsyncCheckpointRunnable"/>.</summary>
public class AsyncCheckpointRunnableTest
{
    private const long CheckpointId = 1000L;

    private readonly TestTaskStateManager _stateManager = new();

    private readonly TestEnvironment _environment;

    private readonly Dictionary<OperatorID, OperatorSnapshotFutures> _snapshotsInProgress = [];

    private readonly RecordingExceptionHandler _exceptionHandler = new();

    private readonly List<long> _unregistered = [];

    private bool _isTaskRunning = true;

    private Action? _onUnregister;

    public AsyncCheckpointRunnableTest() =>
        _environment = new TestEnvironment { TaskStateManager = _stateManager };

    /// <summary>The reason of the only declined checkpoint.</summary>
    private CheckpointException Cause
    {
        get
        {
            (long checkpointId, CheckpointException cause) = Assert.Single(_environment.DeclinedCheckpoints);
            Assert.Equal(CheckpointId, checkpointId);
            return cause;
        }
    }

    [Fact]
    public void TestReportIncompleteStats()
    {
        CreateAsyncRunnable().Dispose();

        Assert.Equal(CheckpointId, _stateManager.ReportedCheckpointId);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestDeclineWithAsyncCheckpointException(bool isTaskRunning)
    {
        _isTaskRunning = isTaskRunning;
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(
            () => throw new InvalidOperationException("Async Checkpoint Exception")));

        CreateAsyncRunnable().Run();

        if (isTaskRunning)
        {
            Assert.Equal(CheckpointFailureReason.CheckpointAsyncException, Cause.CheckpointFailureReason);
            Assert.Contains("Async Checkpoint Exception", Cause.ToString(), StringComparison.Ordinal);
        }
        else
        {
            Assert.Empty(_environment.DeclinedCheckpoints);
        }
    }

    [Fact]
    public void TestDeclineAsyncCheckpoint()
    {
        const CheckpointFailureReason OriginalReason =
            CheckpointFailureReason.CheckpointDeclinedInputEndOfStream;
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(
            () => throw new CheckpointException(OriginalReason)));

        CreateAsyncRunnable().Run();

        Assert.Equal(OriginalReason, Cause.CheckpointFailureReason);
    }

    /// <summary>
    /// Simulates the upload succeeding but the ACK RPC failing (e.g. a timeout either because the JM never
    /// received the ACK, or because it applied the ACK and the response timed out). The TM must:
    ///
    /// <list type="number">
    /// <item><description>NOT discard the state: files may be referenced by a completed
    /// checkpoint.</description></item>
    /// <item><description>Decline the checkpoint (if the task is running): fails the checkpoint fast in the
    /// still-pending case; silently dropped by the coordinator if the ACK was applied.</description></item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestReportFailureDeclinesWithoutDiscardingState(bool isTaskRunning)
    {
        _isTaskRunning = isTaskRunning;
        var reportFailure = new TimeoutException("simulated ACK response timeout");
        var environment = new TestEnvironment { TaskStateManager = new FailingStateManager(reportFailure) };
        var state = new TestKeyedStateHandle(3);
        AddSnapshot(new DoneFuture<SnapshotResult<IKeyedStateHandle>>(
            SnapshotResult.Of<IKeyedStateHandle>(state)));

        AsyncCheckpointRunnable runnable = CreateAsyncRunnable(environment: environment);
        runnable.Run();

        Assert.False(state.IsDiscarded);
        Assert.True(runnable.FinishedFuture.IsCompletedSuccessfully);
        if (isTaskRunning)
        {
            (_, CheckpointException cause) = Assert.Single(environment.DeclinedCheckpoints);
            Assert.Equal(CheckpointFailureReason.CheckpointAsyncException, cause.CheckpointFailureReason);
            Assert.Same(reportFailure, cause.InnerException);
        }
        else
        {
            Assert.Empty(environment.DeclinedCheckpoints);
        }
    }

    [Fact]
    public void TestReportFinishedOnRestoreTaskSnapshots()
    {
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable(isTaskDeployedAsFinished: true);
        runnable.Run();

        Assert.Equal(CheckpointId, _stateManager.ReportedCheckpointId);
        Assert.Same(TaskStateSnapshot.FinishedOnRestore, _stateManager.LastReport.AcknowledgedState);
        Assert.Same(TaskStateSnapshot.FinishedOnRestore, _stateManager.LastReport.LocalState);
        Assert.True(runnable.FinishedFuture.IsCompletedSuccessfully);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestReportsStateOfAllOperators(bool isTaskFinished)
    {
        var state = new TestKeyedStateHandle(3);
        var localState = new TestKeyedStateHandle(5);
        OperatorID operatorWithLocalState = AddSnapshot(
            new FutureTask<SnapshotResult<IKeyedStateHandle>>(
                () => SnapshotResult.WithLocalState<IKeyedStateHandle>(state, localState)));
        OperatorID operatorWithoutState = AddSnapshot();
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable(isTaskFinished: isTaskFinished);
        Assert.True(runnable.IsRunning);
        Assert.False(runnable.FinishedFuture.IsCompleted);

        runnable.Run();

        Assert.False(runnable.IsRunning);
        Assert.True(runnable.FinishedFuture.IsCompletedSuccessfully);
        Assert.Equal([CheckpointId], _unregistered);
        Assert.Empty(_environment.DeclinedCheckpoints);

        TestTaskStateManager.Report report = _stateManager.LastReport;
        TaskStateSnapshot acknowledged = report.AcknowledgedState!;
        Assert.Equal(isTaskFinished, acknowledged.IsTaskFinished);
        Assert.False(acknowledged.IsTaskDeployedAsFinished);
        Assert.Equal(2, acknowledged.SubtaskStateMappings.Count);
        Assert.Same(state, Assert.Single(GetKeyedState(acknowledged, operatorWithLocalState)));
        Assert.Empty(GetKeyedState(acknowledged, operatorWithoutState));
        TaskStateSnapshot local = report.LocalState!;
        Assert.Equal(isTaskFinished, local.IsTaskFinished);
        Assert.Same(localState, Assert.Single(GetKeyedState(local, operatorWithLocalState)));

        Assert.Equal(3, report.Metrics.TotalBytesPersisted);
        Assert.Equal(3, report.Metrics.BytesPersistedOfThisCheckpoint);
        Assert.Equal(0, report.Metrics.BytesPersistedDuringAlignment);
        Assert.InRange(report.Metrics.AsyncDurationMillis, 0, 60_000);
    }

    [Fact]
    public void TestTaskWithoutState()
    {
        AddSnapshot();

        CreateAsyncRunnable().Run();

        TestTaskStateManager.Report report = _stateManager.LastReport;
        Assert.Null(report.AcknowledgedState);
        Assert.Null(report.LocalState);
        Assert.Equal(0, report.Metrics.TotalBytesPersisted);
    }

    [Fact]
    public void TestDisposeBeforeRun()
    {
        var state = new TestKeyedStateHandle(3);
        AddSnapshot(new DoneFuture<SnapshotResult<IKeyedStateHandle>>(
            SnapshotResult.Of<IKeyedStateHandle>(state)));
        bool wasCalculated = false;
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(() =>
        {
            wasCalculated = true;
            return SnapshotResult.Empty<IKeyedStateHandle>();
        }));
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable();

        runnable.Dispose();

        Assert.False(runnable.IsRunning);
        Assert.True(state.IsDiscarded);
        CheckpointMetrics metrics = Assert.Single(_stateManager.IncompleteReports).Value;
        Assert.Equal(3, metrics.TotalBytesPersisted);
        Assert.Equal(3, metrics.BytesPersistedOfThisCheckpoint);

        // the second call has no effect
        runnable.Dispose();

        // it still ends in the background, but its failure isn't one of the checkpoint
        runnable.Run();
        Assert.False(wasCalculated);
        Assert.True(runnable.FinishedFuture.IsFaulted);
        Assert.Equal([CheckpointId], _unregistered);
        Assert.Empty(_environment.DeclinedCheckpoints);
        Assert.Empty(_stateManager.Reports);
    }

    [Fact]
    public void TestDisposeWhileLastSnapshotIsTaken()
    {
        AsyncCheckpointRunnable? runnable = null;
        var state = new TestKeyedStateHandle(3);
        AddSnapshot(new FakeFuture(SnapshotResult.Of<IKeyedStateHandle>(state)) { OnRun = Dispose });
        runnable = CreateAsyncRunnable();

        runnable.Run();

        // Nobody can use the state anymore, but it is not reported either.
        Assert.True(state.IsDiscarded);
        Assert.Empty(_stateManager.Reports);
        Assert.Empty(_environment.DeclinedCheckpoints);
        Assert.True(runnable.FinishedFuture.IsCompletedSuccessfully);

        void Dispose() => runnable!.Dispose();
    }

    [Fact]
    public void TestDisposeAfterCompletion()
    {
        var state = new TestKeyedStateHandle(3);
        AddSnapshot(new DoneFuture<SnapshotResult<IKeyedStateHandle>>(
            SnapshotResult.Of<IKeyedStateHandle>(state)));
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable();
        runnable.Run();

        runnable.Dispose();

        Assert.False(state.IsDiscarded);
        Assert.Empty(_stateManager.IncompleteReports);
    }

    [Fact]
    public void TestFailureDiscardsStateOfOtherOperators()
    {
        var state = new TestKeyedStateHandle(3);
        AddSnapshot(new DoneFuture<SnapshotResult<IKeyedStateHandle>>(
            SnapshotResult.Of<IKeyedStateHandle>(state)));
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(() => throw new IOException("first")));
        AddSnapshot(new FakeFuture(SnapshotResult.Empty<IKeyedStateHandle>())
        {
            OnCancel = () => throw new IOException("second"),
        });
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable();

        runnable.Run();

        Assert.True(state.IsDiscarded);
        Assert.True(runnable.FinishedFuture.IsFaulted);
        Assert.Contains(
            $"Could not materialize checkpoint {CheckpointId} for operator Task Name.",
            Cause.InnerException!.Message,
            StringComparison.Ordinal);
        Assert.Contains("first", Cause.ToString(), StringComparison.Ordinal);
        Assert.Contains("second", Cause.ToString(), StringComparison.Ordinal);
        Assert.Empty(_exceptionHandler.Exceptions);
    }

    [Fact]
    public void TestFailureCannotBeReported()
    {
        var failure = new IOException("no connection");
        var environment = new TestEnvironment { OnDeclineCheckpoint = (_, _) => throw failure };
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(() => throw new IOException()));

        CreateAsyncRunnable(environment: environment).Run();

        AsynchronousException exception = Assert.Single(_exceptionHandler.Exceptions);
        Assert.Same(failure, exception.InnerException);
    }

    [Fact]
    public void TestNeitherResultNorFailureCanBeReported()
    {
        var environment = new TestEnvironment
        {
            TaskStateManager = new FailingStateManager(new IOException()),
            OnDeclineCheckpoint = (_, _) => throw new IOException(),
        };
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable(environment: environment);

        runnable.Run();

        Assert.True(runnable.FinishedFuture.IsCompletedSuccessfully);
        Assert.Empty(_exceptionHandler.Exceptions);
    }

    [Fact]
    public void TestFilesLeftOpenAreClosed()
    {
        using var folder = new TemporaryFolder();
        FSDataOutputStream? stream = null;
        AddSnapshot(new FutureTask<SnapshotResult<IKeyedStateHandle>>(() =>
        {
            var file = new Path(folder.NewPath(), "file");
            stream = file.GetFileSystem().Create(file, FileSystem.WriteMode.Overwrite);
            return SnapshotResult.Empty<IKeyedStateHandle>();
        }));

        CreateAsyncRunnable().Run();

        Assert.ThrowsAny<Exception>(() =>
        {
            stream!.WriteByte(1);
            stream.Flush();
        });
        Assert.Empty(_environment.DeclinedCheckpoints);
    }

    /// <summary>
    /// A task that ends interrupts the threads of its checkpoints. This can end the work for the snapshots,
    /// but it must not get in the way of anything else.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestOnlyWorkForSnapshotsCanBeInterrupted(bool isWaiting)
    {
        var places = new List<string>();
        var environment = new TestEnvironment
        {
            TaskStateManager = new TestTaskStateManager { OnReported = _ => Pass("report") },
            OnDeclineCheckpoint = (_, _) => Pass("decline"),
        };
        AddSnapshot(new FakeFuture(SnapshotResult.Empty<IKeyedStateHandle>())
        {
            OnRun = () =>
            {
                if (isWaiting)
                {
                    try
                    {
                        Thread.Sleep(Timeout.Infinite);
                    }
                    finally
                    {
                        Interruption.Restore();
                    }
                }
            },
            OnCancel = () =>
            {
                Pass("cancel");
                return true;
            },
        });
        _onUnregister = () => Pass("unregister");

        TestThread.Start(() =>
        {
            Interruption.Interrupt(Thread.CurrentThread);
            CreateAsyncRunnable(environment: environment).Run();
            Assert.True(Interruption.Clear());
        }).Sync();

        string[] expected = isWaiting ? ["cancel", "decline", "unregister"] : ["report", "unregister"];
        Assert.Equal(expected, places);

        void Pass(string place) => places.Add(Interruption.Clear() ? $"{place} (interrupted)" : place);
    }

    /// <summary>An aborted checkpoint is cleaned up in one of these threads, too.</summary>
    [Fact]
    public void TestDisposeCannotBeInterrupted()
    {
        bool? wasInterrupted = null;
        AddSnapshot(new FakeFuture(SnapshotResult.Empty<IKeyedStateHandle>())
        {
            OnCancel = () =>
            {
                wasInterrupted = Interruption.Clear();
                return true;
            },
        });

        TestThread.Start(() =>
        {
            Interruption.Interrupt(Thread.CurrentThread);
            CreateAsyncRunnable().Dispose();
            Assert.True(Interruption.Clear());
        }).Sync();

        Assert.False(wasInterrupted);
        Assert.Equal([CheckpointId], _stateManager.IncompleteReports.Keys);
    }

    /// <summary>This used to end the whole process, as nobody caught the exception.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestInterruptionWhileMessageIsWritten(bool isDisposed)
    {
        AsyncCheckpointRunnable runnable = CreateAsyncRunnable();

        TestInterruption.WhileItFormatsLogMessage(isDisposed ? runnable.Dispose : runnable.Run);

        Assert.Equal(CheckpointId, _stateManager.ReportedCheckpointId);
        Assert.Equal(isDisposed ? 0 : 1, _stateManager.Reports.Count);
    }

    // ------------------------------------------------------------------------

    private AsyncCheckpointRunnable CreateAsyncRunnable(
        bool isTaskDeployedAsFinished = false,
        bool isTaskFinished = false,
        TestEnvironment? environment = null) =>
        new(
            _snapshotsInProgress,
            new CheckpointMetaData(CheckpointId, 1L),
            new CheckpointMetricsBuilder().SetBytesProcessedDuringAlignment(0).SetAlignmentDurationNanos(0),
            "Task Name",
            runnable =>
            {
                _unregistered.Add(runnable.CheckpointId);
                _onUnregister?.Invoke();
            },
            environment ?? _environment,
            _exceptionHandler,
            isTaskDeployedAsFinished,
            isTaskFinished,
            () => _isTaskRunning);

    private static IEnumerable<IKeyedStateHandle> GetKeyedState(
        TaskStateSnapshot snapshot, OperatorID operatorID) =>
        snapshot.GetSubtaskStateByOperatorID(operatorID)!.ManagedKeyedState;

    private OperatorID AddSnapshot(IRunnableFuture<SnapshotResult<IKeyedStateHandle>>? keyedState = null)
    {
        var id = new OperatorID();
        var snapshot = new OperatorSnapshotFutures();
        if (keyedState is not null)
        {
            snapshot.KeyedStateManagedFuture = keyedState;
        }
        _snapshotsInProgress.Add(id, snapshot);
        return id;
    }

    private sealed class RecordingExceptionHandler : IAsyncExceptionHandler
    {
        public List<AsynchronousException> Exceptions { get; } = [];

        public void HandleAsyncException(string message, Exception exception) =>
            Exceptions.Add(Assert.IsType<AsynchronousException>(exception));
    }

    private sealed class FailingStateManager(Exception failure) : TestTaskStateManager
    {
        public override void ReportTaskStateSnapshots(
            CheckpointMetaData checkpointMetaData,
            CheckpointMetrics checkpointMetrics,
            TaskStateSnapshot? acknowledgedState,
            TaskStateSnapshot? localState) => throw failure;
    }

    /// <summary>A future that does what the test wants.</summary>
    private sealed class FakeFuture(SnapshotResult<IKeyedStateHandle> result)
        : IRunnableFuture<SnapshotResult<IKeyedStateHandle>>
    {
        private readonly TaskCompletionSource<SnapshotResult<IKeyedStateHandle>> _future = new();

        public Action? OnRun { get; init; }

        public Func<bool>? OnCancel { get; init; }

        public Task<SnapshotResult<IKeyedStateHandle>> Task => _future.Task;

        public void Run()
        {
            if (_future.TrySetResult(result))
            {
                OnRun?.Invoke();
            }
        }

        public bool Cancel() => OnCancel?.Invoke() ?? _future.TrySetCanceled();
    }
}
