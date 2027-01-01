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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Tests for <see cref="ISubtaskCheckpointCoordinator"/>.
///
/// <para>PORT NOTE: Java's tests with the records that a barrier has overtaken follow with their
/// writer.</para>
/// </summary>
public class SubtaskCheckpointCoordinatorTest
{
    private const long CheckpointId = 42L;

    private readonly TestTaskStateManager _stateManager = new();

    private readonly TestEnvironment _environment;

    private readonly RecordingPartitionWriter _output = new();

    /// <summary>What the operator has been asked to do.</summary>
    private readonly SharedReference<List<string>> _calls = new([]);

    private readonly SharedReference<Func<OperatorSnapshotFutures>> _createSnapshot;

    private readonly TestChannelStateWriter _channelStateWriter = new();

    private readonly TestStorage _storage = new();

    private readonly List<TestTimer> _timers = [];

    /// <summary>The state that the operator returns for the next checkpoint, or null for none.</summary>
    private IRunnableFuture<SnapshotResult<IKeyedStateHandle>>? _keyedState;

    public SubtaskCheckpointCoordinatorTest()
    {
        _environment = new TestEnvironment { TaskStateManager = _stateManager };
        _createSnapshot = new(() =>
        {
            var snapshot = new OperatorSnapshotFutures();
            if (_keyedState is not null)
            {
                snapshot.KeyedStateRawFuture = _keyedState;
            }
            return snapshot;
        });
    }

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    public void TestInitCheckpoint(bool isUnaligned, bool isSavepoint, bool isWriterStarted)
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        ISnapshotType type = isSavepoint
            ? SavepointType.Savepoint(SavepointFormatType.Canonical)
            : CheckpointType.Checkpoint;

        coordinator.InitInputsCheckpoint(
            1L,
            isUnaligned
                ? CheckpointOptions.Unaligned(type, CheckpointStorageLocationReference.Default)
                : CheckpointOptions.AlignedNoTimeout(type, CheckpointStorageLocationReference.Default));

        Assert.Equal(isWriterStarted ? ["start 1", "finish input 1"] : [], _channelStateWriter.Calls);
    }

    [Fact]
    public void TestNotifyCheckpointComplete()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();

        coordinator.NotifyCheckpointComplete(CheckpointId, operatorChain, () => true);
        Assert.Equal(CheckpointId, _stateManager.NotifiedCompletedCheckpointId);

        coordinator.NotifyCheckpointComplete(CheckpointId + 1, operatorChain, () => false);
        // even task is not running, state manager could still receive the notification.
        Assert.Equal(CheckpointId + 1, _stateManager.NotifiedCompletedCheckpointId);

        // not in Java
        Assert.Equal(["completed 42"], _calls.Value);
    }

    [Fact]
    public void TestSavepointNotResultingInPriorityEvents()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();

        CheckpointState(
            coordinator,
            CreateOperatorChain(),
            0,
            new CheckpointOptions(
                SavepointType.Savepoint(SavepointFormatType.Canonical),
                CheckpointStorageLocationReference.Default));

        Assert.False(Assert.Single(_output.Events).IsPriority);
    }

    [Fact]
    public void TestForceAlignedCheckpointResultingInPriorityEvents()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        CheckpointOptions forcedAlignedOptions = CheckpointOptions
            .Unaligned(CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default)
            .WithUnalignedUnsupported();

        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId, forcedAlignedOptions);

        (AbstractEvent @event, bool isPriority) = Assert.Single(_output.Events);
        Assert.True(isPriority);
        // not in Java
        Assert.True(Assert.IsType<CheckpointBarrier>(@event).CheckpointOptions.IsUnalignedCheckpoint);
        Assert.Equal(["start 42", "finish input 42", "finish output 42"], _channelStateWriter.Calls);
    }

    [Fact]
    public void TestSkipChannelStateForSavepoints()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator(
            prepareInputSnapshot: (_, _) =>
                throw new InvalidOperationException("should not prepare input snapshot for savepoint"));

        CheckpointState(
            coordinator,
            CreateOperatorChain(),
            0,
            new CheckpointOptions(
                SavepointType.Savepoint(SavepointFormatType.Canonical),
                CheckpointStorageLocationReference.Default));

        // not in Java
        Assert.Empty(_channelStateWriter.Calls);
        Assert.Equal(0, _stateManager.ReportedCheckpointId);
    }

    /// <summary>PORT NOTE: only checks that the operator is notified. <see cref="OperatorChainTest"/> checks
    /// that the operators tell their state backend.</summary>
    [Fact]
    public void TestNotifyCheckpointSubsumed()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();

        coordinator.NotifyCheckpointSubsumed(CheckpointId, CreateOperatorChain(), () => true);

        Assert.Equal(["subsumed 42"], _calls.Value);
        // not in Java
        Assert.Equal(-1, _stateManager.NotifiedCompletedCheckpointId);
        Assert.Equal(-1, _stateManager.NotifiedAbortedCheckpointId);
    }

    [Fact]
    public void TestNotifyCheckpointAbortedManyTimes()
    {
        const int MaxRecordAbortedCheckpoints = 256;
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(maxRecordAbortedCheckpoints: MaxRecordAbortedCheckpoints);
        OperatorChain operatorChain = CreateOperatorChain();

        for (int i = 1; i < MaxRecordAbortedCheckpoints + 42; i++)
        {
            coordinator.NotifyCheckpointAborted(i, operatorChain, () => true);
            Assert.Equal(Math.Min(MaxRecordAbortedCheckpoints, i), coordinator.AbortedCheckpointSize);
        }

        // not in Java: the oldest ones are still known to be aborted
        CheckpointState(coordinator, operatorChain, 1);
        CheckpointState(coordinator, operatorChain, MaxRecordAbortedCheckpoints + 41);
        Assert.All(_output.Events, sent => Assert.IsType<CancelCheckpointMarker>(sent.Event));
        CheckpointState(coordinator, operatorChain, MaxRecordAbortedCheckpoints + 42);
        Assert.IsType<CheckpointBarrier>(_output.Events[^1].Event);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOldestNotificationOfAbortIsForgotten()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(maxRecordAbortedCheckpoints: 2);
        OperatorChain operatorChain = CreateOperatorChain();

        foreach (long checkpointId in new long[] { 5, 3, 3, 4 })
        {
            coordinator.NotifyCheckpointAborted(checkpointId, operatorChain, () => true);
        }
        Assert.Equal(2, coordinator.AbortedCheckpointSize);

        CheckpointState(coordinator, operatorChain, 3);
        CheckpointState(coordinator, operatorChain, 4);
        Assert.Equal(2, _output.Events.Count);
        Assert.All(_output.Events, sent => Assert.IsType<CancelCheckpointMarker>(sent.Event));
        CheckpointState(coordinator, operatorChain, 5);
        Assert.IsType<CheckpointBarrier>(_output.Events[^1].Event);
    }

    [Fact]
    public void TestNotifyCheckpointAbortedBeforeAsyncPhase()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();

        // notify checkpoint aborted before execution.
        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => true);
        Assert.Equal(1, coordinator.AbortedCheckpointSize);

        CheckpointState(coordinator, operatorChain, CheckpointId);

        Assert.Equal(["aborted 42"], _calls.Value);
        Assert.Equal(-1, _stateManager.ReportedCheckpointId);
        Assert.Equal(0, coordinator.AbortedCheckpointSize);
        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);
        // not in Java: the second time, nobody will ask for the result
        Assert.Equal(["abort 42, cleanup: False", "abort 42, cleanup: True"], _channelStateWriter.Calls);
    }

    [Fact]
    public void TestBroadcastCancelCheckpointMarkerOnAbortingFromCoordinator()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();

        // notify checkpoint aborted before execution.
        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => true);
        CheckpointState(coordinator, operatorChain, CheckpointId);

        // ensure CancelCheckpointMarker is broadcast downstream.
        (AbstractEvent @event, _) = Assert.Single(_output.Events);
        Assert.Equal(CheckpointId, Assert.IsType<CancelCheckpointMarker>(@event).CheckpointId);
    }

    [Fact]
    public async Task TestNotifyCheckpointAbortedDuringAsyncPhase()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(executeAsync: action => Task.Run(action));
        OperatorChain operatorChain = CreateOperatorChain();
        var snapshot = new BlockingFuture();
        _keyedState = snapshot;

        CheckpointState(coordinator, operatorChain, CheckpointId);
        await snapshot.Started.OrTimeout();
        Assert.Equal(1, coordinator.AsyncCheckpointRunnableSize);
        Assert.False(snapshot.Task.IsCompleted);

        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => true);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => snapshot.Task.OrTimeout());
        Assert.Equal(0, coordinator.AbortedCheckpointSize);
        // not in Java
        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);
    }

    [Fact]
    public void TestNotifyCheckpointAbortedAfterAsyncPhase()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        CheckpointState(coordinator, operatorChain, CheckpointId);

        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => true);

        Assert.Equal(0, coordinator.AbortedCheckpointSize);
        Assert.Equal(CheckpointId, _stateManager.NotifiedAbortedCheckpointId);
    }

    /// <summary>PORT NOTE: the result of the writer is not part of the snapshot yet.</summary>
    [Fact]
    public void TestTimeoutableAlignedBarrierNotPriority()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();

        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId, CreateTimeoutableOptions());

        Assert.False(Assert.Single(_output.Events).IsPriority);
        // not in Java
        Assert.Equal(["start 42", "finish input 42", "finish output 42"], _channelStateWriter.Calls);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestCheckpoint()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        CheckpointOptions options = CheckpointOptions.ForCheckpointWithDefaultLocation();
        _calls.Value.Clear();
        _output.OnEvent = @event => _calls.Value.Add(@event.GetType().Name);

        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId, options, timestamp: 77);

        Assert.Equal(["prepare 42", "CheckpointBarrier", "snapshot 42 at 77"], _calls.Value);
        CheckpointBarrier barrier = Assert.IsType<CheckpointBarrier>(Assert.Single(_output.Events).Event);
        Assert.Equal(CheckpointId, barrier.Id);
        Assert.Equal(77, barrier.Timestamp);
        Assert.Equal(options, barrier.CheckpointOptions);

        Assert.Equal([(CheckpointId, options.TargetLocation)], _storage.Resolved);
        TestTaskStateManager.Report report = Assert.Single(_stateManager.Reports).Value;
        Assert.Null(report.AcknowledgedState);
        Assert.InRange(report.Metrics.SyncDurationMillis, 0, 60_000);
        Assert.InRange(report.Metrics.AsyncDurationMillis, 0, 60_000);
        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);
        Assert.Empty(_timers);
        Assert.Empty(_environment.DeclinedCheckpoints);
    }

    [Theory]
    [InlineData(CheckpointId)]
    [InlineData(CheckpointId - 1)]
    public void TestOldCheckpointIsIgnored(long oldCheckpointId)
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        CheckpointState(coordinator, operatorChain, CheckpointId);
        _calls.Value.Clear();
        _output.Events.Clear();

        CheckpointState(coordinator, operatorChain, oldCheckpointId);

        Assert.Empty(_calls.Value);
        Assert.Empty(_output.Events);
        Assert.Equal([$"abort {oldCheckpointId}, cleanup: True"], _channelStateWriter.Calls);
        Assert.Equal([CheckpointId], _stateManager.Reports.Keys);
    }

    [Fact]
    public void TestOldAbortedCheckpointIsForgotten()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => true);
        CheckpointState(coordinator, operatorChain, CheckpointId + 1);
        Assert.Equal(1, coordinator.AbortedCheckpointSize);

        CheckpointState(coordinator, operatorChain, CheckpointId);

        Assert.Equal(0, coordinator.AbortedCheckpointSize);
        Assert.Equal([CheckpointId + 1], _stateManager.Reports.Keys);
    }

    [Fact]
    public void TestAbortCheckpointOnBarrier()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        foreach (long id in (long[])[40, 41, 42, 43])
        {
            coordinator.NotifyCheckpointAborted(id, operatorChain, () => true);
        }
        _channelStateWriter.Calls.Clear();
        var cause = new CheckpointException(CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier);

        coordinator.AbortCheckpointOnBarrier(CheckpointId, cause, operatorChain);

        (long declinedId, CheckpointException declinedCause) =
            Assert.Single(_environment.DeclinedCheckpoints);
        Assert.Equal(CheckpointId, declinedId);
        Assert.Same(cause, declinedCause);
        Assert.Equal(["abort 42, cleanup: True"], _channelStateWriter.Calls);
        Assert.Equal([(CheckpointId, cause)], _output.Aborted);
        (AbstractEvent @event, bool isPriority) = Assert.Single(_output.Events);
        Assert.Equal(CheckpointId, Assert.IsType<CancelCheckpointMarker>(@event).CheckpointId);
        Assert.False(isPriority);
        // 40 and 41 can't come anymore
        Assert.Equal(2, coordinator.AbortedCheckpointSize);

        // an older one doesn't change the last checkpoint
        coordinator.AbortCheckpointOnBarrier(3, cause, operatorChain);
        _output.Events.Clear();
        CheckpointState(coordinator, operatorChain, CheckpointId);
        Assert.Empty(_output.Events);
    }

    [Fact]
    public void TestAbortOfUnknownCheckpointOnlyIfTaskIsRunning()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();

        coordinator.NotifyCheckpointAborted(CheckpointId, operatorChain, () => false);

        Assert.Equal(0, coordinator.AbortedCheckpointSize);
        Assert.Empty(_calls.Value);
        Assert.Equal(CheckpointId, _stateManager.NotifiedAbortedCheckpointId);
    }

    [Theory]
    [InlineData(NotifyCheckpointOperation.Complete)]
    [InlineData(NotifyCheckpointOperation.Abort)]
    [InlineData(NotifyCheckpointOperation.Subsume)]
    public void TestNotificationFails(object operation)
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain =
            CreateOperatorChain(failsAt: ["completed 42", "aborted 42", "subsumed 42"]);
        Action<long, OperatorChain, Func<bool>> notify = operation switch
        {
            NotifyCheckpointOperation.Complete => coordinator.NotifyCheckpointComplete,
            NotifyCheckpointOperation.Abort => coordinator.NotifyCheckpointAborted,
            _ => coordinator.NotifyCheckpointSubsumed,
        };

        Assert.ThrowsAny<Exception>(() => notify(CheckpointId, operatorChain, () => true));

        // the state manager is notified nevertheless
        Assert.Equal(
            operation is NotifyCheckpointOperation.Complete ? CheckpointId : -1,
            _stateManager.NotifiedCompletedCheckpointId);
        Assert.Equal(
            operation is NotifyCheckpointOperation.Abort ? CheckpointId : -1,
            _stateManager.NotifiedAbortedCheckpointId);
    }

    [Fact]
    public void TestOperatorFails()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain(failsAt: ["snapshot 42 at 0"]);

        Assert.ThrowsAny<Exception>(() => CheckpointState(coordinator, operatorChain, CheckpointId));

        Assert.Equal(["abort 42, cleanup: True"], _channelStateWriter.Calls);
        Assert.Empty(_stateManager.Reports);
        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);
        AssertStorageIsForgotten(coordinator);
    }

    [Fact]
    public void TestBackgroundCannotBeStarted()
    {
        var failure = new InvalidOperationException("expected");
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(executeAsync: _ => throw failure);
        var snapshot = new BlockingFuture();
        _keyedState = snapshot;

        Assert.Same(
            failure,
            Assert.Throws<InvalidOperationException>(
                () => CheckpointState(coordinator, CreateOperatorChain(), CheckpointId)));

        Assert.True(snapshot.Task.IsCanceled);
    }

    [Fact]
    public void TestStorageIsResolvedOncePerCheckpoint()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        CheckpointStorageLocationReference reference = CheckpointStorageLocationReference.Default;

        ICheckpointStorageWorkerView storage = coordinator.CheckpointStorage;
        ICheckpointStreamFactory location = storage.ResolveCheckpointStorageLocation(CheckpointId, reference);
        Assert.Same(location, storage.ResolveCheckpointStorageLocation(CheckpointId, reference));
        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId);

        Assert.Equal([(CheckpointId, reference)], _storage.Resolved);
        AssertStorageIsForgotten(coordinator);
    }

    [Fact]
    public void TestStorageIsForgottenAfterAbort()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        coordinator.CheckpointStorage.ResolveCheckpointStorageLocation(
            CheckpointId, CheckpointStorageLocationReference.Default);

        coordinator.AbortCheckpointOnBarrier(
            CheckpointId,
            new CheckpointException(CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier),
            CreateOperatorChain());

        AssertStorageIsForgotten(coordinator);
    }

    [Fact]
    public void TestStorageFails()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        _storage.Failure = new IOException("expected");

        for (int i = 0; i < 2; i++)
        {
            Assert.Same(
                _storage.Failure,
                Assert.Throws<IOException>(
                    () => coordinator.CheckpointStorage.ResolveCheckpointStorageLocation(
                        CheckpointId, CheckpointStorageLocationReference.Default)));
        }
        Assert.Equal(2, _storage.Resolved.Count);
    }

    [Fact]
    public void TestTimeoutOfAlignment()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();

        CheckpointState(coordinator, operatorChain, 1, CreateTimeoutableOptions());
        TestTimer first = Assert.Single(_timers);
        Assert.InRange(first.Delay, TimeSpan.Zero, TimeSpan.FromMinutes(10));
        first.Action();
        Assert.Equal([1], _output.AlignedBarrierTimeouts);

        // the timer has been triggered, so that there is nothing to cancel
        CheckpointState(coordinator, operatorChain, 2, CreateTimeoutableOptions());
        Assert.False(first.IsCancelled);
        TestTimer second = _timers[1];
        Assert.False(second.IsCancelled);

        // the next checkpoint cancels it, also if it needs no timer itself
        CheckpointState(coordinator, operatorChain, 3);
        Assert.True(second.IsCancelled);
        Assert.Equal(2, _timers.Count);
    }

    /// <summary>A timer may be triggered already when it is cancelled, so that its action comes too
    /// late.</summary>
    [Fact]
    public void TestLateTimeoutDoesNotForgetNextTimer()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        CheckpointState(coordinator, operatorChain, 1, CreateTimeoutableOptions());
        CheckpointState(coordinator, operatorChain, 2, CreateTimeoutableOptions());

        _timers[0].Action();
        coordinator.Dispose();

        Assert.True(_timers[1].IsCancelled);
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, true)]
    public void TestAbortCancelsOwnTimer(long abortedCheckpoint, bool isCancelled)
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        CheckpointState(coordinator, operatorChain, 2, CreateTimeoutableOptions());

        coordinator.AbortCheckpointOnBarrier(
            abortedCheckpoint,
            new CheckpointException(CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier),
            operatorChain);

        Assert.Equal(isCancelled, Assert.Single(_timers).IsCancelled);
    }

    [Fact]
    public void TestInputSnapshotFails()
    {
        var future = new TaskCompletionSource();
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(prepareInputSnapshot: (_, _) => future.Task);
        coordinator.InitInputsCheckpoint(
            1,
            CheckpointOptions.Unaligned(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));
        Assert.Equal(["start 1"], _channelStateWriter.Calls);

        future.SetException(new IOException("expected"));

        Assert.Equal(["start 1", "abort 1, cleanup: False"], _channelStateWriter.Calls);
    }

    [Fact]
    public async Task TestWaitForPendingCheckpoints()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(executeAsync: action => Task.Run(action));
        OperatorChain operatorChain = CreateOperatorChain();
        List<BlockingFuture> snapshots = [];
        for (int i = 1; i <= 2; i++)
        {
            var snapshot = new BlockingFuture { Failure = i == 1 ? new IOException("expected") : null };
            snapshots.Add(snapshot);
            _keyedState = snapshot;
            CheckpointState(coordinator, operatorChain, i);
            await snapshot.Started.OrTimeout();
        }

        TestThread waiting = TestThread.Start(coordinator.WaitForPendingCheckpoints);
        waiting.WaitUntilWaiting();
        snapshots[0].Finish();
        Thread.Sleep(20);
        Assert.True(waiting.IsAlive);
        snapshots[1].Finish();

        // the failure of a checkpoint is no failure of the one who waits
        waiting.Sync();
        Assert.Equal([2L], _stateManager.Reports.Keys);
        (long declinedId, CheckpointException cause) = Assert.Single(_environment.DeclinedCheckpoints);
        Assert.Equal(1, declinedId);
        Assert.Contains("checkpoint 1 for operator test.", cause.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TestWaitForPendingCheckpointsIsInterrupted()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(executeAsync: action => Task.Run(action));
        var snapshot = new BlockingFuture();
        _keyedState = snapshot;
        CheckpointState(coordinator, CreateOperatorChain(), 1);
        await snapshot.Started.OrTimeout();

        TestThread waiting = TestThread.Start(coordinator.WaitForPendingCheckpoints);
        waiting.WaitUntilWaiting();
        waiting.Interrupt();

        Assert.Throws<ThreadInterruptedException>(waiting.Sync);
        snapshot.Finish();
    }

    [Fact]
    public void TestDoesNotWaitIfTasksDoNotFinishWithCheckpoint()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator(
            executeAsync: _ => { }, enableCheckpointAfterTasksFinished: false);
        CheckpointState(coordinator, CreateOperatorChain(), 1);
        Assert.Equal(1, coordinator.AsyncCheckpointRunnableSize);

        coordinator.WaitForPendingCheckpoints();
    }

    [Fact]
    public void TestCancel()
    {
        List<Action> background = [];
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(executeAsync: background.Add);
        OperatorChain operatorChain = CreateOperatorChain();
        List<BlockingFuture> snapshots = [new(), new(), new()];
        for (int i = 0; i < 2; i++)
        {
            _keyedState = snapshots[i];
            CheckpointState(coordinator, operatorChain, i);
        }

        coordinator.Cancel();

        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);
        Assert.All(snapshots.Take(2), snapshot => Assert.True(snapshot.Task.IsCanceled));
        Assert.Equal([0, 1], _stateManager.IncompleteReports.Keys.Order());

        // it is cancelled at once
        _keyedState = snapshots[2];
        CheckpointState(coordinator, operatorChain, 2);
        Assert.True(snapshots[2].Task.IsCanceled);
        Assert.Equal(0, coordinator.AsyncCheckpointRunnableSize);

        // what runs in the background ends without a failure
        background.ForEach(action => action());
        Assert.Empty(_stateManager.Reports);
        Assert.Empty(_environment.DeclinedCheckpoints);
    }

    [Fact]
    public void TestDispose()
    {
        SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator(executeAsync: _ => { });
        var snapshot = new BlockingFuture();
        _keyedState = snapshot;
        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId, CreateTimeoutableOptions());

        coordinator.Dispose();
        coordinator.Dispose();

        Assert.True(snapshot.Task.IsCanceled);
        Assert.True(Assert.Single(_timers).IsCancelled);
    }

    [Fact]
    public void TestFailureCannotBeReported()
    {
        var failure = new IOException("no connection");
        var environment = new TestEnvironment { OnDeclineCheckpoint = (_, _) => throw failure };
        var exceptionHandler = new RecordingExceptionHandler();
        using SubtaskCheckpointCoordinatorImpl coordinator =
            CreateCoordinator(environment: environment, asyncExceptionHandler: exceptionHandler);
        _keyedState = new FutureTask<SnapshotResult<IKeyedStateHandle>>(() => throw new IOException());

        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId);

        Assert.Same(failure, Assert.Single(exceptionHandler.Exceptions).InnerException);
    }

    [Fact]
    public void TestCheckpointAfterChainIsClosed()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        OperatorChain operatorChain = CreateOperatorChain();
        operatorChain.CloseAllOperators();

        Assert.Throws<InvalidOperationException>(
            () => CheckpointState(coordinator, operatorChain, CheckpointId));
    }

    [Fact]
    public void TestFinishedTask()
    {
        using SubtaskCheckpointCoordinatorImpl coordinator = CreateCoordinator();
        _keyedState = new DoneFuture<SnapshotResult<IKeyedStateHandle>>(
            SnapshotResult.Of<IKeyedStateHandle>(
                new KeyGroupsStateHandle(
                    new KeyGroupRangeOffsets(0, 0), new ByteStreamStateHandle("state", [1, 2, 3]))));

        CheckpointState(coordinator, CreateOperatorChain(), CheckpointId, isTaskFinished: true);

        Assert.True(_stateManager.LastReport.AcknowledgedState!.IsTaskFinished);
        Assert.False(_stateManager.LastReport.AcknowledgedState!.IsTaskDeployedAsFinished);
    }

    // ------------------------------------------------------------------------

    private void AssertStorageIsForgotten(SubtaskCheckpointCoordinatorImpl coordinator)
    {
        int numResolved = _storage.Resolved.Count;
        coordinator.CheckpointStorage.ResolveCheckpointStorageLocation(
            CheckpointId, CheckpointStorageLocationReference.Default);
        Assert.Equal(numResolved + 1, _storage.Resolved.Count);
    }

    private SubtaskCheckpointCoordinatorImpl CreateCoordinator(
        Action<Action>? executeAsync = null,
        Func<IChannelStateWriter, long, Task>? prepareInputSnapshot = null,
        int maxRecordAbortedCheckpoints = 10,
        bool enableCheckpointAfterTasksFinished = true,
        TestEnvironment? environment = null,
        IAsyncExceptionHandler? asyncExceptionHandler = null) =>
        new(
            _storage,
            "test",
            executeAsync ?? (action => action()),
            environment ?? _environment,
            asyncExceptionHandler ?? new FailingExceptionHandler(),
            prepareInputSnapshot ?? ((_, _) => Task.CompletedTask),
            maxRecordAbortedCheckpoints,
            _channelStateWriter,
            enableCheckpointAfterTasksFinished,
            (action, delay) =>
            {
                var timer = new TestTimer(action, delay);
                _timers.Add(timer);
                return timer.Cancel;
            });

    private OperatorChain CreateOperatorChain(params string[] failsAt)
    {
        var configuration = new Configuration();
        var description = new TestChain();
        description
            .Main(new CheckpointOperator(_calls, _createSnapshot, failsAt), StringSerializer.Instance)
            .Send();
        description.WriteTo(configuration);
        return new RegularOperatorChain<string, CheckpointOperator>(
            new MockStreamTask(
                new TestEnvironment { TaskConfiguration = configuration, AllWriters = [_output] },
                new TestProcessingTimeService()),
            new SingleRecordWriter<SerializationDelegate<StreamElement>>(
                new RecordWriterBuilder<SerializationDelegate<StreamElement>>().Build(_output)));
    }

    private static void CheckpointState(
        SubtaskCheckpointCoordinatorImpl coordinator,
        OperatorChain operatorChain,
        long checkpointId,
        CheckpointOptions? options = null,
        long timestamp = 0,
        bool isTaskFinished = false)
    {
        options ??= CheckpointOptions.ForCheckpointWithDefaultLocation();
        coordinator.InitInputsCheckpoint(checkpointId, options);
        coordinator.CheckpointState(
            new CheckpointMetaData(checkpointId, timestamp),
            options,
            new CheckpointMetricsBuilder().SetBytesProcessedDuringAlignment(0).SetAlignmentDurationNanos(0),
            operatorChain,
            isTaskFinished,
            () => true);
    }

    private static CheckpointOptions CreateTimeoutableOptions() =>
        CheckpointOptions.AlignedWithTimeout(
            CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 600_000);

    private sealed class CheckpointOperator(
        SharedReference<List<string>> calls,
        SharedReference<Func<OperatorSnapshotFutures>> createSnapshot,
        string[] failsAt)
        : AbstractStreamOperator<string>,
            IOneInputStreamOperator<string, string>,
            IInternalCheckpointListener
    {
        private void Record(string call)
        {
            calls.Value.Add(call);
            if (failsAt.Contains(call))
            {
                throw new IOException(call);
            }
        }

        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public override void PrepareSnapshotPreBarrier(long checkpointId) =>
            Record($"prepare {checkpointId}");

        public override OperatorSnapshotFutures SnapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            ICheckpointStreamFactory factory)
        {
            Record($"snapshot {checkpointId} at {timestamp}");
            return createSnapshot.Value();
        }

        public override void NotifyCheckpointComplete(long checkpointId) =>
            Record($"completed {checkpointId}");

        public override void NotifyCheckpointAborted(long checkpointId) => Record($"aborted {checkpointId}");

        void IInternalCheckpointListener.NotifyCheckpointSubsumed(long checkpointId) =>
            Record($"subsumed {checkpointId}");
    }

    private sealed class RecordingPartitionWriter : MockResultPartitionWriter
    {
        public List<(AbstractEvent Event, bool IsPriority)> Events { get; } = [];

        public List<long> AlignedBarrierTimeouts { get; } = [];

        public List<(long CheckpointId, CheckpointException Cause)> Aborted { get; } = [];

        public Action<AbstractEvent>? OnEvent { get; set; }

        public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
        {
            OnEvent?.Invoke(@event);
            Events.Add((@event, isPriorityEvent));
        }

        public override void AlignedBarrierTimeout(long checkpointId) =>
            AlignedBarrierTimeouts.Add(checkpointId);

        public override void AbortCheckpoint(long checkpointId, CheckpointException cause) =>
            Aborted.Add((checkpointId, cause));
    }

    private sealed class TestChannelStateWriter : IChannelStateWriter
    {
        public List<string> Calls { get; } = [];

        public void Start(long checkpointId, CheckpointOptions checkpointOptions) =>
            Calls.Add($"start {checkpointId}");

        public void AddInputData(
            long checkpointId, InputChannelInfo info, int startSeqNum, IEnumerator<IBuffer> data) =>
            throw new NotSupportedException();

        public void AddOutputData(
            long checkpointId, ResultSubpartitionInfo info, int startSeqNum, params IBuffer[] data) =>
            throw new NotSupportedException();

        public void AddOutputDataFuture(
            long checkpointId,
            ResultSubpartitionInfo info,
            int startSeqNum,
            Task<IReadOnlyList<IBuffer>> data) =>
            throw new NotSupportedException();

        public void FinishInput(long checkpointId) => Calls.Add($"finish input {checkpointId}");

        public void FinishOutput(long checkpointId) => Calls.Add($"finish output {checkpointId}");

        public void Abort(long checkpointId, Exception cause, bool cleanup) =>
            Calls.Add($"abort {checkpointId}, cleanup: {cleanup}");

        public void Dispose()
        {
        }
    }

    private sealed class TestStorage : ICheckpointStorageWorkerView
    {
        public List<(long, CheckpointStorageLocationReference)> Resolved { get; } = [];

        public IOException? Failure { get; set; }

        public ICheckpointStreamFactory ResolveCheckpointStorageLocation(
            long checkpointId, CheckpointStorageLocationReference reference)
        {
            Resolved.Add((checkpointId, reference));
            return Failure is null ? new MemCheckpointStreamFactory(100) : throw Failure;
        }

        public CheckpointStateOutputStream CreateTaskOwnedStateStream() =>
            throw new NotSupportedException();
    }

    private sealed class TestTimer(Action action, TimeSpan delay)
    {
        public Action Action => action;

        public TimeSpan Delay => delay;

        public bool IsCancelled { get; private set; }

        public void Cancel()
        {
            Assert.False(IsCancelled);
            IsCancelled = true;
        }
    }

    private sealed class RecordingExceptionHandler : IAsyncExceptionHandler
    {
        public List<Exception> Exceptions { get; } = [];

        public void HandleAsyncException(string message, Exception exception) => Exceptions.Add(exception);
    }

    private sealed class FailingExceptionHandler : IAsyncExceptionHandler
    {
        public void HandleAsyncException(string message, Exception exception) =>
            throw new InvalidOperationException(message, exception);
    }

    /// <summary>A future that is not done until the test wants this, or until it is cancelled.</summary>
    private sealed class BlockingFuture : IRunnableFuture<SnapshotResult<IKeyedStateHandle>>
    {
        private readonly TaskCompletionSource<SnapshotResult<IKeyedStateHandle>> _future = new();

        private readonly TaskCompletionSource _started =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly ManualResetEventSlim _finished = new();

        public Exception? Failure { get; init; }

        public Task Started => _started.Task;

        public Task<SnapshotResult<IKeyedStateHandle>> Task => _future.Task;

        public void Run()
        {
            _started.TrySetResult();
            _finished.Wait(TimeSpan.FromSeconds(60));
            if (Failure is null)
            {
                _future.TrySetResult(SnapshotResult.Empty<IKeyedStateHandle>());
            }
            else
            {
                _future.TrySetException(Failure);
            }
        }

        public void Finish() => _finished.Set();

        public bool Cancel()
        {
            bool isCancelled = _future.TrySetCanceled();
            Finish();
            return isCancelled;
        }
    }
}
