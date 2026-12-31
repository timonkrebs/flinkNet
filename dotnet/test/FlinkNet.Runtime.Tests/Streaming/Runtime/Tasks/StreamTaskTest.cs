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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;
using Configuration = FlinkNet.Configuration.Configuration;
using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests for <see cref="StreamTask"/>.
///
/// <para>PORT NOTE: Java's tests of the changelog and of its loaders for classes have no counterpart. Those
/// that need a TaskManager's <c>Task</c> are in <see cref="StreamTaskITCase"/>.</para>
/// </summary>
public class StreamTaskTest
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    // ------------------------------------------------------------------------
    //  Stop with savepoint
    // ------------------------------------------------------------------------

    [Fact]
    public void TestSavepointSuspendCompleted() =>
        TestSyncSavepointWithEndInput(
            (task, id) => task.NotifyCheckpointCompleteAsync(id),
            SavepointType.Suspend(SavepointFormatType.Canonical),
            expectEndInput: false);

    [Fact]
    public void TestSavepointTerminateCompleted() =>
        TestSyncSavepointWithEndInput(
            (task, id) => task.NotifyCheckpointCompleteAsync(id),
            SavepointType.Terminate(SavepointFormatType.Canonical),
            expectEndInput: true);

    [Fact]
    public void TestSavepointSuspendedAborted() =>
        TestSyncSavepointFails(
            (task, id) => task.AbortCheckpointOnBarrier(
                id,
                new CheckpointException(CheckpointFailureReason.UnknownTaskCheckpointNotificationFailure)),
            SavepointType.Suspend(SavepointFormatType.Canonical),
            expectEndInput: false);

    [Fact]
    public void TestSavepointTerminateAborted() =>
        TestSyncSavepointFails(
            (task, id) => task.AbortCheckpointOnBarrier(
                id,
                new CheckpointException(CheckpointFailureReason.UnknownTaskCheckpointNotificationFailure)),
            SavepointType.Terminate(SavepointFormatType.Canonical),
            expectEndInput: true);

    [Fact]
    public void TestSavepointSuspendAbortedAsync() =>
        TestSyncSavepointFails(
            (task, id) => task.NotifyCheckpointAbortAsync(id, 0),
            SavepointType.Suspend(SavepointFormatType.Canonical),
            expectEndInput: false);

    [Fact]
    public void TestSavepointTerminateAbortedAsync() =>
        TestSyncSavepointFails(
            (task, id) => task.NotifyCheckpointAbortAsync(id, 0),
            SavepointType.Terminate(SavepointFormatType.Canonical),
            expectEndInput: true);

    private static void TestSyncSavepointFails(
        Action<StringTask, long> savepointResult, SavepointType savepointType, bool expectEndInput)
    {
        var exception = Assert.Throws<FlinkRuntimeException>(
            () => TestSyncSavepointWithEndInput(savepointResult, savepointType, expectEndInput));
        Assert.Equal("Stop-with-savepoint failed.", exception.Message);
    }

    /// <summary>
    /// Test for SyncSavepoint and EndInput interactions. Targets following scenario:
    ///
    /// <list type="number">
    ///   <item>notify sync savepoint</item>
    ///   <item>endInput</item>
    ///   <item>confirm/abort/abortAsync</item>
    ///   <item>assert inputEnded</item>
    /// </list>
    /// </summary>
    private static void TestSyncSavepointWithEndInput(
        Action<StringTask, long> savepointResult, SavepointType savepointType, bool expectEndInput)
    {
        const long CheckpointId = 1L;
        using StreamTaskMailboxTestHarness<StringTask> harness =
            CreateBuilder(new TestBoundedOneInputStreamOperator())
                .Build(environment => new StringTask(environment));
        IMailboxExecutor executor =
            harness.Task.MailboxExecutorFactory.CreateExecutor(ITaskMailbox.MaxPriority);
        executor.Execute(
            () => harness.Task.TriggerCheckpointOnBarrier(
                new CheckpointMetaData(CheckpointId, CheckpointId),
                new CheckpointOptions(savepointType, CheckpointStorageLocationReference.Default),
                CreateCheckpointMetrics()),
            "triggerCheckpointOnBarrier");
        executor.Execute(
            () =>
            {
                harness.EndInput(expectEndInput);
                savepointResult(harness.Task, CheckpointId);
            },
            "savepointResult");
        harness.ProcessAll();

        Assert.Equal(CheckpointId, harness.Task.SynchronousSavepointId);
        Assert.Equal(
            expectEndInput ? ["[test]: End of input", "[test]: Finish"] : [],
            TestHarnessUtil.GetRawElementsFromOutput<string>(harness.Output));
    }

    // ------------------------------------------------------------------------
    //  Failures
    // ------------------------------------------------------------------------

    [Fact]
    public void TestCleanUpExceptionSuppressing()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new FailingTwiceOperator())
            .Build(environment => new StringTask(environment));

        var exception = Assert.Throws<IOException>(
            () => testHarness.ProcessElement(new StreamRecord<string>("Doesn't matter", 0)));
        Assert.Equal("process", exception.Message);

        exception = Assert.Throws<IOException>(testHarness.FinishProcessing);
        Assert.Equal("close", exception.Message);
    }

    [Fact]
    public void TestHandleAsyncExceptionDuringRestoring()
    {
        const string ExpectedErrorMessage = "EXPECTED_ERROR MESSAGE";
        var expectedException = new IOException("RUNTIME EXCEPTION");
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new HookedTask(environment)
            {
                // Throw exception during restoring.
                OnInit = task => TestThread.Start(
                    () => task.HandleAsyncException(ExpectedErrorMessage, expectedException)).Sync(),
            });

        Exception actualException = WaitFor(testHarness.Environment.ExternalFailure);
        Assert.IsType<AsynchronousException>(actualException);
        Assert.Equal(ExpectedErrorMessage, actualException.Message);
        Assert.Same(expectedException, actualException.InnerException);
    }

    /// <summary>This test checks the async exceptions handling wraps the message and cause as an
    /// AsynchronousException and propagates this to the environment.</summary>
    [Fact]
    public void TestAsyncExceptionHandlerHandleExceptionForwardsMessageProperly()
    {
        const string ExpectedErrorMessage = "EXPECTED_ERROR MESSAGE";
        var expectedException = new IOException("RUNTIME EXCEPTION");
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));

        testHarness.Task.HandleAsyncException(ExpectedErrorMessage, expectedException);

        // expect an AsynchronousException containing the supplied error details
        Exception actualException = WaitFor(testHarness.Environment.ExternalFailure);
        Assert.IsType<AsynchronousException>(actualException);
        Assert.Equal(ExpectedErrorMessage, actualException.Message);
        Assert.Same(expectedException, actualException.InnerException);
    }

    // ------------------------------------------------------------------------
    //  Checkpoints
    // ------------------------------------------------------------------------

    /// <param name="hasNetworkInput">Whether the checkpoint has to go through the network input. Java only
    /// tests a task without one.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestDecliningCheckpointStreamOperator(bool hasNetworkInput)
    {
        var testException = new IOException("Test exception");
        BlockingFuture[] futures = [new(), new()];
        Func<OperatorSnapshotFutures>[] snapshots =
            [() => throw testException, () => Snapshot(futures[0]), () => Snapshot(futures[1])];
        RunningTask<StreamTask> task = hasNetworkInput
            ? CreateBuilder(snapshots).Run<StreamTask>(environment => new StringTask(environment))
            : CreateBuilder(snapshots, hasNetworkInput: false).Run<StreamTask>(
                environment => new HookedTask(environment)
                {
                    OnInit = task => task.InputProcessor = new EmptyInputProcessor(),
                });
        task.WaitUntilRunning();

        Task<bool> checkpoint = TriggerCheckpoint(task.Task, 42L);

        Exception failure = await Assert.ThrowsAnyAsync<Exception>(() => task.Completion.OrTimeout());
        Assert.StartsWith("Could not perform checkpoint 42 for operator Test Task (1/1)#0.", failure.Message);
        Assert.Same(testException, failure.GetBaseException());
        Assert.Same(failure, await Assert.ThrowsAnyAsync<Exception>(() => checkpoint.OrTimeout()));
        Assert.All(futures, future => Assert.True(future.Task.IsCanceled));
    }

    /// <summary>Tests that uncaught exceptions in the async part of a checkpoint operation are forwarded to
    /// the uncaught exception handler. See
    /// <see href="https://issues.apache.org/jira/browse/FLINK-12889">FLINK-12889</see>.</summary>
    [Fact]
    public async Task TestUncaughtExceptionInAsynchronousCheckpointingOperation()
    {
        var failingCause = new IOException("Test exception");
        var uncaughtException =
            new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        var input = new EmptyInputProcessor();
        RunningTask<HookedTask> task =
            CreateBuilder(
                [() => Snapshot(FailedFuture(failingCause))],
                onDeclineCheckpoint: (_, _) => throw failingCause,
                hasNetworkInput: false)
            .Run(environment => new HookedTask(environment, uncaughtException.SetResult)
            {
                OnInit = task => task.InputProcessor = input,
                OnAsyncException = (_, _) => throw failingCause,
            });
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 42L).OrTimeout());

        Assert.Same(failingCause, await uncaughtException.Task.OrTimeout());
        input.Finish();
        await task.Completion.OrTimeout();
    }

    [Fact]
    public void TestForceFullSnapshotOnIncompatibleStateBackend()
    {
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance)
            .With(config => config.SetStateBackend(new OnlyIncrementalStateBackend()))
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> harness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));

        void TriggerFullCheckpoint() =>
            harness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(42L, 1L),
                CheckpointOptions.ForConfig(
                    CheckpointType.FullCheckpoint,
                    CheckpointStorageLocationReference.Default,
                    isExactlyOnceMode: true,
                    isUnalignedEnabled: false,
                    alignedCheckpointTimeout: 0L));

        var exception = Assert.Throws<InvalidOperationException>(TriggerFullCheckpoint);
        Assert.Equal(
            "Configured state backend (OnlyIncrementalStateBackend) does not support enforcing a full "
                + "snapshot. If you are restoring in NoClaim mode, please consider choosing Claim mode.",
            exception.Message);

        // Not in Java: savepoints in the format of the state backend, and what does work
        void TriggerNativeSavepoint() =>
            harness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(43L, 1L),
                CheckpointOptions.AlignedNoTimeout(
                    SavepointType.Savepoint(SavepointFormatType.Native),
                    CheckpointStorageLocationReference.Default));
        exception = Assert.Throws<InvalidOperationException>(TriggerNativeSavepoint);
        Assert.Equal(
            "Configured state backend (OnlyIncrementalStateBackend) does not support Native savepoints",
            exception.Message);

        Task<bool> checkpoint = TriggerCheckpoint(harness.Task, 44L);
        harness.ProcessAll();
        Assert.True(WaitFor(checkpoint));
    }

    /// <summary>Tests that in case of a failing AsyncCheckpointRunnable all operator snapshot results are
    /// cancelled and all non partitioned state handles are discarded.</summary>
    [Fact]
    public async Task TestFailingAsyncCheckpointRunnable()
    {
        var testException = new IOException("Test exception");
        TestKeyedStateHandle[] states = [new(), new()];
        var declined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        RunningTask<StringTask> task = CreateBuilder(
                [
                    () => Snapshot(DoneFuture(states[0])),
                    () => Snapshot(DoneFuture(states[1])),
                    () => Snapshot(FailedFuture(testException)),
                ],
                onDeclineCheckpoint: (_, _) => declined.SetResult())
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 42L).OrTimeout());
        await declined.Task.OrTimeout();

        (long checkpointId, CheckpointException cause) = Assert.Single(task.Environment.DeclinedCheckpoints);
        Assert.Equal(42L, checkpointId);
        Assert.Equal(CheckpointFailureReason.CheckpointAsyncException, cause.CheckpointFailureReason);
        Assert.Same(testException, cause.GetBaseException());
        Assert.All(states, state => Assert.True(state.IsDiscarded));
        Assert.Empty(task.TaskStateManager.Reports);

        // the task goes on
        task.EndInput();
        await task.Completion.OrTimeout();
    }

    /// <summary>
    /// FLINK-5667
    ///
    /// <para>Tests that a concurrent cancel operation does not discard the state handles of an acknowledged
    /// checkpoint. The situation can only happen if the cancel call is executed after the state has been
    /// reported and before the background part of the checkpoint has unregistered itself.</para>
    /// </summary>
    [Fact]
    public async Task TestAsyncCheckpointingConcurrentCloseAfterAcknowledge()
    {
        var mayContinue = new ManualResetEventSlim();
        var taskStateManager = new TestTaskStateManager { OnReported = _ => WaitUninterruptibly(mayContinue) };
        TestKeyedStateHandle managedKeyedState = new();
        TestKeyedStateHandle rawKeyedState = new();
        CountingStateHandle managedOperatorState = new();
        CountingStateHandle rawOperatorState = new();
        RunningTask<StringTask> task = CreateBuilder(
                [
                    () => new OperatorSnapshotFutures
                    {
                        KeyedStateManagedFuture = DoneFuture(managedKeyedState),
                        KeyedStateRawFuture = DoneFuture(rawKeyedState),
                        OperatorStateManagedFuture = DoneFuture(managedOperatorState),
                        OperatorStateRawFuture = DoneFuture(rawOperatorState),
                    },
                ],
                taskStateManager)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 42L).OrTimeout());
        await taskStateManager.FirstReport.OrTimeout();

        // check that the subtask state contains the expected state handles
        OperatorSubtaskState subtaskState =
            Assert.Single(taskStateManager.Reports[42L].AcknowledgedState!.SubtaskStateMappings).Value;
        Assert.Same(managedKeyedState, Assert.Single(subtaskState.ManagedKeyedState));
        Assert.Same(rawKeyedState, Assert.Single(subtaskState.RawKeyedState));
        Assert.Same(
            managedOperatorState, Assert.Single(subtaskState.ManagedOperatorState).DelegateStateHandle);
        Assert.Same(rawOperatorState, Assert.Single(subtaskState.RawOperatorState).DelegateStateHandle);

        task.Task.Cancel();
        mayContinue.Set();
        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());

        // canceling the stream task after it has acknowledged the checkpoint should not discard the state
        // handles
        Assert.False(managedKeyedState.IsDiscarded);
        Assert.False(rawKeyedState.IsDiscarded);
        Assert.Equal(0, managedOperatorState.Discarded);
        Assert.Equal(0, rawOperatorState.Discarded);
    }

    /// <summary>
    /// FLINK-5667
    ///
    /// <para>Tests that a concurrent cancel operation discards the state handles of a not yet acknowledged
    /// checkpoint and prevents sending an acknowledge message to the CheckpointCoordinator. The situation
    /// can only happen if the cancel call is executed before the state is reported.</para>
    /// </summary>
    [Fact]
    public async Task TestAsyncCheckpointingConcurrentCloseBeforeAcknowledge()
    {
        TestKeyedStateHandle managedKeyedState = new();
        TestKeyedStateHandle rawKeyedState = new();
        CountingStateHandle managedOperatorState = new();
        CountingStateHandle rawOperatorState = new();
        var rawKeyedStateFuture = new BlockingFuture(rawKeyedState);
        RunningTask<StringTask> task = CreateBuilder(
                () => new OperatorSnapshotFutures
                {
                    KeyedStateManagedFuture = DoneFuture(managedKeyedState),
                    KeyedStateRawFuture = rawKeyedStateFuture,
                    OperatorStateManagedFuture = DoneFuture(managedOperatorState),
                    OperatorStateRawFuture = DoneFuture(rawOperatorState),
                })
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 42L).OrTimeout());
        await rawKeyedStateFuture.Started.OrTimeout();
        task.Task.Cancel();
        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());

        // make sure that all state handles have been discarded
        Assert.True(managedKeyedState.IsDiscarded);
        Assert.True(rawKeyedState.IsDiscarded);
        Assert.Equal(1, managedOperatorState.Discarded);
        Assert.Equal(1, rawOperatorState.Discarded);
        Assert.Empty(task.TaskStateManager.Reports);
        Assert.Empty(task.Environment.DeclinedCheckpoints);
    }

    /// <summary>
    /// FLINK-5985
    ///
    /// <para>This test ensures that empty snapshots (no op/keyed stated whatsoever) will be reported as
    /// stateless tasks. This happens by translating an empty state into reporting null.</para>
    /// </summary>
    [Fact]
    public async Task TestEmptySubtaskStateLeadsToStatelessAcknowledgment()
    {
        RunningTask<StringTask> task = CreateBuilder(() => new OperatorSnapshotFutures())
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 42L).OrTimeout());
        await task.TaskStateManager.FirstReport.OrTimeout();

        // ensure that 'null' was acknowledged as subtask state
        Assert.Null(task.TaskStateManager.LastReport.AcknowledgedState);
        task.Task.Cancel();
        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());
        Assert.True(task.Task.IsCanceled);
    }

    /// <summary>
    /// Tests that <see cref="StreamTask.NotifyCheckpointCompleteAsync"/> is not relayed to closed operators.
    ///
    /// <para>See FLINK-16383.</para>
    /// </summary>
    [Fact]
    public void TestNotifyCheckpointOnClosedOperator()
    {
        var calls = new SharedReference<List<string>>([]);
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilder(new RecordingOperator(calls))
            .Build(environment => new StringTask(environment));
        // keeps the mailbox from suspending
        harness.AutoProcess = false;
        harness.ProcessElement(new StreamRecord<string>("1"));
        harness.Task.RunMailboxStep();

        harness.Task.NotifyCheckpointCompleteAsync(1);
        harness.Task.RunMailboxStep();
        Assert.Equal(["open", "completed 1"], calls.Value);

        // close operators directly, so that task is still fully running
        harness.Task.OperatorChain!.FinishOperators(StopMode.Drain);
        harness.Task.OperatorChain.CloseAllOperators();
        Assert.Equal(["open", "completed 1", "close"], calls.Value);

        harness.Task.NotifyCheckpointCompleteAsync(2);
        harness.Task.RunMailboxStep();
        Assert.Equal(["open", "completed 1", "close"], calls.Value);
    }

    [Fact]
    public void TestFailToConfirmCheckpointCompleted() =>
        TestFailToConfirmCheckpointMessage(task => task.NotifyCheckpointCompleteAsync(1L));

    [Fact]
    public void TestFailToConfirmCheckpointAborted() =>
        TestFailToConfirmCheckpointMessage(task => task.NotifyCheckpointAbortAsync(1L, 0L));

    private static void TestFailToConfirmCheckpointMessage(Func<StreamTask, Task> notify)
    {
        using StreamTaskMailboxTestHarness<StringTask> harness =
            CreateBuilder(new StreamMap<string, string>(new FailOnNotifyCheckpointMapper()))
                .Build(environment => new StringTask(environment));

        Task notification = notify(harness.Task);

        var exception = Assert.Throws<IOException>(harness.ProcessAll);
        Assert.Equal("notification", exception.Message);
        Assert.Same(exception, notification.Exception!.InnerException);
    }

    /// <summary>Tests exceptions is thrown by triggering checkpoint if operators are closed. This was
    /// initially implemented for FLINK-16383. However after FLINK-2491 operators lifecycle has changed and
    /// now we: (1) redefined close() to dispose(). After closing operators, there should be no opportunity
    /// to invoke anything on the task. close() mentioned in FLINK-16383 is now more like finish(). (2) We
    /// support triggering and performing checkpoints if operators are finished.</summary>
    [Fact]
    public void TestCheckpointFailueOnClosedOperator()
    {
        var calls = new SharedReference<List<string>>([]);
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilder(new RecordingOperator(calls))
            .Build(environment => new StringTask(environment));
        // keeps the mailbox from suspending
        harness.AutoProcess = false;
        harness.ProcessElement(new StreamRecord<string>("1"));

        harness.Task.OperatorChain!.FinishOperators(StopMode.Drain);
        harness.Task.OperatorChain.CloseAllOperators();
        Assert.Equal(["open", "close"], calls.Value);

        var exception = Assert.Throws<IOException>(
            () => harness.Task.TriggerCheckpointOnBarrier(
                new CheckpointMetaData(1, 0),
                CheckpointOptions.ForCheckpointWithDefaultLocation(),
                CreateCheckpointMetrics()));
        Assert.Equal(
            "OperatorChain and Task should never be closed at this point",
            exception.GetBaseException().Message);
    }

    [Fact]
    public void TestSkipRepeatCheckpointComplete() =>
        TestNotifiedCheckpoints(
            restoredCheckpointId: null,
            task =>
            {
                task.NotifyCheckpointCompleteAsync(3);
                task.NotifyCheckpointAbortAsync(5, 3);
                task.NotifyCheckpointAbortAsync(10, 8);
                task.NotifyCheckpointCompleteAsync(8);
            },
            "open",
            "completed 3",
            "completed 8");

    [Fact]
    public void TestIgnoreCompleteCheckpointBeforeStartup() =>
        TestNotifiedCheckpoints(
            restoredCheckpointId: 3,
            task =>
            {
                task.NotifyCheckpointCompleteAsync(2);
                task.NotifyCheckpointAbortAsync(4, 3);
                task.NotifyCheckpointCompleteAsync(5);
                task.NotifyCheckpointAbortAsync(7, 6);
            },
            "open",
            "completed 5",
            "completed 6");

    private static void TestNotifiedCheckpoints(
        long? restoredCheckpointId, Action<StreamTask> notify, params string[] expectedCalls)
    {
        var calls = new SharedReference<List<string>>([]);
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        var chain = new TestChain();
        chain.Main(new RecordingOperator(calls), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            {
                JobConfiguration = jobConfiguration,
                TaskStateManager = new TestTaskStateManager(
                    restoredCheckpointId is { } checkpointId
                        ? new JobManagerTaskRestore(checkpointId, new TaskStateSnapshot())
                        : null),
            }
            .AddInput(StringSerializer.Instance, numChannels: 3)
            .Build(environment => new StringTask(environment));

        notify(testHarness.Task);
        testHarness.ProcessAll();

        Assert.Equal(expectedCalls, calls.Value);
    }

    // ------------------------------------------------------------------------
    //  Mailbox
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TestExecuteMailboxActionsAfterLeavingInputProcessorMailboxLoop()
    {
        var executed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        RunningTask<HookedTask> task = CreateBuilder(new IdentityOperator())
            .Run(environment => new HookedTask(environment)
            {
                OnProcessInput = (task, controller) =>
                {
                    task.MailboxProcessor.GetMailboxExecutor(0).Execute(executed.SetResult, "trigger");
                    controller.SuspendDefaultAction();
                    task.MailboxProcessor.Suspend();
                },
            });

        await executed.Task.OrTimeout();
        await task.Completion.OrTimeout();
    }

    /// <summary>Tests that some StreamTask methods are called only in the main task's thread. Currently, the
    /// main task's thread is the thread that creates the task.</summary>
    [Fact]
    public async Task TestThreadInvariants()
    {
        var threads = new ConcurrentQueue<(string Method, Thread Thread)>();
        bool hasTimerTriggered = false;
        RunningTask<HookedTask> runningTask = CreateBuilder(new IdentityOperator())
            .Run(environment =>
            {
                Record("constructor");
                return new HookedTask(environment)
                {
                    OnInit = task =>
                    {
                        Record("init");
                        // Create a time trigger to validate that it would also be invoked in the task's
                        // thread.
                        ((AbstractStreamOperator<string>)task.MainOperator!).ProcessingTimeService
                            .RegisterTimer(0, _ =>
                            {
                                Record("timer");
                                hasTimerTriggered = true;
                            });
                    },
                    OnProcessInput = (task, controller) =>
                    {
                        if (hasTimerTriggered)
                        {
                            Record("process input");
                            controller.SuspendDefaultAction();
                            task.MailboxProcessor.Suspend();
                        }
                    },
                    OnCleanUp = () => Record("clean up"),
                };
            });
        await runningTask.Completion.OrTimeout();

        Assert.Equal(
            ["constructor", "init", "timer", "process input", "clean up"],
            threads.Select(entry => entry.Method));
        Assert.Single(threads.Select(entry => entry.Thread).Distinct());

        void Record(string method) => threads.Enqueue((method, Thread.CurrentThread));
    }

    [Fact]
    public void TestProcessWithAvailableOutput()
    {
        const int NumberOfProcessCalls = 10;
        var inputProcessor = new CountingInputProcessor(NumberOfProcessCalls);

        RunUntilEnd(inputProcessor, new TestPartitionWriter(), new TestPartitionWriter());

        Assert.Equal(NumberOfProcessCalls, inputProcessor.CurrentNumProcessCalls);
    }

    [Fact]
    public void TestProcessWithRaceInDataAvailability()
    {
        var inputProcessor = new RacyTestInputProcessor();

        RunUntilEnd(inputProcessor, new TestPartitionWriter());

        Assert.Equal(2, inputProcessor.CurrentNumProcessCalls);
    }

    /// <summary>
    /// In this weird construct, we are:
    ///
    /// <list type="number">
    ///   <item>We start a thread, which will...</item>
    ///   <item>... sleep for X ms, and enqueue another mail, that will...</item>
    ///   <item>... sleep for Y ms, and make the output available again</item>
    /// </list>
    ///
    /// <para>2nd step is to check that back pressure or idle counter is at least X. In the last 3rd step, we
    /// test whether this counter was paused for the duration of processing mails.</para>
    /// </summary>
    [Fact]
    public void TestProcessWithUnAvailableOutput()
    {
        const int NumberOfProcessCalls = 10;
        var inputProcessor = new CountingInputProcessor(NumberOfProcessCalls);
        var unavailableWriter = new TestPartitionWriter(isAvailable: false);
        TaskIOMetricGroup metrics = TestWaitingTime(
            inputProcessor,
            unavailableWriter,
            metrics => metrics.SoftBackPressuredTimePerSecond,
            task =>
            {
                Assert.Equal(1, inputProcessor.CurrentNumProcessCalls);
                Assert.False(task.MailboxProcessor.IsDefaultActionAvailable);
                unavailableWriter.MakeAvailable();
            });

        Assert.Equal(0, metrics.IdleTimeMsPerSecond.Count);
        Assert.Equal(NumberOfProcessCalls, inputProcessor.CurrentNumProcessCalls);
    }

    [Fact]
    public void TestProcessWithUnAvailableInput()
    {
        var inputProcessor = new EmptyInputProcessor();
        TaskIOMetricGroup metrics = TestWaitingTime(
            inputProcessor,
            new TestPartitionWriter(),
            metrics => metrics.IdleTimeMsPerSecond,
            _ => inputProcessor.Finish());

        Assert.Equal(0, metrics.SoftBackPressuredTimePerSecond.Count);
        Assert.Equal(0, metrics.HardBackPressuredTimePerSecond.Count);
    }

    /// <summary>Lets a task wait, and checks that the waiting time is measured without the time that the
    /// mails take.</summary>
    /// <param name="inputProcessor">The input of the task.</param>
    /// <param name="writer">The second output of the task.</param>
    /// <param name="getWaitingTime">Returns the gauge that measures the waiting time.</param>
    /// <param name="resume">Ends the waiting.</param>
    private static TaskIOMetricGroup TestWaitingTime(
        IStreamInputProcessor inputProcessor,
        TestPartitionWriter writer,
        Func<TaskIOMetricGroup, TimerGauge> getWaitingTime,
        Action<StreamTask> resume)
    {
        const int SleepTimeOutsideMail = 42;
        const int SleepTimeInsideMail = 44;
        // the clock of the metrics has a resolution of one millisecond
        const int Tolerance = 2;
        using StreamTaskMailboxTestHarness<HookedTask> testHarness =
            CreateWithInput(inputProcessor, new TestPartitionWriter(), writer);
        HookedTask task = testHarness.Task;
        TaskIOMetricGroup metrics = testHarness.Environment.MetricGroup.IOMetricGroup;
        TimerGauge waitingTime = getWaitingTime(metrics);
        IMailboxExecutor executor = task.MailboxProcessor.GetMainMailboxExecutor();
        TestThread? waitingThread = null;
        // Make sure the thread is started after the task starts processing.
        executor.Execute(
            () => waitingThread = TestThread.Start(() =>
            {
                // Make sure that the Task thread actually starts measuring the backpressure before we start
                // the measured sleep. The thread is started from within the mailbox so we should first wait
                // until mailbox loop starts idling before we enter the measured sleep
                Assert.True(SpinWait.SpinUntil(() => waitingTime.IsMeasuring, Limit));
                Thread.Sleep(SleepTimeOutsideMail);
                executor.Execute(
                    () =>
                    {
                        Thread.Sleep(SleepTimeInsideMail);
                        resume(task);
                    },
                    "This task will complete the future to resume process input action.");
            }),
            "This task will submit another task to execute after processing input once.");

        long startTs = SystemClock.Instance.AbsoluteTimeMillis();
        task.Invoke();
        long totalDuration = SystemClock.Instance.AbsoluteTimeMillis() - startTs;
        waitingThread!.Sync();

        Assert.InRange(
            waitingTime.Count,
            SleepTimeOutsideMail - Tolerance,
            totalDuration - SleepTimeInsideMail + Tolerance);
        return metrics;
    }

    [Fact]
    public async Task TestRestorePerformedOnlyOnce()
    {
        int numRestores = 0;
        RunningTask<HookedTask> task = CreateBuilder(new IdentityOperator())
            .Run(environment =>
            {
                // when: Invoke the restore explicitly before launching the task.
                var task = new HookedTask(environment)
                {
                    OnInit = task =>
                    {
                        numRestores++;
                        task.InputProcessor = new EmptyInputProcessor();
                    },
                };
                task.Restore();
                return task;
            });
        task.WaitUntilRunning();
        task.Task.Cancel();
        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());

        // then: 'restore' was called only once.
        Assert.Equal(1, numRestores);
    }

    [Fact]
    public void TestRestorePerformedFromInvoke()
    {
        int numRestores = 0;
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilder(new IdentityOperator())
            .BuildUnrestored(environment => new HookedTask(environment)
            {
                OnInit = task =>
                {
                    numRestores++;
                    task.InputProcessor = new CountingInputProcessor(1);
                },
            });

        // when: Launch the task.
        testHarness.Task.Invoke();

        // then: 'restore' was called even without explicit 'restore' invocation.
        Assert.Equal(1, numRestores);
    }

    [Fact]
    public async Task TestQuiesceOfMailboxRightBeforeSubmittingActionViaTimerService()
    {
        // given: the stream task with configured handle async exception.
        var asyncExceptions = new ConcurrentQueue<Exception>();
        RunningTask<HookedTask> task = CreateBuilder(new IdentityOperator())
            .Run(environment => new HookedTask(environment)
            {
                OnInit = task => task.InputProcessor = new EmptyInputProcessor(),
                OnAsyncException = (_, exception) => asyncExceptions.Enqueue(exception),
            });
        task.WaitUntilRunning();
        ITimerService timerService = task.Task.SystemTimerService;
        IMailboxExecutor mainMailboxExecutor = task.Task.MailboxProcessor.GetMainMailboxExecutor();
        using var timerHasStarted = new ManualResetEventSlim();
        using var stoppingMailbox = new ManualResetEventSlim();
        using var mailIsSubmitted = new ManualResetEventSlim();
        timerService.RegisterTimer(
            timerService.GetCurrentProcessingTime(),
            _ =>
            {
                timerHasStarted.Set();
                stoppingMailbox.Wait(Limit);
                // The time to the start AfterInvoke inside of mailbox. It won't finish until this execution
                // won't finish so it is impossible to wait on latch or something else.
                Thread.Sleep(5);
                mainMailboxExecutor.Execute(() => { }, "test");
                mailIsSubmitted.Set();
            });

        timerHasStarted.WaitOrTimeout();

        // when: Calling the quiesce for mailbox and finishing the timer service.
        await mainMailboxExecutor.Submit(
            () =>
            {
                stoppingMailbox.Set();
                task.Task.AfterInvoke();
                // The task can't finish a second time, so it must not go on after this mail.
                task.Task.Cancel();
            },
            "test").OrTimeout();

        // then: the exception handle wasn't invoked because the such situation is expected.
        Assert.True(mailIsSubmitted.IsSet);
        Assert.Empty(asyncExceptions);

        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());
    }

    // ------------------------------------------------------------------------
    //  Buffer debloating
    // ------------------------------------------------------------------------

    [Fact]
    public void TestBufferSizeRecalculationStartSuccessfully()
    {
        const int InputChannels = 3;
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilderWithoutInput()
            .AddInput(CreateDebloatedGate(0, InputChannels, () => 13333))
            .AddInput(CreateDebloatedGate(1, InputChannels, () => 13333))
            .Build(environment => new StringTask(environment));
        harness.ProcessAll();

        harness.Task.Debloat();

        int[] bufferSizes = [.. harness.InputGates.SelectMany(GetCurrentBufferSizes)];
        Assert.Equal(2 * InputChannels, bufferSizes.Length);
        Assert.InRange(
            Assert.Single(bufferSizes.Distinct()),
            1,
            TaskManagerOptions.MemorySegmentSize.DefaultValue!.Bytes - 1);
    }

    [Fact]
    public void TestBufferDebloatingMultiGates()
    {
        const int ThroughputGate1 = 1024;
        const int ThroughputGate2 = 60 * 1024;
        const int InputChannelsGate2 = 4;
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilderWithoutInput()
            .AddInput(CreateDebloatedGate(0, 1, () => ThroughputGate1))
            .AddInput(CreateDebloatedGate(1, InputChannelsGate2, () => ThroughputGate2))
            .Build(environment => new StringTask(environment));
        harness.ProcessAll();

        // call debloating until the EMA reaches the target buffer size
        for (int i = 0; i < 1000 && GetCurrentBufferSizes(harness.InputGates[0])[0] != ThroughputGate1; i++)
        {
            harness.Task.Debloat();
        }

        Assert.Equal(ThroughputGate1, Assert.Single(GetCurrentBufferSizes(harness.InputGates[0])));
        Assert.Equal(
            Enumerable.Repeat(ThroughputGate2 / InputChannelsGate2, InputChannelsGate2),
            GetCurrentBufferSizes(harness.InputGates[1]));
    }

    /// <summary>Not in Java: a timer calls the debloating again and again, if it is enabled.</summary>
    [Theory]
    [InlineData(true, 1, true)]
    [InlineData(false, 1, false)]
    [InlineData(true, 3600_000, false)]
    public async Task TestDebloatingIsScheduled(bool enabled, int periodMs, bool isExpected)
    {
        var secondCalculation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int numCalculations = 0;
        var taskManagerConfiguration = new Configuration();
        taskManagerConfiguration.Set(TaskManagerOptions.BufferDebloatEnabled, enabled);
        taskManagerConfiguration.Set(
            TaskManagerOptions.BufferDebloatPeriod, TimeSpan.FromMilliseconds(periodMs));
        RunningTask<StringTask> task = CreateBuilderWithoutInput(taskManagerConfiguration)
            .AddInput(CreateDebloatedGate(0, 1, () =>
            {
                if (++numCalculations == 2)
                {
                    secondCalculation.SetResult();
                }

                return 1024;
            }))
            .Run(environment => new StringTask(environment));

        if (isExpected)
        {
            await secondCalculation.Task.OrTimeout();
        }
        else
        {
            task.WaitUntilRunning();
            await Task.Delay(20);
        }

        task.EndInput();
        await task.Completion.OrTimeout();
        Assert.Equal(isExpected, numCalculations > 0);
    }

    // ------------------------------------------------------------------------
    //  Metrics
    // ------------------------------------------------------------------------

    /// <summary>Tests mailbox metrics latency and queue size and verifies that (1) latency measurement is
    /// executed once initially and at least once triggered by timer and (2) mailbox size is greater than zero
    /// for some time and eventually equals to zero.</summary>
    [Fact]
    public async Task TestMailboxMetricsScheduling()
    {
        const int MinMeasurements = 2;
        int maxMailboxSize = -1;
        RunningTask<HookedTask> task = CreateBuilder(new IdentityOperator())
            .Run(environment => new HookedTask(environment)
            {
                OnInit = task => task.MailboxProcessor.MailboxMetricsControl.SetLatencyMeasurementInterval(2),
                OnProcessInput = (task, controller) =>
                {
                    TaskIOMetricGroup ioMetrics = environment.MetricGroup.IOMetricGroup;
                    if (ioMetrics.MailboxLatency.Count < MinMeasurements)
                    {
                        task.MailboxProcessor.GetMainMailboxExecutor().Execute(() => { }, "mail");
                        Thread.Sleep(1);
                    }
                    else
                    {
                        controller.SuspendDefaultAction();
                        task.MailboxProcessor.Suspend();
                    }

                    maxMailboxSize = Math.Max(maxMailboxSize, ioMetrics.MailboxSize.GetValue());
                },
            });
        await task.Completion.OrTimeout();

        TaskIOMetricGroup metrics = task.Environment.MetricGroup.IOMetricGroup;
        Assert.True(metrics.MailboxLatency.Count >= MinMeasurements);
        Assert.True(maxMailboxSize > 0);
        Assert.Equal(0, metrics.MailboxSize.GetValue());
    }

    [Fact]
    public void TestSubTaskInitializationMetrics()
    {
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilder(new IdentityOperator())
            .BuildUnrestored(environment => new StringTask(environment));
        long startTime = SystemClock.Instance.RelativeTimeMillis();
        harness.Task.Restore();
        long duration = SystemClock.Instance.RelativeTimeMillis() - startTime;

        SubTaskInitializationMetrics metrics = harness.TaskStateManager.ReportedInitializationMetrics!;
        // Not in Java: the content of the report
        Assert.Equal(InitializationStatus.Completed, metrics.Status);
        Assert.Equal(
            new HashSet<string>
            {
                MetricNames.MailboxStartDuration,
                MetricNames.ReadOutputDataDuration,
                MetricNames.InitializeStateDuration,
                MetricNames.GateRestoreDuration,
            },
            metrics.DurationMetrics.Keys.ToHashSet());
        // the clocks have a resolution of one millisecond
        Assert.InRange(metrics.DurationMetrics.Values.Sum(), 0, duration + 2);
        Assert.All(metrics.DurationMetrics.Values, value => Assert.InRange(value, 0, duration + 2));
    }

    [Fact]
    public void TestMailboxMetricsMeasurement()
    {
        const int NumMails = 10;
        const int SleepTime = 5;
        using StreamTaskMailboxTestHarness<StringTask> harness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));
        TaskIOMetricGroup metrics = harness.Environment.MetricGroup.IOMetricGroup;
        MailboxProcessor mailboxProcessor = harness.Task.MailboxProcessor;

        long startTime = SystemClock.Instance.RelativeTimeMillis();
        mailboxProcessor.MailboxMetricsControl.MeasureMailboxLatency();
        for (int i = 0; i < NumMails; ++i)
        {
            mailboxProcessor.GetMainMailboxExecutor().Execute(() => Thread.Sleep(SleepTime), "add value");
        }

        mailboxProcessor.MailboxMetricsControl.MeasureMailboxLatency();
        Assert.True(metrics.MailboxSize.GetValue() >= NumMails);
        Assert.Equal(0, metrics.MailboxLatency.Count);

        harness.ProcessAll();
        long endTime = SystemClock.Instance.RelativeTimeMillis();
        Assert.Equal(0, metrics.MailboxSize.GetValue());
        Assert.Equal(2L, metrics.MailboxLatency.Count);
        Assert.InRange(
            metrics.MailboxLatency.GetStatistics().Max, SleepTime * NumMails - 2, endTime - startTime + 1);
    }

    // ------------------------------------------------------------------------
    //  Outputs
    // ------------------------------------------------------------------------

    [Fact]
    public void TestForwardPartitionerIsConvertedToRebalanceOnParallelismChanges()
    {
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance)
            .Send(partitioner: new ForwardPartitioner());
        using StreamTaskMailboxTestHarness<StringTask> harness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));

        // Prerequisite: We are using the ForwardPartitioner
        Assert.IsType<ForwardPartitioner>(CreatePartitioner(new MockResultPartitionWriter()));

        // We should now have a RebalancePartitioner to distribute the load for the non-matching downstream
        // parallelism
        Assert.IsType<RebalancePartitioner>(CreatePartitioner(new TestPartitionWriter(numSubpartitions: 2)));

        IChannelSelector<SerializationDelegate<StreamElement>> CreatePartitioner(
            IResultPartitionWriter writer)
        {
            using IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriterDelegate =
                StreamTask.CreateRecordWriterDelegate(
                    harness.Task.Configuration, new TestEnvironment { AllWriters = [writer] });
            return Assert.IsType<ChannelSelectorRecordWriter<SerializationDelegate<StreamElement>>>(
                recordWriterDelegate.GetRecordWriter(0)).ChannelSelector;
        }
    }

    [Fact]
    public void TestGetAndCheckMaxTraverseSize()
    {
        var config = new Configuration();
        Assert.Equal(4, StreamTask.GetAndCheckMaxTraverseSize(config));

        config.Set(NettyShuffleEnvironmentOptions.AdaptivePartitionerMaxTraverseSize, 2);
        Assert.Equal(2, StreamTask.GetAndCheckMaxTraverseSize(config));

        foreach (int invalidSize in (int[])[-1, 0, 1])
        {
            config.Set(NettyShuffleEnvironmentOptions.AdaptivePartitionerMaxTraverseSize, invalidSize);
            Assert.Throws<IllegalConfigurationException>(() => StreamTask.GetAndCheckMaxTraverseSize(config));
        }
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>
    /// The background part of a checkpoint may get stuck, and doesn't always react to its cancellation. This
    /// doesn't hold up the next checkpoint.
    ///
    /// <para>In Java, the next checkpoint has to wait, although a comment there promises the
    /// opposite.</para>
    /// </summary>
    [Fact]
    public async Task TestStuckCheckpointDoesNotBlockNextOne()
    {
        var stuck = new StuckFuture();
        var snapshots = new Queue<OperatorSnapshotFutures>([Snapshot(stuck), new OperatorSnapshotFutures()]);
        RunningTask<StringTask> task = CreateBuilder(snapshots.Dequeue)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();

        Assert.True(await TriggerCheckpoint(task.Task, 1L).OrTimeout());
        await stuck.Started.OrTimeout();
        await task.Task.NotifyCheckpointAbortAsync(1L, 0L).OrTimeout();

        Assert.True(await TriggerCheckpoint(task.Task, 2L).OrTimeout());
        await task.TaskStateManager.FirstReport.OrTimeout();
        Assert.Equal([2L], task.TaskStateManager.Reports.Keys);

        stuck.Release();
        task.EndInput();
        await task.Completion.OrTimeout();
    }

    /// <summary>Everything is closed even if a part of the cancellation fails.</summary>
    [Fact]
    public void TestCancelFails()
    {
        var cancelable = new TrackedDisposable();
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new HookedTask(environment)
            {
                OnCancel = () => throw new IOException("cancel"),
            });
        testHarness.Task.Cancelables.RegisterCloseable(cancelable);

        var exception = Assert.Throws<IOException>(testHarness.Task.Cancel);

        Assert.Equal("cancel", exception.Message);
        Assert.True(cancelable.IsDisposed);
        Assert.True(testHarness.Task.IsCanceled);
        Assert.False(testHarness.Task.IsRunning);
        // the loop ends
        testHarness.Task.RunMailboxLoop();
        testHarness.CleanUp();
    }

    /// <summary>All parts of the clean-up run even if some of them fail, and no exception is lost.</summary>
    [Fact]
    public void TestCleanUpFails()
    {
        var chain = new TestChain();
        chain.Main(new FailingTwiceOperator(), StringSerializer.Instance).Send();
        var cancelable = new TrackedDisposable();
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .Build(environment => new HookedTask(environment)
            {
                OnCancel = () => throw new IOException("cancel"),
                OnCleanUp = () => throw new IOException("clean up"),
            });
        testHarness.Task.Cancelables.RegisterCloseable(cancelable);

        var exception = Assert.Throws<AggregateException>(
            () => testHarness.CleanUp(new IOException("failure of the task")));

        Assert.Equal(
            ["cancel", "clean up", "close"],
            exception.Flatten().InnerExceptions.Select(inner => inner.Message));
        Assert.True(cancelable.IsDisposed);
        Assert.True(testHarness.Task.IsFailing);
        Assert.False(testHarness.Task.IsRunning);
        Assert.True(testHarness.Task.TimerService.IsTerminated);
        Assert.True(testHarness.Task.SystemTimerService.IsTerminated);
    }

    [Fact]
    public void TestCleanUpOfCancelledTaskIsNoFailure()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));

        testHarness.Task.Cancel();
        testHarness.CleanUp(new CancelTaskException());

        Assert.False(testHarness.Task.IsFailing);
    }

    /// <summary>A task that is cancelled early doesn't open its operators any more, and doesn't process
    /// anything.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelBeforeStart(bool isRestored)
    {
        var calls = new SharedReference<List<string>>([]);
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new RecordingOperator(calls))
            .BuildUnrestored(environment => new StringTask(environment));
        if (isRestored)
        {
            testHarness.Task.Restore();
        }
        testHarness.Task.Cancel();

        Assert.Throws<CancelTaskException>(testHarness.Task.Restore);
        Assert.Throws<CancelTaskException>(testHarness.Task.Invoke);

        testHarness.CleanUp();
        Assert.Equal(isRestored ? ["open", "close"] : [], calls.Value);
    }

    /// <summary>A task whose creation fails doesn't leave anything open.</summary>
    [Fact]
    public void TestConstructorFails()
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(StateBackendOptions.StateBackend, "unknown");
        var writer = new FlushCountingWriter();
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send(bufferTimeout: 1);
        StreamTaskTestHarnessBuilder builder =
            new StreamTaskTestHarnessBuilder(chain) { JobConfiguration = jobConfiguration }
                .SetOutput(0, writer);

        var exception = Assert.Throws<DynamicCodeLoadingException>(
            () => builder.BuildUnrestored(environment => new StringTask(environment)));

        Assert.Contains(nameof(StateBackendLoader), exception.StackTrace);
        writer.AssertNoMoreFlushes();

        // no exception is lost
        var bothExceptions = Assert.Throws<AggregateException>(
            () => builder.BuildUnrestored(environment => new FailingCleanUpTask(environment)));
        Assert.Equal(
            [exception.Message, "clean up"], bothExceptions.InnerExceptions.Select(inner => inner.Message));
        writer.AssertNoMoreFlushes();
    }

    [Fact]
    public void TestUnalignedCheckpointsAreNotSupported()
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        jobConfiguration.Set(CheckpointingOptions.EnableUnaligned, true);
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { JobConfiguration = jobConfiguration }
                .BuildUnrestored(environment => new StringTask(environment));

        var exception = Assert.Throws<NotSupportedException>(testHarness.Task.Restore);
        Assert.Equal(
            "Unaligned checkpoints are not supported yet. Please disable the option "
                + "'execution.checkpointing.unaligned.enabled'.",
            exception.Message);
    }

    /// <summary>Exceptions of other threads don't matter any more after the end of a task.</summary>
    [Fact]
    public void TestAsyncExceptionAfterEnd()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));
        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();

        testHarness.Task.HandleAsyncException("too late", new IOException());

        Assert.False(testHarness.Environment.ExternalFailure.IsCompleted);
    }

    /// <summary>A checkpoint can't start before all operators are open. The next tasks must not wait for
    /// it.</summary>
    [Fact]
    public void TestCheckpointBeforeTaskIsRunning()
    {
        Task<bool>? checkpoint = null;
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<HookedTask> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { CollectNetworkEvents = true }
                .Build(environment => new HookedTask(environment)
                {
                    OnInit = task =>
                    {
                        checkpoint = TriggerCheckpoint(task, 7L);
                        RunMailsUntil(task, checkpoint);
                    },
                });

        Assert.False(WaitFor(checkpoint!));
        Assert.Equal([new CancelCheckpointMarker(7L)], testHarness.Output);
        (long checkpointId, CheckpointException cause) =
            Assert.Single(testHarness.Environment.DeclinedCheckpoints);
        Assert.Equal(7L, checkpointId);
        Assert.Equal(CheckpointFailureReason.CheckpointDeclinedTaskNotReady, cause.CheckpointFailureReason);
        Assert.Equal("Task NameTest Task (1/1)#0", cause.Message.Split(" Failure reason")[0]);
    }

    /// <summary>The thread of a task is only interrupted while the task may run code of the
    /// user.</summary>
    [Fact]
    public void TestMaybeInterruptOnCancel()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));

        testHarness.Task.MaybeInterruptOnCancel(Thread.CurrentThread, null, null);
        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(0));
        testHarness.Task.MaybeInterruptOnCancel(Thread.CurrentThread, "stuck", 30_000);
        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(0));

        // the clean-up forgets a pending interruption
        testHarness.Task.MaybeInterruptOnCancel(Thread.CurrentThread, null, null);
        testHarness.CleanUp();
        Thread.Sleep(0);

        testHarness.Task.MaybeInterruptOnCancel(Thread.CurrentThread, null, null);
        Thread.Sleep(0);
    }

    /// <summary>Code that waits for the result of a call must not go on in the thread of the task, even if
    /// it wants to.</summary>
    [Fact]
    public async Task TestResultsAreCompletedInOtherThread()
    {
        Thread? taskThread = null;
        RunningTask<StringTask> task = CreateBuilder(new IdentityOperator()).Run(environment =>
        {
            taskThread = Thread.CurrentThread;
            return new StringTask(environment);
        });
        task.WaitUntilRunning();
        Task[] results =
        [
            TriggerCheckpoint(task.Task, 1L),
            task.Task.NotifyCheckpointCompleteAsync(1L),
            task.Task.NotifyCheckpointAbortAsync(2L, 1L),
            task.Task.NotifyCheckpointSubsumedAsync(1L),
        ];

        Thread[] threads = await Task.WhenAll(
            results.Select(
                result => result.ContinueWith(
                    _ => Thread.CurrentThread, TaskContinuationOptions.ExecuteSynchronously))).OrTimeout();

        Assert.DoesNotContain(taskThread, threads);
        task.EndInput();
        await task.Completion.OrTimeout();
    }

    // ------------------------------------------------------------------------
    //  Test Utilities
    // ------------------------------------------------------------------------

    internal static StreamTaskTestHarnessBuilder CreateBuilder(AbstractStreamOperator<string> @operator)
    {
        var chain = new TestChain();
        chain.Main(@operator, StringSerializer.Instance).Send();
        return new StreamTaskTestHarnessBuilder(chain).AddInput(StringSerializer.Instance);
    }

    /// <summary>Describes a task whose operators create the given snapshots.</summary>
    internal static StreamTaskTestHarnessBuilder CreateBuilder(
        params Func<OperatorSnapshotFutures>[] createSnapshots) =>
        CreateBuilder(createSnapshots, hasNetworkInput: true);

    private static StreamTaskTestHarnessBuilder CreateBuilder(
        Func<OperatorSnapshotFutures>[] createSnapshots,
        TestTaskStateManager? taskStateManager = null,
        Action<long, CheckpointException>? onDeclineCheckpoint = null,
        bool hasNetworkInput = true)
    {
        var chain = new TestChain();
        TestChain.Operator<string> last =
            chain.Main(new SnapshotOperator(new(createSnapshots[0])), StringSerializer.Instance);
        foreach (Func<OperatorSnapshotFutures> createSnapshot in createSnapshots.Skip(1))
        {
            last = last.Chain(new SnapshotOperator(new(createSnapshot)), StringSerializer.Instance);
        }

        last.Send();
        var builder = new StreamTaskTestHarnessBuilder(chain)
        {
            TaskStateManager = taskStateManager ?? new TestTaskStateManager(),
            OnDeclineCheckpoint = onDeclineCheckpoint,
        };
        return hasNetworkInput ? builder.AddInput(StringSerializer.Instance) : builder;
    }

    private static StreamTaskTestHarnessBuilder CreateBuilderWithoutInput(
        Configuration? taskManagerConfiguration = null)
    {
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send();
        return new StreamTaskTestHarnessBuilder(chain)
        {
            TaskManagerConfiguration = taskManagerConfiguration ?? new Configuration(),
        };
    }

    internal static StreamTaskMailboxTestHarness<HookedTask> CreateWithInput(
        IStreamInputProcessor inputProcessor, params IResultPartitionWriter[] writers)
    {
        var chain = new TestChain();
        TestChain.Operator<string> main = chain.Main(new IdentityOperator(), StringSerializer.Instance);
        var builder = new StreamTaskTestHarnessBuilder(chain);
        for (int i = 0; i < writers.Length; i++)
        {
            main.Send();
            builder.SetOutput(i, writers[i]);
        }

        return builder.BuildUnrestored(environment => new HookedTask(environment)
        {
            OnInit = task => task.InputProcessor = inputProcessor,
        });
    }

    private static void RunUntilEnd(
        IStreamInputProcessor inputProcessor, params IResultPartitionWriter[] writers)
    {
        using StreamTaskMailboxTestHarness<HookedTask> harness = CreateWithInput(inputProcessor, writers);
        harness.Task.Invoke();
    }

    private static StreamTestSingleInputGate CreateDebloatedGate(
        int gateIndex, int numChannels, Func<long> calculateThroughput) =>
        new(
            new StreamElementSerializer<string>(StringSerializer.Instance),
            new SingleInputGateBuilder
            {
                GateIndex = gateIndex,
                NumberOfChannels = numChannels,
                ThroughputCalculator = new FixedThroughputCalculator(calculateThroughput),
                BufferDebloater = new BufferDebloater(
                    "Test task",
                    gateIndex,
                    targetTotalTime: 1000,
                    maxBufferSize: (int)TaskManagerOptions.MemorySegmentSize.DefaultValue!.Bytes,
                    minBufferSize: 256,
                    // disable the threshold to achieve exact buffer sizes
                    bufferDebloatThresholdPercentages: 0,
                    numberOfSamples: 20),
            }.Build());

    private static int[] GetCurrentBufferSizes(StreamTestSingleInputGate gate) =>
    [
        .. Enumerable.Range(0, gate.InputGate.NumberOfInputChannels)
            .Select(i => ((TestInputChannel)gate.InputGate.GetChannel(i)).CurrentBufferSize),
    ];

    internal static Task<bool> TriggerCheckpoint(StreamTask task, long checkpointId) =>
        task.TriggerCheckpointAsync(
            new CheckpointMetaData(checkpointId, 1L), CheckpointOptions.ForCheckpointWithDefaultLocation());

    internal static CheckpointMetricsBuilder CreateCheckpointMetrics() =>
        new CheckpointMetricsBuilder().SetAlignmentDurationNanos(0).SetBytesProcessedDuringAlignment(0);

    internal static OperatorSnapshotFutures Snapshot(
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> managedKeyedState) =>
        new() { KeyedStateManagedFuture = managedKeyedState };

    private static DoneFuture<SnapshotResult<IKeyedStateHandle>> DoneFuture(IKeyedStateHandle state) =>
        new(SnapshotResult.Of(state));

    private static DoneFuture<SnapshotResult<IOperatorStateHandle>> DoneFuture(IStreamStateHandle state) =>
        new(SnapshotResult.Of<IOperatorStateHandle>(
            new OperatorStreamStateHandle(new Dictionary<string, OperatorStateMetaInfo>(), state)));

    private static FutureTask<SnapshotResult<IKeyedStateHandle>> FailedFuture(Exception exception) =>
        new(() => throw exception);

    private sealed class FailingCleanUpTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init()
        {
        }

        protected override void CleanUpInternal() => throw new IOException("clean up");
    }

    /// <summary>A task whose steps the test can replace.</summary>
    internal sealed class HookedTask(
        IEnvironment environment, Action<Exception>? uncaughtExceptionHandler = null)
        : StreamTask<string, IStreamOperator<string>>(environment, null, uncaughtExceptionHandler)
    {
        public Action<HookedTask>? OnInit { get; init; }

        public Action<HookedTask, MailboxDefaultAction.IController>? OnProcessInput { get; init; }

        public Action? OnCancel { get; init; }

        public Action? OnCleanUp { get; init; }

        public Action<string, Exception>? OnAsyncException { get; init; }

        protected override void Init() => OnInit?.Invoke(this);

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            if (OnProcessInput is null)
            {
                base.ProcessInput(controller);
            }
            else
            {
                OnProcessInput(this, controller);
            }
        }

        protected override void CancelTask() => OnCancel?.Invoke();

        protected override void CleanUpInternal()
        {
            base.CleanUpInternal();
            OnCleanUp?.Invoke();
        }

        public override void HandleAsyncException(string message, Exception exception)
        {
            if (OnAsyncException is null)
            {
                base.HandleAsyncException(message, exception);
            }
            else
            {
                OnAsyncException(message, exception);
            }
        }
    }

    /// <summary>An input processor that can always be called.</summary>
    internal abstract class TestInputProcessor : IStreamInputProcessor
    {
        public abstract DataInputStatus ProcessInput();

        public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
            Task.CompletedTask;

        public virtual Task GetAvailableFuture() => Task.CompletedTask;

        public bool IsDisposed { get; private set; }

        public void Dispose() => IsDisposed = true;
    }

    /// <summary>A stream input processor implementation used to control the returned input status based on
    /// the total number of processing calls.</summary>
    private sealed class CountingInputProcessor(int totalProcessCalls) : TestInputProcessor
    {
        public int CurrentNumProcessCalls { get; private set; }

        public override DataInputStatus ProcessInput() =>
            ++CurrentNumProcessCalls < totalProcessCalls
                ? DataInputStatus.MoreAvailable
                : DataInputStatus.EndOfInput;
    }

    /// <summary>A stream input processor implementation with input unavailable for a specified amount of
    /// time, after which processor is closing.</summary>
    internal sealed class EmptyInputProcessor : TestInputProcessor
    {
        private readonly TaskCompletionSource _end = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override DataInputStatus ProcessInput() =>
            _end.Task.IsCompleted ? DataInputStatus.EndOfInput : DataInputStatus.NothingAvailable;

        public override Task GetAvailableFuture() => _end.Task;

        public void Finish() => _end.TrySetResult();
    }

    /// <summary>A stream input processor implementation which returns that nothing is available, although
    /// its future is done. This is what happens if the data arrives in the meantime.</summary>
    private sealed class RacyTestInputProcessor : TestInputProcessor
    {
        public int CurrentNumProcessCalls { get; private set; }

        public override DataInputStatus ProcessInput() =>
            ++CurrentNumProcessCalls == 1 ? DataInputStatus.NothingAvailable : DataInputStatus.EndOfInput;
    }

    internal sealed class TestPartitionWriter(bool isAvailable = true, int numSubpartitions = 1)
        : MockResultPartitionWriter
    {
        private readonly TaskCompletionSource _available = new();

        public override int NumberOfSubpartitions => numSubpartitions;

        public override Task GetAvailableFuture() => isAvailable ? Task.CompletedTask : _available.Task;

        public void MakeAvailable() => _available.SetResult();
    }

    internal sealed class FlushCountingWriter : MockResultPartitionWriter
    {
        private int _numFlushes;

        public override void FlushAll() => Interlocked.Increment(ref _numFlushes);

        /// <summary>Checks that the thread that flushes the output has ended.</summary>
        public void AssertNoMoreFlushes()
        {
            int numFlushes = Volatile.Read(ref _numFlushes);
            Thread.Sleep(20);
            Assert.Equal(numFlushes, Volatile.Read(ref _numFlushes));
        }
    }

    private sealed class FixedThroughputCalculator(Func<long> calculateThroughput)
        : ThroughputCalculator(SystemClock.Instance)
    {
        public override long CalculateThroughput() => calculateThroughput();
    }

    private sealed class TrackedDisposable : IDisposable
    {
        public bool IsDisposed { get; private set; }

        public void Dispose() => IsDisposed = true;
    }

    // ------------------------------------------------------------------------
    //  Test operators
    // ------------------------------------------------------------------------

    internal sealed class IdentityOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Output.Collect(element);
    }

    /// <summary>An operator whose snapshots are created by the test.</summary>
    internal sealed class SnapshotOperator(SharedReference<Func<OperatorSnapshotFutures>> createSnapshot)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Output.Collect(element);

        public override OperatorSnapshotFutures SnapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            ICheckpointStreamFactory factory) => createSnapshot.Value();
    }

    /// <summary>Operator that throws exceptions both in processing and in closing.</summary>
    private sealed class FailingTwiceOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => throw new IOException("process");

        public override void Close()
        {
            base.Close();
            throw new IOException("close");
        }
    }

    /// <summary>Records when it is opened and closed, and which completed checkpoints it hears
    /// of.</summary>
    internal sealed class RecordingOperator(SharedReference<List<string>> calls)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public override void Open()
        {
            base.Open();
            calls.Value.Add("open");
        }

        public override void Close()
        {
            calls.Value.Add("close");
            base.Close();
        }

        public override void NotifyCheckpointComplete(long checkpointId) =>
            calls.Value.Add($"completed {checkpointId}");
    }

    private sealed class FailOnNotifyCheckpointMapper : IMapFunction<string, string>, ICheckpointListener
    {
        public string Map(string value) => value;

        public void NotifyCheckpointAborted(long checkpointId) => throw new IOException("notification");

        public void NotifyCheckpointComplete(long checkpointId) => throw new IOException("notification");
    }

    // ------------------------------------------------------------------------
    //  Test state
    // ------------------------------------------------------------------------

    /// <summary>State backend that can only make incremental snapshots.</summary>
    internal sealed class OnlyIncrementalStateBackend : IStateBackend
    {
        private readonly HashMapStateBackend _stateBackend = new();

        public ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
            KeyedStateBackendParameters<TKey> parameters) =>
            _stateBackend.CreateKeyedStateBackend(parameters);

        public IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters) =>
            _stateBackend.CreateOperatorStateBackend(parameters);

        public override string ToString() => "OnlyIncrementalStateBackend";
    }

    /// <summary>A future that only gets its result when it is cancelled.</summary>
    private sealed class BlockingFuture(IKeyedStateHandle? state = null)
        : IRunnableFuture<SnapshotResult<IKeyedStateHandle>>
    {
        private readonly TaskCompletionSource<SnapshotResult<IKeyedStateHandle>> _future = new();
        private readonly TaskCompletionSource _started =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly ManualResetEventSlim _finished = new();

        public Task Started => _started.Task;

        public Task<SnapshotResult<IKeyedStateHandle>> Task => _future.Task;

        public void Run()
        {
            _started.TrySetResult();
            _finished.Wait(Limit);
        }

        public bool Cancel()
        {
            bool isCancelled = state is null
                ? _future.TrySetCanceled()
                : !_future.TrySetResult(SnapshotResult.Of(state)) && _future.Task.IsCanceled;
            _finished.Set();
            return isCancelled;
        }
    }

    /// <summary>A future that goes on even if it is cancelled and interrupted.</summary>
    internal sealed class StuckFuture : IRunnableFuture<SnapshotResult<IKeyedStateHandle>>
    {
        private readonly TaskCompletionSource<SnapshotResult<IKeyedStateHandle>> _future = new();
        private readonly TaskCompletionSource _started =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly ManualResetEventSlim _released = new();

        public Task Started => _started.Task;

        public Task<SnapshotResult<IKeyedStateHandle>> Task => _future.Task;

        public void Run()
        {
            _started.TrySetResult();
            WaitUninterruptibly(_released);
        }

        public bool Cancel() => _future.TrySetCanceled();

        public void Release() => _released.Set();
    }

    /// <summary>Runs the mails of a task until one of them has completed a future. Other mails may come
    /// first, for example from the background part of a checkpoint.</summary>
    internal static void RunMailsUntil(StreamTask task, Task future)
    {
        IMailboxExecutor mailboxExecutor = task.MailboxProcessor.GetMainMailboxExecutor();
        Assert.True(SpinWait.SpinUntil(
            () =>
            {
                while (!future.IsCompleted && mailboxExecutor.TryYield())
                {
                }

                return future.IsCompleted;
            },
            Limit));
    }

    /// <summary>Waits in the thread of the test. This must also be the thread in which it creates a task
    /// and cleans it up.</summary>
    internal static T WaitFor<T>(Task<T> future) => future.OrTimeout().GetAwaiter().GetResult();

    private static void WaitUninterruptibly(ManualResetEventSlim latch)
    {
        while (true)
        {
            try
            {
                latch.Wait(Limit);
                return;
            }
            catch (ThreadInterruptedException)
            {
                // survive interruptions that arise from thread pool shutdown
            }
        }
    }
}
