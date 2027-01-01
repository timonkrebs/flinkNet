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

using System.Runtime.ExceptionServices;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Tasks;

using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;
using Configuration = FlinkNet.Configuration.Configuration;
using IProcessingTimeCallback =
    FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

/// <summary>
/// Base class for all streaming tasks. A task is the unit of local processing that is deployed and executed
/// by the TaskManagers. Each task runs one or more <see cref="IStreamOperator"/>s which form the operator
/// chain of the task. Operators that are chained together execute synchronously in the same thread and hence
/// on the same stream partition. A common case for these chains are successive map/flatmap/filter tasks.
///
/// <para>The task chain contains one "head" operator and multiple chained operators. The task is specialized
/// for the type of the head operator: one-input and two-input tasks, as well as for sources.</para>
///
/// <para>The task class deals with the setup of the streams read by the head operator, and the streams
/// produced by the operators at the ends of the operator chain. Note that the chain may fork and thus have
/// multiple ends.</para>
///
/// <para>The life cycle of the task is set up as follows:</para>
///
/// <code>
/// -- Restore()
///       |
///       +----> load the chain of operators
///       +----> task specific Init()
///       +----> restore the state of the operators and open them
///       +----> request the inputs
/// -- Invoke()
///       |
///       +----> run
///       +----> finish the operators
///       +----> wait for the last checkpoint
///       +----> close the operators
/// -- CleanUp()
///       |
///       +----> common cleanup
///       +----> task specific CleanUpInternal()
/// </code>
///
/// <para>All methods of an operator are called in the thread that has created the task, and that also calls
/// <see cref="Restore"/>, <see cref="Invoke"/> and <see cref="CleanUp"/>. Other threads send it mails
/// (<see cref="MailboxExecutorFactory"/>), which it executes between two records.</para>
///
/// <para>PORT NOTE: stands in for Java's <c>StreamTask&lt;?, ?&gt;</c>, and does everything that does not
/// depend on the types of the records. Tasks derive from <see cref="StreamTask{TOut,TOperator}"/>. Some
/// things are not supported yet: unaligned checkpoints, the changelog of state, and the state of several
/// tasks in one file.</para>
/// </summary>
[Internal]
public abstract class StreamTask
    : ITaskInvokable, ICheckpointableTask, ICoordinatedTask, IAsyncExceptionHandler, IContainingTaskDetails
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(StreamTask));

    /// <summary>After this time without work, the threads for the background part of checkpoints
    /// end.</summary>
    private static readonly TimeSpan AsyncOperationsIdleTime = TimeSpan.FromSeconds(60);

    private readonly IMailboxExecutor _mainMailboxExecutor;

    private readonly IRecordWriterDelegate<SerializationDelegate<StreamElement>> _recordWriter;

    private readonly SubtaskCheckpointCoordinatorImpl _subtaskCheckpointCoordinator;

    /// <summary>Closes everything that the task has opened, in the reverse order of the
    /// registration.</summary>
    private readonly AutoCloseableRegistry _resourceCloser = new();

    /// <summary>Threads for the background part of checkpoints.</summary>
    private readonly WorkerThreadPool _asyncOperationsThreadPool;

    private readonly long _bufferDebloatPeriod;

    /// <summary>Flag to mark the task "in operation".</summary>
    private volatile bool _isRunning;

    /// <summary>Flag to mark the task at restoring duration in <see cref="Restore"/>.</summary>
    private volatile bool _isRestoring;

    /// <summary>Flag to mark this task as canceled.</summary>
    private volatile bool _canceled;

    /// <summary>Flag to mark this task as failing, i.e. if an exception has occurred inside
    /// <see cref="Invoke"/>.</summary>
    private volatile bool _failing;

    /// <summary>Flag indicating the finish method of all the operators are called.</summary>
    private bool _finishedOperators;

    private bool _closedOperators;

    // ========================================================
    //  Final checkpoint / savepoint
    // ========================================================

    private readonly TaskCompletionSource _finalCheckpointCompleted = new();

    private long? _syncSavepoint;

    private long? _finalCheckpointMinId;

    private long _latestReportCheckpointId = -1;

    private volatile bool _endOfDataReceived;

    private readonly object _shouldInterruptOnCancelLock = new();

    /// <summary>Guarded by <see cref="_shouldInterruptOnCancelLock"/>.</summary>
    private bool _shouldInterruptOnCancel = true;

    private long _initializeStateEndTs;

    /// <summary>
    /// Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
    /// </summary>
    /// <param name="environment">The task environment for this task.</param>
    /// <param name="timerService">Optionally, a specific timer service to use. By default, the
    /// <see cref="SystemProcessingTimeService"/> will be used.</param>
    /// <param name="uncaughtExceptionHandler">Gets the exceptions that nobody has caught in the threads for
    /// the background part of checkpoints. By default, they end the process.</param>
    /// <param name="mailbox">Optionally, the mailbox of the task. By default, it belongs to the current
    /// thread.</param>
    private protected StreamTask(
        IEnvironment environment,
        ITimerService? timerService,
        Action<Exception>? uncaughtExceptionHandler,
        ITaskMailbox? mailbox)
    {
        ArgumentNullException.ThrowIfNull(environment);
        Environment = environment;
        Configuration = new StreamConfig(environment.TaskConfiguration);
        mailbox ??= new TaskMailboxImpl(Thread.CurrentThread);

        // The registration of all closeable resources. The order of registration is important.
        try
        {
            // Initialize mailbox metrics
            TaskIOMetricGroup ioMetrics = environment.MetricGroup.IOMetricGroup;
            var mailboxMetricsControl = new MailboxMetricsController(
                ioMetrics.MailboxLatency, ioMetrics.NumMailsProcessedCounter);
            ioMetrics.RegisterMailboxSizeSupplier(() => mailbox.Size);
            MailboxProcessor = new MailboxProcessor(ProcessInput, mailbox, mailboxMetricsControl);

            // Should be closed last.
            _resourceCloser.RegisterCloseable(MailboxProcessor);

            _recordWriter = CreateRecordWriterDelegate(Configuration, environment);
            // Release the output resources. this method should never fail.
            CloseLater(ReleaseOutputResources);
            // If the operators won't be closed explicitly, register it to a hard close.
            CloseLater(CloseAllOperators);
            CloseLater(CleanUpInternal);

            _mainMailboxExecutor = MailboxProcessor.GetMainMailboxExecutor();

            // With MaxConcurrentCheckpoints + 1 we more or less adhere to the MaxConcurrentCheckpoints
            // configuration, but allow for a small leeway with allowing for simultaneous N ongoing concurrent
            // checkpoints and for example clean up of one aborted one.
            //
            // PORT NOTE: Java wants the same, but its ThreadPoolExecutor only starts a second thread when its
            // queue is full, and the queue is unlimited. There, the background part of an aborted checkpoint
            // therefore holds up all later ones for as long as it is stuck.
            int maxConcurrentCheckpoints =
                JobConfiguration.Get(CheckpointingOptions.MaxConcurrentCheckpoints);
            _asyncOperationsThreadPool = new WorkerThreadPool(
                "AsyncOperations",
                maxConcurrentCheckpoints + 1,
                AsyncOperationsIdleTime,
                uncaughtExceptionHandler ?? FatalExitExceptionHandler.Handle);
            CloseLater(_asyncOperationsThreadPool.ShutdownNow);

            _resourceCloser.RegisterCloseable(Cancelables);

            StateBackend = CreateStateBackend();
            ICheckpointStorage checkpointStorage = CreateCheckpointStorage(StateBackend);
            ICheckpointStorageAccess checkpointStorageAccess =
                checkpointStorage.CreateCheckpointStorage(environment.JobID);

            TimerService = timerService ?? CreateTimerService($"Time Trigger for {Name}");
            SystemTimerService = CreateTimerService($"System Time Trigger for {Name}");

            _subtaskCheckpointCoordinator = new SubtaskCheckpointCoordinatorImpl(
                checkpointStorageAccess,
                Name,
                _asyncOperationsThreadPool.Execute,
                environment,
                this,
                PrepareInputSnapshot,
                maxConcurrentCheckpoints,
                IChannelStateWriter.NoOp,
                Configuration.Configuration.Get(CheckpointingOptions.EnableCheckpointsAfterTasksFinish),
                BarrierAlignmentUtil.CreateRegisterTimerCallback(_mainMailboxExecutor, SystemTimerService));
            _resourceCloser.RegisterCloseable(_subtaskCheckpointCoordinator);

            // Register to stop all timers and threads. Should be closed first.
            CloseLater(ShutdownTimerServices);

            InjectChannelStateWriterIntoChannels();

            ioMetrics.SetEnableBusyTime(true);
            _bufferDebloatPeriod = (long)environment.TaskManagerInfo.Configuration
                .Get(TaskManagerOptions.BufferDebloatPeriod).TotalMilliseconds;
            mailboxMetricsControl.SetupLatencyMeasurement(SystemTimerService, _mainMailboxExecutor);
        }
        catch (Exception e)
        {
            ExceptionDispatchInfo.Throw(IOUtils.RunAfterFailure(e, _resourceCloser.Dispose));
        }
    }

    private void CloseLater(Action close) => _resourceCloser.RegisterCloseable(new Closeable(close));

    private SystemProcessingTimeService CreateTimerService(string timerThreadName) =>
        new(HandleTimerException, timerThreadName);

    private void InjectChannelStateWriterIntoChannels()
    {
        IChannelStateWriter channelStateWriter = _subtaskCheckpointCoordinator.ChannelStateWriter;
        foreach (IndexedInputGate gate in Environment.AllInputGates)
        {
            gate.SetChannelStateWriter(channelStateWriter);
        }
        foreach (IResultPartitionWriter writer in Environment.AllWriters)
        {
            if (writer is IChannelStateHolder channelStateHolder)
            {
                channelStateHolder.SetChannelStateWriter(channelStateWriter);
            }
        }
    }

    private Task PrepareInputSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
        InputProcessor?.PrepareSnapshot(channelStateWriter, checkpointId) ?? Task.CompletedTask;

    // ------------------------------------------------------------------------
    //  Life cycle methods for specific implementations
    // ------------------------------------------------------------------------

    /// <summary>Creates the operators of the task.</summary>
    /// <param name="recordWriter">Writes the records for other tasks.</param>
    private protected abstract OperatorChain CreateOperatorChain(
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter);

    /// <summary>Prepares the inputs of the task, after the operators have been created.</summary>
    protected abstract void Init();

    /// <summary>Stops what the task does outside of its thread. It is called when the task is cancelled, by
    /// another thread, and when it has failed.</summary>
    protected virtual void CancelTask()
    {
    }

    /// <summary>Closes what the specific task has opened.</summary>
    protected virtual void CleanUpInternal() => InputProcessor?.Dispose();

    /// <summary>This method implements the default action of the task (e.g. processing one event from the
    /// input). Implementations should (in general) be non-blocking.</summary>
    /// <param name="controller">controller object for collaborative interaction between the action and the
    /// stream task.</param>
    protected virtual void ProcessInput(MailboxDefaultAction.IController controller)
    {
        IStreamInputProcessor inputProcessor = InputProcessor!;
        switch (inputProcessor.ProcessInput())
        {
            case DataInputStatus.MoreAvailable when _recordWriter.IsAvailable():
                return;
            case DataInputStatus.EndOfRecovery:
                throw new InvalidOperationException("We should not receive this event here.");
            case DataInputStatus.Stopped:
                EndData(StopMode.NoDrain);
                return;
            case DataInputStatus.EndOfData:
                EndData(StopMode.Drain);
                NotifyEndOfData();
                return;
            case DataInputStatus.EndOfInput:
                // Suspend the mailbox processor, it would be resumed in AfterInvoke and finished after all
                // records processed by the downstream tasks. We also suspend the default actions to avoid
                // repeat executing the empty default operation (namely process records).
                controller.SuspendDefaultAction();
                MailboxProcessor.Suspend();
                return;
        }

        TaskIOMetricGroup ioMetrics = Environment.MetricGroup.IOMetricGroup;
        GaugePeriodTimer timer;
        Task resumeFuture;
        if (!_recordWriter.IsAvailable())
        {
            timer = new GaugePeriodTimer(ioMetrics.SoftBackPressuredTimePerSecond);
            resumeFuture = _recordWriter.GetAvailableFuture();
        }
        else if (!inputProcessor.IsAvailable())
        {
            timer = new GaugePeriodTimer(ioMetrics.IdleTimeMsPerSecond);
            resumeFuture = inputProcessor.GetAvailableFuture();
        }
        else
        {
            // data availability has changed in the meantime; retry immediately
            return;
        }

        MailboxDefaultAction.ISuspension suspendedDefaultAction = controller.SuspendDefaultAction(timer);
        timer.MarkStart();
        FutureUtils.AssertNoException(FutureUtils.ThenRun(
            resumeFuture,
            () =>
            {
                timer.MarkEnd();
                suspendedDefaultAction.Resume();
            }));
    }

    /// <summary>Finishes the operators, because there are no more records.</summary>
    protected virtual void EndData(StopMode mode)
    {
        if (mode == StopMode.Drain)
        {
            AdvanceToEndOfEventTime();
        }
        // finish all operators in a chain effect way
        OperatorChain!.FinishOperators(mode);
        _finishedOperators = true;

        foreach (IResultPartitionWriter partitionWriter in Environment.AllWriters)
        {
            partitionWriter.NotifyEndOfData(mode);
        }

        _endOfDataReceived = true;
    }

    protected virtual void NotifyEndOfData() =>
        Environment.TaskManagerActions.NotifyEndOfData(Environment.ExecutionId);

    /// <summary>
    /// Emits the maximum watermark so that all registered timers are fired.
    ///
    /// <para>This is used by the source task when the job is stopped for good. In the case, we want all the
    /// timers registered throughout the pipeline to fire and the related state (e.g. windows) to be
    /// flushed.</para>
    ///
    /// <para>For tasks other than the source task, this method does nothing.</para>
    /// </summary>
    protected virtual void AdvanceToEndOfEventTime()
    {
    }

    // ------------------------------------------------------------------------
    //  Core work methods of the Stream Task
    // ------------------------------------------------------------------------

    /// <summary>Creates the object that gives the operators their state back.</summary>
    /// <param name="initializationMetrics">Receives the size of the restored state.</param>
    public virtual IStreamTaskStateInitializer CreateStreamTaskStateInitializer(
        SubTaskInitializationMetricsBuilder initializationMetrics) =>
        new StreamTaskStateInitializerImpl(
            Environment,
            StateBackend,
            initializationMetrics,
            TtlTimeProvider.Default,
            Configuration.GetTimerServiceProvider() ?? InternalTimeServiceManagerImpl.Provider,
            new CancellationContext(this));

    /// <summary>Returns the counter for the records that an operator gets.</summary>
    protected static ICounter SetupNumRecordsInCounter(IStreamOperator streamOperator)
    {
        try
        {
            return streamOperator.MetricGroup.IOMetricGroup.NumRecordsInCounter;
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "An exception occurred during the metrics setup.");
            return new SimpleCounter();
        }
    }

    public void Restore() => RestoreInternal();

    internal virtual void RestoreInternal()
    {
        if (_isRunning)
        {
            Log.LogDebug("Re-restore attempt rejected.");
            return;
        }
        // PORT NOTE: If a task is cancelled after it has been restored, Java restores it again here. The
        // operators that it has opened the first time are then never closed.
        EnsureNotCanceled();
        if (CheckpointingOptions.IsUnalignedCheckpointEnabled(JobConfiguration))
        {
            throw new NotSupportedException(
                "Unaligned checkpoints are not supported yet. Please disable the option "
                    + $"'{CheckpointingOptions.EnableUnaligned.Key}'.");
        }

        _isRestoring = true;
        _closedOperators = false;
        Environment.MetricGroup.IOMetricGroup.MarkTaskInitializationStarted();
        Log.LogDebug("Initializing {TaskName}.", Name);

        var initializationMetrics = new SubTaskInitializationMetricsBuilder(Now());
        try
        {
            OperatorChain = CreateOperatorChain(_recordWriter);

            if (Environment.TaskStateManager.RestoreCheckpointId is { } restoreId)
            {
                _latestReportCheckpointId = restoreId;
            }

            // task specific initialization
            Init();
            Configuration.ClearInitialConfigs();

            // save the work of reloading state, etc, if the task is already canceled
            EnsureNotCanceled();

            // -------- Invoke --------
            Log.LogDebug("Invoking {TaskName}", Name);

            // we need to make sure that any triggers scheduled in Open() cannot be executed before all
            // operators are opened
            Task allGatesRecoveredFuture = RestoreStateAndGates(initializationMetrics);

            // Run mailbox until all gates will be recovered.
            MailboxProcessor.RunMailboxLoop();
            initializationMetrics.AddDurationMetric(
                MetricNames.GateRestoreDuration, Now() - _initializeStateEndTs);

            EnsureNotCanceled();

            if (!allGatesRecoveredFuture.IsCompleted)
            {
                throw new InvalidOperationException("Mailbox loop interrupted before recovery was finished.");
            }

            _isRunning = true;
            _isRestoring = false;
            initializationMetrics.SetStatus(InitializationStatus.Completed);
        }
        finally
        {
            Environment.TaskStateManager.ReportInitializationMetrics(initializationMetrics.Build());
        }
    }

    /// <summary>
    /// Restores the state of the operators, opens them, and lets the inputs request their data.
    ///
    /// <para>PORT NOTE: Java also restores the records that a barrier had overtaken when the checkpoint was
    /// taken. The port has no such checkpoints yet. It only tells the inputs and outputs that there are no
    /// more of these records. It needs no other thread for this.</para>
    /// </summary>
    /// <returns>a future that is completed when all inputs are ready</returns>
    private Task RestoreStateAndGates(SubTaskInitializationMetricsBuilder initializationMetrics)
    {
        long mailboxStartTs = Now();
        initializationMetrics.AddDurationMetric(
            MetricNames.MailboxStartDuration,
            mailboxStartTs - initializationMetrics.InitializationStartTs);

        foreach (IResultPartitionWriter writer in Environment.AllWriters)
        {
            if (writer is ICheckpointedResultPartition checkpointedPartition)
            {
                checkpointedPartition.FinishReadRecoveredState(
                    notifyAndBlockOnCompletion: !Configuration.IsGraphContainingLoops);
            }
        }

        long readOutputDataTs = Now();
        initializationMetrics.AddDurationMetric(
            MetricNames.ReadOutputDataDuration, readOutputDataTs - mailboxStartTs);

        OperatorChain!.InitializeStateAndOpenOperators(
            CreateStreamTaskStateInitializer(initializationMetrics));

        _initializeStateEndTs = Now();
        initializationMetrics.AddDurationMetric(
            MetricNames.InitializeStateDuration, _initializeStateEndTs - readOutputDataTs);

        // We wait for all input channel state to recover before we go into RUNNING state, and thus start
        // checkpointing.
        var recoveredFutures = new List<Task>(Environment.AllInputGates.Count);
        foreach (IndexedInputGate inputGate in Environment.AllInputGates)
        {
            inputGate.FinishReadRecoveredState();
            Task stateConsumedFuture = inputGate.GetStateConsumedFuture();
            recoveredFutures.Add(stateConsumedFuture);
            FutureUtils.ThenRun(
                stateConsumedFuture,
                () => _mainMailboxExecutor.Execute(
                    inputGate.RequestPartitions, "Input gate request partitions"));
        }

        Task allRecoveredFuture = Task.WhenAll(recoveredFutures);
        FutureUtils.ThenRun(allRecoveredFuture, MailboxProcessor.Suspend);
        return allRecoveredFuture;
    }

    private static long Now() => SystemClock.Instance.AbsoluteTimeMillis();

    private void EnsureNotCanceled()
    {
        if (_canceled)
        {
            throw new CancelTaskException();
        }
    }

    public void Invoke()
    {
        // Allow invoking method 'Invoke' without having to call 'Restore' before it.
        if (!_isRunning)
        {
            Log.LogDebug("Restoring during invoke will be called.");
            RestoreInternal();
        }

        // final check to exit early before starting to run
        EnsureNotCanceled();

        ScheduleBufferDebloater();

        // let the task do its work
        Environment.MetricGroup.IOMetricGroup.MarkTaskStart();
        RunMailboxLoop();

        // if this left the run() method cleanly despite the fact that this was canceled, make sure the "clean
        // shutdown" is not attempted
        EnsureNotCanceled();

        AfterInvoke();
    }

    private void ScheduleBufferDebloater()
    {
        // If there are no input gates, there is no point of calculating the throughput and running the
        // debloater. Hybrid shuffle currently can't adjust buffer size.
        IReadOnlyList<IndexedInputGate> inputGates = Environment.AllInputGates;
        if (inputGates.Count == 0
            || inputGates.Any(gate => gate.ConsumedPartitionType.IsHybridResultPartition())
            || !Environment.TaskManagerInfo.Configuration.Get(TaskManagerOptions.BufferDebloatEnabled))
        {
            return;
        }
        SystemTimerService.RegisterTimer(
            SystemTimerService.GetCurrentProcessingTime() + _bufferDebloatPeriod,
            _ => _mainMailboxExecutor.Execute(
                () =>
                {
                    Debloat();
                    ScheduleBufferDebloater();
                },
                "Buffer size recalculation"));
    }

    [VisibleForTesting]
    internal void Debloat()
    {
        foreach (IndexedInputGate inputGate in Environment.AllInputGates)
        {
            inputGate.TriggerDebloating();
        }
    }

    [VisibleForTesting]
    public bool RunSingleMailboxLoop() => MailboxProcessor.RunSingleMailboxLoop();

    [VisibleForTesting]
    public bool RunMailboxStep() => MailboxProcessor.RunMailboxStep();

    [VisibleForTesting]
    public bool IsMailboxLoopRunning => MailboxProcessor.IsMailboxLoopRunning;

    /// <summary>Processes records and mails until the task has read all its inputs, or is
    /// cancelled.</summary>
    public void RunMailboxLoop() => MailboxProcessor.RunMailboxLoop();

    /// <summary>Ends the task in an orderly way, after it has read all its inputs.</summary>
    protected internal virtual void AfterInvoke()
    {
        Log.LogDebug("Finished task {TaskName}", Name);

        // If checkpoints are enabled, waits for all the records get processed by the downstream tasks. During
        // this process, this task could coordinate with its downstream tasks to continue perform checkpoints.
        var terminationConditions = new List<Task>();
        if (_endOfDataReceived && AreCheckpointsWithFinishedTasksEnabled)
        {
            Log.LogDebug("Waiting for all the records processed by the downstream tasks.");
            terminationConditions.AddRange(
                Environment.AllWriters.Select(partitionWriter => partitionWriter.AllDataProcessedFuture));
            terminationConditions.Add(_finalCheckpointCompleted.Task);
        }
        if (_syncSavepoint is not null)
        {
            terminationConditions.Add(_finalCheckpointCompleted.Task);
        }
        FutureUtils.ThenRun(Task.WhenAll(terminationConditions), MailboxProcessor.AllActionsCompleted);

        // Resumes the mailbox processor. The mailbox processor would be completed after all records are
        // processed by the downstream tasks.
        MailboxProcessor.RunMailboxLoop();

        // make sure no further checkpoint and notification actions happen: make sure no new timers can come
        TimerService.Quiesce().GetAwaiter().GetResult();
        SystemTimerService.Quiesce().GetAwaiter().GetResult();
        // let mailbox execution reject all new letters from this point
        MailboxProcessor.PrepareClose();

        // processes the remaining mails; no new mails can be enqueued
        MailboxProcessor.Drain();

        // only set the task to not running after all operators have been finished, and all the mails are
        // drained, so that the queued checkpoint requirements could be triggered normally.
        _isRunning = false;

        Log.LogDebug("Finished operators for task {TaskName}", Name);

        // make sure all buffered data is flushed
        OperatorChain!.FlushOutputs();

        if (AreCheckpointsWithFinishedTasksEnabled)
        {
            // No new checkpoints could be triggered since mailbox has been drained.
            _subtaskCheckpointCoordinator.WaitForPendingCheckpoints();
            Log.LogDebug("All pending checkpoints are finished");
        }

        DisableInterruptOnCancel();

        // make an attempt to dispose the operators such that failures in the dispose call still let the
        // computation fail
        CloseAllOperators();
    }

    private bool AreCheckpointsWithFinishedTasksEnabled =>
        Configuration.Configuration.Get(CheckpointingOptions.EnableCheckpointsAfterTasksFinish)
            && CheckpointingOptions.IsCheckpointingEnabled(JobConfiguration);

    /// <summary>
    /// Closes everything that the task has opened. This also happens if a part of it fails.
    ///
    /// <para>PORT NOTE: Java ignores an exception of <see cref="CancelTask"/>, unless the rest of the
    /// clean-up fails, too.</para>
    /// </summary>
    /// <param name="throwable">Why the task has failed, or null if it has not.</param>
    public void CleanUp(Exception? throwable)
    {
        Log.LogDebug(
            throwable,
            "Cleanup StreamTask (operators closed: {ClosedOperators}, cancelled: {Canceled})",
            _closedOperators,
            _canceled);

        _failing = !_canceled && throwable is not null;

        IOUtils.RunAll(
        [
            () =>
            {
                if (throwable is not null)
                {
                    CancelTask();
                }
            },
            () =>
            {
                DisableInterruptOnCancel();
                _isRunning = false;
                // clear any previously issued interrupt for a more graceful shutdown
                Interruption.Clear();
                _resourceCloser.Dispose();
            },
        ]);
    }

    /// <summary>
    /// Ends the task as soon as possible. It is called by another thread.
    ///
    /// <para>PORT NOTE: Java closes the <see cref="Cancelables"/> only if everything else has worked, and
    /// hides an exception of this.</para>
    /// </summary>
    public void Cancel()
    {
        // in this order, so that Invoke() can tell a cancelled task from one that isn't restored yet
        _canceled = true;
        _isRunning = false;

        // the "cancel task" call must come first, but the cancelables must be closed no matter what
        IOUtils.RunAll(
        [
            CancelTask,
            MailboxProcessor.AllActionsCompleted,
            _subtaskCheckpointCoordinator.Cancel,
            Cancelables.Dispose,
        ]);
    }

    /// <summary>Creates the executors whose actions run in the thread of the task.</summary>
    public virtual IMailboxExecutorFactory MailboxExecutorFactory =>
        new ProcessorMailboxExecutorFactory(MailboxProcessor);

    public bool HasMail() => MailboxProcessor.HasMail();

    /// <summary>Tells whether more records can be processed before the mailbox is checked again.</summary>
    public virtual Func<bool> CanEmitBatchOfRecords =>
        () => !MailboxProcessor.HasMail() && _recordWriter.IsAvailable();

    public bool IsRunning => _isRunning;

    public bool IsCanceled => _canceled;

    public bool IsFailing => _failing;

    private void ReleaseOutputResources()
    {
        if (OperatorChain is not null)
        {
            OperatorChain.Dispose();
        }
        else
        {
            // failed to allocate the operator chain, clean up record writers
            _recordWriter.Dispose();
        }
    }

    /// <summary>Closes all the operators if not closed before.</summary>
    private void CloseAllOperators()
    {
        if (OperatorChain is not null && !_closedOperators)
        {
            _closedOperators = true;
            OperatorChain.CloseAllOperators();
        }
    }

    // ------------------------------------------------------------------------
    //  Access to properties and utilities
    // ------------------------------------------------------------------------

    /// <summary>The environment of the task.</summary>
    public IEnvironment Environment { get; }

    /// <summary>The configuration of this streaming task.</summary>
    public StreamConfig Configuration { get; }

    public ExecutionConfig ExecutionConfig => Environment.ExecutionConfig;

    public Configuration JobConfiguration => Environment.JobConfiguration;

    public int IndexInSubtaskGroup => Environment.TaskInfo.IndexOfThisSubtask;

    /// <summary>The name of the task, in the form "taskname (2/5)".</summary>
    public string Name => Environment.TaskInfo.TaskNameWithSubtasks;

    /// <summary>The name of the task, appended with the execution id.</summary>
    private protected string TaskNameWithSubtaskAndId => $"{Name} ({Environment.ExecutionId})";

    /// <summary>The input processor. Initialized in <see cref="Init"/> method.</summary>
    protected internal IStreamInputProcessor? InputProcessor { get; set; }

    /// <summary>The chain of operators executed by this task. It is null until
    /// <see cref="Restore"/>.</summary>
    protected internal OperatorChain? OperatorChain { get; private set; }

    /// <summary>Our state backend. We use this to create a keyed state backend.</summary>
    protected IStateBackend StateBackend { get; }

    /// <summary>The internal <see cref="ITimerService"/> used to define the current processing time and
    /// register timers for tasks to be executed in the future.</summary>
    protected internal ITimerService TimerService { get; }

    /// <summary>In contrast to <see cref="TimerService"/> we should not register any user timers here. It
    /// should be used only for system level timers.</summary>
    protected internal ITimerService SystemTimerService { get; }

    /// <summary>Runs the mails and <see cref="ProcessInput"/>.</summary>
    protected internal MailboxProcessor MailboxProcessor { get; }

    /// <summary>All actions outside of the task mailbox (i.e. performed by another thread) must be executed
    /// through this executor to ensure that we don't have concurrent method calls that void consistent
    /// checkpoints. The execution will always be performed in the task thread.</summary>
    protected IMailboxExecutor MainMailboxExecutor => _mainMailboxExecutor;

    /// <summary>Everything that has to be closed when the task is cancelled.</summary>
    public CloseableRegistry Cancelables { get; } = new();

    public ICheckpointStorageWorkerView CheckpointStorage => _subtaskCheckpointCoordinator.CheckpointStorage;

    private protected ISubtaskCheckpointCoordinator CheckpointCoordinator => _subtaskCheckpointCoordinator;

    /// <summary>The threads of the asynchronous parts of checkpoints.</summary>
    [VisibleForTesting]
    internal WorkerThreadPool AsyncOperationsThreadPool => _asyncOperationsThreadPool;

    // ------------------------------------------------------------------------
    //  Checkpoint and Restore
    // ------------------------------------------------------------------------

    /// <summary>How long after its start the last checkpoint that was not triggered by a barrier has reached
    /// this task.</summary>
    protected long AsyncCheckpointStartDelayNanos { get; private set; }

    /// <summary>The checkpoint after which the task has to stop, or null if there is none.</summary>
    [VisibleForTesting]
    internal long? SynchronousSavepointId => _syncSavepoint;

    protected virtual void SetSynchronousSavepoint(long checkpointId)
    {
        if (_syncSavepoint is { } syncSavepoint && syncSavepoint != checkpointId)
        {
            throw new InvalidOperationException(
                "at most one stop-with-savepoint checkpoint at a time is allowed");
        }
        _syncSavepoint = checkpointId;
    }

    private bool IsCurrentSyncSavepoint(long checkpointId) => _syncSavepoint == checkpointId;

    public virtual Task<bool> TriggerCheckpointAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
    {
        CheckForcedFullSnapshotSupport(checkpointOptions);

        // Code that waits for the result must not go on in the thread of the task.
        var result = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _mainMailboxExecutor.Execute(
            checkpointOptions.IsUnalignedCheckpoint
                ? IMailboxExecutor.IMailOptions.Urgent()
                : IMailboxExecutor.IMailOptions.Options(),
            () =>
            {
                try
                {
                    bool noUnfinishedInputGates = Environment.AllInputGates.All(gate => gate.IsFinished);
                    FutureUtils.Complete(
                        result,
                        noUnfinishedInputGates
                            ? TriggerCheckpointAsyncInMailbox(checkpointMetaData, checkpointOptions)
                            : TriggerUnfinishedChannelsCheckpoint(checkpointMetaData, checkpointOptions));
                }
                catch (Exception e)
                {
                    // Report the failure both via the future result but also to the mailbox
                    FutureUtils.CompleteExceptionally(result, e);
                    throw;
                }
            },
            "checkpoint {0} with {1}",
            checkpointMetaData,
            checkpointOptions);
        return result.Task;
    }

    private bool TriggerCheckpointAsyncInMailbox(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
    {
        long checkpointId = checkpointMetaData.CheckpointId;
        try
        {
            AsyncCheckpointStartDelayNanos = 1_000_000 * Math.Max(0, Now() - checkpointMetaData.Timestamp);

            // No alignment if we inject a checkpoint
            CheckpointMetricsBuilder checkpointMetrics = new CheckpointMetricsBuilder()
                .SetAlignmentDurationNanos(0L)
                .SetBytesProcessedDuringAlignment(0L)
                .SetCheckpointStartDelayNanos(AsyncCheckpointStartDelayNanos);

            _subtaskCheckpointCoordinator.InitInputsCheckpoint(checkpointId, checkpointOptions);

            bool success = PerformCheckpoint(checkpointMetaData, checkpointOptions, checkpointMetrics);
            if (!success)
            {
                DeclineCheckpoint(checkpointId);
            }
            return success;
        }
        catch (Exception e)
        {
            // propagate exceptions only if the task is still in "running" state
            if (_isRunning)
            {
                throw new FlinkException(
                    $"Could not perform checkpoint {checkpointId} for operator {Name}.", e);
            }
            Log.LogDebug(
                e,
                "Could not perform checkpoint {CheckpointId} for operator {TaskName} while the invokable was "
                    + "not in state running.",
                checkpointId,
                Name);
            return false;
        }
    }

    private bool TriggerUnfinishedChannelsCheckpoint(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
    {
        CheckpointBarrierHandler checkpointBarrierHandler = CheckpointBarrierHandler
            ?? throw new InvalidOperationException(
                "CheckpointBarrier should exist for tasks with network inputs.");

        var barrier = new CheckpointBarrier(
            checkpointMetaData.CheckpointId, checkpointMetaData.Timestamp, checkpointOptions);
        foreach (IndexedInputGate inputGate in Environment.AllInputGates.Where(gate => !gate.IsFinished))
        {
            foreach (InputChannelInfo channelInfo in inputGate.GetUnfinishedChannels())
            {
                checkpointBarrierHandler.ProcessBarrier(barrier, channelInfo, isRpcTriggered: true);
            }
        }
        return true;
    }

    /// <summary>The optional <see cref="Io.Checkpointing.CheckpointBarrierHandler"/> associated with this
    /// stream task. It should exist if the task has data inputs and requires to align the barriers.</summary>
    protected virtual CheckpointBarrierHandler? CheckpointBarrierHandler => null;

    public virtual void TriggerCheckpointOnBarrier(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics)
    {
        try
        {
            PerformCheckpoint(checkpointMetaData, checkpointOptions, checkpointMetrics);
        }
        catch (CancelTaskException)
        {
            Log.LogInformation(
                "Operator {TaskName} was cancelled while performing checkpoint {CheckpointId}.",
                Name,
                checkpointMetaData.CheckpointId);
            throw;
        }
        catch (Exception e)
        {
            throw new IOException(
                $"Could not perform checkpoint {checkpointMetaData.CheckpointId} for operator {Name}.", e);
        }
    }

    public virtual void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause)
    {
        if (IsCurrentSyncSavepoint(checkpointId))
        {
            throw new FlinkRuntimeException("Stop-with-savepoint failed.");
        }
        _subtaskCheckpointCoordinator.AbortCheckpointOnBarrier(checkpointId, cause, OperatorChain!);
    }

    private bool PerformCheckpoint(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics)
    {
        long checkpointId = checkpointMetaData.CheckpointId;
        Log.LogDebug(
            "Starting checkpoint {CheckpointId} {CheckpointType} on task {TaskName}",
            checkpointId,
            checkpointOptions.CheckpointType,
            Name);

        if (!_isRunning)
        {
            // we cannot perform our checkpoint - let the downstream operators know that they should not wait
            // for any input from this operator

            // we cannot broadcast the cancellation markers on the 'operator chain', because it may not yet be
            // created
            _recordWriter.BroadcastEvent(new CancelCheckpointMarker(checkpointId));
            return false;
        }

        if (checkpointOptions.CheckpointType is SavepointType { IsSynchronous: true })
        {
            SetSynchronousSavepoint(checkpointId);
        }

        if (AreCheckpointsWithFinishedTasksEnabled && _endOfDataReceived)
        {
            _finalCheckpointMinId ??= checkpointId;
        }

        _subtaskCheckpointCoordinator.CheckpointState(
            checkpointMetaData,
            checkpointOptions,
            checkpointMetrics,
            OperatorChain!,
            _finishedOperators,
            () => _isRunning);
        return true;
    }

    private void CheckForcedFullSnapshotSupport(CheckpointOptions checkpointOptions)
    {
        if (checkpointOptions.CheckpointType.Equals(CheckpointType.FullCheckpoint)
            && !StateBackend.SupportsNoClaimRestoreMode)
        {
            throw new InvalidOperationException(
                $"Configured state backend ({StateBackend}) does not support enforcing a full snapshot. If "
                    + $"you are restoring in {RecoveryClaimMode.NoClaim} mode, please consider choosing "
                    + $"{RecoveryClaimMode.Claim} mode.");
        }
        if (checkpointOptions.CheckpointType is SavepointType savepointType
            && !StateBackend.SupportsSavepointFormat(savepointType.FormatType))
        {
            throw new InvalidOperationException(
                $"Configured state backend ({StateBackend}) does not support {savepointType.FormatType} "
                    + "savepoints");
        }
    }

    protected virtual void DeclineCheckpoint(long checkpointId) =>
        Environment.DeclineCheckpoint(
            checkpointId,
            new CheckpointException(
                $"Task Name{Name}", CheckpointFailureReason.CheckpointDeclinedTaskNotReady));

    public virtual Task NotifyCheckpointCompleteAsync(long checkpointId) =>
        NotifyCheckpointOperation(
            () => NotifyCheckpointComplete(checkpointId), "checkpoint {0} complete", checkpointId);

    public virtual Task NotifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId) =>
        NotifyCheckpointOperation(
            () =>
            {
                if (latestCompletedCheckpointId > 0)
                {
                    NotifyCheckpointComplete(latestCompletedCheckpointId);
                }

                if (IsCurrentSyncSavepoint(checkpointId))
                {
                    throw new FlinkRuntimeException("Stop-with-savepoint failed.");
                }
                _subtaskCheckpointCoordinator.NotifyCheckpointAborted(
                    checkpointId, OperatorChain!, () => _isRunning);
            },
            "checkpoint {0} aborted",
            checkpointId);

    public virtual Task NotifyCheckpointSubsumedAsync(long checkpointId) =>
        NotifyCheckpointOperation(
            () => _subtaskCheckpointCoordinator.NotifyCheckpointSubsumed(
                checkpointId, OperatorChain!, () => _isRunning),
            "checkpoint {0} subsumed",
            checkpointId);

    private Task NotifyCheckpointOperation(Action action, string description, long checkpointId)
    {
        // Code that waits for the result must not go on in the thread of the task.
        var result = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        MailboxProcessor.GetMailboxExecutor(ITaskMailbox.MaxPriority).Execute(
            () =>
            {
                try
                {
                    action();
                }
                catch (Exception e)
                {
                    FutureUtils.CompleteExceptionally(result, e);
                    throw;
                }
                FutureUtils.Complete(result);
            },
            description,
            checkpointId);
        return result.Task;
    }

    private void NotifyCheckpointComplete(long checkpointId)
    {
        Log.LogDebug("Notify checkpoint {CheckpointId} complete on task {TaskName}", checkpointId, Name);

        if (checkpointId <= _latestReportCheckpointId)
        {
            return;
        }
        _latestReportCheckpointId = checkpointId;

        _subtaskCheckpointCoordinator.NotifyCheckpointComplete(
            checkpointId, OperatorChain!, () => _isRunning);
        if (_isRunning
            && (IsCurrentSyncSavepoint(checkpointId)
                || (_syncSavepoint is null && checkpointId >= _finalCheckpointMinId)))
        {
            FutureUtils.Complete(_finalCheckpointCompleted);
        }
    }

    private void ShutdownTimerServices()
    {
        var timeoutMs = (long)Environment.TaskManagerInfo.Configuration
            .Get(TaskManagerOptions.TaskCancellationTimeoutTimers).TotalMilliseconds;
        ShutdownTimerService(timeoutMs, TimerService);
        ShutdownTimerService(timeoutMs, SystemTimerService);
    }

    private static void ShutdownTimerService(long timeoutMs, ITimerService timerService)
    {
        if (!timerService.IsTerminated && !timerService.ShutdownServiceUninterruptible(timeoutMs))
        {
            Log.LogWarning(
                "Timer service shutdown exceeded time limit of {Timeout} ms while waiting for pending "
                    + "timers. Will continue with shutdown procedure.",
                timeoutMs);
        }
    }

    // ------------------------------------------------------------------------
    //  Operator Events
    // ------------------------------------------------------------------------

    public virtual void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event)
    {
        try
        {
            _mainMailboxExecutor.Execute(
                () => OperatorChain!.DispatchOperatorEvent(@operator, @event), "dispatch operator event");
        }
        catch (ITaskMailbox.MailboxClosedException)
        {
            // this happens during shutdown, we can swallow this
        }
    }

    // ------------------------------------------------------------------------
    //  State backend
    // ------------------------------------------------------------------------

    private IStateBackend CreateStateBackend() =>
        StateBackendLoader.FromApplicationOrConfigOrDefault(
            Configuration.GetStateBackend(),
            JobConfiguration,
            Environment.TaskManagerInfo.Configuration,
            Log);

    private ICheckpointStorage CreateCheckpointStorage(IStateBackend backend) =>
        CheckpointStorageLoader.Load(
            Configuration.GetCheckpointStorage(),
            backend,
            JobConfiguration,
            Environment.TaskManagerInfo.Configuration,
            Log);

    // ------------------------------------------------------------------------
    //  Timers and asynchronous exceptions
    // ------------------------------------------------------------------------

    /// <summary>Creates the services whose timers fire in the thread of the task.</summary>
    public virtual IProcessingTimeServiceFactory ProcessingTimeServiceFactory =>
        new MailboxProcessingTimeServiceFactory(this);

    /// <summary>
    /// Handles an exception thrown by another thread (e.g. a trigger task), other than the one executing the
    /// main task by failing the task entirely.
    ///
    /// <para>In more detail, it marks task execution failed for an external reason (a reason other than the
    /// task code itself throwing an exception). If the task is already in a terminal state (such as FINISHED,
    /// CANCELED, FAILED), or if the task is already canceling this does nothing. Otherwise it sets the state
    /// to FAILED, and, if the invokable code is running, starts an asynchronous thread that aborts that
    /// code.</para>
    ///
    /// <para>This method never blocks.</para>
    /// </summary>
    public virtual void HandleAsyncException(string message, Exception exception)
    {
        if (_isRestoring || _isRunning)
        {
            // only fail if the task is still in restoring or running
            Environment.FailExternally(new AsynchronousException(message, exception));
        }
    }

    private void HandleTimerException(Exception exception) =>
        HandleAsyncException("Caught exception while processing timer.", new TimerException(exception));

    [VisibleForTesting]
    internal IProcessingTimeCallback DeferCallbackToMailbox(
        IMailboxExecutor mailboxExecutor, IProcessingTimeCallback callback) =>
        new MailboxCallback(this, mailboxExecutor, callback);

    private void InvokeProcessingTimeCallback(IProcessingTimeCallback callback, long timestamp)
    {
        try
        {
            callback.OnProcessingTime(timestamp);
        }
        catch (Exception e)
        {
            HandleTimerException(e);
        }
    }

    // ------------------------------------------------------------------------
    //  Outputs
    // ------------------------------------------------------------------------

    /// <summary>Creates the writers for the records that the task sends to others.</summary>
    [VisibleForTesting]
    public static IRecordWriterDelegate<SerializationDelegate<StreamElement>> CreateRecordWriterDelegate(
        StreamConfig configuration, IEnvironment environment)
    {
        List<RecordWriter<SerializationDelegate<StreamElement>>> recordWriters =
            CreateRecordWriters(configuration, environment);
        return recordWriters.Count switch
        {
            0 => new NonRecordWriter<SerializationDelegate<StreamElement>>(),
            1 => new SingleRecordWriter<SerializationDelegate<StreamElement>>(recordWriters[0]),
            _ => new MultipleRecordWriters<SerializationDelegate<StreamElement>>(recordWriters),
        };
    }

    /// <remarks>PORT NOTE: if one of the writers can't be created, Java doesn't close the previous ones.
    /// Their threads then go on flushing until the process ends.</remarks>
    private static List<RecordWriter<SerializationDelegate<StreamElement>>> CreateRecordWriters(
        StreamConfig configuration, IEnvironment environment)
    {
        var recordWriters = new List<RecordWriter<SerializationDelegate<StreamElement>>>();
        try
        {
            foreach (NonChainedOutput streamOutput in configuration.GetVertexNonChainedOutputs())
            {
                recordWriters.Add(CreateRecordWriter(streamOutput, recordWriters.Count, environment));
            }
        }
        catch (Exception e)
        {
            ExceptionDispatchInfo.Throw(IOUtils.RunAfterFailure(
                e, [.. recordWriters.Select(writer => (Action)writer.Dispose)]));
        }
        return recordWriters;
    }

    private static RecordWriter<SerializationDelegate<StreamElement>> CreateRecordWriter(
        NonChainedOutput streamOutput, int outputIndex, IEnvironment environment)
    {
        string taskName = environment.TaskInfo.TaskNameWithSubtasks;
        IResultPartitionWriter bufferWriter = environment.AllWriters[outputIndex];

        StreamPartitioner outputPartitioner;
        if (streamOutput.Partitioner is ForwardPartitioner
            && bufferWriter.NumberOfSubpartitions != environment.TaskInfo.NumberOfParallelSubtasks)
        {
            Log.LogDebug("Replacing forward partitioner with rebalance for {TaskName}", taskName);
            outputPartitioner = new RebalancePartitioner();
        }
        else
        {
            // Clones the partitioner to avoid multiple stream edges sharing the same stream partitioner
            outputPartitioner = InstantiationUtil.Clone(streamOutput.Partitioner);
        }
        Log.LogDebug(
            "Using partitioner {Partitioner} for output {OutputIndex} of task {TaskName}",
            outputPartitioner,
            outputIndex,
            taskName);

        // we initialize the partitioner here with the number of key groups (aka max. parallelism)
        if (outputPartitioner is IConfigurableStreamPartitioner configurablePartitioner
            && bufferWriter.NumTargetKeyGroups > 0)
        {
            configurablePartitioner.Configure(bufferWriter.NumTargetKeyGroups);
        }

        Configuration conf = environment.JobConfiguration;
        bool enabledAdaptivePartitioner =
            outputPartitioner is RebalancePartitioner or RescalePartitioner
                && conf.Get(NettyShuffleEnvironmentOptions.AdaptivePartitionerEnabled)
                && bufferWriter.NumberOfSubpartitions > 1;

        RecordWriter<SerializationDelegate<StreamElement>> output =
            new RecordWriterBuilder<SerializationDelegate<StreamElement>>()
                .SetChannelSelector(outputPartitioner)
                .SetTimeout(streamOutput.BufferTimeout)
                .SetTaskName(taskName)
                .SetEnabledAdaptivePartitioner(enabledAdaptivePartitioner)
                .SetMaxTraverseSize(GetAndCheckMaxTraverseSize(conf))
                .Build(bufferWriter);
        output.SetMetricGroup(environment.MetricGroup.IOMetricGroup);
        return output;
    }

    [VisibleForTesting]
    internal static int GetAndCheckMaxTraverseSize(Configuration jobConf)
    {
        ConfigOption<int> option = NettyShuffleEnvironmentOptions.AdaptivePartitionerMaxTraverseSize;
        int maxTraverseSize = jobConf.Get(option);
        if (maxTraverseSize <= 1)
        {
            throw new IllegalConfigurationException(
                $"Invalid configuration value for {option.Key} : {maxTraverseSize} - The value of "
                    + $"'{option.Key}' must be greater than 1 when "
                    + $"'{NettyShuffleEnvironmentOptions.AdaptivePartitionerEnabled.Key}' is enabled.");
        }
        return maxTraverseSize;
    }

    // ------------------------------------------------------------------------
    //  Interruption
    // ------------------------------------------------------------------------

    public virtual bool IsUsingNonBlockingInput => true;

    /// <summary>While we are outside the user code, we do not want to be interrupted further upon
    /// cancellation. The shutdown logic below needs to make sure it does not issue calls that block and stall
    /// shutdown. Additionally, the cancellation watch dog will issue a hard-cancel (kill the TaskManager
    /// process) as a backup in case some shutdown procedure blocks outside our control.</summary>
    private void DisableInterruptOnCancel()
    {
        using (Synchronized.On(_shouldInterruptOnCancelLock))
        {
            _shouldInterruptOnCancel = false;
        }
    }

    public void MaybeInterruptOnCancel(Thread toInterrupt, string? taskName, long? timeout)
    {
        using (Synchronized.On(_shouldInterruptOnCancelLock))
        {
            if (!_shouldInterruptOnCancel)
            {
                return;
            }
            if (taskName is not null && timeout is not null)
            {
                RuntimeTask.LogStuckTask(taskName, timeout.Value, "interrupting");
            }
            Interruption.Interrupt(toInterrupt);
        }
    }

    public override string ToString() => Name;

    // ------------------------------------------------------------------------

    private sealed class Closeable(Action close) : IDisposable
    {
        public void Dispose() => close();
    }

    private sealed class CancellationContext(StreamTask task) : IStreamTaskCancellationContext
    {
        public bool IsCancelled => task._canceled;
    }

    private sealed class ProcessorMailboxExecutorFactory(MailboxProcessor mailboxProcessor)
        : IMailboxExecutorFactory
    {
        public IMailboxExecutor CreateExecutor(int priority) => mailboxProcessor.GetMailboxExecutor(priority);
    }

    private sealed class MailboxProcessingTimeServiceFactory(StreamTask task) : IProcessingTimeServiceFactory
    {
        public IProcessingTimeService CreateProcessingTimeService(IMailboxExecutor mailboxExecutor) =>
            new ProcessingTimeServiceImpl(
                task.TimerService, callback => task.DeferCallbackToMailbox(mailboxExecutor, callback));
    }

    /// <summary>Lets a timer fire in the thread of the task.</summary>
    private sealed class MailboxCallback(
        StreamTask task, IMailboxExecutor mailboxExecutor, IProcessingTimeCallback callback)
        : IProcessingTimeCallback
    {
        public void OnProcessingTime(long time) =>
            mailboxExecutor.Execute(
                () => task.InvokeProcessingTimeCallback(callback, time),
                "Timer callback for {0} @ {1}",
                callback,
                time);
    }
}

/// <summary>
/// Base class for all streaming tasks whose main operator has a specific type. See <see cref="StreamTask"/>.
/// </summary>
/// <typeparam name="TOut">The type of the records of the main operator.</typeparam>
/// <typeparam name="TOperator">The type of the main operator, which consumes the input streams of this task.
/// </typeparam>
[Internal]
public abstract class StreamTask<TOut, TOperator> : StreamTask
    where TOperator : class, IStreamOperator<TOut>
{
    /// <summary>
    /// Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
    /// </summary>
    /// <param name="environment">The task environment for this task.</param>
    /// <param name="timerService">Optionally, a specific timer service to use. By default, the
    /// <see cref="SystemProcessingTimeService"/> will be used.</param>
    /// <param name="uncaughtExceptionHandler">Gets the exceptions that nobody has caught in the threads for
    /// the background part of checkpoints. By default, they end the process.</param>
    /// <param name="mailbox">Optionally, the mailbox of the task. By default, it belongs to the current
    /// thread.</param>
    protected StreamTask(
        IEnvironment environment,
        ITimerService? timerService = null,
        Action<Exception>? uncaughtExceptionHandler = null,
        ITaskMailbox? mailbox = null)
        : base(environment, timerService, uncaughtExceptionHandler, mailbox)
    {
    }

    /// <summary>The chain of operators executed by this task. It is null until the task is
    /// restored.</summary>
    protected internal new OperatorChain<TOut, TOperator>? OperatorChain =>
        (OperatorChain<TOut, TOperator>?)base.OperatorChain;

    /// <summary>The main operator that consumes the input streams of this task. It is null until the task is
    /// restored.</summary>
    protected internal TOperator? MainOperator => OperatorChain?.MainOperator;

    private protected override OperatorChain CreateOperatorChain(
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter) =>
        Environment.TaskStateManager.IsTaskDeployedAsFinished
            ? new FinishedOperatorChain<TOut, TOperator>(this, recordWriter)
            : new RegularOperatorChain<TOut, TOperator>(this, recordWriter);
}
