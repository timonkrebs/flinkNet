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

using System.Reflection;
using System.Runtime.ExceptionServices;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Cache;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Accumulators;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;
using Path = FlinkNet.Core.Fs.Path;

/// <summary>
/// The Task represents one execution of a parallel subtask on a TaskManager. A Task wraps a Flink operator
/// (which may be a user function) and runs it, providing all services necessary for example to consume input
/// data, produce its results (intermediate result partitions) and communicate with the JobManager.
///
/// <para>The Flink operators (implemented as subclasses of <see cref="ITaskInvokable"/>) have only data
/// readers, writers, and certain event callbacks. The task connects those to the network stack and actor
/// messages, and tracks the state of the execution and handles exceptions.</para>
///
/// <para>Tasks have no knowledge about how they relate to other tasks, or whether they are the first attempt
/// to execute the task, or a repeated attempt. All of that is only known to the JobManager. All the task
/// knows are its own runnable code, the task's configuration, and the IDs of the intermediate results to
/// consume and produce (if any).</para>
///
/// <para>Each Task is run by one dedicated thread.</para>
///
/// <para>PORT NOTE: this is Java's <c>Task</c>. It has another name, because .NET's <see cref="Task"/> is a
/// future. It gives the invokable only what exists in the port. For example, there are no files of the
/// distributed cache yet.</para>
/// </summary>
public class RuntimeTask
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RuntimeTask));

    // ------------------------------------------------------------------------
    //  Constant fields that are part of the initial Task construction
    // ------------------------------------------------------------------------

    private readonly JobInformation _jobInformation;

    private readonly JobInfoImpl _jobInfo;

    /// <summary>The name of the class that holds the invokable code.</summary>
    private readonly string _nameOfInvokableClass;

    private readonly IReadOnlyList<IResultPartitionWriter> _partitionWriters;

    private readonly IReadOnlyList<IndexedInputGate> _inputGates;

    /// <summary>Gives the events of consumers to the partitions of this task.</summary>
    private readonly TaskEventDispatcher _taskEventDispatcher;

    private readonly IExternalResourceInfoProvider _externalResourceInfoProvider;

    /// <summary>The manager for state of operators running in this task/slot.</summary>
    private readonly ITaskStateManager _taskStateManager;

    /// <summary>Connection to the task manager.</summary>
    private readonly ITaskManagerActions _taskManagerActions;

    /// <summary>Checkpoint notifier used to communicate with the CheckpointCoordinator.</summary>
    private readonly ICheckpointResponder _checkpointResponder;

    /// <summary>The gateway for operators to send messages to the operator coordinators on the Job
    /// Manager.</summary>
    private readonly ITaskOperatorEventGateway _operatorCoordinatorEventGateway;

    /// <summary>The task manager configuration.</summary>
    private readonly ITaskManagerRuntimeInfo _taskManagerConfig;

    /// <summary>The future that will be completed with the final state when the thread of the task
    /// ends.</summary>
    private readonly TaskCompletionSource<ExecutionState> _terminationFuture =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Is cancelled as soon as the task ends too early. It is never disposed, because a function
    /// could still use its token.</summary>
    private readonly CancellationTokenSource _cancellation = new();

    // ------------------------------------------------------------------------
    //  Fields that control the task execution
    // ------------------------------------------------------------------------

    /// <summary>Whether the invokable has already been cancelled, so that this only happens once.</summary>
    private int _invokableHasBeenCanceled;

    /// <summary>The invokable of this task, if initialized. All accesses must copy the reference and check
    /// for null, as this field is cleared as part of the disposal logic.</summary>
    private volatile ITaskInvokable? _invokable;

    private volatile Status _status = new(ExecutionState.Created, FailureCause: null);

    /// <summary><b>IMPORTANT:</b> This constructor may not start any work that would need to be undone in the
    /// case of a failing task deployment.</summary>
    /// <param name="jobInformation">Describes the job.</param>
    /// <param name="taskInformation">Describes the task and its parallel instances.</param>
    /// <param name="executionAttemptID">Identifies this execution, and says which parallel instance it
    /// is.</param>
    /// <param name="slotAllocationId">The slot in which the task runs.</param>
    /// <param name="resultPartitionDeploymentDescriptors">Where the task writes its results to.</param>
    /// <param name="inputGateDeploymentDescriptors">Where the task reads its input from.</param>
    /// <param name="shuffleEnvironment">Creates the partitions and gates.</param>
    /// <param name="taskEventDispatcher">Gives the events of consumers to the partitions of this
    /// task.</param>
    /// <param name="externalResourceInfoProvider">Knows other resources, such as graphics cards.</param>
    /// <param name="taskStateManager">Gives the task the state that it restores, and takes its
    /// checkpoints.</param>
    /// <param name="taskManagerActions">The TaskManager in which the task runs.</param>
    /// <param name="checkpointResponder">Tells the JobManager about checkpoints.</param>
    /// <param name="operatorCoordinatorEventGateway">Sends the events of operators to their
    /// coordinators.</param>
    /// <param name="taskManagerConfig">The configuration of the TaskManager.</param>
    /// <param name="metricGroup">The metrics of the task, which are closed when it ends.</param>
    public RuntimeTask(
        JobInformation jobInformation,
        TaskInformation taskInformation,
        ExecutionAttemptID executionAttemptID,
        AllocationID slotAllocationId,
        IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitionDeploymentDescriptors,
        IReadOnlyList<InputGateDeploymentDescriptor> inputGateDeploymentDescriptors,
        IShuffleEnvironment<IResultPartitionWriter, IndexedInputGate> shuffleEnvironment,
        TaskEventDispatcher taskEventDispatcher,
        IExternalResourceInfoProvider externalResourceInfoProvider,
        ITaskStateManager taskStateManager,
        ITaskManagerActions taskManagerActions,
        ICheckpointResponder checkpointResponder,
        ITaskOperatorEventGateway operatorCoordinatorEventGateway,
        ITaskManagerRuntimeInfo taskManagerConfig,
        TaskMetricGroup metricGroup)
    {
        _jobInformation = jobInformation;
        _jobInfo = new JobInfoImpl(jobInformation.JobId, jobInformation.JobName);
        TaskInfo = new TaskInfoImpl(
            taskInformation.TaskName,
            taskInformation.MaxNumberOfSubtasks,
            executionAttemptID.SubtaskIndex,
            taskInformation.NumberOfSubtasks,
            executionAttemptID.AttemptNumber,
            slotAllocationId.ToString());

        JobVertexId = taskInformation.JobVertexId;
        ExecutionId = executionAttemptID;
        AllocationId = slotAllocationId;
        // a task removes entries from its configuration, which other tasks still need
        TaskConfiguration = new Configuration(taskInformation.TaskConfiguration);
        _nameOfInvokableClass = taskInformation.InvokableClassName;

        Configuration configuration = taskManagerConfig.Configuration;
        TaskCancellationInterval =
            TimeUtils.ToMillis(configuration.Get(TaskManagerOptions.TaskCancellationInterval));
        TaskCancellationTimeout =
            TimeUtils.ToMillis(configuration.Get(TaskManagerOptions.TaskCancellationTimeout));

        _taskEventDispatcher = taskEventDispatcher;
        _externalResourceInfoProvider = externalResourceInfoProvider;
        _taskStateManager = taskStateManager;
        _taskManagerActions = taskManagerActions;
        _checkpointResponder = checkpointResponder;
        _operatorCoordinatorEventGateway = operatorCoordinatorEventGateway;
        _taskManagerConfig = taskManagerConfig;
        MetricGroup = metricGroup;
        AccumulatorRegistry = new AccumulatorRegistry(JobID, ExecutionId);

        ShuffleIOOwnerContext taskShuffleContext = shuffleEnvironment.CreateShuffleIOOwnerContext(
            $"{TaskNameWithSubtask} ({ExecutionId})", ExecutionId, metricGroup.IOMetricGroup);
        // produced intermediate result partitions
        _partitionWriters = shuffleEnvironment.CreateResultPartitionWriters(
            taskShuffleContext, resultPartitionDeploymentDescriptors);
        // consumed intermediate result partitions
        _inputGates = shuffleEnvironment.CreateInputGates(taskShuffleContext, inputGateDeploymentDescriptors)
            .Select(gate => new InputGateWithMetrics(gate, metricGroup.IOMetricGroup.NumBytesInCounter))
            .ToArray();

        // finally, create the executing thread, but do not start it
        ExecutingThread = new Thread(Run) { Name = TaskNameWithSubtask, IsBackground = true };
    }

    // ------------------------------------------------------------------------
    //  Accessors
    // ------------------------------------------------------------------------

    public JobID JobID => _jobInformation.JobId;

    public JobVertexID JobVertexId { get; }

    /// <summary>The execution attempt of the parallel subtask.</summary>
    public ExecutionAttemptID ExecutionId { get; }

    /// <summary>ID which identifies the slot in which the task is supposed to run.</summary>
    public AllocationID AllocationId { get; }

    /// <summary>TaskInfo object for this task.</summary>
    public ITaskInfo TaskInfo { get; }

    /// <summary>The job-wide configuration object.</summary>
    public Configuration JobConfiguration => _jobInformation.JobConfiguration;

    /// <summary>The task-specific configuration.</summary>
    public Configuration TaskConfiguration { get; }

    /// <summary>Registry of the accumulators of this task.</summary>
    public AccumulatorRegistry AccumulatorRegistry { get; }

    public TaskMetricGroup MetricGroup { get; }

    /// <summary>The thread that executes the task.</summary>
    public Thread ExecutingThread { get; }

    /// <summary>Is completed with the final state as soon as the thread of the task ends.</summary>
    public Task<ExecutionState> TerminationFuture => _terminationFuture.Task;

    /// <summary>The current execution state of the task.</summary>
    public ExecutionState ExecutionState => _status.State;

    /// <summary>Whether the task has failed or is being canceled at the moment.</summary>
    public bool IsCanceledOrFailed =>
        ExecutionState is ExecutionState.Canceling or ExecutionState.Canceled or ExecutionState.Failed;

    /// <summary>If the task has failed, the exception that caused this task to fail. Otherwise
    /// null.</summary>
    public Exception? FailureCause => _status.FailureCause;

    /// <summary>
    /// Whether the task has to wait before it can write further results, because the next tasks are too slow.
    /// </summary>
    public bool IsBackPressured =>
        _invokable is not null
            && ExecutionState is ExecutionState.Initializing or ExecutionState.Running
            && _partitionWriters.Any(writer => !writer.IsAvailable());

    /// <summary>The interval in milliseconds in which the thread of a cancelled task is interrupted. If it is
    /// not greater than 0, this only happens once.</summary>
    internal long TaskCancellationInterval { get; private set; }

    /// <summary>The time in milliseconds after which the TaskManager gives up a cancelled task, or 0 if it
    /// waits forever.</summary>
    internal long TaskCancellationTimeout { get; private set; }

    /// <summary>The invokable of this task, or null if it doesn't exist yet or anymore.</summary>
    internal ITaskInvokable? Invokable => _invokable;

    private string TaskNameWithSubtask => TaskInfo.TaskNameWithSubtasks;

    // ------------------------------------------------------------------------
    //  Task Execution
    // ------------------------------------------------------------------------

    /// <summary>Starts the task's thread.</summary>
    /// <remarks>It has nothing to do with the thread that calls this method, so it doesn't take over the
    /// files that this one watches, for example (<see cref="FileSystemSafetyNet"/>).</remarks>
    public void StartTaskThread() => ExecutingThread.UnsafeStart();

    /// <summary>The core work method that bootstraps the task and executes its code.</summary>
    internal void Run()
    {
        using (MdcUtils.WithContext(MdcUtils.AsContextData(JobID)))
        {
            try
            {
                DoRun();
            }
            finally
            {
                FutureUtils.Complete(_terminationFuture, ExecutionState);
            }
        }
    }

    private void DoRun()
    {
        if (!StartDeploying())
        {
            return;
        }

        // all resource acquisitions and registrations from here on
        // need to be undone in the end

        // What has to be done after the task has failed. This happens in the order in which it was added.
        List<Action> postFailureCleanUp = [];
        try
        {
            // ----------------------------
            //  Task Bootstrap - We periodically
            //  check for canceling as a shortcut
            // ----------------------------

            // activate safety net for task thread
            Log.LogDebug("Creating FileSystem stream leak safety net for task {Task}", this);
            FileSystemSafetyNet.InitializeSafetyNetForThread();

            // functions can change it
            ExecutionConfig executionConfig = InstantiationUtil.Clone(_jobInformation.ExecutionConfig);

            // override task cancellation interval and timeout from Flink config if set in ExecutionConfig
            IReadableConfig configuration = executionConfig.ToConfiguration();
            if (configuration.TryGet(TaskManagerOptions.TaskCancellationInterval, out TimeSpan interval))
            {
                TaskCancellationInterval = TimeUtils.ToMillis(interval);
            }
            if (configuration.TryGet(TaskManagerOptions.TaskCancellationTimeout, out TimeSpan timeout))
            {
                TaskCancellationTimeout = TimeUtils.ToMillis(timeout);
            }

            ThrowIfCanceledOrFailed();

            // ----------------------------------------------------------------
            // register the task with the network stack
            // this operation may fail if the system does not have enough
            // memory to run the necessary data exchanges
            // the registration must also strictly be undone
            // ----------------------------------------------------------------

            Log.LogDebug("Registering task at network: {Task}.", this);

            SetupPartitionsAndGates(_partitionWriters, _inputGates);

            foreach (IResultPartitionWriter partitionWriter in _partitionWriters)
            {
                _taskEventDispatcher.RegisterPartition(partitionWriter.PartitionId);
            }

            IReadOnlyDictionary<string, Task<Path>> distributedCacheEntries = GetDistributedCacheEntries();

            ThrowIfCanceledOrFailed();

            // ----------------------------------------------------------------
            //  call the user code initialization methods
            // ----------------------------------------------------------------

            IEnvironment environment = CreateEnvironment(executionConfig, distributedCacheEntries);

            // now load and instantiate the task's invokable code
            ITaskInvokable invokable = LoadAndInstantiateInvokable(_nameOfInvokableClass, environment);

            // ----------------------------------------------------------------
            //  actual task core work
            // ----------------------------------------------------------------

            // we must make strictly sure that the invokable is accessible to the cancel() call
            // by the time we switched to running.
            _invokable = invokable;

            RestoreAndInvoke(invokable, postFailureCleanUp);

            // make sure, we enter the catch block if the task leaves the invoke() method due
            // to the fact that it has been canceled
            ThrowIfCanceledOrFailed();

            // ----------------------------------------------------------------
            //  finalization of a successful execution
            // ----------------------------------------------------------------

            // finish the produced partitions. if this fails, we consider the execution failed.
            foreach (IResultPartitionWriter partitionWriter in _partitionWriters)
            {
                partitionWriter.Finish();
            }

            // try to mark the task as finished
            // if that fails, the task was canceled/failed in the meantime
            if (!TransitionState(ExecutionState.Running, ExecutionState.Finished))
            {
                throw new CancelTaskException();
            }
        }
        catch (Exception e)
        {
            // ----------------------------------------------------------------
            // the execution failed. either the invokable code properly failed, or
            // an exception was thrown as a side effect of cancelling
            // ----------------------------------------------------------------

            // PORT NOTE: nothing in here can be interrupted in Java, except for the clean-up
            using (Interruption.Delay())
            {
                TransitionStateOnFailure(PreProcessException(e), postFailureCleanUp);
                CancelToken();
            }
            CleanUpAfterFailure(postFailureCleanUp);
        }
        finally
        {
            // PORT NOTE: an interruption would also break .NET's own locks, e.g. those of a logger. Java's
            // can't be interrupted. If a function has interrupted its own thread, this is over now.
            using (Interruption.Delay())
            {
                Interruption.Clear();
                FreeResources();
            }
        }
    }

    /// <summary>Starts the work, unless the task has been cancelled or has failed before its thread was
    /// started.</summary>
    /// <returns>whether the task has to run</returns>
    private bool StartDeploying()
    {
        while (true)
        {
            ExecutionState current = ExecutionState;
            if (current == ExecutionState.Created)
            {
                if (TransitionState(ExecutionState.Created, ExecutionState.Deploying))
                {
                    // success, we can start our work
                    return true;
                }
            }
            else if (current == ExecutionState.Failed
                || (current == ExecutionState.Canceling
                    && TransitionState(ExecutionState.Canceling, ExecutionState.Canceled)))
            {
                // we were immediately failed or canceled. tell the TaskManager that we reached our final
                // state
                NotifyFinalState();
                MetricGroup.Close();
                return false;
            }
            else if (current != ExecutionState.Canceling)
            {
                MetricGroup.Close();
                throw new InvalidOperationException(
                    $"Invalid state for beginning of operation of task {this}.");
            }
        }
    }

    /// <summary>Returns the files that every machine should have.</summary>
    private IReadOnlyDictionary<string, Task<Path>> GetDistributedCacheEntries()
    {
        IReadOnlyDictionary<string, DistributedCache.DistributedCacheEntry> files =
            DistributedCache.ReadFileInfoFromConfig(JobConfiguration);
        return files.Count == 0
            ? new Dictionary<string, Task<Path>>()
            : throw new NotSupportedException(
                $"The job has files in the distributed cache ({string.Join(", ", files.Keys)}). The "
                    + "TaskManager can't get them yet.");
    }

    private RuntimeEnvironment CreateEnvironment(
        ExecutionConfig executionConfig, IReadOnlyDictionary<string, Task<Path>> distributedCacheEntries) =>
        new(this, _checkpointResponder)
        {
            JobID = JobID,
            JobType = _jobInformation.JobType,
            JobVertexId = JobVertexId,
            ExecutionId = ExecutionId,
            ExecutionConfig = executionConfig,
            JobInfo = _jobInfo,
            TaskInfo = TaskInfo,
            JobConfiguration = JobConfiguration,
            TaskConfiguration = TaskConfiguration,
            TaskStateManager = _taskStateManager,
            AccumulatorRegistry = AccumulatorRegistry,
            DistributedCacheEntries = distributedCacheEntries,
            AllWriters = _partitionWriters,
            AllInputGates = _inputGates,
            OperatorCoordinatorEventGateway = _operatorCoordinatorEventGateway,
            TaskManagerInfo = _taskManagerConfig,
            MetricGroup = MetricGroup,
            ExternalResourceInfoProvider = _externalResourceInfoProvider,
            TaskManagerActions = _taskManagerActions,
            CancellationToken = _cancellation.Token,
        };

    /// <summary>Instantiates the given task invokable class, passing the given environment to the task's
    /// constructor.</summary>
    /// <param name="className">The name of the class to load.</param>
    /// <param name="environment">The task environment.</param>
    /// <returns>The instantiated invokable task object.</returns>
    /// <exception cref="FlinkException">if the class doesn't exist or can't be instantiated. Exceptions of
    /// its constructor are forwarded.</exception>
    private static ITaskInvokable LoadAndInstantiateInvokable(string className, IEnvironment environment)
    {
        Type invokableClass;
        try
        {
            invokableClass = InstantiationUtil.ResolveTypeByName(className);
            if (!typeof(ITaskInvokable).IsAssignableFrom(invokableClass))
            {
                throw new InvalidCastException(
                    $"{invokableClass} does not implement {typeof(ITaskInvokable)}.");
            }
        }
        catch (Exception e)
        {
            throw new FlinkException("Could not load the task's invokable class.", e);
        }

        ConstructorInfo constructor = invokableClass.GetConstructor([typeof(IEnvironment)])
            ?? throw new FlinkException($"Task misses proper constructor: {invokableClass}");

        // instantiate the class
        try
        {
            return (ITaskInvokable)constructor.Invoke([environment]);
        }
        catch (TargetInvocationException e)
        {
            // directly forward exceptions from the eager initialization
            ExceptionDispatchInfo.Throw(e.InnerException!);
            throw;
        }
        catch (Exception e)
        {
            throw new FlinkException("Could not instantiate the task's invokable class.", e);
        }
    }

    private void RestoreAndInvoke(ITaskInvokable invokable, List<Action> postFailureCleanUp)
    {
        try
        {
            // switch to the INITIALIZING state, if that fails, we have been canceled/failed in the
            // meantime
            if (!TransitionState(ExecutionState.Deploying, ExecutionState.Initializing))
            {
                throw new CancelTaskException();
            }

            _taskManagerActions.UpdateTaskExecutionState(
                new TaskExecutionState(ExecutionId, ExecutionState.Initializing));

            invokable.Restore();

            if (!TransitionState(ExecutionState.Initializing, ExecutionState.Running))
            {
                throw new CancelTaskException();
            }

            // notify everyone that we switched to running
            _taskManagerActions.UpdateTaskExecutionState(
                new TaskExecutionState(ExecutionId, ExecutionState.Running));

            invokable.Invoke();
        }
        catch (Exception e)
        {
            postFailureCleanUp.Add(() => invokable.CleanUp(e));
            throw;
        }
        invokable.CleanUp(null);
    }

    /// <summary>Gives partitions and gates the memory that they need, and requests the partitions of the
    /// gates.</summary>
    /// <exception cref="IOException">if there is not enough memory</exception>
    public static void SetupPartitionsAndGates(
        IReadOnlyList<IResultPartitionWriter> producedPartitions, IReadOnlyList<InputGate> inputGates)
    {
        foreach (IResultPartitionWriter partition in producedPartitions)
        {
            partition.Setup();
        }

        // InputGates must be initialized after the partitions, since during InputGate#setup
        // we are requesting partitions
        foreach (InputGate gate in inputGates)
        {
            gate.Setup();
        }
    }

    /// <summary>Unwrap, enrich and handle fatal errors.</summary>
    private Exception PreProcessException(Exception exception)
    {
        // unwrap wrapped exceptions to make stack traces more compact
        while (exception is ExceptionInChainedOperatorException { InnerException: { } cause })
        {
            exception = cause;
        }

        // check if the exception is unrecoverable
        if (exception is OutOfMemoryException && _taskManagerConfig.ShouldExitProcessOnOutOfMemoryError)
        {
            // terminate the process immediately
            // don't attempt a clean shutdown, because we cannot expect the clean shutdown to complete
            FatalExitExceptionHandler.Handle(exception);
        }

        return exception;
    }

    /// <summary>Transition into our final state in case of failure. We should be either in DEPLOYING,
    /// INITIALIZING, RUNNING, CANCELING, or FAILED. Loop for multiple retries in case of concurrent state
    /// changes via calls to cancel() or to failExternally().</summary>
    private void TransitionStateOnFailure(Exception failure, List<Action> postFailureCleanUp)
    {
        while (true)
        {
            ExecutionState current = ExecutionState;
            if (current is ExecutionState.Running or ExecutionState.Initializing or ExecutionState.Deploying)
            {
                ExecutionState finalState = ExceptionUtils.FindException<CancelTaskException>(failure) is null
                    ? ExecutionState.Failed
                    : ExecutionState.Canceled;
                if (TransitionState(current, finalState, failure))
                {
                    postFailureCleanUp.Add(CancelInvokable);
                    return;
                }
            }
            else if (current == ExecutionState.Canceling)
            {
                if (TransitionState(current, ExecutionState.Canceled))
                {
                    return;
                }
            }
            else if (current == ExecutionState.Failed)
            {
                // in state failed already, no transition necessary any more
                return;
            }
            // unexpected state, go to failed
            else if (TransitionState(current, ExecutionState.Failed, failure))
            {
                Log.LogError(
                    "Unexpected state in task {Task} ({ExecutionId}) during an exception: {State}.",
                    TaskNameWithSubtask,
                    ExecutionId,
                    current);
                return;
            }
            // else fall through the loop
        }
    }

    /// <summary>
    /// Cleans up after a failure.
    ///
    /// <para>PORT NOTE: a further failure is only logged. Java tells the TaskManager that it was fatal, which
    /// ends the whole process with all of its tasks. For example, this happens if a function fails, and its
    /// <c>Close()</c> method as well. The invokable closes everything else nevertheless.</para>
    /// </summary>
    private void CleanUpAfterFailure(List<Action> postFailureCleanUp)
    {
        try
        {
            IOUtils.RunAll(postFailureCleanUp);
        }
        catch (Exception e)
        {
            using (Interruption.Delay())
            {
                Log.LogError(
                    e,
                    "Error while cleaning up task {Task} ({ExecutionId}) after a failure.",
                    TaskNameWithSubtask,
                    ExecutionId);
            }
        }
    }

    /// <summary>In case of an exception during execution, we still call "cancel()" on the task.</summary>
    private void CancelInvokable()
    {
        ITaskInvokable? invokable = _invokable;
        if (invokable is not null && Interlocked.Exchange(ref _invokableHasBeenCanceled, 1) == 0)
        {
            invokable.Cancel();
        }
    }

    private void FreeResources()
    {
        try
        {
            Log.LogInformation(
                "Freeing task resources for {Task} ({ExecutionId}).", TaskNameWithSubtask, ExecutionId);

            // clear the reference to the invokable. this helps guard against holding references
            // to the invokable and its structures in cases where this Task object is still
            // referenced
            _invokable = null;

            // free the network resources
            ReleaseResources();

            // close and de-activate safety net for task thread
            Log.LogDebug("Ensuring all FileSystem streams are closed for task {Task}", this);
            FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();

            NotifyFinalState();
        }
        catch (Exception e)
        {
            // an error in the resource cleanup is fatal
            string message =
                $"FATAL - exception in resource cleanup of task {TaskNameWithSubtask} ({ExecutionId}).";
            Log.LogError(e, "{Message}", message);
            _taskManagerActions.NotifyFatalError(message, e);
        }

        // un-register the metrics at the end so that the task may already be
        // counted as finished when this happens
        // errors here will only be logged
        try
        {
            MetricGroup.Close();
        }
        catch (Exception e)
        {
            Log.LogError(
                e,
                "Error during metrics de-registration of task {Task} ({ExecutionId}).",
                TaskNameWithSubtask,
                ExecutionId);
        }
    }

    /// <summary>Releases resources before task exits. We should also fail the partition to release if the
    /// task has failed, is canceled, or is being canceled at the moment.</summary>
    private void ReleaseResources()
    {
        Log.LogDebug(
            "Release task {Task} network resources (state: {State}).", TaskNameWithSubtask, ExecutionState);

        foreach (IResultPartitionWriter partitionWriter in _partitionWriters)
        {
            _taskEventDispatcher.UnregisterPartition(partitionWriter.PartitionId);
        }

        // close network resources
        if (IsCanceledOrFailed)
        {
            FailAllResultPartitions();
        }
        foreach (IResultPartitionWriter partitionWriter in _partitionWriters)
        {
            try
            {
                partitionWriter.Dispose();
            }
            catch (Exception e)
            {
                Log.LogError(e, "Failed to release result partition for task {Task}.", TaskNameWithSubtask);
            }
        }
        CloseAllInputGates();

        try
        {
            _taskStateManager.Dispose();
        }
        catch (Exception e)
        {
            Log.LogError(e, "Failed to close task state manager for task {Task}.", TaskNameWithSubtask);
        }
    }

    private void FailAllResultPartitions()
    {
        foreach (IResultPartitionWriter partitionWriter in _partitionWriters)
        {
            partitionWriter.Fail(FailureCause);
        }
    }

    private void CloseAllInputGates()
    {
        foreach (IndexedInputGate inputGate in _inputGates)
        {
            try
            {
                inputGate.Dispose();
            }
            catch (Exception e)
            {
                Log.LogError(e, "Failed to release input gate for task {Task}.", TaskNameWithSubtask);
            }
        }
    }

    private void NotifyFinalState()
    {
        Status status = _status;
        if (!status.State.IsTerminal())
        {
            throw new InvalidOperationException(
                $"Execution {ExecutionId} is not in terminal state: {status.State}");
        }
        _taskManagerActions.UpdateTaskExecutionState(
            new TaskExecutionState(ExecutionId, status.State, status.FailureCause));
    }

    private void ThrowIfCanceledOrFailed()
    {
        if (IsCanceledOrFailed)
        {
            throw new CancelTaskException();
        }
    }

    /// <summary>Try to transition the execution state from the current state to the new state.</summary>
    /// <param name="currentState">of the execution</param>
    /// <param name="newState">of the execution</param>
    /// <param name="cause">of the transition change or null</param>
    /// <returns>true if the transition was successful, otherwise false</returns>
    private bool TransitionState(
        ExecutionState currentState, ExecutionState newState, Exception? cause = null)
    {
        bool isCancellation = ExceptionUtils.FindException<CancelTaskException>(cause) is not null;
        Status status = _status;
        if (status.State != currentState
            || Interlocked.CompareExchange(
                ref _status, new Status(newState, isCancellation ? null : cause), status) != status)
        {
            return false;
        }

        if (cause is null)
        {
            Log.LogInformation(
                "{Task} ({ExecutionId}) switched from {CurrentState} to {NewState}.",
                TaskNameWithSubtask,
                ExecutionId,
                currentState,
                newState);
        }
        else if (isCancellation)
        {
            Log.LogInformation(
                Log.IsEnabled(LogLevel.Debug) ? cause : null,
                "{Task} ({ExecutionId}) switched from {CurrentState} to {NewState} due to "
                    + "CancelTaskException.",
                TaskNameWithSubtask,
                ExecutionId,
                currentState,
                newState);
        }
        else
        {
            // proper failure of the task. record the exception as the root cause
            Log.LogWarning(
                cause,
                "{Task} ({ExecutionId}) switched from {CurrentState} to {NewState} with failure cause:",
                TaskNameWithSubtask,
                ExecutionId,
                currentState,
                newState);
        }
        return true;
    }

    // ------------------------------------------------------------------------
    //  Canceling / Failing the task from the outside
    // ------------------------------------------------------------------------

    /// <summary>
    /// Cancels the task execution. If the task is already in a terminal state (such as FINISHED, CANCELED,
    /// FAILED), or if the task is already canceling this does nothing. Otherwise it sets the state to
    /// CANCELING, and, if the invokable code is running, starts an asynchronous thread that aborts that code.
    ///
    /// <para>This method never blocks.</para>
    /// </summary>
    public void CancelExecution()
    {
        using (Interruption.Delay())
        using (MdcUtils.WithContext(MdcUtils.AsContextData(JobID)))
        {
            Log.LogInformation(
                "Attempting to cancel task {Task} ({ExecutionId}).", TaskNameWithSubtask, ExecutionId);
            CancelOrFailAndCancelInvokable(ExecutionState.Canceling, cause: null);
        }
    }

    /// <summary>
    /// Marks task execution failed for an external reason (a reason other than the task code itself throwing
    /// an exception). If the task is already in a terminal state (such as FINISHED, CANCELED, FAILED), or if
    /// the task is already canceling this does nothing. Otherwise it sets the state to FAILED, and, if the
    /// invokable code is running, starts an asynchronous thread that aborts that code.
    ///
    /// <para>This method never blocks.</para>
    /// </summary>
    public void FailExternally(Exception cause)
    {
        // If the thread of the task calls this method, it is interrupted while it does so.
        using (Interruption.Delay())
        using (MdcUtils.WithContext(MdcUtils.AsContextData(JobID)))
        {
            Log.LogInformation(
                "Attempting to fail task externally {Task} ({ExecutionId}).",
                TaskNameWithSubtask,
                ExecutionId);
            CancelOrFailAndCancelInvokable(ExecutionState.Failed, cause);
        }
    }

    private void CancelOrFailAndCancelInvokable(ExecutionState targetState, Exception? cause)
    {
        try
        {
            CancelOrFailAndCancelInvokableInternal(targetState, cause);
        }
        catch (OutOfMemoryException e)
        {
            _taskManagerActions.NotifyFatalError(
                $"FATAL - exception in cancelling task {TaskNameWithSubtask} ({ExecutionId}).", e);
        }
    }

    private void CancelOrFailAndCancelInvokableInternal(ExecutionState targetState, Exception? cause)
    {
        if (cause is not null)
        {
            cause = PreProcessException(cause);
        }

        while (true)
        {
            ExecutionState current = ExecutionState;

            // if the task is already canceled (or canceling) or finished or failed,
            // then we need not do anything
            if (current.IsTerminal() || current == ExecutionState.Canceling)
            {
                Log.LogInformation("Task {Task} is already in state {State}", TaskNameWithSubtask, current);
                return;
            }

            if (!TransitionState(current, targetState, cause))
            {
                continue;
            }

            if (current == ExecutionState.Created)
            {
                // if we manage this state transition, then the invokable gets never called
                // we need not call cancel on it
                return;
            }

            // Only after the state has changed. Otherwise, a function that ends because of the token would
            // look like one that has failed.
            CancelToken();

            // In state DEPLOYING, the task may hang on the invokable constructor or static code. We only need
            // the watchdog to ensure the task does not remain hanging.
            if (current != ExecutionState.Deploying)
            {
                CancelInvokableInBackground();
            }
            StartTaskCancellationWatchDog();
            return;
        }
    }

    /// <summary>
    /// Tells functions that the task ends too early.
    ///
    /// <para>PORT NOTE: an addition of the port. An interruption does not end every kind of waiting in .NET,
    /// see <see cref="IEnvironment.CancellationToken"/>. Callbacks that functions have added to the token run
    /// in other threads, because they may block.</para>
    /// </summary>
    private void CancelToken() =>
        FutureUtils.WhenComplete(
            _cancellation.CancelAsync(),
            exception =>
            {
                if (exception is not null)
                {
                    Log.LogError(
                        exception,
                        "Error in a callback for the cancellation of task {Task} ({ExecutionId}).",
                        TaskNameWithSubtask,
                        ExecutionId);
                }
            });

    // ------------------------------------------------------------------------
    //  Task cancellation
    //
    //  The task cancellation uses in total three threads, as a safety net
    //  against various forms of user- and runtime bugs.
    //
    //    - The first thread calls 'Cancel()' on the invokable and closes
    //      the input and output connections, for fast thread termination
    //    - The second thread periodically interrupts the invokable in order
    //      to pull the thread out of blocking wait and I/O operations
    //    - The third thread (watchdog thread) waits until the cancellation
    //      timeout and then performs a hard cancel (kill process, or let
    //      the TaskManager know)
    // ------------------------------------------------------------------------

    /// <summary>We are canceling / failing out of the running state. We need to cancel the
    /// invokable.</summary>
    private void CancelInvokableInBackground()
    {
        // copy reference to guard against concurrent null-ing out the reference
        ITaskInvokable? invokable = _invokable;
        if (invokable is null || Interlocked.Exchange(ref _invokableHasBeenCanceled, 1) != 0)
        {
            return;
        }

        Log.LogInformation(
            "Triggering cancellation of task code {Task} ({ExecutionId}).", TaskNameWithSubtask, ExecutionId);

        // because the canceling may block on user code, we cancel from a separate thread
        // we do not reuse the async call handler, because that one may be blocked, in which
        // case the canceling could not continue
        // The canceller calls cancel and interrupts the executing thread once
        StartThread($"Canceler for {TaskNameWithSubtask} ({ExecutionId}).", () => Cancel(invokable));

        // the periodic interrupting thread - a different thread than the canceller, in case
        // the application code does blocking stuff in its cancellation paths.
        if (TaskCancellationInterval > 0)
        {
            StartThread(
                $"Canceler/Interrupts for {TaskNameWithSubtask} ({ExecutionId}).",
                () => InterruptPeriodically(invokable));
        }
    }

    /// <summary>if a cancellation timeout is set, the watchdog thread kills the process if graceful
    /// cancellation does not succeed</summary>
    private void StartTaskCancellationWatchDog()
    {
        if (TaskCancellationTimeout > 0)
        {
            StartThread(
                $"Cancellation Watchdog for {TaskNameWithSubtask} ({ExecutionId}).", WatchCancellation);
        }
    }

    private void StartThread(string name, Action action)
    {
        var thread = new Thread(() =>
        {
            using (MdcUtils.WithContext(MdcUtils.AsContextData(JobID)))
            {
                try
                {
                    action();
                }
                catch (Exception e)
                {
                    FatalExitExceptionHandler.Handle(e);
                }
            }
        });
        thread.Name = name;
        thread.IsBackground = true;
        thread.UnsafeStart();
    }

    /// <summary>Calls cancel() on the invokable, closes input-/output resources, and initially interrupts the
    /// task thread.</summary>
    private void Cancel(ITaskInvokable invokable)
    {
        try
        {
            // the user-defined cancel method may throw errors.
            // we need do continue despite that
            try
            {
                invokable.Cancel();
            }
            catch (Exception e)
            {
                Log.LogError(e, "Error while canceling the task {Task}.", TaskNameWithSubtask);
            }

            // Early release of input and output buffer pools. We do this
            // in order to unblock async Threads, which produce/consume the
            // intermediate streams outside of the main Task Thread (like
            // the Kafka consumer).
            // Notes: 1) This does not mean to release all network resources,
            // the task thread itself will release them; 2) We can not close
            // ResultPartitions here because of possible race conditions with
            // Task thread so we just call the fail here.
            FailAllResultPartitions();
            if (!invokable.IsUsingNonBlockingInput)
            {
                // Prevent the invokable from being blocked on input, or interrupt if it is already blocked.
                // Not needed for StreamTask (which does NOT use blocking input); for which this could cause
                // race conditions
                CloseAllInputGates();
            }

            invokable.MaybeInterruptOnCancel(ExecutingThread, taskName: null, timeout: null);
        }
        catch (Exception e)
        {
            Log.LogError(e, "Error in the task canceler for task {Task}.", TaskNameWithSubtask);
        }
    }

    /// <summary>Sends the delayed, periodic interrupt calls to the executing thread.</summary>
    private void InterruptPeriodically(ITaskInvokable invokable)
    {
        try
        {
            // we initially wait for one interval
            // in most cases, the threads go away immediately (by the cancellation thread)
            // and we need not actually do anything
            while (!WaitForEndOfThread(TaskCancellationInterval))
            {
                invokable.MaybeInterruptOnCancel(
                    ExecutingThread, TaskNameWithSubtask, TaskCancellationInterval);
            }
        }
        catch (Exception e)
        {
            Log.LogError(e, "Error in the task canceler for task {Task}.", TaskNameWithSubtask);
        }
    }

    /// <summary>Watchdog for the cancellation. If the task thread does not go away gracefully within a
    /// certain time, we trigger a hard cancel action (notify TaskManager of fatal error, which in turn kills
    /// the process).</summary>
    private void WatchCancellation()
    {
        long timeoutMillis = TaskCancellationTimeout;
        if (!WaitForEndOfThread(timeoutMillis))
        {
            LogStuckTask(TaskNameWithSubtask, timeoutMillis, "notifying TM");
            string message = $"Task did not exit gracefully within {timeoutMillis / 1000} + seconds.";
            _taskManagerActions.NotifyFatalError(message, new FlinkRuntimeException(message));
        }
    }

    /// <summary>Waits until the thread of the task has ended.</summary>
    /// <returns>false if it still runs after the given time</returns>
    private bool WaitForEndOfThread(long timeoutMillis)
    {
        while (ExecutingThread.IsAlive)
        {
            if (timeoutMillis <= 0)
            {
                return false;
            }
            int wait = (int)Math.Min(timeoutMillis, int.MaxValue);
            ExecutingThread.Join(wait);
            timeoutMillis -= wait;
        }
        return true;
    }

    /// <summary>
    /// Logs that a task doesn't end, although it has been cancelled.
    ///
    /// <para>PORT NOTE: Java also logs where the thread is stuck. In .NET, a thread can't get the stack trace
    /// of another one.</para>
    /// </summary>
    internal static void LogStuckTask(string taskName, long timeoutMillis, string action) =>
        Log.LogWarning(
            "Task '{Task}' did not react to cancelling signal - {Action}; it is stuck for {Seconds} seconds",
            taskName,
            action,
            timeoutMillis / 1000);

    // ------------------------------------------------------------------------
    //  Notifications on the invokable
    // ------------------------------------------------------------------------

    /// <summary>Calls the invokable to trigger a checkpoint.</summary>
    /// <param name="checkpointId">The ID identifying the checkpoint.</param>
    /// <param name="checkpointTimestamp">The timestamp associated with the checkpoint.</param>
    /// <param name="checkpointOptions">Options for performing this checkpoint.</param>
    public void TriggerCheckpointBarrier(
        long checkpointId, long checkpointTimestamp, CheckpointOptions checkpointOptions)
    {
        ICheckpointableTask? invokable = GetRunningTask();
        if (invokable is null)
        {
            Log.LogDebug(
                "Declining checkpoint request for non-running task {Task} ({ExecutionId}).",
                TaskNameWithSubtask,
                ExecutionId);

            // send back a message that we did not do the checkpoint
            DeclineCheckpoint(checkpointId, CheckpointFailureReason.CheckpointDeclinedTaskNotReady);
            return;
        }

        try
        {
            Task<bool> result = invokable.TriggerCheckpointAsync(
                new CheckpointMetaData(checkpointId, checkpointTimestamp), checkpointOptions);
            FutureUtils.WhenComplete(
                result,
                exception =>
                {
                    if (exception is not null || !result.Result)
                    {
                        DeclineCheckpoint(checkpointId, CheckpointFailureReason.TaskFailure, exception);
                    }
                });
        }
        catch (ITaskMailbox.MailboxClosedException)
        {
            // This may happen if the mailbox is closed. It means that the task is shutting down, so we just
            // ignore it.
            Log.LogDebug(
                "Triggering checkpoint {CheckpointId} for {Task} ({ExecutionId}) was rejected by the mailbox",
                checkpointId,
                TaskNameWithSubtask,
                ExecutionId);
            DeclineCheckpoint(checkpointId, CheckpointFailureReason.CheckpointDeclinedTaskClosing);
        }
        catch (Exception e)
        {
            if (ExecutionState == ExecutionState.Running)
            {
                FailExternally(new FlinkException(
                    $"Error while triggering checkpoint {checkpointId} for {TaskNameWithSubtask}", e));
            }
            else
            {
                Log.LogDebug(
                    e,
                    "Encountered error while triggering checkpoint {CheckpointId} for {Task} ({ExecutionId}) "
                        + "while being not in state running.",
                    checkpointId,
                    TaskNameWithSubtask,
                    ExecutionId);
            }
        }
    }

    public void NotifyCheckpointComplete(long checkpointId) =>
        NotifyCheckpoint(
            checkpointId,
            NotifyCheckpointOperation.Complete,
            invokable => invokable.NotifyCheckpointCompleteAsync(checkpointId));

    public void NotifyCheckpointAborted(long checkpointId, long latestCompletedCheckpointId) =>
        NotifyCheckpoint(
            checkpointId,
            NotifyCheckpointOperation.Abort,
            invokable => invokable.NotifyCheckpointAbortAsync(checkpointId, latestCompletedCheckpointId));

    public void NotifyCheckpointSubsumed(long checkpointId) =>
        NotifyCheckpoint(
            checkpointId,
            NotifyCheckpointOperation.Subsume,
            invokable => invokable.NotifyCheckpointSubsumedAsync(checkpointId));

    private void NotifyCheckpoint(
        long checkpointId, NotifyCheckpointOperation operation, Action<ICheckpointableTask> notify)
    {
        ICheckpointableTask? invokable = GetRunningTask();
        if (invokable is null)
        {
            Log.LogInformation(
                "Ignoring checkpoint {Operation} notification for non-running task {Task}.",
                operation,
                TaskNameWithSubtask);
            return;
        }

        try
        {
            notify(invokable);
        }
        catch (ITaskMailbox.MailboxClosedException)
        {
            // This may happen if the mailbox is closed. It means that the task is shutting down, so we just
            // ignore it.
            Log.LogDebug(
                "Notify checkpoint {Operation} {CheckpointId} for {Task} ({ExecutionId}) was rejected by the "
                    + "mailbox.",
                operation,
                checkpointId,
                TaskNameWithSubtask,
                ExecutionId);
        }
        // we do not expect notification of subsume could fail the task
        catch (Exception e) when (operation != NotifyCheckpointOperation.Subsume)
        {
            if (ExecutionState == ExecutionState.Running)
            {
                FailExternally(new FlinkRuntimeException($"Error while notify checkpoint {operation}.", e));
            }
        }
    }

    /// <summary>Returns the invokable, or null if the task doesn't run.</summary>
    /// <exception cref="InvalidOperationException">if the invokable can't be checkpointed</exception>
    private ICheckpointableTask? GetRunningTask()
    {
        ITaskInvokable? invokable = _invokable;
        if (ExecutionState != ExecutionState.Running || invokable is null)
        {
            return null;
        }
        return invokable as ICheckpointableTask
            ?? throw new InvalidOperationException("invokable is not checkpointable");
    }

    private void DeclineCheckpoint(
        long checkpointId, CheckpointFailureReason failureReason, Exception? failureCause = null) =>
        _checkpointResponder.DeclineCheckpoint(
            JobID,
            ExecutionId,
            checkpointId,
            new CheckpointException(
                $"Task name with subtask : {TaskNameWithSubtask}", failureReason, failureCause));

    /// <summary>
    /// Dispatches an operator event to the invokable task.
    ///
    /// <para>If the event delivery did not succeed, this method throws an exception. Callers can use that
    /// exception for error reporting, but need not react with failing this task (this method takes care of
    /// that).</para>
    /// </summary>
    /// <exception cref="FlinkException">This method throws exceptions indicating the reason why delivery did
    /// not succeed.</exception>
    public void DeliverOperatorEvent(OperatorID @operator, IOperatorEvent @event)
    {
        ITaskInvokable? invokable = _invokable;
        ExecutionState currentState = ExecutionState;

        if (invokable is null || currentState is not (ExecutionState.Running or ExecutionState.Initializing))
        {
            throw new TaskNotRunningException($"Task is not running, but in state {currentState}");
        }

        try
        {
            (invokable as ICoordinatedTask)?.DispatchOperatorEvent(@operator, @event);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            if (ExecutionState is ExecutionState.Running or ExecutionState.Initializing)
            {
                var exception = new FlinkException("Error while handling operator event", e);
                FailExternally(exception);
                throw exception;
            }
        }
    }

    public override string ToString() => $"{TaskNameWithSubtask} ({ExecutionId}) [{ExecutionState}]";

    /// <summary>
    /// The state of the task.
    ///
    /// <para>PORT NOTE: Java first sets the state and then the exception. Others could see that a task has
    /// failed before they can see why.</para>
    /// </summary>
    /// <param name="State">The current execution state of the task.</param>
    /// <param name="FailureCause">The observed exception, in case the task execution failed.</param>
    private sealed record Status(ExecutionState State, Exception? FailureCause);
}
