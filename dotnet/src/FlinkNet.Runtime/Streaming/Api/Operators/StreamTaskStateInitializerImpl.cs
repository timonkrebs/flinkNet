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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// This class is the main implementation of a <see cref="IStreamTaskStateInitializer"/>. This class obtains
/// the state to create <see cref="IStreamOperatorStateContext"/> objects for stream operators from the
/// <see cref="ITaskStateManager"/> of the task that runs the stream task and hence the operator.
///
/// <para>This implementation operates on top a <see cref="ITaskStateManager"/>, from which it receives
/// everything required to restore state in the backends from checkpoints or savepoints.</para>
/// </summary>
public class StreamTaskStateInitializerImpl : IStreamTaskStateInitializer
{
    /// <summary>The environment of the task. This is required as parameter to construct state
    /// backends.</summary>
    private readonly IEnvironment _environment;

    /// <summary>The state manager of the tasks provides the information used to restore potential previous
    /// state.</summary>
    private readonly ITaskStateManager _taskStateManager;

    /// <summary>This object is the factory for everything related to state backends and
    /// checkpointing.</summary>
    private readonly IStateBackend _stateBackend;

    private readonly SubTaskInitializationMetricsBuilder _initializationMetrics;

    private readonly ITtlTimeProvider _ttlTimeProvider;

    private readonly IInternalTimeServiceManager.IProvider _timeServiceManagerProvider;

    private readonly IStreamTaskCancellationContext _cancellationContext;

    public StreamTaskStateInitializerImpl(IEnvironment environment, IStateBackend stateBackend)
        : this(
            environment,
            stateBackend,
            new SubTaskInitializationMetricsBuilder(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
            TtlTimeProvider.Default,
            InternalTimeServiceManagerImpl.Provider,
            IStreamTaskCancellationContext.AlwaysRunning())
    {
    }

    /// <param name="environment">The environment of the task.</param>
    /// <param name="stateBackend">Creates the state backends of the operators.</param>
    /// <param name="initializationMetrics">Receives the size of the restored state.</param>
    /// <param name="ttlTimeProvider">Provider for TTL logic to judge about state expiration.</param>
    /// <param name="timeServiceManagerProvider">Creates the timer services.</param>
    /// <param name="cancellationContext">Tells the timers whether the task is cancelled.</param>
    public StreamTaskStateInitializerImpl(
        IEnvironment environment,
        IStateBackend stateBackend,
        SubTaskInitializationMetricsBuilder initializationMetrics,
        ITtlTimeProvider ttlTimeProvider,
        IInternalTimeServiceManager.IProvider timeServiceManagerProvider,
        IStreamTaskCancellationContext cancellationContext)
    {
        ArgumentNullException.ThrowIfNull(environment);
        ArgumentNullException.ThrowIfNull(stateBackend);
        ArgumentNullException.ThrowIfNull(initializationMetrics);
        ArgumentNullException.ThrowIfNull(ttlTimeProvider);
        ArgumentNullException.ThrowIfNull(timeServiceManagerProvider);
        ArgumentNullException.ThrowIfNull(cancellationContext);
        _environment = environment;
        _taskStateManager = environment.TaskStateManager;
        _stateBackend = stateBackend;
        _initializationMetrics = initializationMetrics;
        _ttlTimeProvider = ttlTimeProvider;
        _timeServiceManagerProvider = timeServiceManagerProvider;
        _cancellationContext = cancellationContext;
    }

    // --------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public IStreamOperatorStateContext StreamOperatorStateContext(
        OperatorID operatorID,
        string operatorClassName,
        IProcessingTimeService processingTimeService,
        TypeSerializer? keySerializer,
        CloseableRegistry streamTaskCloseableRegistry,
        IMetricGroup metricGroup,
        double managedMemoryFraction,
        bool isUsingCustomRawKeyedState)
    {
        ITaskInfo taskInfo = _environment.TaskInfo;
        string operatorIdentifierText = $"{operatorClassName}_{operatorID}_"
            + $"({taskInfo.IndexOfThisSubtask + 1}/{taskInfo.NumberOfParallelSubtasks})";

        PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates =
            _taskStateManager.PrioritizedOperatorState(operatorID);

        ICheckpointableKeyedStateBackend? keyedStatedBackend = null;
        IOperatorStateBackend? operatorStateBackend = null;
        ICloseableIterable<KeyGroupStatePartitionStreamProvider>? rawKeyedStateInputs = null;
        ICloseableIterable<StatePartitionStreamProvider>? rawOperatorStateInputs = null;
        IInternalTimeServiceManager? timeServiceManager = null;

        var statsCollector = new StateObjectSizeStatsCollector();
        try
        {
            // -------------- Keyed State Backend --------------
            keyedStatedBackend = keySerializer?.Accept(new KeyedStateBackendCreator(
                this,
                operatorIdentifierText,
                prioritizedOperatorSubtaskStates,
                streamTaskCloseableRegistry,
                metricGroup,
                managedMemoryFraction,
                statsCollector));

            // -------------- Operator State Backend --------------
            operatorStateBackend = CreateOperatorStateBackend(
                operatorIdentifierText,
                prioritizedOperatorSubtaskStates,
                streamTaskCloseableRegistry,
                statsCollector);

            // -------------- Raw State Streams --------------
            rawKeyedStateInputs = GetRawKeyedStateInputs(
                prioritizedOperatorSubtaskStates.PrioritizedRawKeyedState, statsCollector);
            streamTaskCloseableRegistry.RegisterCloseable(rawKeyedStateInputs);

            rawOperatorStateInputs = GetRawOperatorStateInputs(
                prioritizedOperatorSubtaskStates.PrioritizedRawOperatorState, statsCollector);
            streamTaskCloseableRegistry.RegisterCloseable(rawOperatorStateInputs);

            // -------------- Internal Timer Service Manager --------------
            if (keyedStatedBackend is not null)
            {
                // if the operator indicates that it is using custom raw keyed state, then whatever was
                // written in the raw keyed state snapshot was NOT written by the internal timer services
                // (because there is only ever one user of raw keyed state); in this case, timers should not
                // attempt to restore timers from the raw keyed state.
                IEnumerable<KeyGroupStatePartitionStreamProvider> restoredRawKeyedStateTimers =
                    prioritizedOperatorSubtaskStates.IsRestored && !isUsingCustomRawKeyedState
                        ? rawKeyedStateInputs
                        : [];
                timeServiceManager = keySerializer!.Accept(new TimeServiceManagerCreator(
                    this, keyedStatedBackend, processingTimeService, restoredRawKeyedStateTimers));
            }

            // -------------- Preparing return value --------------
            foreach ((StateObjectLocation location, long metricValue) in statsCollector.Stats)
            {
                _initializationMetrics.AddDurationMetric(
                    $"{MetricNames.RestoredStateSize}.{ConfigurationUtils.GetEnumName(location)}",
                    metricValue);
            }

            return new StreamOperatorStateContextImpl(
                prioritizedOperatorSubtaskStates.RestoredCheckpointId,
                operatorStateBackend,
                keySerializer,
                keyedStatedBackend,
                timeServiceManager,
                rawOperatorStateInputs,
                rawKeyedStateInputs);
        }
        catch (Exception ex)
        {
            // cleanup if something went wrong before results got published.
            throw new FlinkException(
                "Exception while creating StreamOperatorStateContext.",
                IOUtils.RunAfterFailure(
                    ex,
                    () => CloseAndDispose(keyedStatedBackend, streamTaskCloseableRegistry),
                    () => CloseAndDispose(operatorStateBackend, streamTaskCloseableRegistry),
                    () => streamTaskCloseableRegistry.UnregisterAndCloseAll(
                        rawKeyedStateInputs, rawOperatorStateInputs)));
        }
    }

    /// <summary>Releases what a backend holds.</summary>
    internal static void CloseAndDispose(ICloseableBackend? backend, CloseableRegistry closeableRegistry) =>
        IOUtils.RunAll(
        [
            () =>
            {
                if (closeableRegistry.UnregisterBackend(backend))
                {
                    backend!.Close();
                }
            },
            () => backend?.Dispose(),
        ]);

    private IOperatorStateBackend CreateOperatorStateBackend(
        string operatorIdentifierText,
        PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates,
        CloseableRegistry backendCloseableRegistry,
        StateObjectSizeStatsCollector statsCollector) =>
        CreateAndRestore<IOperatorStateBackend, IOperatorStateHandle>(
            (stateHandles, cancelStreamRegistryForRestore) => _stateBackend.CreateOperatorStateBackend(
                new OperatorStateBackendParameters(
                    _environment.ExecutionConfig,
                    operatorIdentifierText,
                    stateHandles,
                    cancelStreamRegistryForRestore)),
            prioritizedOperatorSubtaskStates.PrioritizedManagedOperatorState,
            backendCloseableRegistry,
            "operator state backend for " + operatorIdentifierText,
            statsCollector);

    private static TBackend CreateAndRestore<TBackend, TState>(
        Func<IReadOnlyCollection<TState>, CloseableRegistry, TBackend> createBackend,
        IReadOnlyList<StateObjectCollection<TState>> restoreOptions,
        CloseableRegistry backendCloseableRegistry,
        string logDescription,
        StateObjectSizeStatsCollector statsCollector)
        where TBackend : class, ICloseableBackend
        where TState : class, IStateObject
    {
        // Now restore processing is included in backend building/constructing process, so we need to make
        // sure each stream constructed in restore could also be closed in case of task cancel, for example
        // the data input stream opened for serDe during restore.
        var cancelStreamRegistryForRestore = new CloseableRegistry();
        backendCloseableRegistry.RegisterCloseable(cancelStreamRegistryForRestore);
        var backendRestorer = new BackendRestorerProcedure<TBackend, TState>(
            stateHandles => createBackend(stateHandles, cancelStreamRegistryForRestore),
            backendCloseableRegistry,
            logDescription);

        try
        {
            return backendRestorer.CreateAndRestore(restoreOptions, statsCollector);
        }
        finally
        {
            backendCloseableRegistry.UnregisterAndCloseAll(cancelStreamRegistryForRestore);
        }
    }

    private static ICloseableIterable<StatePartitionStreamProvider> GetRawOperatorStateInputs(
        IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> restoreStateAlternatives,
        StateObjectSizeStatsCollector statsCollector)
    {
        StateObjectCollection<IOperatorStateHandle> rawOperatorState =
            GetSingleAlternative(restoreStateAlternatives, "operator");
        rawOperatorState.CollectSizeStats(statsCollector);
        return RawStateInputs.Of(rawOperatorState);
    }

    private static ICloseableIterable<KeyGroupStatePartitionStreamProvider> GetRawKeyedStateInputs(
        IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> restoreStateAlternatives,
        StateObjectSizeStatsCollector statsCollector)
    {
        StateObjectCollection<IKeyedStateHandle> rawKeyedState =
            GetSingleAlternative(restoreStateAlternatives, "keyed");
        KeyGroupsStateHandle[] keyGroupsStateHandles = rawKeyedState
            .Select(handle => handle as KeyGroupsStateHandle
                ?? throw StateUtil.NewUnexpectedStateHandleException(
                    typeof(KeyGroupsStateHandle), handle.GetType()))
            .ToArray();
        rawKeyedState.CollectSizeStats(statsCollector);
        return RawStateInputs.Of(keyGroupsStateHandles);
    }

    private static StateObjectCollection<T> GetSingleAlternative<T>(
        IReadOnlyList<StateObjectCollection<T>> restoreStateAlternatives, string kind)
        where T : class, IStateObject =>
        // TODO currently this does not support local state recovery, so we expect there is only one handle.
        restoreStateAlternatives.Count == 1
            ? restoreStateAlternatives[0]
            : throw new InvalidOperationException(
                $"Local recovery is currently not implemented for raw {kind} state, but found state "
                    + "alternative.");

    private sealed class KeyedStateBackendCreator(
        StreamTaskStateInitializerImpl initializer,
        string operatorIdentifierText,
        PrioritizedOperatorSubtaskState prioritizedOperatorSubtaskStates,
        CloseableRegistry backendCloseableRegistry,
        IMetricGroup metricGroup,
        double managedMemoryFraction,
        StateObjectSizeStatsCollector statsCollector)
        : ITypeSerializerVisitor<ICheckpointableKeyedStateBackend>
    {
        public ICheckpointableKeyedStateBackend Visit<TKey>(TypeSerializer<TKey> keySerializer)
        {
            IEnvironment environment = initializer._environment;
            ITaskInfo taskInfo = environment.TaskInfo;
            KeyGroupRange keyGroupRange = KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(
                taskInfo.MaxNumberOfParallelSubtasks,
                taskInfo.NumberOfParallelSubtasks,
                taskInfo.IndexOfThisSubtask);

            return CreateAndRestore<ICheckpointableKeyedStateBackend<TKey>, IKeyedStateHandle>(
                (stateHandles, cancelStreamRegistryForRestore) =>
                    initializer._stateBackend.CreateKeyedStateBackend(
                        new KeyedStateBackendParameters<TKey>(
                            environment.ExecutionConfig,
                            environment.JobID,
                            operatorIdentifierText,
                            keySerializer,
                            taskInfo.MaxNumberOfParallelSubtasks,
                            keyGroupRange,
                            initializer._ttlTimeProvider,
                            metricGroup,
                            stateHandles,
                            cancelStreamRegistryForRestore,
                            managedMemoryFraction)),
                prioritizedOperatorSubtaskStates.PrioritizedManagedKeyedState,
                backendCloseableRegistry,
                "keyed state backend for " + operatorIdentifierText,
                statsCollector);
        }
    }

    private sealed class TimeServiceManagerCreator(
        StreamTaskStateInitializerImpl initializer,
        ICheckpointableKeyedStateBackend keyedStatedBackend,
        IProcessingTimeService processingTimeService,
        IEnumerable<KeyGroupStatePartitionStreamProvider> restoredRawKeyedStateTimers)
        : ITypeSerializerVisitor<IInternalTimeServiceManager>
    {
        public IInternalTimeServiceManager Visit<TKey>(TypeSerializer<TKey> keySerializer) =>
            initializer._timeServiceManagerProvider.Create(
                initializer._environment.MetricGroup.IOMetricGroup,
                keyedStatedBackend,
                keyedStatedBackend.KeyGroupRange,
                (IKeyContext<TKey>)keyedStatedBackend,
                processingTimeService,
                restoredRawKeyedStateTimers,
                initializer._cancellationContext);
    }

    // =================================================================================================

    private sealed record StreamOperatorStateContextImpl(
        long? RestoredCheckpointId,
        IOperatorStateBackend OperatorStateBackend,
        TypeSerializer? KeySerializer,
        ICheckpointableKeyedStateBackend? KeyedStateBackend,
        IInternalTimeServiceManager? InternalTimerServiceManager,
        ICloseableIterable<StatePartitionStreamProvider> RawOperatorStateInputs,
        ICloseableIterable<KeyGroupStatePartitionStreamProvider> RawKeyedStateInputs)
        : IStreamOperatorStateContext;
}
