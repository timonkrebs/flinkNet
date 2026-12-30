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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>A <see cref="AbstractKeyedStateBackend{TKey}"/> that keeps state in memory and will serialize
/// state to streams provided by a <see cref="ICheckpointStreamFactory"/> upon checkpointing.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
public sealed class HeapKeyedStateBackend<TKey> : AbstractKeyedStateBackend<TKey>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(HeapKeyedStateBackend<>));

    /// <summary>Map of registered Key/Value states.</summary>
    private readonly IDictionary<string, StateTable<TKey>> _registeredKVStates;

    /// <summary>The snapshot strategy for this backend.</summary>
    private readonly HeapSnapshotStrategy<TKey> _checkpointStrategy;

    private readonly SnapshotExecutionType _snapshotExecutionType;

    /// <summary>Factory for state that is organized as priority queue.</summary>
    private readonly HeapPriorityQueuesManager _priorityQueuesManager;

    internal HeapKeyedStateBackend(
        TypeSerializer<TKey> keySerializer,
        ExecutionConfig executionConfig,
        ITtlTimeProvider ttlTimeProvider,
        CloseableRegistry cancelStreamRegistry,
        IDictionary<string, StateTable<TKey>> registeredKVStates,
        HeapPriorityQueuesManager priorityQueuesManager,
        HeapSnapshotStrategy<TKey> checkpointStrategy,
        SnapshotExecutionType snapshotExecutionType,
        IInternalKeyContext<TKey> keyContext)
        : base(keySerializer, executionConfig, ttlTimeProvider, cancelStreamRegistry, keyContext)
    {
        _registeredKVStates = registeredKVStates;
        _priorityQueuesManager = priorityQueuesManager;
        _checkpointStrategy = checkpointStrategy;
        _snapshotExecutionType = snapshotExecutionType;
        Log.LogInformation("Initializing heap keyed state backend with stream factory.");
    }

    // ------------------------------------------------------------------------
    //  state backend operations
    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public override IKeyGroupedInternalPriorityQueue<T> Create<T>(
        string stateName, TypeSerializer<T> byteOrderedElementSerializer) =>
        _priorityQueuesManager.CreateOrUpdate(stateName, byteOrderedElementSerializer);

    private StateTable<TKey, TNamespace, TValue> TryRegisterStateTable<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDesc,
        IStateSnapshotTransformFactory<TValue>? snapshotTransformFactory)
        where TState : IState
    {
        var newMetaInfo = new RegisteredKeyValueStateBackendMetaInfo<TNamespace, TValue>(
            stateDesc.Type,
            stateDesc.Name,
            namespaceSerializer,
            stateDesc.GetSerializer(),
            snapshotTransformFactory);
        StateTable<TKey, TNamespace, TValue> stateTable =
            _registeredKVStates.TryGetValue(stateDesc.Name, out StateTable<TKey>? registeredTable)
                ? UpdateRestoredStateTable(registeredTable, stateDesc, newMetaInfo)
                : new CopyOnWriteStateTable<TKey, TNamespace, TValue>(KeyContext, newMetaInfo, KeySerializer);
        _registeredKVStates[stateDesc.Name] = stateTable;
        return stateTable;
    }

    /// <summary>Checks the serializers of restored state, and converts the state if it has another type
    /// now.</summary>
    private StateTable<TKey, TNamespace, TValue> UpdateRestoredStateTable<TNamespace, TState, TValue>(
        StateTable<TKey> registeredTable,
        StateDescriptor<TState, TValue> stateDesc,
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TValue> newMetaInfo)
        where TState : IState
    {
        RegisteredKeyValueStateBackendMetaInfo restoredKvMetaInfo = registeredTable.UntypedMetaInfo;

        // fetch current serializer now because if it is incompatible, we can't access
        // it anymore to improve the error message
        TypeSerializer previousNamespaceSerializer = restoredKvMetaInfo.UntypedNamespaceSerializer;
        if (!restoredKvMetaInfo.TryUpdateNamespaceSerializer(newMetaInfo.NamespaceSerializer))
        {
            throw new StateMigrationException(
                $"For heap backends, the new namespace serializer ({newMetaInfo.NamespaceSerializer}) must "
                    + $"be compatible with the old namespace serializer ({previousNamespaceSerializer}).");
        }

        restoredKvMetaInfo.CheckStateMetaInfo(stateDesc);

        // fetch current serializer now because if it is incompatible, we can't access
        // it anymore to improve the error message
        TypeSerializer previousStateSerializer = restoredKvMetaInfo.UntypedStateSerializer;
        if (registeredTable is StateTable<TKey, TNamespace, TValue> stateTable)
        {
            RegisteredKeyValueStateBackendMetaInfo<TNamespace, TValue> metaInfo = stateTable.MetaInfo;
            metaInfo.StateSnapshotTransformFactory = newMetaInfo.StateSnapshotTransformFactory;
            if (!metaInfo.UpdateStateSerializer(newMetaInfo.StateSerializer).IsIncompatible())
            {
                stateTable.MetaInfo = metaInfo;
                return stateTable;
            }
        }
        else if (registeredTable.ConvertTo(newMetaInfo, TtlTimeProvider) is { } convertedTable)
        {
            // State migration without another type will be performed automatically during checkpoint.
            Log.LogInformation(
                "Performed state migration for state {StateDescriptor} because the state serializer has been "
                    + "changed from {PreviousSerializer} to {NewSerializer}.",
                stateDesc,
                previousStateSerializer,
                newMetaInfo.StateSerializer);
            return convertedTable;
        }
        throw new StateMigrationException(
            $"For heap backends, the new state serializer ({newMetaInfo.StateSerializer}) must not be "
                + $"incompatible with the old state serializer ({previousStateSerializer}).");
    }

    /// <inheritdoc/>
    public override IEnumerable<TKey> GetKeys<TNamespace>(string state, TNamespace ns) =>
        _registeredKVStates.TryGetValue(state, out StateTable<TKey>? table) ? table.GetKeys(ns) : [];

    /// <inheritdoc/>
    public override IEnumerable<TKey> GetKeys<TNamespace>(IReadOnlyList<string> states, TNamespace ns)
    {
        List<StateTable<TKey>> tables =
            [.. states.Where(_registeredKVStates.ContainsKey).Select(state => _registeredKVStates[state])];

        // This ensures key deduplication across all table entry keys
        return tables.SelectMany((table, i) =>
            table.GetKeys(ns).Where(
                key => !tables.Take(i).Any(earlierTable => earlierTable.ContainsKey(key, ns))));
    }

    /// <inheritdoc/>
    public override IEnumerable<(TKey Key, TNamespace Namespace)> GetKeysAndNamespaces<TNamespace>(
        string state) =>
        _registeredKVStates.TryGetValue(state, out StateTable<TKey>? table)
            ? table.GetKeysAndNamespaces<TNamespace>()
            : [];

    /// <inheritdoc/>
    public override string BackendTypeIdentifier => StateBackendLoader.HashMapStateBackendName;

    /// <inheritdoc/>
    public override IInternalKvState<TKey, TNamespace, TValue>
        CreateOrUpdateInternalState<TNamespace, TState, TValue>(
            TypeSerializer<TNamespace> namespaceSerializer,
            StateDescriptor<TState, TValue> stateDesc,
            IStateSnapshotTransformFactory? snapshotTransformFactory = null)
    {
        IStateSnapshotTransformFactory? stateTransformFactory = snapshotTransformFactory is null
            ? null
            : stateDesc.Accept(new SnapshotTransformFactoryCreator(snapshotTransformFactory));
        StateTable<TKey, TNamespace, TValue> stateTable = TryRegisterStateTable(
            namespaceSerializer, stateDesc, (IStateSnapshotTransformFactory<TValue>?)stateTransformFactory);
        return (IInternalKvState<TKey, TNamespace, TValue>)stateDesc.Accept(
            new StateCreator<TNamespace>(stateTable));
    }

    private static FlinkRuntimeException NewStateNotSupportedException(StateDescriptor stateDesc) =>
        new($"State {stateDesc.GetType()} is not supported by {typeof(HeapKeyedStateBackend<TKey>)}");

    /// <inheritdoc/>
    public override IRunnableFuture<SnapshotResult<IKeyedStateHandle>> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions) =>
        new SnapshotStrategyRunner<IKeyedStateHandle, HeapSnapshotResources<TKey>>(
                "Heap backend snapshot", _checkpointStrategy, CancelStreamRegistry, _snapshotExecutionType)
            .Snapshot(checkpointId, timestamp, streamFactory, checkpointOptions);

    /// <inheritdoc/>
    public override SavepointResources<TKey> Savepoint() =>
        new(_checkpointStrategy.SyncPrepareResources(checkpointId: 0), _snapshotExecutionType);

    /// <inheritdoc/>
    public override void ApplyToAllKeys<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor,
        IKeyedStateFunction<TKey, TState> function)
    {
        // we copy the keys into list to avoid the concurrency problem
        // when state.Clear() is invoked in function.Process().
        List<TKey> keys = [.. GetKeys(stateDescriptor.Name, ns)];
        TState state = GetPartitionedState(ns, namespaceSerializer, stateDescriptor);
        foreach (TKey key in keys)
        {
            SetCurrentKey(key);
            function.Process(key, state);
        }
    }

    public override string ToString() => "HeapKeyedStateBackend";

    /// <summary>Returns the total number of state entries across all keys/namespaces.</summary>
    public override int NumKeyValueStateEntries() => _registeredKVStates.Values.Sum(state => state.Count);

    /// <summary>Returns the total number of state entries across all keys for the given namespace.</summary>
    internal int NumKeyValueStateEntries(object ns) =>
        _registeredKVStates.Values.Sum(state => state.CountOfNamespace(ns));

    /// <summary>Creates the state for a table.</summary>
    private sealed class StateCreator<TNamespace>(StateTable<TKey> table) : IStateDescriptorVisitor<IState>
    {
        public IState VisitValue<T>(ValueStateDescriptor<T> descriptor) =>
            new HeapValueState<TKey, TNamespace, T>((StateTable<TKey, TNamespace, T>)table);

        public IState VisitList<T>(ListStateDescriptor<T> descriptor) =>
            new HeapListState<TKey, TNamespace, T>((StateTable<TKey, TNamespace, IList<T>>)table);

        public IState VisitMap<TUserKey, TUserValue>(MapStateDescriptor<TUserKey, TUserValue> descriptor)
            where TUserKey : notnull =>
            new HeapMapState<TKey, TNamespace, TUserKey, TUserValue>(
                (StateTable<TKey, TNamespace, IDictionary<TUserKey, TUserValue>>)table);

        public IState VisitReducing<T>(ReducingStateDescriptor<T> descriptor) =>
            new HeapReducingState<TKey, TNamespace, T>(
                (StateTable<TKey, TNamespace, T>)table, descriptor.ReduceFunction);

        public IState VisitAggregating<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> descriptor) =>
            new HeapAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>(
                (StateTable<TKey, TNamespace, TAcc>)table, descriptor.AggregateFunction);

        public IState VisitOther(StateDescriptor descriptor) =>
            throw NewStateNotSupportedException(descriptor);
    }

    /// <summary>Creates the factory for a whole list or map from the one for its elements.</summary>
    private sealed class SnapshotTransformFactoryCreator(
        IStateSnapshotTransformFactory snapshotTransformFactory)
        : IStateDescriptorVisitor<IStateSnapshotTransformFactory>
    {
        public IStateSnapshotTransformFactory VisitValue<T>(ValueStateDescriptor<T> descriptor) =>
            snapshotTransformFactory;

        public IStateSnapshotTransformFactory VisitList<T>(ListStateDescriptor<T> descriptor) =>
            new StateSnapshotTransformers.ListStateSnapshotTransformFactory<T>(
                (IStateSnapshotTransformFactory<T>)snapshotTransformFactory);

        public IStateSnapshotTransformFactory VisitMap<TUserKey, TUserValue>(
            MapStateDescriptor<TUserKey, TUserValue> descriptor)
            where TUserKey : notnull =>
            new StateSnapshotTransformers.MapStateSnapshotTransformFactory<TUserKey, TUserValue>(
                (IStateSnapshotTransformFactory<TUserValue>)snapshotTransformFactory);

        public IStateSnapshotTransformFactory VisitReducing<T>(ReducingStateDescriptor<T> descriptor) =>
            snapshotTransformFactory;

        public IStateSnapshotTransformFactory VisitAggregating<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> descriptor) => snapshotTransformFactory;

        public IStateSnapshotTransformFactory VisitOther(StateDescriptor descriptor) =>
            throw NewStateNotSupportedException(descriptor);
    }
}
