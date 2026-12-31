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

using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.State;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>Default implementation of <see cref="IOperatorStateStore"/> that provides the ability to make
/// snapshots.</summary>
[Internal]
public sealed class DefaultOperatorStateBackend : IOperatorStateBackend
{
    /// <summary>The default namespace for state in cases where no state name is provided</summary>
    public const string DefaultOperatorStateName = "_default_";

    /// <summary>Map for all registered operator states. Maps state name -> state</summary>
    private readonly IDictionary<string, PartitionableListState> _registeredOperatorStates;

    /// <summary>Map for all registered operator broadcast states. Maps state name -> state</summary>
    private readonly IDictionary<string, HeapBroadcastState> _registeredBroadcastStates;

    /// <summary>
    /// The names of already accessed states.
    ///
    /// <para>In contrast to <see cref="_registeredOperatorStates"/> which may be repopulated with restored
    /// state, this set is always empty at the beginning.</para>
    /// </summary>
    private readonly HashSet<string> _accessedStateNames = [];

    /// <summary>CloseableRegistry to participate in the tasks lifecycle.</summary>
    private readonly CloseableRegistry _closeStreamOnCancelRegistry;

    private readonly ISnapshotStrategyRunner<IOperatorStateHandle> _snapshotStrategyRunner;

    internal DefaultOperatorStateBackend(
        ExecutionConfig executionConfig,
        CloseableRegistry closeStreamOnCancelRegistry,
        IDictionary<string, PartitionableListState> registeredOperatorStates,
        IDictionary<string, HeapBroadcastState> registeredBroadcastStates,
        ISnapshotStrategyRunner<IOperatorStateHandle> snapshotStrategyRunner)
    {
        ExecutionConfig = executionConfig;
        _closeStreamOnCancelRegistry = closeStreamOnCancelRegistry;
        _registeredOperatorStates = registeredOperatorStates;
        _registeredBroadcastStates = registeredBroadcastStates;
        _snapshotStrategyRunner = snapshotStrategyRunner;
    }

    /// <summary>The execution configuration.</summary>
    public ExecutionConfig ExecutionConfig { get; }

    /// <inheritdoc/>
    public ISet<string> GetRegisteredStateNames() => _registeredOperatorStates.Keys.ToHashSet();

    /// <inheritdoc/>
    public ISet<string> GetRegisteredBroadcastStateNames() => _registeredBroadcastStates.Keys.ToHashSet();

    /// <inheritdoc/>
    public void Close() => _closeStreamOnCancelRegistry.Dispose();

    /// <inheritdoc/>
    public void Dispose()
    {
        IOUtils.CloseQuietly(_closeStreamOnCancelRegistry);
        _registeredOperatorStates.Clear();
        _registeredBroadcastStates.Clear();
    }

    // -------------------------------------------------------------------------------------------
    //  State access methods
    // -------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
        MapStateDescriptor<TKey, TValue> stateDescriptor)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(stateDescriptor);
        string name = stateDescriptor.Name;
        _registeredBroadcastStates.TryGetValue(name, out HeapBroadcastState? registeredState);
        if (_accessedStateNames.Contains(name) && registeredState is not null)
        {
            return registeredState as HeapBroadcastState<TKey, TValue>
                ?? throw NewOtherTypeException(registeredState.UntypedStateMetaInfo, stateDescriptor);
        }
        CheckNameNotUsed(name, _registeredOperatorStates, "list");

        stateDescriptor.InitializeSerializerUnlessSet(ExecutionConfig);
        var newMetaInfo = new RegisteredBroadcastStateBackendMetaInfo<TKey, TValue>(
            name,
            OperatorStateMode.Broadcast,
            stateDescriptor.GetKeySerializer(),
            stateDescriptor.GetValueSerializer());
        HeapBroadcastState<TKey, TValue>? broadcastState;
        if (registeredState is null)
        {
            broadcastState = new HeapBroadcastState<TKey, TValue>(newMetaInfo);
        }
        else
        {
            // has restored state; check compatibility of new state access
            string previousSerializers = registeredState.UntypedStateMetaInfo.ToString()!;
            broadcastState = registeredState as HeapBroadcastState<TKey, TValue>;
            if (broadcastState is null)
            {
                broadcastState = registeredState.ConvertTo(newMetaInfo);
            }
            else if (broadcastState.StateMetaInfo.UpdateKeySerializer(
                newMetaInfo.KeySerializer).IsIncompatible()
                || broadcastState.StateMetaInfo.UpdateValueSerializer(
                    newMetaInfo.ValueSerializer).IsIncompatible())
            {
                broadcastState = null;
            }
            if (broadcastState is null)
            {
                throw new StateMigrationException(
                    "The new key and value serializers for broadcast state must not be incompatible with the "
                        + $"old ones (new: {newMetaInfo}, old: {previousSerializers}).");
            }
        }
        _registeredBroadcastStates[name] = broadcastState;
        _accessedStateNames.Add(name);
        return broadcastState;
    }

    /// <inheritdoc/>
    public IListState<T> GetListState<T>(ListStateDescriptor<T> stateDescriptor) =>
        GetListState(stateDescriptor, OperatorStateMode.SplitDistribute);

    /// <inheritdoc/>
    public IListState<T> GetUnionListState<T>(ListStateDescriptor<T> stateDescriptor) =>
        GetListState(stateDescriptor, OperatorStateMode.Union);

    private PartitionableListState<T> GetListState<T>(
        ListStateDescriptor<T> stateDescriptor, OperatorStateMode mode)
    {
        ArgumentNullException.ThrowIfNull(stateDescriptor);
        string name = stateDescriptor.Name;
        if (_registeredOperatorStates.TryGetValue(name, out PartitionableListState? registeredState))
        {
            OperatorStateMode actualMode = registeredState.UntypedStateMetaInfo.AssignmentMode;
            if (actualMode != mode)
            {
                throw new InvalidOperationException(
                    $"Incompatible state assignment modes. Was [{actualMode}], registered with [{mode}].");
            }
            if (_accessedStateNames.Contains(name))
            {
                return registeredState as PartitionableListState<T>
                    ?? throw NewOtherTypeException(registeredState.UntypedStateMetaInfo, stateDescriptor);
            }
        }
        CheckNameNotUsed(name, _registeredBroadcastStates, "broadcast");

        // end up here if its the first time access after execution for the
        // provided state name; check compatibility of restored state, if any
        stateDescriptor.InitializeSerializerUnlessSet(ExecutionConfig);
        var newMetaInfo =
            new RegisteredOperatorStateBackendMetaInfo<T>(name, stateDescriptor.GetElementSerializer(), mode);
        PartitionableListState<T>? partitionableListState;
        if (registeredState is null)
        {
            // no restored state for the state name; simply create new state holder
            partitionableListState = new PartitionableListState<T>(newMetaInfo);
        }
        else
        {
            // has restored state; check compatibility of new state access
            string previousSerializer = registeredState.UntypedStateMetaInfo.ToString()!;
            partitionableListState = registeredState as PartitionableListState<T>;
            if (partitionableListState is null)
            {
                partitionableListState = registeredState.ConvertTo(newMetaInfo);
            }
            else if (partitionableListState.StateMetaInfo
                .UpdatePartitionStateSerializer(newMetaInfo.PartitionStateSerializer)
                .IsIncompatible())
            {
                partitionableListState = null;
            }
            if (partitionableListState is null)
            {
                throw new StateMigrationException(
                    "The new state serializer for operator state must not be incompatible with the old one "
                        + $"(new: {newMetaInfo}, old: {previousSerializer}).");
            }
        }
        _registeredOperatorStates[name] = partitionableListState;
        _accessedStateNames.Add(name);
        return partitionableListState;
    }

    /// <summary>PORT NOTE: Java allows a list and a broadcast state with the same name, but the position of
    /// the list is then missing in a checkpoint. Restoring it fails, or fills the list with wrong elements
    /// and loses the broadcast state.</summary>
    private static void CheckNameNotUsed<T>(string name, IDictionary<string, T> otherStates, string otherKind)
    {
        if (otherStates.ContainsKey(name))
        {
            throw new InvalidOperationException(
                $"The name '{name}' is already used for a {otherKind} state. Each state of an operator needs "
                    + "its own name.");
        }
    }

    private static InvalidOperationException NewOtherTypeException(
        RegisteredStateMetaInfoBase metaInfo, StateDescriptor stateDescriptor) =>
        new($"The state '{stateDescriptor.Name}' was already accessed with another type ({metaInfo}) than"
            + $" that of {stateDescriptor}.");

    // -------------------------------------------------------------------------------------------
    //  State creating methods for state v2
    // -------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
        FlinkNet.Api.Common.State.V2.MapStateDescriptor<TKey, TValue> stateDescriptor)
        where TKey : notnull => throw DefaultKeyedStateStore.NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public FlinkNet.Api.Common.State.V2.IListState<T> GetListState<T>(
        FlinkNet.Api.Common.State.V2.ListStateDescriptor<T> stateDescriptor) =>
        throw DefaultKeyedStateStore.NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public FlinkNet.Api.Common.State.V2.IListState<T> GetUnionListState<T>(
        FlinkNet.Api.Common.State.V2.ListStateDescriptor<T> stateDescriptor) =>
        throw DefaultKeyedStateStore.NewAsyncStateNotSupportedException();

    // -------------------------------------------------------------------------------------------
    //  Snapshot
    // -------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public IRunnableFuture<SnapshotResult<IOperatorStateHandle>> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions) =>
        _snapshotStrategyRunner.Snapshot(checkpointId, timestamp, streamFactory, checkpointOptions);
}
