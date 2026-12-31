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
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Base implementation of <see cref="IKeyedStateBackend{TKey}"/>. The state can be checkpointed to streams
/// using <see cref="Snapshot"/>.
///
/// <para>PORT NOTE: queryable state, the metrics about the latency and size of state, and Java's copy
/// constructor for the state backends that write a changelog are missing.</para>
/// </summary>
/// <typeparam name="TKey">Type of the key by which state is keyed.</typeparam>
public abstract class AbstractKeyedStateBackend<TKey>
    : ICheckpointableKeyedStateBackend<TKey>, ITestableKeyedStateBackend<TKey>, IInternalCheckpointListener
{
    /// <summary>Listeners to changes of (<see cref="KeyContext"/>).</summary>
    private readonly List<IKeySelectionListener<TKey>> _keySelectionListeners = [];

    /// <summary>So that we can give out state when the user uses the same key.</summary>
    private readonly Dictionary<string, IState> _keyValueStatesByName = [];

    private readonly ExecutionConfig _executionConfig;

    /// <summary>For caching the last accessed partitioned state.</summary>
    private string? _lastName;

    private IState? _lastState;

    protected AbstractKeyedStateBackend(
        TypeSerializer<TKey> keySerializer,
        ExecutionConfig executionConfig,
        ITtlTimeProvider ttlTimeProvider,
        CloseableRegistry cancelStreamRegistry,
        IInternalKeyContext<TKey> keyContext)
    {
        ArgumentNullException.ThrowIfNull(keySerializer);
        ArgumentNullException.ThrowIfNull(executionConfig);
        ArgumentNullException.ThrowIfNull(ttlTimeProvider);
        ArgumentNullException.ThrowIfNull(cancelStreamRegistry);
        ArgumentNullException.ThrowIfNull(keyContext);
        NumberOfKeyGroups = keyContext.NumberOfKeyGroups;
        KeyGroupRange = keyContext.KeyGroupRange;
        if (NumberOfKeyGroups < 1)
        {
            throw new ArgumentException("NumberOfKeyGroups must be a positive number");
        }
        if (NumberOfKeyGroups < KeyGroupRange.NumberOfKeyGroups)
        {
            throw new ArgumentException(
                "The total number of key groups must be at least the number in the key group range assigned "
                    + $"to this backend. The total number of key groups: {NumberOfKeyGroups}, the number in "
                    + $"key groups in range: {KeyGroupRange.NumberOfKeyGroups}");
        }
        KeySerializer = keySerializer;
        _executionConfig = executionConfig;
        TtlTimeProvider = ttlTimeProvider;
        CancelStreamRegistry = cancelStreamRegistry;
        KeyContext = keyContext;
    }

    /// <inheritdoc/>
    public TypeSerializer<TKey> KeySerializer { get; }

    /// <summary>The number of key-groups aka max parallelism.</summary>
    public int NumberOfKeyGroups { get; }

    /// <summary>Range of key-groups for which this backend is responsible.</summary>
    public KeyGroupRange KeyGroupRange { get; }

    /// <summary>The key context for this backend.</summary>
    public IInternalKeyContext<TKey> KeyContext { get; }

    /// <summary>Registry for all opened streams, so they can be closed if the task using this backend is
    /// closed.</summary>
    protected CloseableRegistry CancelStreamRegistry { get; }

    protected ITtlTimeProvider TtlTimeProvider { get; }

    /// <inheritdoc/>
    public abstract string BackendTypeIdentifier { get; }

    /// <inheritdoc/>
    public virtual bool IsSafeToReuseKVState => false;

    /// <summary>
    /// Closes the open streams of all snapshots that are still running. Another thread can call this method.
    ///
    /// <para>In Java, this is <c>close()</c>, while <see cref="Dispose()"/> is <c>dispose()</c>.</para>
    /// </summary>
    public void Close() => CancelStreamRegistry.Dispose();

    /// <summary>Closes the state backend, releasing all internal resources, but does not delete any
    /// persistent checkpoint data.</summary>
    public virtual void Dispose()
    {
        IOUtils.CloseQuietly(CancelStreamRegistry);
        _lastName = null;
        _lastState = null;
        _keyValueStatesByName.Clear();
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc/>
    public TKey? CurrentKey => KeyContext.CurrentKey;

    /// <inheritdoc/>
    public bool HasCurrentKey => KeyContext.CurrentKeyGroupIndex >= 0;

    /// <summary>The key-group to which the current key belongs.</summary>
    public int CurrentKeyGroupIndex => KeyContext.CurrentKeyGroupIndex;

    /// <inheritdoc/>
    public void SetCurrentKey(TKey newKey)
    {
        NotifyKeySelected(newKey);
        KeyContext.SetCurrentKey(newKey);
        KeyContext.SetCurrentKeyGroupIndex(
            KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(
                KeyContext.CurrentKeyHashCode, NumberOfKeyGroups));
    }

    /// <inheritdoc/>
    public void SetCurrentKeyAndKeyGroup(TKey newKey, int newKeyGroupIndex)
    {
        NotifyKeySelected(newKey);
        KeyContext.SetCurrentKey(newKey);
        KeyContext.SetCurrentKeyGroupIndex(newKeyGroupIndex);
    }

    private void NotifyKeySelected(TKey newKey)
    {
        // we prefer a for-loop over other iteration schemes for performance reasons here.
        for (int i = 0; i < _keySelectionListeners.Count; ++i)
        {
            _keySelectionListeners[i].KeySelected(newKey);
        }
    }

    /// <inheritdoc/>
    public void RegisterKeySelectionListener(IKeySelectionListener<TKey> listener) =>
        _keySelectionListeners.Add(listener);

    /// <inheritdoc/>
    public bool DeregisterKeySelectionListener(IKeySelectionListener<TKey> listener) =>
        _keySelectionListeners.Remove(listener);

    /// <inheritdoc/>
    public abstract IEnumerable<TKey> GetKeys<TNamespace>(string state, TNamespace ns);

    /// <inheritdoc/>
    public abstract IEnumerable<TKey> GetKeys<TNamespace>(IReadOnlyList<string> states, TNamespace ns);

    /// <inheritdoc/>
    public abstract IEnumerable<(TKey Key, TNamespace Namespace)> GetKeysAndNamespaces<TNamespace>(
        string state);

    /// <inheritdoc/>
    public virtual void ApplyToAllKeys<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor,
        IKeyedStateFunction<TKey, TState> function)
        where TState : IState
    {
        IEnumerable<TKey> keys = GetKeys(stateDescriptor.Name, ns);
        TState state = GetPartitionedState(ns, namespaceSerializer, stateDescriptor);
        foreach (TKey key in keys)
        {
            SetCurrentKey(key);
            function.Process(key, state);
        }
    }

    /// <inheritdoc/>
    public abstract IInternalKvState<TKey, TNamespace, TValue>
        CreateOrUpdateInternalState<TNamespace, TState, TValue>(
            TypeSerializer<TNamespace> namespaceSerializer,
            StateDescriptor<TState, TValue> stateDesc,
            IStateSnapshotTransformFactory? snapshotTransformFactory = null)
        where TState : IState;

    /// <inheritdoc/>
    public abstract IKeyGroupedInternalPriorityQueue<T> Create<T>(
        string stateName, TypeSerializer<T> byteOrderedElementSerializer)
        where T : class, IHeapPriorityQueueElement, IPriorityComparable<T>, IKeyed;

    /// <inheritdoc/>
    public TState GetOrCreateKeyedState<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer, StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState
    {
        ArgumentNullException.ThrowIfNull(namespaceSerializer);

        if (!_keyValueStatesByName.TryGetValue(stateDescriptor.Name, out IState? kvState))
        {
            if (!stateDescriptor.IsSerializerInitialized)
            {
                stateDescriptor.InitializeSerializerUnlessSet(_executionConfig);
            }
            kvState = TtlStateFactory.CreateStateAndWrapWithTtlIfEnabled(
                namespaceSerializer, stateDescriptor, this, TtlTimeProvider);
            _keyValueStatesByName.Add(stateDescriptor.Name, kvState);
        }
        return CastState<TNamespace, TState, TValue>(kvState, stateDescriptor, out _);
    }

    /// <summary>
    /// Creates or retrieves a partitioned state backed by this state backend.
    ///
    /// <para>TODO: NOTE: This method does a lot of work caching / retrieving states just to update the
    /// namespace. This method should be removed for the sake of namespaces being lazily fetched from the
    /// keyed state backend, or being set on the state directly.</para>
    /// </summary>
    /// <inheritdoc cref="IKeyedStateBackend.GetPartitionedState"/>
    public TState GetPartitionedState<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState
    {
        if (ns is null)
        {
            throw new ArgumentNullException(nameof(ns), "Namespace");
        }

        if (_lastName != stateDescriptor.Name)
        {
            _lastState = _keyValueStatesByName.GetValueOrDefault(stateDescriptor.Name)
                ?? GetOrCreateKeyedState(namespaceSerializer, stateDescriptor);
            _lastName = stateDescriptor.Name;
        }
        TState state = CastState(
            _lastState!, stateDescriptor, out IInternalKvState<TKey, TNamespace, TValue> kvState);
        kvState.SetCurrentNamespace(ns);
        return state;
    }

    /// <summary>
    /// Checks that a state has the type of its descriptor.
    ///
    /// <para>PORT NOTE: Java does not check the types of the values. It fails later, if at all.</para>
    /// </summary>
    private static TState CastState<TNamespace, TState, TValue>(
        IState state,
        StateDescriptor<TState, TValue> stateDescriptor,
        out IInternalKvState<TKey, TNamespace, TValue> kvState)
        where TState : IState
    {
        if (state is TState typedState and IInternalKvState<TKey, TNamespace, TValue> typedKvState)
        {
            kvState = typedKvState;
            return typedState;
        }
        throw new InvalidOperationException(
            $"The state '{stateDescriptor.Name}' has already been registered as another kind of state, or "
                + $"with other types: {state.GetType()} is not a {typeof(TState)} with namespaces of the "
                + $"type {typeof(TNamespace)}.");
    }

    /// <inheritdoc/>
    public abstract IRunnableFuture<SnapshotResult<IKeyedStateHandle>> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions);

    /// <inheritdoc/>
    public abstract SavepointResources<TKey> Savepoint();

    /// <inheritdoc/>
    public virtual void NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointAborted(long checkpointId)
    {
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointSubsumed(long checkpointId)
    {
    }

    /// <summary>The number of states that were created.</summary>
    internal int NumKeyValueStatesByName => _keyValueStatesByName.Count;

    /// <inheritdoc/>
    public abstract int NumKeyValueStateEntries();

    // TODO remove this once heap-based timers are working with RocksDB incremental snapshots!
    public virtual bool RequiresLegacySynchronousTimerSnapshots(ISnapshotType checkpointType) => false;
}
