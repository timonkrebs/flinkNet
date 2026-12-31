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

using System.Collections;
using System.Diagnostics.CodeAnalysis;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Runtime.State.Metainfo;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// Any <see cref="StateTable{TKey, TNamespace, TState}"/> with a certain type of key.
///
/// <para>PORT NOTE: Java uses the wildcard type <c>StateTable&lt;K, ?, ?&gt;</c>, and casts the namespaces
/// and state without a check.</para>
/// </summary>
/// <typeparam name="TKey">type of key</typeparam>
public abstract class StateTable<TKey> : IStateSnapshotRestore
{
    private protected StateTable(IInternalKeyContext<TKey> keyContext, TypeSerializer<TKey> keySerializer)
    {
        ArgumentNullException.ThrowIfNull(keyContext);
        ArgumentNullException.ThrowIfNull(keySerializer);
        KeyContext = keyContext;
        KeySerializer = keySerializer;
    }

    /// <summary>The key context view on the backend. This provides information, such as the currently active
    /// key.</summary>
    protected IInternalKeyContext<TKey> KeyContext { get; }

    /// <summary>The serializer of the key.</summary>
    public TypeSerializer<TKey> KeySerializer { get; }

    /// <summary>The total number of entries in this table.</summary>
    public abstract int Count { get; }

    /// <summary>Whether this table is empty.</summary>
    public bool IsEmpty => Count == 0;

    /// <summary>The combined meta information, as
    /// <see cref="StateTable{TKey, TNamespace, TState}.MetaInfo"/>.</summary>
    internal abstract RegisteredKeyValueStateBackendMetaInfo UntypedMetaInfo { get; }

    /// <summary>Returns the keys with state in a namespace. No state can be added or removed
    /// meanwhile.</summary>
    public abstract IEnumerable<TKey> GetKeys<TNamespace>(TNamespace ns);

    /// <summary>Returns the keys of all state with their namespaces. No state can be added or removed
    /// meanwhile.</summary>
    public abstract IEnumerable<(TKey Key, TNamespace Namespace)> GetKeysAndNamespaces<TNamespace>();

    /// <summary>Returns whether this table contains state for the composite of given key and
    /// namespace.</summary>
    public abstract bool ContainsKey<TNamespace>(TKey key, TNamespace ns);

    /// <summary>The number of entries with a certain namespace.</summary>
    internal abstract int CountOfNamespace(object ns);

    /// <summary>Creates a table with the state of this one, which has another type then. See
    /// <see cref="RestoredStateConverter"/>. Returns null if this is not possible.</summary>
    /// <param name="metaInfo">The meta information of the new table. Its namespaces have the same
    /// type.</param>
    /// <param name="ttlTimeProvider">The current time for state that expires from now on.</param>
    internal abstract StateTable<TKey, TNamespace, TState>? ConvertTo<TNamespace, TState>(
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo,
        ITtlTimeProvider ttlTimeProvider);

    /// <inheritdoc/>
    public abstract IStateSnapshot StateSnapshot();

    /// <inheritdoc/>
    public abstract IStateSnapshotKeyGroupReader KeyGroupReader(int readVersionHint);

    /// <summary>Creates a reader for the state of a checkpoint.</summary>
    /// <param name="metaInfoSnapshot">The meta information of the state in this checkpoint.</param>
    internal abstract IStateSnapshotKeyGroupReader KeyGroupReader(StateMetaInfoSnapshot metaInfoSnapshot);

    /// <summary>Creates a reader for the state of a savepoint.</summary>
    /// <param name="metaInfoSnapshot">The meta information of the state in this savepoint.</param>
    /// <param name="keySerializer">The serializer of the key in this savepoint.</param>
    /// <param name="keyGroupPrefixBytes">The number of bytes of a key group.</param>
    internal abstract ISavepointEntryReader SavepointEntryReader(
        StateMetaInfoSnapshot metaInfoSnapshot, TypeSerializer<TKey> keySerializer, int keyGroupPrefixBytes);
}

/// <summary>Base class for state tables. Accesses to state are typically scoped by the currently active key,
/// as provided through the <see cref="IInternalKeyContext{TKey}"/>.</summary>
/// <typeparam name="TKey">type of key</typeparam>
/// <typeparam name="TNamespace">type of namespace</typeparam>
/// <typeparam name="TState">type of state</typeparam>
public abstract class StateTable<TKey, TNamespace, TState>
    : StateTable<TKey>, IEnumerable<IStateEntry<TKey, TNamespace, TState>>
{
    private readonly KeyGroupRange _keyGroupRange;

    /// <summary>Map for holding the actual state objects. The outer array represents the key-groups. All
    /// array positions will be initialized with an empty state map.</summary>
    private readonly StateMap<TKey, TNamespace, TState>[] _keyGroupedStateMaps;

    private RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> _metaInfo;

    /// <summary>Creates a new, empty table.</summary>
    /// <param name="keyContext">the key context provides the key scope for all put/get/delete
    /// operations.</param>
    /// <param name="metaInfo">the meta information, including the type serializer for state
    /// copy-on-write.</param>
    /// <param name="keySerializer">the serializer of the key.</param>
    protected StateTable(
        IInternalKeyContext<TKey> keyContext,
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo,
        TypeSerializer<TKey> keySerializer)
        : base(keyContext, keySerializer)
    {
        ArgumentNullException.ThrowIfNull(metaInfo);
        _metaInfo = metaInfo;
        _keyGroupRange = keyContext.KeyGroupRange;
        _keyGroupedStateMaps = new StateMap<TKey, TNamespace, TState>[_keyGroupRange.NumberOfKeyGroups];
        for (int i = 0; i < _keyGroupedStateMaps.Length; i++)
        {
            _keyGroupedStateMaps[i] = CreateStateMap();
        }
    }

    protected abstract StateMap<TKey, TNamespace, TState> CreateStateMap();

    /// <inheritdoc/>
    public abstract override IIterableStateSnapshot<TKey, TNamespace, TState> StateSnapshot();

    // Main interface methods of StateTable -------------------------------------------------------

    /// <summary>The total number of entries in this table. This is the sum of both sub-tables.</summary>
    public override int Count
    {
        get
        {
            int count = 0;
            foreach (StateMap<TKey, TNamespace, TState> stateMap in _keyGroupedStateMaps)
            {
                count += stateMap.Count;
            }
            return count;
        }
    }

    /// <summary>Gets the state of the mapping for the composite of active key and given namespace.</summary>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="state">the state of the mapping with the specified key/namespace composite key.</param>
    /// <returns>whether a mapping for the specified key is found.</returns>
    public bool TryGetValue(TNamespace ns, [MaybeNullWhen(false)] out TState state) =>
        GetMapForCurrentKey(ns).TryGetValue(
            KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns, out state);

    /// <summary>Returns whether this table contains a mapping for the composite of active key and given
    /// namespace.</summary>
    /// <param name="ns">the namespace in the composite key to search for. Not null.</param>
    public bool ContainsKey(TNamespace ns) =>
        GetMapForCurrentKey(ns).ContainsKey(KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns);

    /// <summary>Maps the composite of active key and given namespace to the specified state.</summary>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="state">the state. Not null.</param>
    public void Put(TNamespace ns, TState state) =>
        GetMapForCurrentKey(ns).Put(KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns, state);

    /// <summary>Removes the mapping for the composite of active key and given namespace. This method should
    /// be preferred over <see cref="TryRemove"/> when the caller is not interested in the old
    /// state.</summary>
    /// <param name="ns">the namespace of the mapping to remove. Not null.</param>
    public void Remove(TNamespace ns) =>
        GetMapForCurrentKey(ns).Remove(KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns);

    /// <summary>Removes the mapping for the composite of active key and given namespace, returning the state
    /// that was found under the entry.</summary>
    /// <param name="ns">the namespace of the mapping to remove. Not null.</param>
    /// <param name="state">the state of the removed mapping.</param>
    /// <returns>whether a mapping for the specified key was found.</returns>
    public bool TryRemove(TNamespace ns, [MaybeNullWhen(false)] out TState state) =>
        GetMapForCurrentKey(ns).TryRemove(
            KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns, out state);

    /// <summary>
    /// Applies the given <see cref="IStateTransformationFunction{TState, T}"/> to the state, using the given
    /// value as second input argument. The result is then stored as the new state. This function is basically
    /// an optimization for get-update-put pattern.
    /// </summary>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="value">the value to use in transforming the state. Can be null.</param>
    /// <param name="transformation">the transformation function.</param>
    public void Transform<T>(
        TNamespace ns, T value, IStateTransformationFunction<TState, T> transformation) =>
        GetMapForCurrentKey(ns)
            .Transform(KeyContext.CurrentKey!, KeyContext.CurrentKeyHashCode, ns, value, transformation);

    // --------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    public override IEnumerable<TKey> GetKeys<TOther>(TOther ns) =>
        ns is TNamespace typedNamespace
            ? this
                .Where(entry => EqualityComparer<TNamespace>.Default.Equals(entry.Namespace, typedNamespace))
                .Select(entry => entry.Key)
            : [];

    /// <inheritdoc/>
    public override IEnumerable<(TKey Key, TOther Namespace)> GetKeysAndNamespaces<TOther>() =>
        this.Select(entry => (entry.Key, entry.Namespace)) as IEnumerable<(TKey, TOther)>
            ?? throw new InvalidOperationException(
                $"The namespaces of the state '{_metaInfo.Name}' are of type '{typeof(TNamespace)}', not"
                    + $" '{typeof(TOther)}'.");

    /// <inheritdoc/>
    public override bool ContainsKey<TOther>(TKey key, TOther ns)
    {
        int keyHashCode = ContentEqualityComparer<TKey>.Default.GetHashCode(key!);
        int keyGroup = KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(
            keyHashCode, KeyContext.NumberOfKeyGroups);
        return ns is TNamespace typedNamespace
            && GetMapForKeyGroup(keyGroup).ContainsKey(key, keyHashCode, typedNamespace);
    }

    public IStateIncrementalVisitor<TKey, TNamespace, TState> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords) =>
        new StateEntryIterator(_keyGroupedStateMaps, recommendedMaxNumberOfReturnedRecords);

    // ------------------------------------------------------------------------
    //  access to maps
    // ------------------------------------------------------------------------

    /// <summary>The internal data structure.</summary>
    internal IReadOnlyList<StateMap<TKey, TNamespace, TState>> State => _keyGroupedStateMaps;

    public int KeyGroupOffset => _keyGroupRange.StartKeyGroup;

    public StateMap<TKey, TNamespace, TState> GetMapForKeyGroup(int keyGroupIndex)
    {
        int position = keyGroupIndex - _keyGroupRange.StartKeyGroup;
        return (uint)position < (uint)_keyGroupedStateMaps.Length
            ? _keyGroupedStateMaps[position]
            : throw KeyGroupRangeOffsets.NewIllegalKeyGroupException(keyGroupIndex, _keyGroupRange);
    }

    private StateMap<TKey, TNamespace, TState> GetMapForCurrentKey(TNamespace ns)
    {
        if (KeyContext.CurrentKeyGroupIndex < 0)
        {
            throw new InvalidOperationException(
                "No key set. This method should not be called outside of a keyed context.");
        }
        if (ns is null)
        {
            throw new ArgumentNullException(nameof(ns), "Provided namespace is null.");
        }
        return GetMapForKeyGroup(KeyContext.CurrentKeyGroupIndex);
    }

    // Meta data setter / getter and toString -----------------------------------------------------

    public TypeSerializer<TState> StateSerializer => _metaInfo.StateSerializer;

    public TypeSerializer<TNamespace> NamespaceSerializer => _metaInfo.NamespaceSerializer;

    /// <summary>Combined meta information such as name and serializers for this state.</summary>
    public virtual RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> MetaInfo
    {
        get => _metaInfo;
        set => _metaInfo = value;
    }

    internal override RegisteredKeyValueStateBackendMetaInfo UntypedMetaInfo => _metaInfo;

    // Snapshot / Restore -------------------------------------------------------------------------

    /// <summary>
    /// Adds restored state.
    ///
    /// <para>PORT NOTE: checks that the key belongs to the key group. In Java, nobody finds the state of such
    /// a key again. It can only happen with another maximum parallelism, or if a serializer of the user
    /// returns another key than it has written.</para>
    /// </summary>
    /// <exception cref="IOException">If the key does not belong to the key group.</exception>
    internal void PutRestored(TKey key, int keyGroup, TNamespace ns, TState state) =>
        GetMapForKeyGroup(keyGroup).Put(key, GetRestoredKeyHashCode(key, keyGroup), ns, state);

    /// <summary>Returns the state that <see cref="PutRestored"/> has added before.</summary>
    internal bool TryGetRestored(
        TKey key, int keyGroup, TNamespace ns, [MaybeNullWhen(false)] out TState state) =>
        GetMapForKeyGroup(keyGroup).TryGetValue(key, GetRestoredKeyHashCode(key, keyGroup), ns, out state);

    private int GetRestoredKeyHashCode(TKey key, int keyGroup)
    {
        int keyHashCode = ContentEqualityComparer<TKey>.Default.GetHashCode(key!);
        int expectedKeyGroup =
            KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(keyHashCode, KeyContext.NumberOfKeyGroups);
        return keyGroup == expectedKeyGroup
            ? keyHashCode
            : throw new IOException(
                $"The key '{key}' of the state '{_metaInfo.Name}' was saved in the key group {keyGroup}, but "
                    + $"belongs to the key group {expectedKeyGroup} (of {KeyContext.NumberOfKeyGroups}). Has "
                    + "the maximum parallelism changed, or does the serializer of the key not return the "
                    + "same key again?");
    }

    /// <inheritdoc/>
    internal override StateTable<TKey, TOther, TNewState>? ConvertTo<TOther, TNewState>(
        RegisteredKeyValueStateBackendMetaInfo<TOther, TNewState> metaInfo, ITtlTimeProvider ttlTimeProvider)
    {
        if (RestoredStateConverter.Create<TState, TNewState>(
            metaInfo.StateSerializer.SnapshotConfiguration(),
            _metaInfo.UntypedPreviousStateSerializerSnapshot!,
            ttlTimeProvider) is not { } convert)
        {
            return null;
        }

        var newMetaInfo = (RegisteredKeyValueStateBackendMetaInfo<TNamespace, TNewState>)(object)metaInfo;
        var newTable = (StateTable<TKey, TNamespace, TNewState>)newMetaInfo.NewStateTable(
            KeyContext, KeySerializer);
        for (int i = 0; i < _keyGroupedStateMaps.Length; i++)
        {
            StateMap<TKey, TNamespace, TState> stateMap = _keyGroupedStateMaps[i];
            foreach (IStateEntry<TKey, TNamespace, TState> entry in stateMap)
            {
                int keyHashCode = ContentEqualityComparer<TKey>.Default.GetHashCode(entry.Key!);

                // the state can still belong to a running snapshot, which this method takes care of
                stateMap.TryGetValue(entry.Key, keyHashCode, entry.Namespace, out TState? state);
                newTable._keyGroupedStateMaps[i].Put(
                    entry.Key, keyHashCode, entry.Namespace, convert(state!));
            }
        }
        return (StateTable<TKey, TOther, TNewState>)(object)newTable;
    }

    public IEnumerator<IStateEntry<TKey, TNamespace, TState>> GetEnumerator() =>
        _keyGroupedStateMaps.SelectMany(stateMap => stateMap).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    // For testing --------------------------------------------------------------------------------

    internal override int CountOfNamespace(object ns) => this.Count(entry => entry.Namespace!.Equals(ns));

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java also reads version 1, which Flink wrote until version 1.2. The class that
    /// reads the meta information before does not support it anymore.</remarks>
    public override IStateSnapshotKeyGroupReader KeyGroupReader(int readVersionHint)
    {
        if (readVersionHint is < 2 or > KeyedBackendSerializationProxy.CurrentVersion)
        {
            throw new ArgumentException("Unknown version: " + readVersionHint, nameof(readVersionHint));
        }
        return KeyGroupReader(_metaInfo);
    }

    internal override IStateSnapshotKeyGroupReader KeyGroupReader(StateMetaInfoSnapshot metaInfoSnapshot) =>
        KeyGroupReader(RestoreMetaInfo(metaInfoSnapshot));

    private KeyGroupPartitionReader KeyGroupReader(
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo)
    {
        TypeSerializer<TNamespace> namespaceSerializer = metaInfo.NamespaceSerializer;
        TypeSerializer<TKey> keySerializer = KeySerializer;
        TypeSerializer<TState> stateSerializer = metaInfo.StateSerializer;
        return new KeyGroupPartitionReader((input, keyGroup) =>
        {
            TNamespace ns = namespaceSerializer.Deserialize(input);
            TKey key = keySerializer.Deserialize(input);
            PutRestored(key, keyGroup, ns, stateSerializer.Deserialize(input));
        });
    }

    internal override ISavepointEntryReader SavepointEntryReader(
        StateMetaInfoSnapshot metaInfoSnapshot,
        TypeSerializer<TKey> keySerializer,
        int keyGroupPrefixBytes) =>
        new StateSavepointEntryReader(
            this, RestoreMetaInfo(metaInfoSnapshot), keySerializer, keyGroupPrefixBytes);

    /// <summary>
    /// Returns the serializers of the state in a certain file of a checkpoint.
    ///
    /// <para>PORT NOTE: Java reads all files with the serializers of the first one. But those of the others
    /// are different, if some instances of an operator had not accessed the state again since the serializer
    /// has changed.</para>
    /// </summary>
    private RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> RestoreMetaInfo(
        StateMetaInfoSnapshot metaInfoSnapshot)
    {
        RegisteredStateMetaInfoBase metaInfo =
            RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(metaInfoSnapshot);
        return metaInfo is RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> kvMetaInfo
            && kvMetaInfo.StateType == _metaInfo.StateType
                ? kvMetaInfo
                : throw RegisteredStateMetaInfoBase.NewDifferentTypesException(_metaInfo, metaInfo);
    }

    /// <summary>Reads the entries of a savepoint.</summary>
    private sealed class StateSavepointEntryReader(
        StateTable<TKey, TNamespace, TState> table,
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo,
        TypeSerializer<TKey> keySerializer,
        int keyGroupPrefixBytes) : ISavepointEntryReader
    {
        // Shared wrappers for deserializing an entry in the state handle. An optimization to reduce the
        // number of objects created.
        private readonly DataInputDeserializer _keyInput = new();

        private readonly DataInputDeserializer _valueInput = new();

        private readonly TypeSerializer<TNamespace> _namespaceSerializer = metaInfo.NamespaceSerializer;

        private readonly SavepointValueFormat<TState> _valueFormat =
            SavepointValueFormat.Create(metaInfo.StateType, metaInfo.StateSerializer);

        private readonly bool _isAmbiguousKey =
            CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
                keySerializer, metaInfo.NamespaceSerializer);

        public void ReadEntry(byte[] entryKey, byte[] entryValue)
        {
            _keyInput.SetBuffer(entryKey);
            _valueInput.SetBuffer(entryValue);
            int keyGroup = CompositeKeySerializationUtils.ReadKeyGroup(keyGroupPrefixBytes, _keyInput);
            TKey key = CompositeKeySerializationUtils.ReadKey(keySerializer, _keyInput, _isAmbiguousKey);
            TNamespace ns =
                CompositeKeySerializationUtils.ReadNamespace(
                    _namespaceSerializer, _keyInput, _isAmbiguousKey);
            _valueFormat.Read(table, key, keyGroup, ns, _keyInput, _valueInput);
        }
    }

    // StateEntryIterator -------------------------------------------------------------------------

    /// <summary>
    /// Visits the state of all key groups.
    ///
    /// <para>PORT NOTE: once Java has found no more entries, it can continue in the last key group if some
    /// are added there. It then removes and updates them in another key group, which can add a key
    /// there.</para>
    /// </summary>
    private sealed class StateEntryIterator(
        StateMap<TKey, TNamespace, TState>[] stateMaps, int recommendedMaxNumberOfReturnedRecords)
        : IStateIncrementalVisitor<TKey, TNamespace, TState>
    {
        private int _keyGroupIndex;

        private IStateIncrementalVisitor<TKey, TNamespace, TState>? _stateIncrementalVisitor;

        public bool HasNext()
        {
            while (_stateIncrementalVisitor is null || !_stateIncrementalVisitor.HasNext())
            {
                if (_keyGroupIndex == stateMaps.Length)
                {
                    return false;
                }
                _stateIncrementalVisitor =
                    stateMaps[_keyGroupIndex++].GetStateIncrementalVisitor(
                        recommendedMaxNumberOfReturnedRecords);
            }
            return true;
        }

        public IReadOnlyList<IStateEntry<TKey, TNamespace, TState>> NextEntries() =>
            HasNext() ? _stateIncrementalVisitor!.NextEntries() : [];

        public void Remove(IStateEntry<TKey, TNamespace, TState> stateEntry) =>
            _stateIncrementalVisitor!.Remove(stateEntry);

        public void Update(IStateEntry<TKey, TNamespace, TState> stateEntry, TState newValue) =>
            _stateIncrementalVisitor!.Update(stateEntry, newValue);
    }
}
