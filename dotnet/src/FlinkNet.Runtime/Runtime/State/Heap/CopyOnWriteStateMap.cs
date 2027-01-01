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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// Implementation of Flink's in-memory state maps with copy-on-write support. This map does not support null
/// values for key or namespace.
///
/// <para><see cref="CopyOnWriteStateMap{TKey, TNamespace, TState}"/> sacrifices some peak performance and
/// memory efficiency for features like incremental rehashing and asynchronous snapshots through
/// copy-on-write. Copy-on-write tries to minimize the amount of copying by maintaining version meta data for
/// both, the map structure and the state objects. However, we must often proactively copy state objects when
/// we hand them to the user.</para>
///
/// <para>As for any state backend, user should not keep references on state objects that they obtained from
/// state backends outside the scope of the user function calls.</para>
///
/// <para>Some brief maintenance notes:</para>
/// <list type="number">
/// <item><description>Flattening the underlying data structure from nested maps (namespace) -> (key) ->
/// (state) to one flat map (key, namespace) -> (state) brings certain performance trade-offs. In theory, the
/// flat map has one less level of indirection compared to the nested map. However, the nested map naturally
/// de-duplicates namespace objects for which equality is true. This leads to potentially a lot of redundant
/// namespace objects for the flattened version. Those, in turn, can again introduce more cache misses because
/// we need to follow the namespace object on all operations to ensure entry identities. Obviously,
/// copy-on-write can also add memory overhead. So does the meta data to track copy-on-write requirement
/// (state and entry versions on <see cref="StateMapEntry"/>).</description></item>
/// <item><description>A flat map structure is a lot easier when it comes to tracking copy-on-write of the map
/// structure.</description></item>
/// <item><description>Currently, a state map can only grow, but never shrinks on low load. We could easily
/// add this if required.</description></item>
/// </list>
///
/// <para>IMPORTANT: the contracts for this class rely on the user not holding any references to objects
/// returned by this map beyond the life cycle of per-element operations. Or phrased differently, all
/// get-update-put operations on a mapping should be within one call of processElement. Otherwise, the user
/// must take care of taking deep copies, e.g. for caching purposes.</para>
/// </summary>
/// <typeparam name="TKey">type of key.</typeparam>
/// <typeparam name="TNamespace">type of namespace.</typeparam>
/// <typeparam name="TState">type of value.</typeparam>
public sealed class CopyOnWriteStateMap<TKey, TNamespace, TState> : StateMap<TKey, TNamespace, TState>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(CopyOnWriteStateMap<,,>));

    /// <summary>Max capacity. Must be a power of two.</summary>
    private const int MaximumCapacity = 1 << 30;

    /// <summary>Default capacity. Must be a power of two, less than <see cref="MaximumCapacity"/>.</summary>
    public const int DefaultCapacity = 128;

    /// <summary>Minimum number of entries that one step of incremental rehashing migrates from the old to the
    /// new sub-map.</summary>
    private const int MinTransferredPerIncrementalRehash = 4;

    private readonly ContentEqualityComparer<TKey> _keyComparer = ContentEqualityComparer<TKey>.Default;

    private readonly EqualityComparer<TNamespace> _namespaceComparer = EqualityComparer<TNamespace>.Default;

    /// <summary>Maintains an ordered set of version ids that are still in use by unreleased
    /// snapshots.</summary>
    private readonly SortedSet<int> _snapshotVersions = [];

    private TypeSerializer<TState> _stateSerializer;

    /// <summary>This is the primary entry array (hash directory) of the state map. If no incremental rehash
    /// is ongoing, this is the only used table.</summary>
    private StateMapEntry?[] _primaryTable;

    /// <summary>
    /// We maintain a secondary entry array while performing an incremental rehash. The purpose is to slowly
    /// migrate entries from the primary table to this resized table array. When all entries are migrated,
    /// this becomes the new primary table.
    ///
    /// <para>PORT NOTE: null if there is no rehash, instead of an empty array that all maps share. Reading a
    /// static field of a generic class takes several nanoseconds in .NET.</para>
    /// </summary>
    private StateMapEntry?[]? _incrementalRehashTable;

    /// <summary>The current number of mappings in both tables.</summary>
    private int _count;

    /// <summary>The next index for a step of incremental rehashing in the primary table.</summary>
    private int _rehashIndex;

    /// <summary>The current version of this map. Used for copy-on-write mechanics.</summary>
    private int _stateMapVersion;

    /// <summary>The highest version of this map that is still required by any unreleased snapshot. The thread
    /// that uses the map can read an old value after a snapshot is released, which only leads to an
    /// unnecessary copy.</summary>
    private int _highestRequiredSnapshotVersion;

    /// <summary>The last namespace that was actually inserted. This is a small optimization to reduce
    /// duplicate namespace objects.</summary>
    private TNamespace? _lastNamespace;

    /// <summary>The map is rehashed when its size exceeds this threshold. The value of this field is
    /// generally .75 * capacity.</summary>
    private int _threshold;

    /// <summary>Incremented by "structural modifications" to allow (best effort) detection of concurrent
    /// modification.</summary>
    private int _modCount;

    /// <summary>Constructs a new state map with default capacity of <see cref="DefaultCapacity"/>.</summary>
    /// <param name="stateSerializer">the serializer of the state.</param>
    internal CopyOnWriteStateMap(TypeSerializer<TState> stateSerializer)
    {
        ArgumentNullException.ThrowIfNull(stateSerializer);
        _stateSerializer = stateSerializer;
        _primaryTable = MakeTable(DefaultCapacity);
    }

    // Public API from StateMap ------------------------------------------------------------------------------

    /// <inheritdoc/>
    public override int Count => _count;

    /// <inheritdoc/>
    public override bool TryGetValue(
        TKey key, int keyHashCode, TNamespace ns, [MaybeNullWhen(false)] out TState state)
    {
        int hash = ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns);
        int requiredVersion = _highestRequiredSnapshotVersion;
        StateMapEntry?[] table = SelectActiveTable(hash);
        int index = hash & (table.Length - 1);

        for (StateMapEntry? entry = table[index]; entry is not null; entry = entry.Next)
        {
            if (IsEntryOf(entry, hash, key, ns))
            {
                // copy-on-write check for state
                if (entry.StateVersion < requiredVersion)
                {
                    TState copy = _stateSerializer.Copy(entry.State);
                    // copy-on-write check for entry
                    if (entry.EntryVersion < requiredVersion)
                    {
                        entry = HandleChainedEntryCopyOnWrite(table, index, entry);
                    }
                    entry.State = copy;
                    entry.StateVersion = _stateMapVersion;
                }
                state = entry.State;
                return true;
            }
        }
        state = default;
        return false;
    }

    /// <inheritdoc/>
    public override bool ContainsKey(TKey key, int keyHashCode, TNamespace ns)
    {
        int hash = ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns);
        StateMapEntry?[] table = SelectActiveTable(hash);
        for (StateMapEntry? entry = table[hash & (table.Length - 1)]; entry is not null; entry = entry.Next)
        {
            if (IsEntryOf(entry, hash, key, ns))
            {
                return true;
            }
        }
        return false;
    }

    /// <inheritdoc/>
    public override void Put(TKey key, int keyHashCode, TNamespace ns, TState state) =>
        Put(ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns), key, ns, state);

    /// <inheritdoc/>
    public override void Remove(TKey key, int keyHashCode, TNamespace ns) =>
        RemoveEntry(ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns), key, ns);

    /// <inheritdoc/>
    public override bool TryRemove(
        TKey key, int keyHashCode, TNamespace ns, [MaybeNullWhen(false)] out TState state)
    {
        StateMapEntry? entry =
            RemoveEntry(ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns), key, ns);
        if (entry is null)
        {
            state = default;
            return false;
        }
        state = GetModifiableState(entry);
        return true;
    }

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java adds an entry for a new key before it calls the function. If this one throws
    /// an exception, an entry without state remains, and the next checkpoint fails.</remarks>
    public override void Transform<T>(
        TKey key,
        int keyHashCode,
        TNamespace ns,
        T value,
        IStateTransformationFunction<TState, T> transformation)
    {
        int hash = ComputeHashForOperationAndDoIncrementalRehash(keyHashCode, ns);
        StateMapEntry? entry = FindEntryForUpdate(hash, key, ns);
        TState? newState = entry is null
            ? transformation.Apply(false, default, value)
            : transformation.Apply(true, GetModifiableState(entry), value);

        if (newState is null)
        {
            RemoveEntry(hash, key, ns);
        }
        else if (entry is null)
        {
            Put(hash, key, ns, newState);
        }
        else
        {
            entry.State = newState;
            entry.StateVersion = _stateMapVersion;
        }
    }

    // Private implementation details of the API methods -----------------------------------------------------

    private void Put(int hash, TKey key, TNamespace ns, TState state)
    {
        if (FindEntryForUpdate(hash, key, ns) is { } entry)
        {
            entry.State = state;
            entry.StateVersion = _stateMapVersion;
            return;
        }

        ++_modCount;
        if (Count > _threshold)
        {
            DoubleCapacity();
        }
        AddNewStateMapEntry(hash, key, ns, state);
    }

    /// <summary>Returns the entry of a key and namespace, which can be changed. Returns null if there is
    /// none.</summary>
    private StateMapEntry? FindEntryForUpdate(int hash, TKey key, TNamespace ns)
    {
        StateMapEntry?[] table = SelectActiveTable(hash);
        int index = hash & (table.Length - 1);
        for (StateMapEntry? entry = table[index]; entry is not null; entry = entry.Next)
        {
            if (IsEntryOf(entry, hash, key, ns))
            {
                // copy-on-write check for entry
                return entry.EntryVersion < _highestRequiredSnapshotVersion
                    ? HandleChainedEntryCopyOnWrite(table, index, entry)
                    : entry;
            }
        }
        return null;
    }

    /// <summary>Helper method that is the basis for operations that remove mappings.</summary>
    private StateMapEntry? RemoveEntry(int hash, TKey key, TNamespace ns)
    {
        StateMapEntry?[] table = SelectActiveTable(hash);
        int index = hash & (table.Length - 1);
        StateMapEntry? previous = null;
        for (StateMapEntry? entry = table[index]; entry is not null; previous = entry, entry = entry.Next)
        {
            if (IsEntryOf(entry, hash, key, ns))
            {
                if (previous is null)
                {
                    table[index] = entry.Next;
                }
                else
                {
                    // copy-on-write check for entry
                    if (previous.EntryVersion < _highestRequiredSnapshotVersion)
                    {
                        previous = HandleChainedEntryCopyOnWrite(table, index, previous);
                    }
                    previous.Next = entry.Next;
                }
                ++_modCount;
                --_count;
                return entry;
            }
        }
        return null;
    }

    private bool IsEntryOf(StateMapEntry entry, int hash, TKey key, TNamespace ns) =>
        entry.Hash == hash
            && _keyComparer.Equals(key, entry.Key)
            && IsSameNamespace(ns, entry.Namespace);

    /// <remarks>PORT NOTE: for structs, .NET doesn't have to call the comparer if it is read here. For
    /// classes, this would be as slow as reading any static field of a generic class. Most namespaces are the
    /// same object anyway, such as <see cref="VoidNamespace"/>.</remarks>
    private bool IsSameNamespace(TNamespace ns, TNamespace other) =>
        typeof(TNamespace).IsValueType
            ? EqualityComparer<TNamespace>.Default.Equals(ns, other)
            : ReferenceEquals(ns, other) || _namespaceComparer.Equals(ns, other);

    /// <summary>Returns the state of an entry, or a copy if a snapshot still needs it.</summary>
    private TState GetModifiableState(StateMapEntry entry) =>
        entry.StateVersion < _highestRequiredSnapshotVersion
            ? _stateSerializer.Copy(entry.State)
            : entry.State;

    // Iteration ---------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: completes a rehash first. In Java, even reading state moves entries meanwhile, so
    /// an iterator can miss some entries or return them twice.</remarks>
    public override IEnumerator<IStateEntry<TKey, TNamespace, TState>> GetEnumerator()
    {
        while (IsRehashing)
        {
            IncrementalRehash();
        }
        return EnumerateEntries();
    }

    private IEnumerator<IStateEntry<TKey, TNamespace, TState>> EnumerateEntries()
    {
        int expectedModCount = _modCount;
        foreach (StateMapEntry? chain in _primaryTable)
        {
            for (StateMapEntry? entry = chain; entry is not null; entry = entry.Next)
            {
                if (_modCount != expectedModCount)
                {
                    throw new InvalidOperationException(
                        "State was added or removed while it was enumerated.");
                }
                yield return entry;
            }
        }
    }

    // Private utility functions for StateMap management
    // -------------------------------------------------------

    /// <inheritdoc cref="ReleaseSnapshot(StateMapSnapshot{TKey, TNamespace, TState})"/>
    /// <param name="snapshotVersion">The version of the snapshot.</param>
    internal void ReleaseSnapshot(int snapshotVersion)
    {
        // we guard against concurrent modifications of the highest required version between snapshot and
        // release. Only stale reads of from the result of ReleaseSnapshot calls are ok.
        using (Synchronized.On(_snapshotVersions))
        {
            if (!_snapshotVersions.Remove(snapshotVersion))
            {
                throw new InvalidOperationException("Attempt to release unknown snapshot version");
            }
            _highestRequiredSnapshotVersion = _snapshotVersions.Max;
        }
    }

    /// <summary>Creates (combined) copy of the table arrays for a snapshot. This method must be called by the
    /// same thread that does modifications to the map.</summary>
    internal StateMapEntry?[] SnapshotMapArrays()
    {
        // we guard against concurrent modifications of the highest required version between snapshot and
        // release. Only stale reads of from the result of ReleaseSnapshot calls are ok. This is why we must
        // call this method from the same thread that does all the modifications to the map.
        using (Synchronized.On(_snapshotVersions))
        {
            // increase the map version for copy-on-write and register the snapshot
            if (_stateMapVersion == int.MaxValue)
            {
                // this is just a safety net against overflows, but should never happen in practice (i.e.,
                // only after 2^31 snapshots)
                throw new InvalidOperationException(
                    "Version count overflow in CopyOnWriteStateMap. Enforcing restart.");
            }
            _highestRequiredSnapshotVersion = ++_stateMapVersion;
            _snapshotVersions.Add(_highestRequiredSnapshotVersion);
        }

        // consider both maps for the snapshot, the rehash index tells us which part of the two maps we need.
        // For the primary table, take every index >= the rehash index.
        int numPrimary = _primaryTable.Length - _rehashIndex;
        var copy = new StateMapEntry?[numPrimary + (2 * _rehashIndex)];
        Array.Copy(_primaryTable, _rehashIndex, copy, 0, numPrimary);
        if (_rehashIndex > 0)
        {
            // for the new table, we are sure that two regions contain all the entries:
            // [0, rehashIndex[ AND [table.Length / 2, table.Length / 2 + rehashIndex[
            StateMapEntry?[] newTable = _incrementalRehashTable!;
            Array.Copy(newTable, 0, copy, numPrimary, _rehashIndex);
            Array.Copy(
                newTable,
                newTable.Length >>> 1,
                copy,
                numPrimary + _rehashIndex,
                _rehashIndex);
        }
        return copy;
    }

    internal int StateMapVersion => _stateMapVersion;

    /// <summary>Allocate a table of the given capacity and set the threshold accordingly.</summary>
    /// <param name="newCapacity">must be a power of two</param>
    private StateMapEntry?[] MakeTable(int newCapacity)
    {
        if (newCapacity < MaximumCapacity)
        {
            _threshold = (newCapacity >> 1) + (newCapacity >> 2); // 3/4 capacity
        }
        else
        {
            Log.LogWarning(
                "Maximum capacity of 2^30 in StateMap reached. Cannot increase hash map size. This can lead "
                    + "to more collisions and lower performance. Please consider scaling-out your job or "
                    + "using a different keyed state backend implementation!");
            _threshold = Array.MaxLength;
        }
        return new StateMapEntry?[newCapacity];
    }

    /// <summary>Creates and inserts a new <see cref="StateMapEntry"/>.</summary>
    private void AddNewStateMapEntry(int hash, TKey key, TNamespace ns, TState state)
    {
        // small optimization that aims to avoid holding references on duplicate namespace objects
        if (_lastNamespace is not null && IsSameNamespace(ns, _lastNamespace))
        {
            ns = _lastNamespace;
        }
        else
        {
            _lastNamespace = ns;
        }

        StateMapEntry?[] table = SelectActiveTable(hash);
        int index = hash & (table.Length - 1);
        table[index] = new StateMapEntry(
            key, ns, hash, state, table[index], _stateMapVersion, _stateMapVersion);
        ++_count;
    }

    /// <summary>Select the sub-table which is responsible for entries with the given hash code.</summary>
    /// <param name="hashCode">the hash code which we use to decide about the table that is
    /// responsible.</param>
    /// <returns>the sub-table that is responsible for the entry with the given hash code.</returns>
    private StateMapEntry?[] SelectActiveTable(int hashCode) =>
        (hashCode & (_primaryTable.Length - 1)) >= _rehashIndex ? _primaryTable : _incrementalRehashTable!;

    /// <summary>Doubles the capacity of the hash table. Existing entries are placed in the correct bucket on
    /// the enlarged table. If the current capacity is <see cref="MaximumCapacity"/>, this method is a
    /// no-op.</summary>
    private void DoubleCapacity()
    {
        // There can only be one rehash in flight. From the amount of incremental rehash steps we take, this
        // should always hold.
        if (IsRehashing)
        {
            throw new InvalidOperationException("There is already a rehash in progress.");
        }

        int oldCapacity = _primaryTable.Length;
        if (oldCapacity == MaximumCapacity)
        {
            return;
        }
        _incrementalRehashTable = MakeTable(oldCapacity * 2);
    }

    /// <summary>Whether an incremental rehash is in progress.</summary>
    internal bool IsRehashing => _incrementalRehashTable is not null;

    /// <summary>Computes the hash for the composite of key and namespace and performs some steps of
    /// incremental rehash if incremental rehashing is in progress.</summary>
    private int ComputeHashForOperationAndDoIncrementalRehash(int keyHashCode, TNamespace ns)
    {
        DoIncrementalRehash();
        // create composite key through XOR, then apply some bit-mixing for better distribution of skewed
        // keys.
        return MathUtils.BitMix(keyHashCode ^ ns!.GetHashCode());
    }

    private void DoIncrementalRehash()
    {
        if (IsRehashing)
        {
            IncrementalRehash();
        }
    }

    /// <summary>Runs a number of steps for incremental rehashing.</summary>
    private void IncrementalRehash()
    {
        StateMapEntry?[] oldTable = _primaryTable;
        StateMapEntry?[] newTable = _incrementalRehashTable!;
        int newMask = newTable.Length - 1;
        int requiredVersion = _highestRequiredSnapshotVersion;
        int rehashIndex = _rehashIndex;
        int transferred = 0;

        // we migrate a certain minimum amount of entries from the old to the new table
        while (transferred < MinTransferredPerIncrementalRehash)
        {
            StateMapEntry? entry = oldTable[rehashIndex];
            while (entry is not null)
            {
                // copy-on-write check for entry
                if (entry.EntryVersion < requiredVersion)
                {
                    entry = new StateMapEntry(entry, _stateMapVersion);
                }
                StateMapEntry? next = entry.Next;
                int position = entry.Hash & newMask;
                entry.Next = newTable[position];
                newTable[position] = entry;
                entry = next;
                ++transferred;
            }

            oldTable[rehashIndex] = null;
            if (++rehashIndex == oldTable.Length)
            {
                // here, the rehash is complete and we release resources and reset fields
                _primaryTable = newTable;
                _incrementalRehashTable = null;
                _rehashIndex = 0;
                return;
            }
        }

        _rehashIndex = rehashIndex;
    }

    /// <summary>Perform copy-on-write for entry chains. We iterate the (hopefully and probably) still cached
    /// chain, replace all links up to the <paramref name="untilEntry"/>, which we actually wanted to
    /// modify.</summary>
    /// <returns>The copy of <paramref name="untilEntry"/>.</returns>
    private StateMapEntry HandleChainedEntryCopyOnWrite(
        StateMapEntry?[] table, int index, StateMapEntry untilEntry)
    {
        int requiredVersion = _highestRequiredSnapshotVersion;
        StateMapEntry current = table[index]!;
        StateMapEntry copy = current;
        if (current.EntryVersion < requiredVersion)
        {
            copy = new StateMapEntry(current, _stateMapVersion);
            table[index] = copy;
        }

        // we iterate the chain up to 'until entry'
        while (current != untilEntry)
        {
            // advance current
            current = current.Next!;
            if (current.EntryVersion < requiredVersion)
            {
                // copy and advance the current's copy
                copy.Next = new StateMapEntry(current, _stateMapVersion);
                copy = copy.Next;
            }
            else
            {
                // nothing to do, just advance copy to current
                copy = current;
            }
        }
        return copy;
    }

    /// <summary>
    /// Creates a snapshot of this map, to be written in checkpointing. The snapshot integrity is protected
    /// through copy-on-write from the map. Users should call
    /// <see cref="ReleaseSnapshot(StateMapSnapshot{TKey, TNamespace, TState})"/> after using the returned
    /// object.
    /// </summary>
    /// <returns>a snapshot from this map, for checkpointing.</returns>
    public override CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState> StateSnapshot() => new(this);

    /// <summary>
    /// Releases a snapshot for this map. This method should be called once a snapshot is no more needed, so
    /// that the map can stop considering this snapshot for copy-on-write, thus avoiding unnecessary object
    /// creation.
    /// </summary>
    /// <param name="snapshotToRelease">the snapshot to release, which was previously created by this state
    /// map.</param>
    public override void ReleaseSnapshot(StateMapSnapshot<TKey, TNamespace, TState> snapshotToRelease)
    {
        if (!snapshotToRelease.IsOwner(this))
        {
            throw new ArgumentException("Cannot release snapshot which is owned by a different state map.");
        }
        ReleaseSnapshot(
            ((CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState>)snapshotToRelease).SnapshotVersion);
    }

    internal IReadOnlySet<int> SnapshotVersions => _snapshotVersions;

    // Meta data setter / getter and toString -----------------------------------------------------

    /// <summary>The serializer of the state.</summary>
    public TypeSerializer<TState> StateSerializer
    {
        get => _stateSerializer;
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            _stateSerializer = value;
        }
    }

    // StateMapEntry
    // ------------------------------------------------------------------------------------------

    /// <summary>
    /// One entry in the map. This is a triplet of key, namespace, and state. Thereby, key and namespace
    /// together serve as a composite key for the state. This class also contains some management meta data
    /// for copy-on-write, a pointer to link other entries to a list, and cached hash code.
    /// </summary>
    internal sealed class StateMapEntry(
        TKey key,
        TNamespace ns,
        int hash,
        TState state,
        StateMapEntry? next,
        int entryVersion,
        int stateVersion) : IStateEntry<TKey, TNamespace, TState>
    {
        /// <summary>The state. This is not final to allow exchanging the object for copy-on-write.</summary>
        public TState State = state;

        /// <summary>Link to another entry. This is used to resolve collisions through chaining.</summary>
        public StateMapEntry? Next = next;

        /// <summary>The version of the state object in this entry. This is meta data for copy-on-write of the
        /// state object itself.</summary>
        public int StateVersion = stateVersion;

        public StateMapEntry(StateMapEntry other, int entryVersion)
            : this(
                other.Key,
                other.Namespace,
                other.Hash,
                other.State,
                other.Next,
                entryVersion,
                other.StateVersion)
        {
        }

        /// <summary>The key. Assumed to be immutable and not null.</summary>
        public TKey Key { get; } = key;

        /// <summary>The namespace. Assumed to be immutable and not null.</summary>
        public TNamespace Namespace { get; } = ns;

        /// <summary>The computed secondary hash for the composite of key and namespace.</summary>
        public int Hash { get; } = hash;

        /// <summary>The version of this entry. This is meta data for copy-on-write of the map
        /// structure.</summary>
        public int EntryVersion { get; } = entryVersion;

        TState IStateEntry<TKey, TNamespace, TState>.State => State;

        public override string ToString() => $"({Key}|{Namespace})={State}";
    }

    // StateIncrementalVisitor
    // ----------------------------------------------------------------------------------

    /// <inheritdoc/>
    public override IStateIncrementalVisitor<TKey, TNamespace, TState> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords) =>
        new StateIncrementalVisitor(this, recommendedMaxNumberOfReturnedRecords);

    /// <summary>Incremental visitor over state entry chains in a map.</summary>
    private sealed class StateIncrementalVisitor(
        CopyOnWriteStateMap<TKey, TNamespace, TState> map, int maxTraversedPositions)
        : IStateIncrementalVisitor<TKey, TNamespace, TState>
    {
        private readonly List<StateMapEntry> _chainToReturn = [];

        private StateMapEntry?[] _activeTable = map._primaryTable;

        private int _nextPosition;

        public bool HasNext() =>
            map.Count > 0 && (_nextPosition < _activeTable.Length || _activeTable == map._primaryTable);

        public IReadOnlyList<IStateEntry<TKey, TNamespace, TState>> NextEntries()
        {
            _chainToReturn.Clear();
            if (HasNext())
            {
                for (StateMapEntry? entry = NextChain(); entry is not null; entry = entry.Next)
                {
                    _chainToReturn.Add(entry);
                }
            }
            return _chainToReturn;
        }

        private StateMapEntry? NextChain()
        {
            StateMapEntry? next = NextActivePosition();
            if (next is null && _nextPosition == _activeTable.Length && _activeTable == map._primaryTable)
            {
                // the primary table is done, switch to rehash (empty if no rehash)
                _activeTable = map._incrementalRehashTable ?? [];
                _nextPosition = 0;
                next = NextActivePosition();
            }
            return next;
        }

        private StateMapEntry? NextActivePosition()
        {
            int end = (int)Math.Min(_activeTable.Length, (long)_nextPosition + maxTraversedPositions);
            while (_nextPosition < end)
            {
                if (_activeTable[_nextPosition++] is { } chain)
                {
                    return chain;
                }
            }
            return null;
        }

        public void Remove(IStateEntry<TKey, TNamespace, TState> stateEntry)
        {
            map.DoIncrementalRehash();
            map.RemoveEntry(((StateMapEntry)stateEntry).Hash, stateEntry.Key, stateEntry.Namespace);
        }

        public void Update(IStateEntry<TKey, TNamespace, TState> stateEntry, TState newValue)
        {
            map.DoIncrementalRehash();
            map.Put(((StateMapEntry)stateEntry).Hash, stateEntry.Key, stateEntry.Namespace, newValue);
        }
    }
}
