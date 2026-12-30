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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>A <see cref="ISnapshotResources"/> of the state in memory. The id of a state is its position in
/// <see cref="StateSnapshots"/> and <see cref="MetaInfoSnapshots"/>.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
[Internal]
internal sealed class HeapSnapshotResources<TKey> : IFullSnapshotResources<TKey>
{
    private readonly List<IStateSnapshot> _stateSnapshots = [];

    private readonly int _totalKeyGroups;

    /// <summary>Takes a snapshot of all states.</summary>
    internal HeapSnapshotResources(
        ICollection<StateTable<TKey>> registeredKVStates,
        ICollection<HeapPriorityQueueSnapshotRestoreWrapper> registeredPQStates,
        KeyGroupRange keyGroupRange,
        TypeSerializer<TKey> keySerializer,
        int totalKeyGroups)
    {
        int numStates = registeredKVStates.Count + registeredPQStates.Count;
        if (numStates > short.MaxValue)
        {
            throw new InvalidOperationException(
                $"Too many states: {numStates}. Currently at most {short.MaxValue} states are supported");
        }

        KeyGroupRange = keyGroupRange;
        KeySerializer = keySerializer;
        _totalKeyGroups = totalKeyGroups;
        try
        {
            foreach (IStateSnapshotRestore state in
                registeredKVStates.Concat<IStateSnapshotRestore>(registeredPQStates))
            {
                _stateSnapshots.Add(state.StateSnapshot());
            }
            MetaInfoSnapshots = _stateSnapshots.ConvertAll(stateSnapshot => stateSnapshot.MetaInfoSnapshot);
        }
        catch
        {
            Release();
            throw;
        }
    }

    internal IReadOnlyList<IStateSnapshot> StateSnapshots => _stateSnapshots;

    /// <inheritdoc/>
    public IReadOnlyList<StateMetaInfoSnapshot> MetaInfoSnapshots { get; }

    /// <inheritdoc/>
    public KeyGroupRange KeyGroupRange { get; }

    /// <inheritdoc/>
    public TypeSerializer<TKey> KeySerializer { get; }

    /// <inheritdoc/>
    public IKeyValueStateIterator CreateKVStateIterator() =>
        new HeapKeyValueStateIterator(KeyGroupRange, _totalKeyGroups, _stateSnapshots);

    /// <inheritdoc/>
    public void Release() => _stateSnapshots.ForEach(stateSnapshot => stateSnapshot.Release());
}
