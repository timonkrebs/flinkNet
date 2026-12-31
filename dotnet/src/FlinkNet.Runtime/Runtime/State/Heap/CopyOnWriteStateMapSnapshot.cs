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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// This class represents the snapshot of a <see cref="CopyOnWriteStateMap{TKey, TNamespace, TState}"/>.
///
/// <para>IMPORTANT: Please notice that snapshot integrity of entries in this class rely on proper
/// copy-on-write semantics through the map that created the snapshot object, but all objects in this snapshot
/// must be considered as READ-ONLY!. The reason is that the objects held by this class may or may not be deep
/// copies of original objects that may still used in the map. This depends for each entry on whether or not
/// it was subject to copy-on-write operations by the map. Phrased differently: the map provides copy-on-write
/// isolation for this snapshot, but this snapshot does not isolate modifications from the map!</para>
/// </summary>
/// <typeparam name="TKey">type of key</typeparam>
/// <typeparam name="TNamespace">type of namespace</typeparam>
/// <typeparam name="TState">type of state</typeparam>
public sealed class CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState>
    : StateMapSnapshot<TKey, TNamespace, TState>
{
    private readonly CopyOnWriteStateMap<TKey, TNamespace, TState> _owningStateMap;

    /// <summary>
    /// The state map entries, as by the time this snapshot was created. Objects in this array may or may not
    /// be deep copies of the current entries in the map that created this snapshot. This depends for each
    /// entry on whether or not it was subject to copy-on-write operations by the map.
    /// </summary>
    private readonly CopyOnWriteStateMap<TKey, TNamespace, TState>.StateMapEntry?[] _snapshotData;

    /// <summary>The number of entries in the snapshot data.</summary>
    private readonly int _numberOfEntries;

    /// <summary>Creates a new snapshot.</summary>
    /// <param name="owningStateMap">the map for which this object represents a snapshot.</param>
    internal CopyOnWriteStateMapSnapshot(CopyOnWriteStateMap<TKey, TNamespace, TState> owningStateMap)
        : base(owningStateMap)
    {
        _owningStateMap = owningStateMap;
        _snapshotData = owningStateMap.SnapshotMapArrays();
        SnapshotVersion = owningStateMap.StateMapVersion;
        _numberOfEntries = owningStateMap.Count;
    }

    /// <summary>Whether this snapshot has been released.</summary>
    public bool IsReleased { get; private set; }

    /// <summary>The internal version of the map when this snapshot was created. This value must be used to
    /// tell the map when to release this snapshot.</summary>
    internal int SnapshotVersion { get; }

    /// <inheritdoc/>
    public override void Release()
    {
        if (!IsReleased)
        {
            _owningStateMap.ReleaseSnapshot(this);
            IsReleased = true;
        }
    }

    /// <inheritdoc/>
    public override IEnumerable<IStateEntry<TKey, TNamespace, TState>> GetEntries(
        IStateSnapshotTransformer<TState>? stateSnapshotTransformer) =>
        stateSnapshotTransformer is null ? GetEntries() : Transform(stateSnapshotTransformer);

    private IEnumerable<IStateEntry<TKey, TNamespace, TState>> GetEntries()
    {
        foreach (CopyOnWriteStateMap<TKey, TNamespace, TState>.StateMapEntry? chain in _snapshotData)
        {
            for (CopyOnWriteStateMap<TKey, TNamespace, TState>.StateMapEntry? entry = chain;
                entry is not null;
                entry = entry.Next)
            {
                yield return entry;
            }
        }
    }

    private IEnumerable<IStateEntry<TKey, TNamespace, TState>> Transform(
        IStateSnapshotTransformer<TState> stateSnapshotTransformer)
    {
        foreach (IStateEntry<TKey, TNamespace, TState> entry in GetEntries())
        {
            TState state = entry.State;
            if (stateSnapshotTransformer.FilterOrTransform(ref state))
            {
                yield return new TransformedEntry(entry.Key, entry.Namespace, state);
            }
        }
    }

    /// <inheritdoc/>
    public override void WriteState(
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        TypeSerializer<TState> stateSerializer,
        IDataOutputView output,
        IStateSnapshotTransformer<TState>? stateSnapshotTransformer)
    {
        IEnumerable<IStateEntry<TKey, TNamespace, TState>> entries = GetEntries();
        int numberOfEntries = _numberOfEntries;
        if (stateSnapshotTransformer is not null)
        {
            // the number of entries comes first, and the transformer can depend on the time
            List<IStateEntry<TKey, TNamespace, TState>> transformedEntries =
                Transform(stateSnapshotTransformer).ToList();
            entries = transformedEntries;
            numberOfEntries = transformedEntries.Count;
        }

        output.WriteInt(numberOfEntries);
        foreach (IStateEntry<TKey, TNamespace, TState> entry in entries)
        {
            namespaceSerializer.Serialize(entry.Namespace, output);
            keySerializer.Serialize(entry.Key, output);
            stateSerializer.Serialize(entry.State, output);
        }
    }

    private sealed record TransformedEntry(TKey Key, TNamespace Namespace, TState State)
        : IStateEntry<TKey, TNamespace, TState>;
}
