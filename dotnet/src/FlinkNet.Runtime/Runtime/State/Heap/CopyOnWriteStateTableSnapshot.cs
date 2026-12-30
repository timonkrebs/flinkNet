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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// This class represents the snapshot of a <see cref="CopyOnWriteStateTable{TKey, TNamespace, TState}"/> and
/// has a role in operator state checkpointing. This class is also responsible for writing the state in the
/// process of checkpointing.
///
/// <para>Contains Java's <c>AbstractStateTableSnapshot</c>, since there is only one kind of table.</para>
/// </summary>
/// <typeparam name="TKey">type of key</typeparam>
/// <typeparam name="TNamespace">type of namespace</typeparam>
/// <typeparam name="TState">type of state</typeparam>
[Internal]
public sealed class CopyOnWriteStateTableSnapshot<TKey, TNamespace, TState>
    : IIterableStateSnapshot<TKey, TNamespace, TState>, IStateKeyGroupWriter, ISavepointSnapshot
{
    /// <summary>A local duplicate of the table's key serializer.</summary>
    private readonly TypeSerializer<TKey> _localKeySerializer;

    /// <summary>A local duplicate of the table's namespace serializer.</summary>
    private readonly TypeSerializer<TNamespace> _localNamespaceSerializer;

    /// <summary>A local duplicate of the table's state serializer.</summary>
    private readonly TypeSerializer<TState> _localStateSerializer;

    private readonly IStateSnapshotTransformer<TState>? _stateSnapshotTransformer;

    private readonly StateDescriptor.StateType _stateType;

    /// <summary>The offset to the contiguous key groups.</summary>
    private readonly int _keyGroupOffset;

    /// <summary>Snapshots of state partitioned by key-group.</summary>
    private readonly CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState>[] _stateMapSnapshots;

    /// <summary>Creates a new
    /// <see cref="CopyOnWriteStateTableSnapshot{TKey, TNamespace, TState}"/>.</summary>
    /// <param name="owningStateTable">the table for which this object represents a snapshot.</param>
    internal CopyOnWriteStateTableSnapshot(CopyOnWriteStateTable<TKey, TNamespace, TState> owningStateTable)
    {
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo = owningStateTable.MetaInfo;
        MetaInfoSnapshot = metaInfo.Snapshot();
        _stateType = metaInfo.StateType;
        _localKeySerializer = owningStateTable.KeySerializer.Duplicate();
        _localNamespaceSerializer = metaInfo.NamespaceSerializer.Duplicate();
        _localStateSerializer = metaInfo.StateSerializer.Duplicate();
        _stateSnapshotTransformer = metaInfo.StateSnapshotTransformFactory?.CreateForDeserializedState();
        _keyGroupOffset = owningStateTable.KeyGroupOffset;
        _stateMapSnapshots = owningStateTable.State
            .Select(stateMap => ((CopyOnWriteStateMap<TKey, TNamespace, TState>)stateMap).StateSnapshot())
            .ToArray();
    }

    /// <inheritdoc/>
    public StateMetaInfoSnapshot MetaInfoSnapshot { get; }

    /// <inheritdoc/>
    public IStateKeyGroupWriter GetKeyGroupWriter() => this;

    /// <inheritdoc/>
    public IEnumerable<IStateEntry<TKey, TNamespace, TState>> GetEntries(int keyGroupId) =>
        _stateMapSnapshots[keyGroupId - _keyGroupOffset].GetEntries(_stateSnapshotTransformer);

    /// <inheritdoc/>
    public void WriteStateInKeyGroup(IDataOutputView output, int keyGroupId)
    {
        CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState> stateMapSnapshot =
            _stateMapSnapshots[keyGroupId - _keyGroupOffset];
        stateMapSnapshot.WriteState(
            _localKeySerializer,
            _localNamespaceSerializer,
            _localStateSerializer,
            output,
            _stateSnapshotTransformer);
        stateMapSnapshot.Release();
    }

    /// <inheritdoc/>
    public IEnumerable<(byte[] Key, byte[] Value)> GetSavepointEntries(
        int keyGroupId, int keyGroupPrefixBytes)
    {
        SavepointValueFormat<TState> valueFormat = SavepointValueFormat.Create(
            _stateType, _localStateSerializer);
        var compositeKeyBuilder =
            new SerializedCompositeKeyBuilder<TKey>(
                _localKeySerializer, keyGroupPrefixBytes, initialSize: 32);
        foreach (IStateEntry<TKey, TNamespace, TState> entry in GetEntries(keyGroupId))
        {
            compositeKeyBuilder.SetKeyAndKeyGroup(entry.Key, keyGroupId);
            compositeKeyBuilder.SetNamespace(entry.Namespace, _localNamespaceSerializer);
            foreach ((byte[] Key, byte[] Value) savepointEntry in valueFormat.Write(
                entry.State, compositeKeyBuilder))
            {
                yield return savepointEntry;
            }
        }
    }

    /// <inheritdoc/>
    public void Release()
    {
        foreach (CopyOnWriteStateMapSnapshot<TKey, TNamespace, TState> snapshot in _stateMapSnapshots)
        {
            snapshot.Release();
        }
    }
}
