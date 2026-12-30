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

using System.Collections.ObjectModel;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Any <see cref="HeapBroadcastState{TKey, TValue}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>BackendWritableBroadcastState&lt;?, ?&gt;</c>.</para>
/// </summary>
public abstract class HeapBroadcastState : IState
{
    private protected HeapBroadcastState()
    {
    }

    /// <summary>Meta information of the state, as
    /// <see cref="HeapBroadcastState{TKey, TValue}.StateMetaInfo"/>.</summary>
    internal abstract RegisteredBroadcastStateBackendMetaInfo UntypedStateMetaInfo { get; }

    /// <inheritdoc/>
    public abstract void Clear();

    /// <summary>Returns a copy whose elements do not change with those of this map.</summary>
    internal abstract HeapBroadcastState DeepCopyUntyped();

    /// <summary>Writes all elements.</summary>
    /// <returns>the position where they start.</returns>
    public abstract long Write(FSDataOutputStream output);

    /// <summary>Reads all elements, and adds them.</summary>
    /// <param name="input">the file of a checkpoint, at the position where the elements start</param>
    /// <param name="metaInfo">the meta information of the state in this file, whose serializers are
    /// used</param>
    internal abstract void ReadElements(
        IDataInputView input, RegisteredBroadcastStateBackendMetaInfo metaInfo);

    /// <summary>Creates a map with the elements of this restored one, which have another type then. See
    /// <see cref="RestoredStateConverter"/>. Returns null if this is not possible.</summary>
    internal abstract HeapBroadcastState<TNewKey, TNewValue>? ConvertTo<TNewKey, TNewValue>(
        RegisteredBroadcastStateBackendMetaInfo<TNewKey, TNewValue> stateMetaInfo)
        where TNewKey : notnull;
}

/// <summary>A broadcast state backed a heap-based <see cref="Dictionary{TKey, TValue}"/>.</summary>
/// <typeparam name="TKey">The key type of the elements in the state.</typeparam>
/// <typeparam name="TValue">The value type of the elements in the state.</typeparam>
public sealed class HeapBroadcastState<TKey, TValue> : HeapBroadcastState, IBroadcastState<TKey, TValue>
    where TKey : notnull
{
    /// <summary>The internal map the holds the elements of the state.</summary>
    private readonly Dictionary<TKey, TValue> _backingMap = new(JavaEqualityComparer<TKey>.Default);

    internal HeapBroadcastState(RegisteredBroadcastStateBackendMetaInfo<TKey, TValue> stateMetaInfo)
    {
        ArgumentNullException.ThrowIfNull(stateMetaInfo);
        StateMetaInfo = stateMetaInfo;
    }

    /// <summary>Meta information of the state, including state name, assignment mode, and
    /// serializer.</summary>
    public RegisteredBroadcastStateBackendMetaInfo<TKey, TValue> StateMetaInfo { get; internal set; }

    internal override RegisteredBroadcastStateBackendMetaInfo UntypedStateMetaInfo => StateMetaInfo;

    public HeapBroadcastState<TKey, TValue> DeepCopy()
    {
        TypeSerializer<TKey> keySerializer = StateMetaInfo.KeySerializer;
        TypeSerializer<TValue> valueSerializer = StateMetaInfo.ValueSerializer;
        var copy = new HeapBroadcastState<TKey, TValue>(StateMetaInfo.DeepCopy());
        copy._backingMap.EnsureCapacity(_backingMap.Count);
        foreach ((TKey key, TValue value) in _backingMap)
        {
            copy._backingMap.Add(
                keySerializer.Copy(key), value is null ? value : valueSerializer.Copy(value));
        }
        return copy;
    }

    internal override HeapBroadcastState DeepCopyUntyped() => DeepCopy();

    /// <inheritdoc/>
    public override void Clear() => _backingMap.Clear();

    /// <inheritdoc/>
    public override long Write(FSDataOutputStream output)
    {
        long partitionOffset = output.GetPos();
        TypeSerializer<TKey> keySerializer = StateMetaInfo.KeySerializer;
        TypeSerializer<TValue> valueSerializer = StateMetaInfo.ValueSerializer;
        var view = new DataOutputViewStreamWrapper(output);
        view.WriteInt(_backingMap.Count);
        foreach ((TKey key, TValue value) in _backingMap)
        {
            keySerializer.Serialize(key, view);
            valueSerializer.Serialize(value, view);
        }
        return partitionOffset;
    }

    internal override void ReadElements(
        IDataInputView input, RegisteredBroadcastStateBackendMetaInfo metaInfo)
    {
        if (metaInfo is not RegisteredBroadcastStateBackendMetaInfo<TKey, TValue>
            {
                KeySerializer: var keySerializer,
                ValueSerializer: var valueSerializer,
            })
        {
            throw RegisteredStateMetaInfoBase.NewDifferentTypesException(StateMetaInfo, metaInfo);
        }
        int size = input.ReadInt();
        for (int i = 0; i < size; i++)
        {
            TKey key = keySerializer.Deserialize(input);
            _backingMap[key] = valueSerializer.Deserialize(input);
        }
    }

    internal override HeapBroadcastState<TNewKey, TNewValue>? ConvertTo<TNewKey, TNewValue>(
        RegisteredBroadcastStateBackendMetaInfo<TNewKey, TNewValue> stateMetaInfo)
    {
        if (RestoredStateConverter.Create<TKey, TNewKey>(
                stateMetaInfo.KeySerializer.SnapshotConfiguration(),
                StateMetaInfo.PreviousKeySerializerSnapshot!,
                Ttl.TtlTimeProvider.Default) is not { } convertKey
            || RestoredStateConverter.Create<TValue, TNewValue>(
                stateMetaInfo.ValueSerializer.SnapshotConfiguration(),
                StateMetaInfo.PreviousValueSerializerSnapshot!,
                Ttl.TtlTimeProvider.Default) is not { } convertValue)
        {
            return null;
        }

        var newState = new HeapBroadcastState<TNewKey, TNewValue>(stateMetaInfo);
        foreach ((TKey key, TValue value) in _backingMap)
        {
            newState._backingMap[convertKey(key)] = convertValue(value);
        }
        return newState;
    }

    /// <inheritdoc/>
    public TValue? Get(TKey key) => _backingMap.GetValueOrDefault(key);

    /// <inheritdoc/>
    public void Put(TKey key, TValue value) => _backingMap[key] = value;

    /// <inheritdoc/>
    public void PutAll(IDictionary<TKey, TValue> map)
    {
        foreach ((TKey key, TValue value) in map)
        {
            _backingMap[key] = value;
        }
    }

    /// <inheritdoc/>
    public void Remove(TKey key) => _backingMap.Remove(key);

    /// <inheritdoc/>
    public bool Contains(TKey key) => _backingMap.ContainsKey(key);

    /// <inheritdoc/>
    public IEnumerable<KeyValuePair<TKey, TValue>> Entries() => _backingMap;

    /// <inheritdoc/>
    public IEnumerable<KeyValuePair<TKey, TValue>> ImmutableEntries() =>
        new ReadOnlyDictionary<TKey, TValue>(_backingMap);

    public override string ToString() =>
        $"HeapBroadcastState{{stateMetaInfo={StateMetaInfo}, "
            + $"backingMap={{{string.Join(", ", _backingMap)}}}}}";
}
