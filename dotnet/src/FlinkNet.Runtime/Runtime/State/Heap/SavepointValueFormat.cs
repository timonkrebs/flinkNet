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

using System.Reflection;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using StateType = FlinkNet.Api.Common.State.StateDescriptor.StateType;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>A snapshot of state in memory that can be written into a savepoint. For the format, see
/// <see cref="Restore.FullSnapshotRestoreOperation{TKey}"/>.</summary>
internal interface ISavepointSnapshot
{
    /// <summary>Returns the entries of a key group.</summary>
    /// <param name="keyGroupId">The key group.</param>
    /// <param name="keyGroupPrefixBytes">The number of bytes of the key group at the start of a key.</param>
    IEnumerable<(byte[] Key, byte[] Value)> GetSavepointEntries(int keyGroupId, int keyGroupPrefixBytes);
}

/// <summary>Reads the entries of a state from a savepoint.</summary>
internal interface ISavepointEntryReader
{
    void ReadEntry(byte[] entryKey, byte[] entryValue);
}

/// <summary>Creates <see cref="SavepointValueFormat{TState}"/>s.</summary>
internal static class SavepointValueFormat
{
    internal static SavepointValueFormat<TState> Create<TState>(
        StateType stateType, TypeSerializer<TState> stateSerializer) => stateType switch
        {
            StateType.List => Create(typeof(ListFormat<>), stateSerializer),
            StateType.Map => Create(typeof(MapFormat<,>), stateSerializer),
            StateType.Unknown => throw new InvalidOperationException("Unknown state type: " + stateType),
            _ => new SingleValueFormat<TState>(stateSerializer),
        };

    /// <summary>PORT NOTE: uses reflection, since the types of the elements are only known from the type of
    /// the whole list or map. In Java, the casts are not checked.</summary>
    private static SavepointValueFormat<TState> Create<TState>(
        Type format, TypeSerializer<TState> stateSerializer) =>
        (SavepointValueFormat<TState>)Activator.CreateInstance(
            format.MakeGenericType(typeof(TState).GetGenericArguments()),
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.DoNotWrapExceptions,
            null,
            [stateSerializer],
            null)!;

    /// <summary>The format of a state with a single value, which is one entry.</summary>
    private sealed class SingleValueFormat<TState>(TypeSerializer<TState> stateSerializer)
        : SavepointValueFormat<TState>
    {
        private readonly DataOutputSerializer _valueOut = new(64);

        internal override IEnumerable<(byte[] Key, byte[] Value)> Write<TKey>(
            TState state, SerializedCompositeKeyBuilder<TKey> compositeKeyBuilder)
        {
            _valueOut.Clear();
            stateSerializer.Serialize(state, _valueOut);
            return [(compositeKeyBuilder.Build(), _valueOut.GetCopyOfBuffer())];
        }

        internal override void Read<TKey, TNamespace>(
            StateTable<TKey, TNamespace, TState> table,
            TKey key,
            int keyGroup,
            TNamespace ns,
            DataInputDeserializer keyInput,
            DataInputDeserializer valueInput) =>
            table.PutRestored(key, keyGroup, ns, stateSerializer.Deserialize(valueInput));
    }

    /// <summary>The format of a list, which is one entry, unless the list is empty.</summary>
    private sealed class ListFormat<T>(TypeSerializer<IList<T>> stateSerializer)
        : SavepointValueFormat<IList<T>>
    {
        private readonly TypeSerializer<T> _elementSerializer =
            ((ListSerializer<T>)stateSerializer).ElementSerializer;

        private readonly ListDelimitedSerializer _listDelimitedSerializer = new();

        internal override IEnumerable<(byte[] Key, byte[] Value)> Write<TKey>(
            IList<T> state, SerializedCompositeKeyBuilder<TKey> compositeKeyBuilder) =>
            state.Count == 0
                ? []
                : [(compositeKeyBuilder.Build(), _listDelimitedSerializer.SerializeList(
                    state, _elementSerializer))];

        internal override void Read<TKey, TNamespace>(
            StateTable<TKey, TNamespace, IList<T>> table,
            TKey key,
            int keyGroup,
            TNamespace ns,
            DataInputDeserializer keyInput,
            DataInputDeserializer valueInput)
        {
            List<T> list = [];
            while (ListDelimitedSerializer.TryDeserializeNextElement(
                valueInput, _elementSerializer, out T? element))
            {
                list.Add(element);
            }
            table.PutRestored(key, keyGroup, ns, list);
        }
    }

    /// <summary>The format of a map, which has an entry for each of the map's entries.</summary>
    private sealed class MapFormat<TUserKey, TUserValue>(
        TypeSerializer<IDictionary<TUserKey, TUserValue>> stateSerializer)
        : SavepointValueFormat<IDictionary<TUserKey, TUserValue>>
        where TUserKey : notnull
    {
        private readonly MapSerializer<TUserKey, TUserValue> _mapSerializer =
            (MapSerializer<TUserKey, TUserValue>)stateSerializer;

        private readonly DataOutputSerializer _valueOut = new(64);

        internal override IEnumerable<(byte[] Key, byte[] Value)> Write<TKey>(
            IDictionary<TUserKey, TUserValue> state, SerializedCompositeKeyBuilder<TKey> compositeKeyBuilder)
        {
            foreach ((TUserKey userKey, TUserValue userValue) in state)
            {
                byte[] key = compositeKeyBuilder.BuildCompositeKeyUserKey(
                    userKey, _mapSerializer.KeySerializer);
                _valueOut.Clear();
                _valueOut.WriteBoolean(userValue is null);

                // PORT NOTE: Java also calls the serializer for null, which most serializers do not support,
                // so that the savepoint fails. No version of Flink reads what follows after the flag.
                if (userValue is not null)
                {
                    _mapSerializer.ValueSerializer.Serialize(userValue, _valueOut);
                }
                yield return (key, _valueOut.GetCopyOfBuffer());
            }
        }

        internal override void Read<TKey, TNamespace>(
            StateTable<TKey, TNamespace, IDictionary<TUserKey, TUserValue>> table,
            TKey key,
            int keyGroup,
            TNamespace ns,
            DataInputDeserializer keyInput,
            DataInputDeserializer valueInput)
        {
            TUserKey userKey = _mapSerializer.KeySerializer.Deserialize(keyInput);
            TUserValue? userValue = default;
            if (!valueInput.ReadBoolean())
            {
                userValue = _mapSerializer.ValueSerializer.Deserialize(valueInput);
            }
            else if (userValue is not null)
            {
                throw new IOException(
                    $"The savepoint contains a map with a null value, which the type {typeof(TUserValue)} "
                        + "cannot represent. Use a nullable type instead.");
            }

            if (!table.TryGetRestored(key, keyGroup, ns, out IDictionary<TUserKey, TUserValue>? userMap))
            {
                userMap = _mapSerializer.CreateInstance();
                table.PutRestored(key, keyGroup, ns, userMap);
            }
            userMap[userKey] = userValue!;
        }
    }
}

/// <summary>Writes the values of a certain type of state into a savepoint, and reads them.</summary>
/// <typeparam name="TState">type of state</typeparam>
internal abstract class SavepointValueFormat<TState>
{
    /// <summary>Returns the entries of a value.</summary>
    /// <param name="state">The value.</param>
    /// <param name="compositeKeyBuilder">Already has the key and the namespace of the value.</param>
    internal abstract IEnumerable<(byte[] Key, byte[] Value)> Write<TKey>(
        TState state, SerializedCompositeKeyBuilder<TKey> compositeKeyBuilder);

    /// <summary>Adds an entry to a table.</summary>
    /// <param name="table">The table.</param>
    /// <param name="key">The key.</param>
    /// <param name="keyGroup">The key group in which the key was saved.</param>
    /// <param name="ns">The namespace.</param>
    /// <param name="keyInput">What follows after the namespace.</param>
    /// <param name="valueInput">The value of the entry.</param>
    internal abstract void Read<TKey, TNamespace>(
        StateTable<TKey, TNamespace, TState> table,
        TKey key,
        int keyGroup,
        TNamespace ns,
        DataInputDeserializer keyInput,
        DataInputDeserializer valueInput);
}
