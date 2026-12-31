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
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Heap-backed partitioned <see cref="Api.Common.State.IMapState{TKey, TValue}"/> that is
/// snapshotted into files.</summary>
/// <param name="stateTable">The state table for which this state is associated to.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="TUserKey">The type of the keys in the state.</typeparam>
/// <typeparam name="TUserValue">The type of the values in the state.</typeparam>
internal sealed class HeapMapState<TKey, TNamespace, TUserKey, TUserValue>(
    StateTable<TKey, TNamespace, IDictionary<TUserKey, TUserValue>> stateTable)
    : AbstractHeapState<TKey, TNamespace, IDictionary<TUserKey, TUserValue>>(stateTable),
        IInternalMapState<TKey, TNamespace, TUserKey, TUserValue>
    where TUserKey : notnull
{
    /// <summary>The map of the current key and namespace, null if there is none.</summary>
    private IDictionary<TUserKey, TUserValue>? UserMap =>
        StateTable.TryGetValue(
            CurrentNamespace, out IDictionary<TUserKey, TUserValue>? userMap) ? userMap : null;

    public TUserValue? Get(TUserKey key) => TryGetValue(key, out TUserValue? value) ? value : default;

    public bool TryGetValue(TUserKey key, [MaybeNullWhen(false)] out TUserValue value)
    {
        value = default;
        return UserMap is { } userMap && userMap.TryGetValue(key, out value);
    }

    public void Put(TUserKey key, TUserValue value) => GetOrCreateUserMap()[key] = value;

    public void PutAll(IDictionary<TUserKey, TUserValue> map)
    {
        IDictionary<TUserKey, TUserValue> userMap = GetOrCreateUserMap();
        foreach ((TUserKey key, TUserValue value) in map)
        {
            userMap[key] = value;
        }
    }

    public void Remove(TUserKey key)
    {
        if (UserMap is { } userMap)
        {
            userMap.Remove(key);
            if (userMap.Count == 0)
            {
                Clear();
            }
        }
    }

    public bool Contains(TUserKey key) => UserMap is { } userMap && userMap.ContainsKey(key);

    public IEnumerable<KeyValuePair<TUserKey, TUserValue>> Entries() => UserMap ?? NoEntries;

    public IEnumerable<TUserKey> Keys() => UserMap?.Keys ?? NoEntries.Keys;

    public IEnumerable<TUserValue> Values() => UserMap?.Values ?? NoEntries.Values;

    public bool IsEmpty() => UserMap is not { Count: > 0 };

    private static IDictionary<TUserKey, TUserValue> NoEntries =>
        System.Collections.Immutable.ImmutableDictionary<TUserKey, TUserValue>.Empty;

    private IDictionary<TUserKey, TUserValue> GetOrCreateUserMap()
    {
        if (UserMap is not { } userMap)
        {
            userMap = new Dictionary<TUserKey, TUserValue>(JavaEqualityComparer<TUserKey>.Default);
            StateTable.Put(CurrentNamespace, userMap);
        }
        return userMap;
    }
}
