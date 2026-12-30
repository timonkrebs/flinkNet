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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps map state with TTL logic.</summary>
/// <param name="original">The state, whose values have a timestamp.</param>
/// <param name="valueSerializer">The serializer of the map without timestamps.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TUserKey">Type of the user entry key of state with TTL</typeparam>
/// <typeparam name="TUserValue">Type of the user entry value of state with TTL</typeparam>
internal sealed class TtlMapState<TKey, TNamespace, TUserKey, TUserValue>(
    IInternalMapState<TKey, TNamespace, TUserKey, TtlValue<TUserValue>> original,
    TypeSerializer<IDictionary<TUserKey, TUserValue>> valueSerializer,
    StateTtlConfig config,
    ITtlTimeProvider timeProvider)
    : AbstractTtlState<
        TKey,
        TNamespace,
        IDictionary<TUserKey, TUserValue>,
        IDictionary<TUserKey, TtlValue<TUserValue>>,
        IInternalMapState<TKey, TNamespace, TUserKey, TtlValue<TUserValue>>>(
            original, valueSerializer, config, timeProvider),
        IInternalMapState<TKey, TNamespace, TUserKey, TUserValue>
    where TUserKey : notnull
{
    public TUserValue? Get(TUserKey key) => TryGetValue(key, out TUserValue? value) ? value : default;

    public bool TryGetValue(TUserKey key, [MaybeNullWhen(false)] out TUserValue value)
    {
        StateAccessed();
        if (Original.TryGetValue(key, out TtlValue<TUserValue> ttlValue) && CheckAndUpdate(key, ttlValue))
        {
            value = ttlValue.UserValue;
            return true;
        }

        value = default;
        return false;
    }

    public bool Contains(TUserKey key) => TryGetValue(key, out _);

    /// <summary>Removes an expired value, or updates its timestamp if this is configured.</summary>
    /// <returns>whether the user can see the value.</returns>
    private bool CheckAndUpdate(TUserKey key, TtlValue<TUserValue> ttlValue)
    {
        if (IsExpired(ttlValue))
        {
            Original.Remove(key);
            return ReturnExpired;
        }
        if (UpdateTsOnRead)
        {
            Original.Put(key, RewrapWithNewTs(ttlValue));
        }
        return true;
    }

    public void Put(TUserKey key, TUserValue value)
    {
        StateAccessed();
        Original.Put(key, WrapWithTs(value));
    }

    public void PutAll(IDictionary<TUserKey, TUserValue> map)
    {
        StateAccessed();
        if (map is null)
        {
            return;
        }
        long currentTimestamp = TimeProvider.CurrentTimestamp;
        Original.PutAll(map.ToDictionary(
            entry => entry.Key,
            entry => new TtlValue<TUserValue>(entry.Value, currentTimestamp),
            JavaEqualityComparer<TUserKey>.Default));
    }

    public void Remove(TUserKey key)
    {
        StateAccessed();
        Original.Remove(key);
    }

    public IEnumerable<KeyValuePair<TUserKey, TUserValue>> Entries()
    {
        StateAccessed();
        return GetUnexpired(Original.Entries());
    }

    public IEnumerable<TUserKey> Keys() => Entries().Select(entry => entry.Key);

    public IEnumerable<TUserValue> Values() => Entries().Select(entry => entry.Value);

    private IEnumerable<KeyValuePair<TUserKey, TUserValue>> GetUnexpired(
        IEnumerable<KeyValuePair<TUserKey, TtlValue<TUserValue>>> entries)
    {
        foreach ((TUserKey key, TtlValue<TUserValue> ttlValue) in entries)
        {
            if (CheckAndUpdate(key, ttlValue))
            {
                yield return new KeyValuePair<TUserKey, TUserValue>(key, ttlValue.UserValue);
            }
        }
    }

    public bool IsEmpty()
    {
        StateAccessed();
        return Original.IsEmpty();
    }

    public override bool FilterUnexpired(ref IDictionary<TUserKey, TtlValue<TUserValue>> ttlValue)
    {
        // the remove operation will clear the whole state if the map becomes empty after init
        if (ttlValue.Count == 0)
        {
            return true;
        }

        if (ttlValue.Any(entry => IsExpired(entry.Value)))
        {
            // we have to do the defensive copy to update the value
            TypeSerializer<TtlValue<TUserValue>> serializer =
                ((MapSerializer<TUserKey, TtlValue<TUserValue>>)Original.ValueSerializer).ValueSerializer;
            ttlValue = ttlValue
                .Where(entry => !IsExpired(entry.Value))
                .ToDictionary(
                    entry => entry.Key,
                    entry => entry.Value.UserValue is null ? entry.Value : serializer.Copy(entry.Value),
                    JavaEqualityComparer<TUserKey>.Default);
        }
        return ttlValue.Count > 0;
    }
}
