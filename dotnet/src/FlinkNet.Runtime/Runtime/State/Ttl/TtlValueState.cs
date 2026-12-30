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
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps value state with TTL logic.</summary>
/// <param name="original">The state, whose values have a timestamp.</param>
/// <param name="valueSerializer">The serializer of the values without a timestamp.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="T">Type of the user value of state with TTL</typeparam>
internal sealed class TtlValueState<TKey, TNamespace, T>(
    IInternalValueState<TKey, TNamespace, TtlValue<T>> original,
    TypeSerializer<T> valueSerializer,
    StateTtlConfig config,
    ITtlTimeProvider timeProvider)
    : AbstractTtlState<TKey, TNamespace, T, TtlValue<T>, IInternalValueState<TKey, TNamespace, TtlValue<T>>>(
        original, valueSerializer, config, timeProvider),
        IInternalValueState<TKey, TNamespace, T>
{
    public T? Value() => TryGetValue(out T? value) ? value : default;

    public bool TryGetValue([MaybeNullWhen(false)] out T value)
    {
        StateAccessed();
        if (Original.TryGetValue(out TtlValue<T> ttlValue) && CheckAndUpdate(ttlValue))
        {
            value = ttlValue.UserValue;
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>Clears the state if it has expired, or updates its timestamp if this is configured.</summary>
    /// <returns>whether the user can see the value.</returns>
    private bool CheckAndUpdate(TtlValue<T> ttlValue)
    {
        if (IsExpired(ttlValue))
        {
            Original.Clear();
            return ReturnExpired;
        }

        if (UpdateTsOnRead)
        {
            Original.Update(RewrapWithNewTs(ttlValue));
        }

        return true;
    }

    public void Update(T? value)
    {
        StateAccessed();
        if (value is null)
        {
            Original.Clear();
        }
        else
        {
            Original.Update(WrapWithTs(value));
        }
    }

    public override void Clear()
    {
        Original.Clear();
        StateAccessed();
    }

    public override bool FilterUnexpired(ref TtlValue<T> ttlValue) => !IsExpired(ttlValue);
}
