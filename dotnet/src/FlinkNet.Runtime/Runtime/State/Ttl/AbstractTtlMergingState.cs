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

/// <summary>
/// What <see cref="TtlReducingState{TKey, TNamespace, T}"/> and
/// <see cref="TtlAggregatingState{TKey, TNamespace, TIn, TAcc, TOut}"/> have in common.
///
/// <para>Not in Java, where both contain this code.</para>
/// </summary>
/// <param name="original">The state, whose values have a timestamp.</param>
/// <param name="valueSerializer">The serializer of the values without a timestamp.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TIn">Type of the value added to the state</typeparam>
/// <typeparam name="TValue">The type of values kept internally in state without TTL</typeparam>
/// <typeparam name="TTtlIn">Type of the value added to the original state</typeparam>
/// <typeparam name="TOut">Type of the value extracted from the state</typeparam>
/// <typeparam name="TTtlOut">Type of the value extracted from the original state</typeparam>
/// <typeparam name="TOriginal">Type of originally wrapped state object</typeparam>
internal abstract class AbstractTtlMergingState<
    TKey, TNamespace, TIn, TValue, TOut, TTtlIn, TTtlOut, TOriginal>(
    TOriginal original,
    TypeSerializer<TValue> valueSerializer,
    StateTtlConfig config,
    ITtlTimeProvider timeProvider)
    : AbstractTtlState<TKey, TNamespace, TValue, TtlValue<TValue>, TOriginal>(
        original, valueSerializer, config, timeProvider),
        IInternalMergingState<TKey, TNamespace, TIn, TValue, TOut>
    where TOriginal : IInternalMergingState<TKey, TNamespace, TTtlIn, TtlValue<TValue>, TTtlOut>
{
    public abstract TOut? Get();

    public abstract void Add(TIn value);

    public bool TryGetInternal([MaybeNullWhen(false)] out TValue value)
    {
        if (Original.TryGetInternal(out TtlValue<TValue> ttlValue) && CheckAndUpdate(ttlValue))
        {
            value = ttlValue.UserValue;
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>Clears the state if it has expired, or updates its timestamp if this is configured.</summary>
    /// <returns>whether the user can see the value.</returns>
    private bool CheckAndUpdate(TtlValue<TValue> ttlValue)
    {
        if (IsExpired(ttlValue))
        {
            Original.Clear();
            return ReturnExpired;
        }

        if (UpdateTsOnRead)
        {
            Original.UpdateInternal(RewrapWithNewTs(ttlValue));
        }

        return true;
    }

    public void UpdateInternal(TValue valueToStore) => Original.UpdateInternal(WrapWithTs(valueToStore));

    public void MergeNamespaces(TNamespace target, IReadOnlyCollection<TNamespace>? sources) =>
        Original.MergeNamespaces(target, sources);

    public override bool FilterUnexpired(ref TtlValue<TValue> ttlValue) => !IsExpired(ttlValue);
}
