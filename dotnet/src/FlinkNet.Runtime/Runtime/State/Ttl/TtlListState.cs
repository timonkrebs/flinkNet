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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps list state with TTL logic.</summary>
/// <param name="original">The state, whose elements have a timestamp.</param>
/// <param name="valueSerializer">The serializer of the list without timestamps.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="T">Type of the user entry value of state with TTL</typeparam>
internal sealed class TtlListState<TKey, TNamespace, T>(
    IInternalListState<TKey, TNamespace, TtlValue<T>> original,
    TypeSerializer<IList<T>> valueSerializer,
    StateTtlConfig config,
    ITtlTimeProvider timeProvider)
    : AbstractTtlState<
        TKey, TNamespace, IList<T>, IList<TtlValue<T>>, IInternalListState<TKey, TNamespace, TtlValue<T>>>(
            original, valueSerializer, config, timeProvider),
        IInternalListState<TKey, TNamespace, T>
{
    public void Update(IList<T> values)
    {
        StateAccessed();
        UpdateInternal(values);
    }

    public void AddAll(IList<T> values)
    {
        StateAccessed();
        if (values is null)
        {
            throw new ArgumentNullException(nameof(values), "List of values to add cannot be null.");
        }
        Original.AddAll(WithTs(values));
    }

    public IEnumerable<T> Get()
    {
        StateAccessed();
        if (Original.Get() is not { } ttlValues)
        {
            return [];
        }

        if (UpdateTsOnRead)
        {
            // the underlying state in backend is iterated in UpdateTs anyways
            // to avoid reiterating backend in GetUnexpired
            // it is collected and iterated next time in memory
            IReadOnlyCollection<TtlValue<T>> collected =
                ttlValues as IReadOnlyCollection<TtlValue<T>> ?? ttlValues.ToList();
            UpdateTs(collected);
            ttlValues = collected;
        }
        return GetUnexpired(ttlValues);
    }

    private void UpdateTs(IReadOnlyCollection<TtlValue<T>> ttlValues)
    {
        var unexpiredWithUpdatedTs = new List<TtlValue<T>>(ttlValues.Count);
        long currentTimestamp = TimeProvider.CurrentTimestamp;
        foreach (TtlValue<T> ttlValue in ttlValues)
        {
            if (!TtlUtils.IsExpired(ttlValue.LastAccessTimestamp, Ttl, currentTimestamp))
            {
                unexpiredWithUpdatedTs.Add(new TtlValue<T>(ttlValue.UserValue, currentTimestamp));
            }
        }
        if (unexpiredWithUpdatedTs.Count > 0)
        {
            Original.Update(unexpiredWithUpdatedTs);
        }
    }

    /// <summary>Returns the elements that the user can see. Clears the state at the end if all have
    /// expired.</summary>
    private IEnumerable<T> GetUnexpired(IEnumerable<TtlValue<T>> ttlValues)
    {
        bool anyUnexpired = false;
        foreach (TtlValue<T> ttlValue in ttlValues)
        {
            bool unexpired = !IsExpired(ttlValue);
            anyUnexpired |= unexpired;
            if (unexpired || ReturnExpired)
            {
                yield return ttlValue.UserValue;
            }
        }
        if (!anyUnexpired)
        {
            Original.Clear();
        }
    }

    public void Add(T value)
    {
        StateAccessed();
        if (value is null)
        {
            throw new ArgumentNullException(nameof(value), "You cannot add null to a ListState.");
        }
        Original.Add(WrapWithTs(value));
    }

    public override bool FilterUnexpired(ref IList<TtlValue<T>> ttlValue)
    {
        // the update operation will clear the whole state if the list becomes empty after init
        if (ttlValue.Count == 0)
        {
            return true;
        }

        long currentTimestamp = TimeProvider.CurrentTimestamp;
        bool IsExpiredNow(TtlValue<T> element) =>
            TtlUtils.IsExpired(element.LastAccessTimestamp, Ttl, currentTimestamp);

        if (ttlValue.Any(IsExpiredNow))
        {
            // we have to do the defensive copy to update the value
            TypeSerializer<TtlValue<T>> elementSerializer =
                ((ListSerializer<TtlValue<T>>)Original.ValueSerializer).ElementSerializer;
            ttlValue =
                ttlValue.Where(element => !IsExpiredNow(element)).Select(elementSerializer.Copy).ToList();
        }
        return ttlValue.Count > 0;
    }

    public void MergeNamespaces(TNamespace target, IReadOnlyCollection<TNamespace>? sources) =>
        Original.MergeNamespaces(target, sources);

    public bool TryGetInternal([MaybeNullWhen(false)] out IList<T> value)
    {
        value = Get().ToList();
        return value.Count > 0;
    }

    public void UpdateInternal(IList<T> valueToStore)
    {
        if (valueToStore is null)
        {
            throw new ArgumentNullException(nameof(valueToStore), "List of values to update cannot be null.");
        }
        Original.Update(WithTs(valueToStore));
    }

    private List<TtlValue<T>> WithTs(IList<T> values)
    {
        long currentTimestamp = TimeProvider.CurrentTimestamp;
        var withTs = new List<TtlValue<T>>(values.Count);
        foreach (T value in values)
        {
            if (value is null)
            {
                throw new ArgumentNullException(
                    nameof(values), "You cannot have null element in a ListState.");
            }
            withTs.Add(new TtlValue<T>(value, currentTimestamp));
        }
        return withTs;
    }
}
