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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>Base class for TTL logic wrappers of state objects.</summary>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TValue">The type of values kept internally in state without TTL</typeparam>
/// <typeparam name="TTtlValue">The type of values kept internally in state with TTL</typeparam>
/// <typeparam name="TOriginal">Type of originally wrapped state object</typeparam>
internal abstract class AbstractTtlState<TKey, TNamespace, TValue, TTtlValue, TOriginal>
    : AbstractTtlDecorator<TOriginal>, IInternalKvState<TKey, TNamespace, TValue>
    where TOriginal : IInternalKvState<TKey, TNamespace, TTtlValue>
{
    /// <summary>Creates a wrapper.</summary>
    /// <param name="original">The state, whose values have a timestamp.</param>
    /// <param name="valueSerializer">The serializer of the values without a timestamp.</param>
    /// <param name="config">The configuration of the state.</param>
    /// <param name="timeProvider">The current time.</param>
    protected AbstractTtlState(
        TOriginal original,
        TypeSerializer<TValue> valueSerializer,
        StateTtlConfig config,
        ITtlTimeProvider timeProvider)
        : base(original, config, timeProvider)
    {
        ValueSerializer = valueSerializer;
        if (config.GetCleanupStrategies().IncrementalCleanupStrategy is { } strategy)
        {
            IncrementalCleanup = new(strategy.CleanupSize, original, FilterUnexpired);
        }
    }

    public TypeSerializer<TKey> KeySerializer => Original.KeySerializer;

    public TypeSerializer<TNamespace> NamespaceSerializer => Original.NamespaceSerializer;

    public TypeSerializer<TValue> ValueSerializer { get; }

    /// <summary>What is called for each access, null if nothing is cleaned up in the background.</summary>
    public TtlIncrementalCleanup<TKey, TNamespace, TTtlValue>? IncrementalCleanup { get; }

    public void SetCurrentNamespace(TNamespace ns) => Original.SetCurrentNamespace(ns);

    public virtual void Clear() => Original.Clear();

    /// <summary>
    /// Check if state has expired or not and update it if it has partially expired.
    ///
    /// <para>PORT NOTE: stands in for Java's <c>getUnexpiredOrNull</c>.</para>
    /// </summary>
    /// <param name="ttlValue">state value to check, which is replaced by a copy without the expired parts if
    /// there are any</param>
    /// <returns>false if the state has expired completely</returns>
    public abstract bool FilterUnexpired(ref TTtlValue ttlValue);

    public IStateIncrementalVisitor<TKey, TNamespace, TValue> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords) => throw new NotSupportedException();

    /// <summary>Cleans up some state, if this is configured.</summary>
    protected void StateAccessed() => IncrementalCleanup?.StateAccessed();
}
