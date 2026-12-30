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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps aggregating state with TTL logic.</summary>
/// <param name="original">The state, whose values have a timestamp.</param>
/// <param name="aggregateFunction">The function of the user.</param>
/// <param name="valueSerializer">The serializer of the values without a timestamp.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TIn">Type of the value added to the state</typeparam>
/// <typeparam name="TAcc">The type of the accumulator (intermediate aggregate state).</typeparam>
/// <typeparam name="TOut">Type of the value extracted from the state</typeparam>
internal sealed class TtlAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>(
    IInternalAggregatingState<TKey, TNamespace, TIn, TtlValue<TAcc>, TOut> original,
    IAggregateFunction<TIn, TAcc, TOut> aggregateFunction,
    TypeSerializer<TAcc> valueSerializer,
    StateTtlConfig config,
    ITtlTimeProvider timeProvider)
    : AbstractTtlMergingState<
        TKey,
        TNamespace,
        TIn,
        TAcc,
        TOut,
        TIn,
        TOut,
        IInternalAggregatingState<TKey, TNamespace, TIn, TtlValue<TAcc>, TOut>>(
            original, valueSerializer, config, timeProvider),
        IInternalAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>
{
    public override TOut? Get()
    {
        StateAccessed();
        return TryGetInternal(out TAcc? accumulator) ? aggregateFunction.GetResult(accumulator) : default;
    }

    public override void Add(TIn value)
    {
        StateAccessed();
        Original.Add(value);
    }
}
