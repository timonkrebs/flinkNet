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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps aggregating function with TTL logic.</summary>
/// <param name="aggFunction">The function of the user.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="TIn">The type of the values that are aggregated (input values)</typeparam>
/// <typeparam name="TAcc">The type of the accumulator (intermediate aggregate state).</typeparam>
/// <typeparam name="TOut">The type of the aggregated result</typeparam>
internal sealed class TtlAggregateFunction<TIn, TAcc, TOut>(
    IAggregateFunction<TIn, TAcc, TOut> aggFunction, StateTtlConfig config, ITtlTimeProvider timeProvider)
    : AbstractTtlDecorator<IAggregateFunction<TIn, TAcc, TOut>>(aggFunction, config, timeProvider),
        IAggregateFunction<TIn, TtlValue<TAcc>, TOut>
{
    public TtlValue<TAcc> CreateAccumulator() => WrapWithTs(Original.CreateAccumulator());

    public TtlValue<TAcc> Add(TIn value, TtlValue<TAcc> accumulator)
    {
        TAcc userAcc = IsVisible(accumulator) ? accumulator.UserValue : Original.CreateAccumulator();
        return WrapWithTs(Original.Add(value, userAcc));
    }

    /// <summary>
    /// Returns the result of the original function.
    ///
    /// <para>PORT NOTE: Java also checks here whether the accumulator has expired, and updates the state.
    /// <see cref="TtlAggregatingState{TKey, TNamespace, TIn, TAcc, TOut}"/> does this in the port.</para>
    /// </summary>
    public TOut GetResult(TtlValue<TAcc> accumulator) => Original.GetResult(accumulator.UserValue);

    /// <summary>
    /// Merges two accumulators, and ignores one that has expired.
    ///
    /// <para>PORT NOTE: if both have expired, the result is one of them, see
    /// <see cref="TtlReduceFunction{T}.Reduce"/>.</para>
    /// </summary>
    public TtlValue<TAcc> Merge(TtlValue<TAcc> a, TtlValue<TAcc> b)
    {
        bool isVisibleA = IsVisible(a);
        bool isVisibleB = IsVisible(b);
        return isVisibleA && isVisibleB
            ? WrapWithTs(Original.Merge(a.UserValue, b.UserValue))
            : isVisibleA ? RewrapWithNewTs(a)
            : isVisibleB ? RewrapWithNewTs(b)
            : b;
    }
}
