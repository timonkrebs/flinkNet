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

using FlinkNet.Annotations;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.Common.State;

/// <summary>
/// A <see cref="StateDescriptor{TState, T}"/> for <see cref="IAggregatingState{TIn, TOut}"/>.
///
/// <para>The type internally stored in the state is the type of the accumulator of the
/// <see cref="IAggregateFunction{TIn, TAcc, TOut}"/>.</para>
/// </summary>
/// <typeparam name="TIn">The type of the values that are added to the state.</typeparam>
/// <typeparam name="TAcc">The type of the accumulator (intermediate aggregation state).</typeparam>
/// <typeparam name="TOut">The type of the values that are returned from the state.</typeparam>
[PublicEvolving]
public class AggregatingStateDescriptor<TIn, TAcc, TOut>
    : StateDescriptor<IAggregatingState<TIn, TOut>, TAcc>
{
    /// <summary>Creates a new state descriptor with the given name and function.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="aggFunction">The function used to aggregate the state.</param>
    /// <inheritdoc cref="StateDescriptor{TState, T}(string)" path="/exception"/>
    public AggregatingStateDescriptor(string name, IAggregateFunction<TIn, TAcc, TOut> aggFunction)
        : base(name)
    {
        ArgumentNullException.ThrowIfNull(aggFunction);
        AggregateFunction = aggFunction;
    }

    /// <summary>Creates a new state descriptor with the given name, function, and type.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="aggFunction">The function used to aggregate the state.</param>
    /// <param name="stateType">The type of the accumulator. The accumulator is stored in the
    /// state.</param>
    public AggregatingStateDescriptor(
        string name, IAggregateFunction<TIn, TAcc, TOut> aggFunction, TypeInformation<TAcc> stateType)
        : base(name, stateType)
    {
        ArgumentNullException.ThrowIfNull(aggFunction);
        AggregateFunction = aggFunction;
    }

    /// <summary>Creates a new state descriptor with the given name, function, and serializer.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="aggFunction">The function used to aggregate the state.</param>
    /// <param name="typeSerializer">The serializer for the accumulator. The accumulator is stored in the
    /// state.</param>
    public AggregatingStateDescriptor(
        string name, IAggregateFunction<TIn, TAcc, TOut> aggFunction, TypeSerializer<TAcc> typeSerializer)
        : base(name, typeSerializer)
    {
        ArgumentNullException.ThrowIfNull(aggFunction);
        AggregateFunction = aggFunction;
    }

    /// <summary>The aggregate function to be used for the state.</summary>
    public IAggregateFunction<TIn, TAcc, TOut> AggregateFunction { get; }

    public override StateType Type => StateType.Aggregating;

    internal override TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitAggregating(this);
}
