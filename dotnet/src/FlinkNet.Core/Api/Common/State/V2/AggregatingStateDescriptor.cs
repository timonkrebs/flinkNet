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

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// A <see cref="StateDescriptor{T}"/> for <see cref="IAggregatingState{TIn, TOut}"/>.
///
/// <para>The type internally stored in the state is the type of the accumulator of the
/// <see cref="IAggregateFunction{TIn, TAcc, TOut}"/>.</para>
/// </summary>
/// <typeparam name="TIn">The type of the values that are added to the state.</typeparam>
/// <typeparam name="TAcc">The type of the accumulator (intermediate aggregation state).</typeparam>
/// <typeparam name="TOut">The type of the values that are returned from the state.</typeparam>
[Experimental]
public class AggregatingStateDescriptor<TIn, TAcc, TOut> : StateDescriptor<TAcc>
{
    /// <summary>Create a new state descriptor with the given stateId and function.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="aggregateFunction">The function used to aggregate the state.</param>
    /// <inheritdoc cref="StateDescriptor{T}(string)" path="/exception"/>
    public AggregatingStateDescriptor(
        string stateId, IAggregateFunction<TIn, TAcc, TOut> aggregateFunction)
        : base(stateId)
    {
        ArgumentNullException.ThrowIfNull(aggregateFunction);
        AggregateFunction = aggregateFunction;
    }

    /// <summary>Create a new state descriptor with the given stateId, function, and type.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="aggregateFunction">The function used to aggregate the state.</param>
    /// <param name="typeInfo">The type of the accumulator. The accumulator is stored in the
    /// state.</param>
    public AggregatingStateDescriptor(
        string stateId,
        IAggregateFunction<TIn, TAcc, TOut> aggregateFunction,
        TypeInformation<TAcc> typeInfo)
        : base(stateId, typeInfo)
    {
        ArgumentNullException.ThrowIfNull(aggregateFunction);
        AggregateFunction = aggregateFunction;
    }

    /// <summary>Create a new state descriptor with the given stateId, function, and the given type
    /// serializer.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="aggregateFunction">The function used to aggregate the state.</param>
    /// <param name="serializer">The type serializer for accumulator.</param>
    public AggregatingStateDescriptor(
        string stateId,
        IAggregateFunction<TIn, TAcc, TOut> aggregateFunction,
        TypeSerializer<TAcc> serializer)
        : base(stateId, serializer)
    {
        ArgumentNullException.ThrowIfNull(aggregateFunction);
        AggregateFunction = aggregateFunction;
    }

    /// <summary>The aggregate function for this state.</summary>
    public IAggregateFunction<TIn, TAcc, TOut> AggregateFunction { get; }

    /// <inheritdoc/>
    [Internal]
    public override StateType Type => StateType.Aggregating;
}
