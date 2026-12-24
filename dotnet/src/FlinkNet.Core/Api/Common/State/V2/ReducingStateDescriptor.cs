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
using FlinkNet.Api.Common.Functions.Util;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// <see cref="StateDescriptor{T}"/> for <see cref="IReducingState{T}"/>.
///
/// <para>The function can not be a <see cref="IRichFunction"/>, because the state does not open
/// it.</para>
///
/// <para>PORT NOTE: Java only checks this in its first generation of state descriptors.</para>
/// </summary>
/// <typeparam name="T">The type of the values that can be added to the state.</typeparam>
[Experimental]
public class ReducingStateDescriptor<T> : StateDescriptor<T>
{
    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given stateId and
    /// function.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <inheritdoc cref="StateDescriptor{T}(string)" path="/exception"/>
    public ReducingStateDescriptor(string stateId, IReduceFunction<T> reduceFunction)
        : base(stateId)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given stateId, function and
    /// type.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <param name="typeInfo">The type of the values in the state.</param>
    public ReducingStateDescriptor(
        string stateId, IReduceFunction<T> reduceFunction, TypeInformation<T> typeInfo)
        : base(stateId, typeInfo)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given stateId, function and
    /// serializer.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <param name="serializer">The type serializer for the values in the state.</param>
    public ReducingStateDescriptor(
        string stateId, IReduceFunction<T> reduceFunction, TypeSerializer<T> serializer)
        : base(stateId, serializer)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T})"/>
    public ReducingStateDescriptor(string stateId, Func<T, T, T> reduceFunction)
        : this(stateId, new DelegateReduceFunction<T>(reduceFunction))
    {
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T}, TypeInformation{T})"/>
    public ReducingStateDescriptor(
        string stateId, Func<T, T, T> reduceFunction, TypeInformation<T> typeInfo)
        : this(stateId, new DelegateReduceFunction<T>(reduceFunction), typeInfo)
    {
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T}, TypeSerializer{T})"/>
    public ReducingStateDescriptor(
        string stateId, Func<T, T, T> reduceFunction, TypeSerializer<T> serializer)
        : this(stateId, new DelegateReduceFunction<T>(reduceFunction), serializer)
    {
    }

    /// <summary>The reduce function to be used for the reducing state.</summary>
    public IReduceFunction<T> ReduceFunction { get; }

    /// <inheritdoc/>
    [Internal]
    public override StateType Type => StateType.Reducing;
}
