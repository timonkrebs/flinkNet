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

namespace FlinkNet.Api.Common.State;

/// <summary>
/// <see cref="StateDescriptor{TState, T}"/> for <see cref="IReducingState{T}"/>. This can be used to
/// create partitioned reducing state using
/// <see cref="IRuntimeContext.GetReducingState{T}(ReducingStateDescriptor{T})"/>.
///
/// <para>The function can not be a <see cref="IRichFunction"/>, because the state does not open
/// it.</para>
///
/// <para>PORT NOTE: Java only checks this in one of the constructors.</para>
/// </summary>
/// <typeparam name="T">The type of the values that can be added to the state.</typeparam>
[PublicEvolving]
public class ReducingStateDescriptor<T> : StateDescriptor<IReducingState<T>, T>
{
    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given name and
    /// function.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <inheritdoc cref="StateDescriptor{TState, T}(string)" path="/exception"/>
    public ReducingStateDescriptor(string name, IReduceFunction<T> reduceFunction)
        : base(name)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given name, function and
    /// type.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <param name="typeInfo">The type of the values in the state.</param>
    public ReducingStateDescriptor(
        string name, IReduceFunction<T> reduceFunction, TypeInformation<T> typeInfo)
        : base(name, typeInfo)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <summary>Creates a new <c>ReducingStateDescriptor</c> with the given name, function and
    /// serializer.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="reduceFunction">The function used to aggregate the state.</param>
    /// <param name="typeSerializer">The type serializer of the values in the state.</param>
    public ReducingStateDescriptor(
        string name, IReduceFunction<T> reduceFunction, TypeSerializer<T> typeSerializer)
        : base(name, typeSerializer)
    {
        ReduceFunction = FunctionUtils.CheckNotRich(reduceFunction);
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T})"/>
    public ReducingStateDescriptor(string name, Func<T, T, T> reduceFunction)
        : this(name, new DelegateReduceFunction<T>(reduceFunction))
    {
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T}, TypeInformation{T})"/>
    public ReducingStateDescriptor(string name, Func<T, T, T> reduceFunction, TypeInformation<T> typeInfo)
        : this(name, new DelegateReduceFunction<T>(reduceFunction), typeInfo)
    {
    }

    /// <inheritdoc cref="ReducingStateDescriptor{T}(string, IReduceFunction{T}, TypeSerializer{T})"/>
    public ReducingStateDescriptor(
        string name, Func<T, T, T> reduceFunction, TypeSerializer<T> typeSerializer)
        : this(name, new DelegateReduceFunction<T>(reduceFunction), typeSerializer)
    {
    }

    /// <summary>The reduce function to be used for the reducing state.</summary>
    public IReduceFunction<T> ReduceFunction { get; }

    public override StateType Type => StateType.Reducing;

    internal override TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitReducing(this);
}
