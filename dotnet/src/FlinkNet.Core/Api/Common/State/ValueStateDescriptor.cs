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
/// <see cref="StateDescriptor{TState, T}"/> for <see cref="IValueState{T}"/>. This can be used to create
/// partitioned value state using
/// <see cref="IRuntimeContext.GetState{T}(ValueStateDescriptor{T})"/>.
///
/// <para>PORT NOTE: without a value, <see cref="IValueState{T}.Value"/> returns null in Java. Here, that
/// takes a class or a nullable type such as <c>int?</c>. For an <c>int</c>, it returns 0, like for a
/// saved 0.</para>
/// </summary>
/// <typeparam name="T">The type of the values that the value state can hold.</typeparam>
[PublicEvolving]
public class ValueStateDescriptor<T> : StateDescriptor<IValueState<T>, T>
{
    /// <summary>Creates a new <c>ValueStateDescriptor</c> with the given name.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <inheritdoc cref="StateDescriptor{TState, T}(string)" path="/exception"/>
    public ValueStateDescriptor(string name)
        : base(name)
    {
    }

    /// <summary>Creates a new <c>ValueStateDescriptor</c> with the given name and type.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="typeInfo">The type of the values in the state.</param>
    public ValueStateDescriptor(string name, TypeInformation<T> typeInfo)
        : base(name, typeInfo)
    {
    }

    /// <summary>Creates a new <c>ValueStateDescriptor</c> with the given name and the specific
    /// serializer.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="typeSerializer">The type serializer of the values in the state.</param>
    public ValueStateDescriptor(string name, TypeSerializer<T> typeSerializer)
        : base(name, typeSerializer)
    {
    }

    public override StateType Type => StateType.Value;

    internal override TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitValue(this);
}
