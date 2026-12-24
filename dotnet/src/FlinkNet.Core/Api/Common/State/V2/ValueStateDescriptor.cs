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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// <see cref="StateDescriptor{T}"/> for <see cref="IValueState{T}"/>. This can be used to create
/// partitioned value state internally.
///
/// <para>PORT NOTE: use a nullable type such as <c>int?</c> to tell a missing value from 0, see
/// <see cref="State.ValueStateDescriptor{T}"/>.</para>
/// </summary>
/// <typeparam name="T">The type of the values that the value state can hold.</typeparam>
[Experimental]
public class ValueStateDescriptor<T> : StateDescriptor<T>
{
    /// <summary>Creates a new <c>ValueStateDescriptor</c> with the given stateId.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <inheritdoc cref="StateDescriptor{T}(string)" path="/exception"/>
    public ValueStateDescriptor(string stateId)
        : base(stateId)
    {
    }

    /// <summary>Creates a new <c>ValueStateDescriptor</c> with the given stateId and type.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="typeInfo">The type of the values in the state.</param>
    public ValueStateDescriptor(string stateId, TypeInformation<T> typeInfo)
        : base(stateId, typeInfo)
    {
    }

    /// <summary>Create a new <c>ValueStateDescriptor</c> with the given stateId and the given type
    /// serializer.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="serializer">The type serializer for the values in the state.</param>
    public ValueStateDescriptor(string stateId, TypeSerializer<T> serializer)
        : base(stateId, serializer)
    {
    }

    /// <inheritdoc/>
    [Internal]
    public override StateType Type => StateType.Value;
}
