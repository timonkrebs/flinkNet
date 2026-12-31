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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.State;

/// <summary>
/// A <see cref="StateDescriptor{TState, T}"/> for <see cref="IMapState{TKey, TValue}"/>. This can be used
/// to create state where the type is a map that can be updated and iterated over.
///
/// <para>Using <c>IMapState</c> is typically more efficient than manually maintaining a map in a
/// <see cref="IValueState{T}"/>, because the backing implementation can support efficient updates, rather
/// then replacing the full map on write.</para>
///
/// <para>To create keyed map state (on a KeyedStream), use
/// <see cref="IRuntimeContext.GetMapState{TKey, TValue}(MapStateDescriptor{TKey, TValue})"/>.</para>
///
/// <para>Note: The map state with TTL currently supports <c>null</c> user values only if the user value
/// serializer can handle <c>null</c> values. If the serializer does not support <c>null</c> values, it
/// can be wrapped with <see cref="Api.TypeUtils.Runtime.NullableSerializer{T}"/> at the cost of an extra
/// byte in the serialized form.</para>
/// </summary>
/// <typeparam name="TKey">The type of the keys that can be added to the map state.</typeparam>
/// <typeparam name="TValue">The type of the values that can be added to the map state.</typeparam>
[PublicEvolving]
public class MapStateDescriptor<TKey, TValue>
    : StateDescriptor<IMapState<TKey, TValue>, IDictionary<TKey, TValue>>, IMapStateDescriptor
    where TKey : notnull
{
    /// <summary>Create a new <c>MapStateDescriptor</c> with the given name.</summary>
    /// <param name="name">The name of the <c>MapStateDescriptor</c>.</param>
    /// <exception cref="Functions.InvalidTypesException">If the type of the keys or values is not
    /// supported.</exception>
    public MapStateDescriptor(string name)
        : base(name, new MapTypeInfo<TKey, TValue>())
    {
    }

    /// <summary>Create a new <c>MapStateDescriptor</c> with the given name and the given type
    /// information.</summary>
    /// <param name="name">The name of the <c>MapStateDescriptor</c>.</param>
    /// <param name="keyTypeInfo">The type information for the keys in the state.</param>
    /// <param name="valueTypeInfo">The type information for the values in the state.</param>
    public MapStateDescriptor(
        string name, TypeInformation<TKey> keyTypeInfo, TypeInformation<TValue> valueTypeInfo)
        : base(name, new MapTypeInfo<TKey, TValue>(keyTypeInfo, valueTypeInfo))
    {
    }

    /// <summary>Create a new <c>MapStateDescriptor</c> with the given name and the given type
    /// serializers.</summary>
    /// <param name="name">The name of the <c>MapStateDescriptor</c>.</param>
    /// <param name="keySerializer">The type serializer for the keys in the state.</param>
    /// <param name="valueSerializer">The type serializer for the values in the state.</param>
    public MapStateDescriptor(
        string name, TypeSerializer<TKey> keySerializer, TypeSerializer<TValue> valueSerializer)
        : base(name, new MapSerializer<TKey, TValue>(keySerializer, valueSerializer))
    {
    }

    /// <summary>Gets the serializer for the keys in the state.</summary>
    /// <returns>The serializer for the keys in the state.</returns>
    /// <inheritdoc cref="StateDescriptor{TState, T}.GetSerializer" path="/exception"/>
    public TypeSerializer<TKey> GetKeySerializer() => GetMapSerializer().KeySerializer;

    /// <summary>Gets the serializer for the values in the state.</summary>
    /// <returns>The serializer for the values in the state.</returns>
    /// <inheritdoc cref="StateDescriptor{TState, T}.GetSerializer" path="/exception"/>
    public TypeSerializer<TValue> GetValueSerializer() => GetMapSerializer().ValueSerializer;

    private MapSerializer<TKey, TValue> GetMapSerializer() =>
        GetSerializer() as MapSerializer<TKey, TValue>
            ?? throw new InvalidOperationException("Unexpected serializer type.");

    public override StateType Type => StateType.Map;

    internal override TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitMap(this);

    TResult IMapStateDescriptor.Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) => Accept(visitor);
}
