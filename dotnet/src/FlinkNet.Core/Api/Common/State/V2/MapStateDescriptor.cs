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
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// <see cref="StateDescriptor{T}"/> for <see cref="IMapState{TKey, TValue}"/>. This can be used to create
/// partitioned map state internally.
/// </summary>
/// <typeparam name="TKey">The type of the user key for this map state.</typeparam>
/// <typeparam name="TValue">The type of the values that the map state can hold.</typeparam>
[Experimental]
public class MapStateDescriptor<TKey, TValue> : StateDescriptor<TValue>
    where TKey : notnull
{
    /// <summary>The serializer for the user key.</summary>
    private readonly StateSerializerReference<TKey> _userKeySerializer;

    /// <summary>Create a new <c>MapStateDescriptor</c> with the given stateId.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <exception cref="InvalidTypesException">If the type of the keys or values is not
    /// supported.</exception>
    public MapStateDescriptor(string stateId)
        : base(stateId) =>
        _userKeySerializer =
            new StateSerializerReference<TKey>(TypeExtractor.CreateElementTypeInfo<TKey>(GetType()));

    /// <summary>Creates a new <c>MapStateDescriptor</c> with the given stateId and type.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="userKeyTypeInfo">The type of the user keys in the state.</param>
    /// <param name="userValueTypeInfo">The type of the values in the state.</param>
    public MapStateDescriptor(
        string stateId, TypeInformation<TKey> userKeyTypeInfo, TypeInformation<TValue> userValueTypeInfo)
        : base(stateId, userValueTypeInfo) =>
        _userKeySerializer = new StateSerializerReference<TKey>(userKeyTypeInfo);

    /// <summary>Create a new <c>MapStateDescriptor</c> with the given stateId and the given type
    /// serializer.</summary>
    /// <param name="stateId">The (unique) stateId for the state.</param>
    /// <param name="userKeySerializer">The serializer for the user keys in the state.</param>
    /// <param name="userValueSerializer">The serializer for the user values in the state.</param>
    public MapStateDescriptor(
        string stateId, TypeSerializer<TKey> userKeySerializer, TypeSerializer<TValue> userValueSerializer)
        : base(stateId, userValueSerializer) =>
        _userKeySerializer = new StateSerializerReference<TKey>(userKeySerializer);

    /// <summary>
    /// Returns the serializer of the user keys in the state. It is only guaranteed to exist after calling
    /// <see cref="InitializeSerializerUnlessSet(ExecutionConfig)"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">If the serializer has not been
    /// initialized.</exception>
    public TypeSerializer<TKey> GetUserKeySerializer() => _userKeySerializer.Serializer.Duplicate();

    /// <summary>The type information of the user keys, or null if the descriptor was created with
    /// serializers.</summary>
    [Internal]
    public TypeInformation<TKey>? UserKeyTypeInformation => _userKeySerializer.TypeInformation;

    public override bool IsSerializerInitialized =>
        base.IsSerializerInitialized && _userKeySerializer.IsInitialized;

    /// <inheritdoc/>
    public override void InitializeSerializerUnlessSet(ExecutionConfig executionConfig)
    {
        base.InitializeSerializerUnlessSet(executionConfig);
        _userKeySerializer.InitializeUnlessSet(executionConfig);
    }

    /// <inheritdoc/>
    [Internal]
    public override void InitializeSerializerUnlessSet(ISerializerFactory serializerFactory)
    {
        base.InitializeSerializerUnlessSet(serializerFactory);
        _userKeySerializer.InitializeUnlessSet(serializerFactory);
    }

    /// <inheritdoc/>
    [Internal]
    public override StateType Type => StateType.Map;
}
