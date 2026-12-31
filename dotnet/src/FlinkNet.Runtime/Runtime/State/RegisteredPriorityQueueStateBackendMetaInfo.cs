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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State;

/// <summary>Any <see cref="RegisteredPriorityQueueStateBackendMetaInfo{T}"/>.</summary>
/// <param name="name">The name of the queue.</param>
public abstract class RegisteredPriorityQueueStateBackendMetaInfo(string name)
    : RegisteredStateMetaInfoBase(name)
{
    /// <summary>The type of the elements.</summary>
    internal abstract Type ElementType { get; }
}

/// <summary>Meta information about a priority queue state in a backend.</summary>
/// <typeparam name="T">The type of the elements.</typeparam>
public sealed class RegisteredPriorityQueueStateBackendMetaInfo<T>
    : RegisteredPriorityQueueStateBackendMetaInfo
{
    private readonly StateSerializerProvider<T> _elementSerializerProvider;

    /// <summary>Creates the meta information of a new queue.</summary>
    public RegisteredPriorityQueueStateBackendMetaInfo(string name, TypeSerializer<T> elementSerializer)
        : this(name, StateSerializerProvider.FromNewRegisteredSerializer(elementSerializer))
    {
    }

    /// <summary>Creates the meta information of a restored queue.</summary>
    public RegisteredPriorityQueueStateBackendMetaInfo(StateMetaInfoSnapshot snapshot)
        : this(
            snapshot.Name,
            GetSerializerProvider<T>(snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer))
    {
    }

    private RegisteredPriorityQueueStateBackendMetaInfo(
        string name, StateSerializerProvider<T> elementSerializerProvider)
        : base(name) => _elementSerializerProvider = elementSerializerProvider;

    /// <summary>The serializer of the elements.</summary>
    public TypeSerializer<T> ElementSerializer => _elementSerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer that the elements were written with before they were restored.</summary>
    public TypeSerializer<T> PreviousElementSerializer =>
        _elementSerializerProvider.PreviousSchemaSerializer();

    internal override Type ElementType => typeof(T);

    public TypeSerializerSchemaCompatibility<T> UpdateElementSerializer(
        TypeSerializer<T> newElementSerializer) =>
        _elementSerializerProvider.RegisterNewSerializerForRestoredState(newElementSerializer);

    public override StateMetaInfoSnapshot Snapshot() => new(
        Name,
        BackendStateType.PriorityQueue,
        new Dictionary<string, string>(),
        new Dictionary<string, TypeSerializerSnapshot>
        {
            [StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer] =
                ElementSerializer.SnapshotConfiguration(),
        });

    public RegisteredPriorityQueueStateBackendMetaInfo<T> DeepCopy() =>
        new(Name, ElementSerializer.Duplicate());
}
