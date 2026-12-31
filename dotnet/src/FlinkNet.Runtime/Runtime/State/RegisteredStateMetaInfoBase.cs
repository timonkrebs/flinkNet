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

using System.Globalization;
using System.Reflection;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Metainfo;
using FlinkNet.Util;
using SerializerKeys = FlinkNet.Runtime.State.Metainfo.StateMetaInfoSnapshot.CommonSerializerKeys;

namespace FlinkNet.Runtime.State;

/// <summary>Base class for all registered state in state backends.</summary>
/// <param name="name">The name of the state</param>
public abstract class RegisteredStateMetaInfoBase(string name)
{
    /// <summary>The name of the state</summary>
    public string Name { get; } = name;

    public abstract StateMetaInfoSnapshot Snapshot();

    /// <summary>
    /// Creates the meta information of restored state.
    ///
    /// <para>PORT NOTE: this is where the port gets the type arguments of restored state from the snapshots
    /// of its serializers. Java does not need any, since its generics only exist at compile time.</para>
    /// </summary>
    public static RegisteredStateMetaInfoBase FromMetaInfoSnapshot(StateMetaInfoSnapshot snapshot) =>
        snapshot.BackendStateType switch
        {
            BackendStateType.KeyValue => Create(
                typeof(RegisteredKeyValueStateBackendMetaInfo<,>),
                snapshot,
                SerializerKeys.NamespaceSerializer,
                SerializerKeys.ValueSerializer),
            BackendStateType.Operator => Create(
                typeof(RegisteredOperatorStateBackendMetaInfo<>), snapshot, SerializerKeys.ValueSerializer),
            BackendStateType.Broadcast => Create(
                typeof(RegisteredBroadcastStateBackendMetaInfo<,>),
                snapshot,
                SerializerKeys.KeySerializer,
                SerializerKeys.ValueSerializer),
            BackendStateType.PriorityQueue => Create(
                typeof(RegisteredPriorityQueueStateBackendMetaInfo<>),
                snapshot,
                SerializerKeys.ValueSerializer),
            _ => throw new ArgumentException("Unknown backend state type: " + snapshot.BackendStateType),
        };

    private static RegisteredStateMetaInfoBase Create(
        Type genericType, StateMetaInfoSnapshot snapshot, params string[] serializerKeys)
    {
        Type[] typeArguments =
            Array.ConvertAll(serializerKeys, key => snapshot.GetTypeSerializerSnapshot(key).DataType);
        return (RegisteredStateMetaInfoBase)Activator.CreateInstance(
            genericType.MakeGenericType(typeArguments),
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.DoNotWrapExceptions,
            null,
            [snapshot],
            CultureInfo.InvariantCulture)!;
    }

    /// <summary>Returns the provider of one of the serializers of restored state.</summary>
    private protected static StateSerializerProvider<T> GetSerializerProvider<T>(
        StateMetaInfoSnapshot snapshot, string key) =>
        StateSerializerProvider.FromPreviousSerializerSnapshot(
            (TypeSerializerSnapshot<T>)snapshot.GetTypeSerializerSnapshot(key));

    /// <summary>Creates the exception for a state that has different types in the files of the same
    /// checkpoint, although it can only be restored with one of them.</summary>
    internal static StateMigrationException NewDifferentTypesException(
        RegisteredStateMetaInfoBase metaInfo, RegisteredStateMetaInfoBase otherMetaInfo) =>
        new($"The state '{metaInfo.Name}' has different types in the files of the same checkpoint: {metaInfo}"
            + $" and {otherMetaInfo}.");
}
