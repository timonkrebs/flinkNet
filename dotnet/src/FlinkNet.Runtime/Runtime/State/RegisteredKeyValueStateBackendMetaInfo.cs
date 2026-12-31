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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Metainfo;
using StateType = FlinkNet.Api.Common.State.StateDescriptor.StateType;

namespace FlinkNet.Runtime.State;

/// <summary>Any <see cref="RegisteredKeyValueStateBackendMetaInfo{TNamespace, TState}"/>.</summary>
/// <param name="stateType">The type of the state.</param>
/// <param name="name">The name of the state.</param>
public abstract class RegisteredKeyValueStateBackendMetaInfo(StateType stateType, string name)
    : RegisteredStateMetaInfoBase(name)
{
    /// <summary>The type of the state.</summary>
    public StateType StateType { get; } = stateType;

    /// <summary>The serializer of the namespace, as
    /// <see cref="RegisteredKeyValueStateBackendMetaInfo{TNamespace, TState}.NamespaceSerializer"/>.
    /// </summary>
    internal abstract TypeSerializer UntypedNamespaceSerializer { get; }

    /// <summary>The serializer of the state, as
    /// <see cref="RegisteredKeyValueStateBackendMetaInfo{TNamespace, TState}.StateSerializer"/>.</summary>
    internal abstract TypeSerializer UntypedStateSerializer { get; }

    /// <summary>The snapshot of the serializer of restored state, before another serializer was
    /// registered.</summary>
    internal abstract TypeSerializerSnapshot? UntypedPreviousStateSerializerSnapshot { get; }

    /// <summary>Registers a new serializer for the namespaces of restored state.</summary>
    /// <returns>whether it is compatible. It is not if the namespaces have to be written again.</returns>
    internal abstract bool TryUpdateNamespaceSerializer(TypeSerializer newNamespaceSerializer);

    /// <summary>Creates a new table for the state.</summary>
    internal abstract StateTable<TKey> NewStateTable<TKey>(
        IInternalKeyContext<TKey> keyContext, TypeSerializer<TKey> keySerializer);

    /// <summary>Checks that the name and the type of the state are those of a descriptor.</summary>
    /// <exception cref="InvalidOperationException">If they are not.</exception>
    public void CheckStateMetaInfo(StateDescriptor stateDesc)
    {
        if (stateDesc.Name != Name)
        {
            throw new InvalidOperationException(
                $"Incompatible state names. Was [{Name}], registered with [{stateDesc.Name}].");
        }
        if (stateDesc.Type != StateType.Unknown
            && StateType != StateType.Unknown
            && stateDesc.Type != StateType)
        {
            throw new InvalidOperationException(
                $"Incompatible key/value state types. Was [{StateType}], registered with "
                    + $"[{stateDesc.Type}].");
        }
    }
}

/// <summary>Compound meta information for a registered state in a keyed state backend. This combines all
/// serializers and the state name.</summary>
/// <typeparam name="TNamespace">Type of namespace</typeparam>
/// <typeparam name="TState">Type of state value</typeparam>
public sealed class RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState>
    : RegisteredKeyValueStateBackendMetaInfo
{
    private readonly StateSerializerProvider<TNamespace> _namespaceSerializerProvider;

    private readonly StateSerializerProvider<TState> _stateSerializerProvider;

    /// <summary>Creates the meta information of new state.</summary>
    public RegisteredKeyValueStateBackendMetaInfo(
        StateType stateType,
        string name,
        TypeSerializer<TNamespace> namespaceSerializer,
        TypeSerializer<TState> stateSerializer,
        IStateSnapshotTransformFactory<TState>? stateSnapshotTransformFactory = null)
        : this(
            stateType,
            name,
            StateSerializerProvider.FromNewRegisteredSerializer(namespaceSerializer),
            StateSerializerProvider.FromNewRegisteredSerializer(stateSerializer),
            stateSnapshotTransformFactory)
    {
    }

    /// <summary>Creates the meta information of restored state.</summary>
    public RegisteredKeyValueStateBackendMetaInfo(StateMetaInfoSnapshot snapshot)
        : this(
            snapshot.GetOption<StateType>(StateMetaInfoSnapshot.CommonOptionsKeys.KeyedStateType),
            snapshot.Name,
            GetSerializerProvider<TNamespace>(
                snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.NamespaceSerializer),
            GetSerializerProvider<TState>(
                snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer),
            null)
    {
    }

    private RegisteredKeyValueStateBackendMetaInfo(
        StateType stateType,
        string name,
        StateSerializerProvider<TNamespace> namespaceSerializerProvider,
        StateSerializerProvider<TState> stateSerializerProvider,
        IStateSnapshotTransformFactory<TState>? stateSnapshotTransformFactory)
        : base(stateType, name)
    {
        _namespaceSerializerProvider = namespaceSerializerProvider;
        _stateSerializerProvider = stateSerializerProvider;
        StateSnapshotTransformFactory = stateSnapshotTransformFactory;
    }

    /// <summary>The serializer of the namespace.</summary>
    public TypeSerializer<TNamespace> NamespaceSerializer =>
        _namespaceSerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer of the state.</summary>
    public TypeSerializer<TState> StateSerializer => _stateSerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer that the state was written with before it was restored.</summary>
    public TypeSerializer<TState> PreviousStateSerializer =>
        _stateSerializerProvider.PreviousSchemaSerializer();

    /// <summary>Creates what filters the state for a snapshot, null if nothing does.</summary>
    public IStateSnapshotTransformFactory<TState>? StateSnapshotTransformFactory { get; set; }

    internal override TypeSerializer UntypedNamespaceSerializer => NamespaceSerializer;

    internal override TypeSerializer UntypedStateSerializer => StateSerializer;

    internal override TypeSerializerSnapshot? UntypedPreviousStateSerializerSnapshot =>
        _stateSerializerProvider.PreviousSerializerSnapshot;

    public TypeSerializerSchemaCompatibility<TNamespace> UpdateNamespaceSerializer(
        TypeSerializer<TNamespace> newNamespaceSerializer) =>
        _namespaceSerializerProvider.RegisterNewSerializerForRestoredState(newNamespaceSerializer);

    internal override bool TryUpdateNamespaceSerializer(TypeSerializer newNamespaceSerializer)
    {
        if (newNamespaceSerializer is not TypeSerializer<TNamespace> typedSerializer)
        {
            return false;
        }
        TypeSerializerSchemaCompatibility<TNamespace> namespaceCompatibility =
            UpdateNamespaceSerializer(typedSerializer);
        return !namespaceCompatibility.IsCompatibleAfterMigration()
            && !namespaceCompatibility.IsIncompatible();
    }

    public TypeSerializerSchemaCompatibility<TState> UpdateStateSerializer(
        TypeSerializer<TState> newStateSerializer) =>
        _stateSerializerProvider.RegisterNewSerializerForRestoredState(newStateSerializer);

    internal override CopyOnWriteStateTable<TKey, TNamespace, TState> NewStateTable<TKey>(
        IInternalKeyContext<TKey> keyContext, TypeSerializer<TKey> keySerializer) =>
        new(keyContext, this, keySerializer);

    public override StateMetaInfoSnapshot Snapshot() => new(
        Name,
        BackendStateType.KeyValue,
        StateMetaInfoSnapshot.CreateOptions(
            StateMetaInfoSnapshot.CommonOptionsKeys.KeyedStateType, StateType),
        new Dictionary<string, TypeSerializerSnapshot>
        {
            // in the same order as in Java
            [StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer] =
                StateSerializer.SnapshotConfiguration(),
            [StateMetaInfoSnapshot.CommonSerializerKeys.NamespaceSerializer] =
                NamespaceSerializer.SnapshotConfiguration(),
        });

    public override bool Equals(object? obj) =>
        obj is RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> that
            && StateType == that.StateType
            && Name == that.Name
            && StateSerializer.Equals(that.StateSerializer)
            && NamespaceSerializer.Equals(that.NamespaceSerializer);

    public override int GetHashCode() =>
        HashCode.Combine(Name, StateType, NamespaceSerializer, StateSerializer);

    public override string ToString() =>
        $"RegisteredKeyedBackendStateMetaInfo{{stateType={StateType}, name='{Name}',"
            + $" namespaceSerializer={NamespaceSerializer}, stateSerializer={StateSerializer}}}";
}
