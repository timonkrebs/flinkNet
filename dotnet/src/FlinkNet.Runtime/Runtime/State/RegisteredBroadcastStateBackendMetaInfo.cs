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

/// <summary>Any <see cref="RegisteredBroadcastStateBackendMetaInfo{TKey, TValue}"/>.</summary>
public abstract class RegisteredBroadcastStateBackendMetaInfo : RegisteredStateMetaInfoBase
{
    private protected RegisteredBroadcastStateBackendMetaInfo(string name, OperatorStateMode assignmentMode)
        : base(name)
    {
        if (assignmentMode != OperatorStateMode.Broadcast)
        {
            throw new ArgumentException(
                $"The state '{name}' has the mode {assignmentMode}.", nameof(assignmentMode));
        }
        AssignmentMode = assignmentMode;
    }

    /// <summary>The mode how elements in this state are assigned to tasks during restore.</summary>
    public OperatorStateMode AssignmentMode { get; }

    /// <summary>The serializer of the keys, as
    /// <see cref="RegisteredBroadcastStateBackendMetaInfo{TKey, TValue}.KeySerializer"/>.</summary>
    internal abstract TypeSerializer UntypedKeySerializer { get; }

    /// <summary>The serializer of the values, as
    /// <see cref="RegisteredBroadcastStateBackendMetaInfo{TKey, TValue}.ValueSerializer"/>.</summary>
    internal abstract TypeSerializer UntypedValueSerializer { get; }

    /// <summary>Creates an empty map for the state.</summary>
    internal abstract HeapBroadcastState NewBroadcastState();
}

/// <summary>Compound meta information for a broadcast state in an operator state backend.</summary>
/// <typeparam name="TKey">The type of the keys.</typeparam>
/// <typeparam name="TValue">The type of the values.</typeparam>
public sealed class RegisteredBroadcastStateBackendMetaInfo<TKey, TValue>
    : RegisteredBroadcastStateBackendMetaInfo
    where TKey : notnull
{
    /// <summary>The type serializer for the keys in the map state.</summary>
    private readonly StateSerializerProvider<TKey> _keySerializerProvider;

    /// <summary>The type serializer for the values in the map state.</summary>
    private readonly StateSerializerProvider<TValue> _valueSerializerProvider;

    /// <summary>Creates the meta information of new state.</summary>
    public RegisteredBroadcastStateBackendMetaInfo(
        string name,
        OperatorStateMode assignmentMode,
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TValue> valueSerializer)
        : this(
            name,
            assignmentMode,
            StateSerializerProvider.FromNewRegisteredSerializer(keySerializer),
            StateSerializerProvider.FromNewRegisteredSerializer(valueSerializer))
    {
    }

    /// <summary>Creates the meta information of restored state.</summary>
    public RegisteredBroadcastStateBackendMetaInfo(StateMetaInfoSnapshot snapshot)
        : this(
            snapshot.Name,
            snapshot.GetOption<OperatorStateMode>(
                StateMetaInfoSnapshot.CommonOptionsKeys.OperatorStateDistributionMode),
            GetSerializerProvider<TKey>(snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.KeySerializer),
            GetSerializerProvider<TValue>(
                snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer))
    {
    }

    private RegisteredBroadcastStateBackendMetaInfo(
        string name,
        OperatorStateMode assignmentMode,
        StateSerializerProvider<TKey> keySerializerProvider,
        StateSerializerProvider<TValue> valueSerializerProvider)
        : base(name, assignmentMode)
    {
        _keySerializerProvider = keySerializerProvider;
        _valueSerializerProvider = valueSerializerProvider;
    }

    /// <summary>The serializer of the keys.</summary>
    public TypeSerializer<TKey> KeySerializer => _keySerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer that the keys were written with before they were restored.</summary>
    public TypeSerializer<TKey> PreviousKeySerializer => _keySerializerProvider.PreviousSchemaSerializer();

    /// <summary>The serializer of the values.</summary>
    public TypeSerializer<TValue> ValueSerializer => _valueSerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer that the values were written with before they were restored.</summary>
    public TypeSerializer<TValue> PreviousValueSerializer =>
        _valueSerializerProvider.PreviousSchemaSerializer();

    /// <summary>The snapshot of the <see cref="PreviousKeySerializer"/>. Null if the state is new.</summary>
    internal TypeSerializerSnapshot<TKey>? PreviousKeySerializerSnapshot =>
        _keySerializerProvider.PreviousSerializerSnapshot;

    /// <summary>The snapshot of the <see cref="PreviousValueSerializer"/>. Null if the state is
    /// new.</summary>
    internal TypeSerializerSnapshot<TValue>? PreviousValueSerializerSnapshot =>
        _valueSerializerProvider.PreviousSerializerSnapshot;

    internal override TypeSerializer UntypedKeySerializer => KeySerializer;

    internal override TypeSerializer UntypedValueSerializer => ValueSerializer;

    internal override HeapBroadcastState NewBroadcastState() => new HeapBroadcastState<TKey, TValue>(this);

    /// <summary>Creates a deep copy of the itself.</summary>
    public RegisteredBroadcastStateBackendMetaInfo<TKey, TValue> DeepCopy() =>
        new(Name, AssignmentMode, KeySerializer.Duplicate(), ValueSerializer.Duplicate());

    public TypeSerializerSchemaCompatibility<TKey> UpdateKeySerializer(
        TypeSerializer<TKey> newKeySerializer) =>
        _keySerializerProvider.RegisterNewSerializerForRestoredState(newKeySerializer);

    public TypeSerializerSchemaCompatibility<TValue> UpdateValueSerializer(
        TypeSerializer<TValue> newValueSerializer) =>
        _valueSerializerProvider.RegisterNewSerializerForRestoredState(newValueSerializer);

    public override StateMetaInfoSnapshot Snapshot() => new(
        Name,
        BackendStateType.Broadcast,
        StateMetaInfoSnapshot.CreateOptions(
            StateMetaInfoSnapshot.CommonOptionsKeys.OperatorStateDistributionMode, AssignmentMode),
        new Dictionary<string, TypeSerializerSnapshot>
        {
            // in the same order as in Java
            [StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer] =
                ValueSerializer.SnapshotConfiguration(),
            [StateMetaInfoSnapshot.CommonSerializerKeys.KeySerializer] =
                KeySerializer.SnapshotConfiguration(),
        });

    public override bool Equals(object? obj) =>
        obj is RegisteredBroadcastStateBackendMetaInfo<TKey, TValue> that
            && Name == that.Name
            && AssignmentMode == that.AssignmentMode
            && KeySerializer.Equals(that.KeySerializer)
            && ValueSerializer.Equals(that.ValueSerializer);

    public override int GetHashCode() =>
        HashCode.Combine(Name, AssignmentMode, KeySerializer, ValueSerializer);

    public override string ToString() =>
        $"RegisteredBroadcastBackendStateMetaInfo{{name='{Name}', keySerializer={KeySerializer},"
            + $" valueSerializer={ValueSerializer}, assignmentMode={AssignmentMode}}}";
}
