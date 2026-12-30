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

/// <summary>Any <see cref="RegisteredOperatorStateBackendMetaInfo{TState}"/>.</summary>
/// <param name="name">The name of the state.</param>
/// <param name="assignmentMode">The mode how elements in this state are assigned to tasks during
/// restore</param>
public abstract class RegisteredOperatorStateBackendMetaInfo(string name, OperatorStateMode assignmentMode)
    : RegisteredStateMetaInfoBase(name)
{
    /// <summary>The mode how elements in this state are assigned to tasks during restore</summary>
    public OperatorStateMode AssignmentMode { get; } = assignmentMode;

    /// <summary>The serializer of the elements, as
    /// <see cref="RegisteredOperatorStateBackendMetaInfo{TState}.PartitionStateSerializer"/>.</summary>
    internal abstract TypeSerializer UntypedPartitionStateSerializer { get; }

    /// <summary>Creates an empty list for the state.</summary>
    internal abstract PartitionableListState NewListState();
}

/// <summary>Compound meta information for a registered state in an operator state backend. This contains the
/// state name, assignment mode, and state partition serializer.</summary>
/// <typeparam name="TState">Type of the state.</typeparam>
public sealed class RegisteredOperatorStateBackendMetaInfo<TState> : RegisteredOperatorStateBackendMetaInfo
{
    /// <summary>The type serializer for the elements in the state list</summary>
    private readonly StateSerializerProvider<TState> _partitionStateSerializerProvider;

    /// <summary>Creates the meta information of new state.</summary>
    public RegisteredOperatorStateBackendMetaInfo(
        string name, TypeSerializer<TState> partitionStateSerializer, OperatorStateMode assignmentMode)
        : this(name, StateSerializerProvider.FromNewRegisteredSerializer(
            partitionStateSerializer), assignmentMode)
    {
    }

    /// <summary>Creates the meta information of restored state.</summary>
    public RegisteredOperatorStateBackendMetaInfo(StateMetaInfoSnapshot snapshot)
        : this(
            snapshot.Name,
            GetSerializerProvider<TState>(
                snapshot, StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer),
            snapshot.GetOption<OperatorStateMode>(
                StateMetaInfoSnapshot.CommonOptionsKeys.OperatorStateDistributionMode))
    {
    }

    private RegisteredOperatorStateBackendMetaInfo(
        string name,
        StateSerializerProvider<TState> partitionStateSerializerProvider,
        OperatorStateMode assignmentMode)
        : base(name, assignmentMode) => _partitionStateSerializerProvider = partitionStateSerializerProvider;

    /// <summary>The serializer of the elements.</summary>
    public TypeSerializer<TState> PartitionStateSerializer =>
        _partitionStateSerializerProvider.CurrentSchemaSerializer();

    /// <summary>The serializer that the elements were written with before they were restored.</summary>
    public TypeSerializer<TState> PreviousPartitionStateSerializer =>
        _partitionStateSerializerProvider.PreviousSchemaSerializer();

    /// <summary>The snapshot of the <see cref="PreviousPartitionStateSerializer"/>. Null if the state is
    /// new.</summary>
    internal TypeSerializerSnapshot<TState>? PreviousPartitionStateSerializerSnapshot =>
        _partitionStateSerializerProvider.PreviousSerializerSnapshot;

    internal override TypeSerializer UntypedPartitionStateSerializer => PartitionStateSerializer;

    internal override PartitionableListState NewListState() => new PartitionableListState<TState>(this);

    /// <summary>Creates a deep copy of the itself.</summary>
    public RegisteredOperatorStateBackendMetaInfo<TState> DeepCopy() =>
        new(Name, PartitionStateSerializer.Duplicate(), AssignmentMode);

    public TypeSerializerSchemaCompatibility<TState> UpdatePartitionStateSerializer(
        TypeSerializer<TState> newPartitionStateSerializer) =>
        _partitionStateSerializerProvider.RegisterNewSerializerForRestoredState(newPartitionStateSerializer);

    public override StateMetaInfoSnapshot Snapshot() => new(
        Name,
        BackendStateType.Operator,
        StateMetaInfoSnapshot.CreateOptions(
            StateMetaInfoSnapshot.CommonOptionsKeys.OperatorStateDistributionMode, AssignmentMode),
        new Dictionary<string, TypeSerializerSnapshot>
        {
            [StateMetaInfoSnapshot.CommonSerializerKeys.ValueSerializer] =
                PartitionStateSerializer.SnapshotConfiguration(),
        });

    public override bool Equals(object? obj) =>
        obj is RegisteredOperatorStateBackendMetaInfo<TState> that
            && Name == that.Name
            && AssignmentMode == that.AssignmentMode
            && PartitionStateSerializer.Equals(that.PartitionStateSerializer);

    public override int GetHashCode() => HashCode.Combine(Name, AssignmentMode, PartitionStateSerializer);

    public override string ToString() =>
        $"RegisteredOperatorBackendStateMetaInfo{{name='{Name}', assignmentMode={AssignmentMode},"
            + $" partitionStateSerializer={PartitionStateSerializer}}}";
}
