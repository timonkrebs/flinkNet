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
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>Any <see cref="PartitionableListState{T}"/>.</summary>
public abstract class PartitionableListState : IState
{
    private protected PartitionableListState()
    {
    }

    /// <summary>Meta information of the state, as
    /// <see cref="PartitionableListState{T}.StateMetaInfo"/>.</summary>
    internal abstract RegisteredOperatorStateBackendMetaInfo UntypedStateMetaInfo { get; }

    /// <inheritdoc/>
    public abstract void Clear();

    /// <summary>Returns a copy whose elements do not change with those of this list.</summary>
    internal abstract PartitionableListState DeepCopyUntyped();

    /// <summary>Writes all elements.</summary>
    /// <returns>the positions where the elements start.</returns>
    public abstract long[] Write(FSDataOutputStream output);

    /// <summary>Reads elements, and adds them.</summary>
    /// <param name="input">the file of a checkpoint</param>
    /// <param name="offsets">the positions where the elements start</param>
    /// <param name="metaInfo">the meta information of the state in this file, whose serializer is
    /// used</param>
    internal abstract void ReadElements(
        FSDataInputStream input, long[] offsets, RegisteredOperatorStateBackendMetaInfo metaInfo);

    /// <summary>Creates a list with the elements of this restored one, which have another type then. See
    /// <see cref="RestoredStateConverter"/>. Returns null if this is not possible.</summary>
    internal abstract PartitionableListState<TNew>? ConvertTo<TNew>(
        RegisteredOperatorStateBackendMetaInfo<TNew> stateMetaInfo);
}

/// <summary>Implementation of operator list state.</summary>
/// <typeparam name="T">the type of an operator state partition.</typeparam>
public sealed class PartitionableListState<T> : PartitionableListState, IListState<T>
{
    /// <summary>The internal list the holds the elements of the state</summary>
    private readonly List<T> _internalList;

    internal PartitionableListState(RegisteredOperatorStateBackendMetaInfo<T> stateMetaInfo)
        : this(stateMetaInfo, [])
    {
    }

    private PartitionableListState(
        RegisteredOperatorStateBackendMetaInfo<T> stateMetaInfo, List<T> internalList)
    {
        ArgumentNullException.ThrowIfNull(stateMetaInfo);
        StateMetaInfo = stateMetaInfo;
        _internalList = internalList;
    }

    /// <summary>Meta information of the state, including state name, assignment mode, and
    /// serializer</summary>
    public RegisteredOperatorStateBackendMetaInfo<T> StateMetaInfo { get; internal set; }

    internal override RegisteredOperatorStateBackendMetaInfo UntypedStateMetaInfo => StateMetaInfo;

    public PartitionableListState<T> DeepCopy()
    {
        TypeSerializer<T> serializer = StateMetaInfo.PartitionStateSerializer;
        return new PartitionableListState<T>(
            StateMetaInfo.DeepCopy(),
            serializer.IsImmutableType ? [.. _internalList] : _internalList.ConvertAll(serializer.Copy));
    }

    internal override PartitionableListState DeepCopyUntyped() => DeepCopy();

    /// <inheritdoc/>
    public override void Clear() => _internalList.Clear();

    /// <inheritdoc/>
    public IEnumerable<T> Get() => _internalList;

    /// <inheritdoc/>
    public void Add(T value)
    {
        if (value is null)
        {
            throw new ArgumentNullException(nameof(value), "You cannot add null to a ListState.");
        }
        _internalList.Add(value);
    }

    /// <inheritdoc/>
    public void Update(IList<T> values)
    {
        _internalList.Clear();

        AddAll(values);
    }

    /// <inheritdoc/>
    public void AddAll(IList<T> values)
    {
        if (values is null)
        {
            throw new ArgumentNullException(nameof(values), "List of values to add cannot be null.");
        }
        foreach (T value in values)
        {
            if (value is null)
            {
                throw new ArgumentNullException(nameof(values), "Any value to add to a list cannot be null.");
            }
            _internalList.Add(value);
        }
    }

    /// <inheritdoc/>
    public override long[] Write(FSDataOutputStream output)
    {
        TypeSerializer<T> serializer = StateMetaInfo.PartitionStateSerializer;
        var partitionOffsets = new long[_internalList.Count];
        var view = new DataOutputViewStreamWrapper(output);
        for (int i = 0; i < partitionOffsets.Length; ++i)
        {
            partitionOffsets[i] = output.GetPos();
            serializer.Serialize(_internalList[i], view);
        }
        return partitionOffsets;
    }

    internal override void ReadElements(
        FSDataInputStream input, long[] offsets, RegisteredOperatorStateBackendMetaInfo metaInfo)
    {
        TypeSerializer<T> serializer =
            metaInfo is RegisteredOperatorStateBackendMetaInfo<T> typedMetaInfo
                ? typedMetaInfo.PartitionStateSerializer
                : throw RegisteredStateMetaInfoBase.NewDifferentTypesException(StateMetaInfo, metaInfo);
        var view = new DataInputViewStreamWrapper(input, leaveOpen: true);
        _internalList.EnsureCapacity(_internalList.Count + offsets.Length);
        foreach (long offset in offsets)
        {
            if (input.GetPos() != offset)
            {
                input.Seek(offset);
            }
            _internalList.Add(serializer.Deserialize(view));
        }
    }

    internal override PartitionableListState<TNew>? ConvertTo<TNew>(
        RegisteredOperatorStateBackendMetaInfo<TNew> stateMetaInfo) =>
        RestoredStateConverter.Create<T, TNew>(
            stateMetaInfo.PartitionStateSerializer.SnapshotConfiguration(),
            StateMetaInfo.PreviousPartitionStateSerializerSnapshot!,
            Ttl.TtlTimeProvider.Default) is { } convert
            ? new PartitionableListState<TNew>(
                stateMetaInfo, _internalList.ConvertAll(new Converter<T, TNew>(convert)))
            : null;

    public override string ToString() =>
        $"PartitionableListState{{stateMetaInfo={StateMetaInfo}, "
            + $"internalList=[{string.Join(", ", _internalList)}]}}";
}
