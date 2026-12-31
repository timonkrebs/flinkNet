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

using FlinkNet.Core.Fs;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State;

/// <summary>State handle for partitionable operator state. Besides being a <see cref="IStreamStateHandle"/>,
/// this also provides a map that contains the offsets to the partitions of named states in the
/// stream.</summary>
public class OperatorStreamStateHandle : IOperatorStateHandle
{
    /// <param name="stateNameToPartitionOffsets">unique state name -> offsets for available partitions in the
    /// handle stream</param>
    /// <param name="delegateStateHandle">The underlying stream state handle that points to the state
    /// data.</param>
    public OperatorStreamStateHandle(
        IReadOnlyDictionary<string, OperatorStateMetaInfo> stateNameToPartitionOffsets,
        IStreamStateHandle delegateStateHandle)
    {
        ArgumentNullException.ThrowIfNull(stateNameToPartitionOffsets);
        ArgumentNullException.ThrowIfNull(delegateStateHandle);
        StateNameToPartitionOffsets = stateNameToPartitionOffsets;
        DelegateStateHandle = delegateStateHandle;
    }

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, OperatorStateMetaInfo> StateNameToPartitionOffsets { get; }

    /// <inheritdoc/>
    public IStreamStateHandle DelegateStateHandle { get; }

    /// <inheritdoc/>
    public PhysicalStateHandleID StreamStateHandleID => DelegateStateHandle.StreamStateHandleID;

    /// <inheritdoc/>
    public void DiscardState() => DelegateStateHandle.DiscardState();

    /// <inheritdoc/>
    public long StateSize => DelegateStateHandle.StateSize;

    /// <inheritdoc/>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        DelegateStateHandle.CollectSizeStats(collector);

    /// <inheritdoc/>
    public FSDataInputStream OpenInputStream() => DelegateStateHandle.OpenInputStream();

    /// <inheritdoc/>
    public byte[]? AsBytesIfInMemory() => DelegateStateHandle.AsBytesIfInMemory();

    /// <inheritdoc/>
    public Path? MaybeGetPath() => DelegateStateHandle.MaybeGetPath();

    public override bool Equals(object? obj) =>
        obj is OperatorStreamStateHandle that
            && DelegateStateHandle.Equals(that.DelegateStateHandle)
            && StateNameToPartitionOffsets.Count == that.StateNameToPartitionOffsets.Count
            && StateNameToPartitionOffsets.All(entry =>
                entry.Value.Equals(that.StateNameToPartitionOffsets.GetValueOrDefault(entry.Key)));

    public override int GetHashCode() =>
        HashCode.Combine(DelegateStateHandle, StateNameToPartitionOffsets.Count);

    public override string ToString() =>
        "OperatorStateHandle{stateNameToPartitionOffsets={"
            + string.Join(", ", StateNameToPartitionOffsets)
            + $"}}, delegateStateHandle={DelegateStateHandle}}}";
}
