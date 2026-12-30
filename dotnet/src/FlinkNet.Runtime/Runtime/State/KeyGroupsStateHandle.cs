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

/// <summary>A handle to the partitioned stream operator state after it has been checkpointed. This state
/// consists of a range of key group snapshots. A key group is subset of the available key space. The key
/// groups are identified by their key group indices.</summary>
public class KeyGroupsStateHandle : IStreamStateHandle, IKeyedStateHandle
{
    /// <param name="groupRangeOffsets">range of key-group ids that in the state of this handle</param>
    /// <param name="streamStateHandle">handle to the actual state of the key-groups</param>
    public KeyGroupsStateHandle(KeyGroupRangeOffsets groupRangeOffsets, IStreamStateHandle streamStateHandle)
        : this(groupRangeOffsets, streamStateHandle, StateHandleID.RandomStateHandleId())
    {
    }

    private KeyGroupsStateHandle(
        KeyGroupRangeOffsets groupRangeOffsets,
        IStreamStateHandle streamStateHandle,
        StateHandleID stateHandleId)
    {
        ArgumentNullException.ThrowIfNull(groupRangeOffsets);
        ArgumentNullException.ThrowIfNull(streamStateHandle);
        ArgumentNullException.ThrowIfNull(stateHandleId);
        GroupRangeOffsets = groupRangeOffsets;
        DelegateStateHandle = streamStateHandle;
        StateHandleId = stateHandleId;
    }

    public static KeyGroupsStateHandle Restore(
        KeyGroupRangeOffsets groupRangeOffsets,
        IStreamStateHandle streamStateHandle,
        StateHandleID stateHandleId) =>
        new(groupRangeOffsets, streamStateHandle, stateHandleId);

    /// <summary>The internal key-group range to offsets metadata.</summary>
    public KeyGroupRangeOffsets GroupRangeOffsets { get; }

    /// <summary>The handle to the actual states.</summary>
    public IStreamStateHandle DelegateStateHandle { get; }

    /// <inheritdoc/>
    public StateHandleID StateHandleId { get; }

    /// <inheritdoc/>
    public PhysicalStateHandleID StreamStateHandleID => DelegateStateHandle.StreamStateHandleID;

    /// <inheritdoc/>
    public KeyGroupRange KeyGroupRange => GroupRangeOffsets.KeyGroupRange;

    /// <param name="keyGroupId">the id of a key-group. the id must be contained in the range of this
    /// handle.</param>
    /// <returns>offset to the position of data for the provided key-group in the stream referenced by this
    /// state handle</returns>
    public long GetOffsetForKeyGroup(int keyGroupId) => GroupRangeOffsets.GetKeyGroupOffset(keyGroupId);

    /// <param name="keyGroupRange">a key group range to intersect.</param>
    /// <returns>key-group state over a range that is the intersection between this handle's key-group range
    /// and the provided key-group range.</returns>
    public virtual IKeyedStateHandle? GetIntersection(KeyGroupRange keyGroupRange)
    {
        KeyGroupRangeOffsets offsets = GroupRangeOffsets.GetIntersection(keyGroupRange);
        return offsets.KeyGroupRange.NumberOfKeyGroups <= 0
            ? null
            : new KeyGroupsStateHandle(offsets, DelegateStateHandle, StateHandleId);
    }

    /// <inheritdoc/>
    public void DiscardState() => DelegateStateHandle.DiscardState();

    /// <inheritdoc/>
    public long StateSize => DelegateStateHandle.StateSize;

    /// <inheritdoc/>
    /// <remarks>For now this ignores that only some key groups might be accessed when reading the state, so
    /// this only reports the upper bound.</remarks>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        DelegateStateHandle.CollectSizeStats(collector);

    /// <inheritdoc/>
    public long CheckpointedSize => StateSize;

    /// <inheritdoc/>
    public FSDataInputStream OpenInputStream() => DelegateStateHandle.OpenInputStream();

    /// <inheritdoc/>
    public byte[]? AsBytesIfInMemory() => DelegateStateHandle.AsBytesIfInMemory();

    /// <inheritdoc/>
    public Path? MaybeGetPath() => DelegateStateHandle.MaybeGetPath();

    public override bool Equals(object? obj) =>
        obj is KeyGroupsStateHandle that
            && GroupRangeOffsets.Equals(that.GroupRangeOffsets)
            && DelegateStateHandle.Equals(that.DelegateStateHandle);

    public override int GetHashCode() => HashCode.Combine(GroupRangeOffsets, DelegateStateHandle);

    public override string ToString() =>
        $"KeyGroupsStateHandle{{groupRangeOffsets={GroupRangeOffsets}, stateHandle={DelegateStateHandle}}}";
}
