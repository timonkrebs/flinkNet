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

namespace FlinkNet.Runtime.State;

/// <summary>Checkpoint output stream that allows to write raw keyed state in a partitioned way, split into
/// key-groups.</summary>
[PublicEvolving]
public sealed class KeyedStateCheckpointOutputStream : NonClosingCheckpointOutputStream<KeyGroupsStateHandle>
{
    public const long NoOffsetSet = -1L;

    public const int NoCurrentKeyGroup = -1;

    private readonly KeyGroupRangeOffsets _keyGroupRangeOffsets;

    public KeyedStateCheckpointOutputStream(CheckpointStateOutputStream output, KeyGroupRange keyGroupRange)
        : base(output)
    {
        ArgumentNullException.ThrowIfNull(keyGroupRange);
        if (keyGroupRange == KeyGroupRange.EmptyKeyGroupRange)
        {
            throw new ArgumentException("The key group range is empty.", nameof(keyGroupRange));
        }
        long[] emptyOffsets = new long[keyGroupRange.NumberOfKeyGroups];
        // mark offsets as currently not set
        Array.Fill(emptyOffsets, NoOffsetSet);
        _keyGroupRangeOffsets = new KeyGroupRangeOffsets(keyGroupRange, emptyOffsets);
    }

    /// <summary>Returns a list of all key-groups which can be written to this stream.</summary>
    public IKeyGroupsList KeyGroupList => _keyGroupRangeOffsets.KeyGroupRange;

    /// <summary>User code can call this method to signal that it begins to write a new key group with the
    /// given key group id. This id must be within the <see cref="KeyGroupList"/> provided by the stream. Each
    /// key-group can only be started once and is considered final/immutable as soon as this method is called
    /// again.</summary>
    public void StartNewKeyGroup(int keyGroupId)
    {
        if (IsKeyGroupAlreadyStarted(keyGroupId))
        {
            throw new IOException($"Key group {keyGroupId} already registered!");
        }
        _keyGroupRangeOffsets.SetKeyGroupOffset(keyGroupId, Delegate.GetPos());
        CurrentKeyGroup = keyGroupId;
    }

    /// <summary>Returns true, if the key group with the given id was already started. The key group might not
    /// yet be finished, if it's id is equal to the return value of <see cref="CurrentKeyGroup"/>.</summary>
    public bool IsKeyGroupAlreadyStarted(int keyGroupId) =>
        _keyGroupRangeOffsets.GetKeyGroupOffset(keyGroupId) != NoOffsetSet;

    /// <summary>Returns true if the key group is already completely written and immutable. It was started and
    /// since then another key group has been started.</summary>
    public bool IsKeyGroupAlreadyFinished(int keyGroupId) =>
        IsKeyGroupAlreadyStarted(keyGroupId) && keyGroupId != CurrentKeyGroup;

    /// <summary>Returns the key group that is currently being written. The key group was started but not yet
    /// finished, i.e. data can still be added. If no key group was started, this returns
    /// <see cref="NoCurrentKeyGroup"/>.</summary>
    public int CurrentKeyGroup { get; private set; } = NoCurrentKeyGroup;

    /// <inheritdoc/>
    internal override KeyGroupsStateHandle? CloseAndGetHandle()
    {
        IStreamStateHandle? streamStateHandle = CloseAndGetHandleAfterLeasesReleased();
        return streamStateHandle is not null
            ? new KeyGroupsStateHandle(_keyGroupRangeOffsets, streamStateHandle)
            : null;
    }
}
