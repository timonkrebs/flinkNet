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

namespace FlinkNet.Runtime.State;

/// <summary>A <see cref="KeyGroupsStateHandle"/> that describes a savepoint in the unified format.</summary>
/// <param name="groupRangeOffsets">range of key-group ids that in the state of this handle</param>
/// <param name="streamStateHandle">handle to the actual state of the key-groups</param>
public class KeyGroupsSavepointStateHandle(
    KeyGroupRangeOffsets groupRangeOffsets, IStreamStateHandle streamStateHandle)
    : KeyGroupsStateHandle(groupRangeOffsets, streamStateHandle), ISavepointKeyedStateHandle
{
    /// <inheritdoc/>
    public override IKeyedStateHandle? GetIntersection(KeyGroupRange keyGroupRange)
    {
        KeyGroupRangeOffsets offsets = GroupRangeOffsets.GetIntersection(keyGroupRange);
        return offsets.KeyGroupRange.NumberOfKeyGroups <= 0
            ? null
            : new KeyGroupsSavepointStateHandle(offsets, DelegateStateHandle);
    }

    public override bool Equals(object? obj) => obj is KeyGroupsSavepointStateHandle && base.Equals(obj);

    public override int GetHashCode() => base.GetHashCode();

    public override string ToString() =>
        $"KeyGroupsSavepointStateHandle{{groupRangeOffsets={GroupRangeOffsets}, "
            + $"stateHandle={DelegateStateHandle}}}";
}
