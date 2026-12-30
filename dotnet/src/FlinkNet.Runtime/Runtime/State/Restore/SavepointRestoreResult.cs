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
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State.Restore;

/// <summary>A result from restoring a single <see cref="IKeyedStateHandle"/>.</summary>
/// <param name="StateMetaInfoSnapshots">The meta information of all states in the savepoint.</param>
/// <param name="RestoredKeyGroups">The key groups, which are read while the caller iterates over them. This
/// only works once.</param>
public sealed record SavepointRestoreResult(
    IReadOnlyList<StateMetaInfoSnapshot> StateMetaInfoSnapshots, IEnumerable<KeyGroup> RestoredKeyGroups);

/// <summary>Part of a savepoint representing data for a single key group.</summary>
/// <param name="KeyGroupId">The key group.</param>
/// <param name="KeyGroupEntries">The entries of all states, which are read while the caller iterates over
/// them. This only works once, and before the next key group is read.</param>
[Internal]
public sealed record KeyGroup(int KeyGroupId, IEnumerable<KeyGroupEntry> KeyGroupEntries);

/// <summary>Part of a savepoint representing data for a single state entry in a key group.</summary>
/// <param name="KvStateId">The position of the state in
/// <see cref="SavepointRestoreResult.StateMetaInfoSnapshots"/>. </param>
/// <param name="Key">The composite key of the entry.</param>
/// <param name="Value">The value of the entry.</param>
[Internal]
public sealed record KeyGroupEntry(int KvStateId, byte[] Key, byte[] Value);
