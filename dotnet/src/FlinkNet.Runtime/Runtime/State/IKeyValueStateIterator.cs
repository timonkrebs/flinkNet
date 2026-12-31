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

/// <summary>
/// Iterator that over all key-value state entries in a <see cref="IKeyedStateBackend{TKey}"/>. For use during
/// snapshotting.
///
/// <para>This is required to partition all states into contiguous key-groups. The resulting iteration
/// sequence is ordered by (key-group, kv-state).</para>
/// </summary>
public interface IKeyValueStateIterator : IDisposable
{
    /// <summary>Advances the iterator. Should only be called if <see cref="IsValid"/> returned true. Valid
    /// flag can only change after calling <see cref="Next"/>.</summary>
    void Next();

    /// <summary>The key-group for the current key.</summary>
    int KeyGroup { get; }

    byte[] Key { get; }

    byte[] Value { get; }

    /// <summary>The Id of the K/V state to which the current key belongs.</summary>
    int KvStateId { get; }

    /// <summary>Indicates if current key starts a new k/v-state, i.e. belong to a different k/v-state than
    /// it's predecessor.</summary>
    bool IsNewKeyValueState { get; }

    /// <summary>Indicates if current key starts a new key-group, i.e. belong to a different key-group than
    /// it's predecessor.</summary>
    bool IsNewKeyGroup { get; }

    /// <summary>Check if the iterator is still valid. Properties like <see cref="Key"/>, <see cref="Value"/>,
    /// etc. as well as <see cref="Next"/> should only be called if valid returned true. Should be checked
    /// after each call to <see cref="Next"/> before accessing iterator state.</summary>
    bool IsValid { get; }
}
