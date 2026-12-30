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

/// <summary>Interface that combines both, the <see cref="IKeyedStateBackend{TKey}"/> interface, which
/// encapsulates methods responsible for keyed state management and the <see cref="ISnapshotable{T}"/> which
/// tells the system how to snapshot the underlying state.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
public interface ICheckpointableKeyedStateBackend<TKey>
    : IKeyedStateBackend<TKey>, ISnapshotable<SnapshotResult<IKeyedStateHandle>>
{
    /// <summary>The key groups which this state backend is responsible for.</summary>
    KeyGroupRange KeyGroupRange { get; }

    /// <summary>
    /// Returns a <see cref="SavepointResources{TKey}"/> that can be used by
    /// <see cref="SavepointSnapshotStrategy{TKey}"/> to write out a savepoint in the common/unified format.
    /// </summary>
    SavepointResources<TKey> Savepoint();

    /// <summary>Closes the open streams of all snapshots that are still running. Another thread can call this
    /// method.
    /// </summary>
    void Close();
}
