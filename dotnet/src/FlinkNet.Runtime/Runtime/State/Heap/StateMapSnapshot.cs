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
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Base class for snapshots of a <see cref="StateMap{TKey, TNamespace, TState}"/>.</summary>
/// <param name="stateMap">The state map from which this snapshot was created.</param>
/// <typeparam name="TKey">type of key</typeparam>
/// <typeparam name="TNamespace">type of namespace</typeparam>
/// <typeparam name="TState">type of state</typeparam>
public abstract class StateMapSnapshot<TKey, TNamespace, TState>(StateMap<TKey, TNamespace, TState> stateMap)
{
    /// <summary>Returns true iff the given state map is the owner of this snapshot object.</summary>
    public bool IsOwner(StateMap<TKey, TNamespace, TState> other) => ReferenceEquals(stateMap, other);

    /// <summary>Release the snapshot.</summary>
    public virtual void Release()
    {
    }

    /// <summary>Returns the entries of this snapshot, which the caller can only read.</summary>
    /// <param name="stateSnapshotTransformer">state transformer, and can be null.</param>
    public abstract IEnumerable<IStateEntry<TKey, TNamespace, TState>> GetEntries(
        IStateSnapshotTransformer<TState>? stateSnapshotTransformer);

    /// <summary>Writes the state in this snapshot to output. The state need to be transformed with the given
    /// transformer if the transformer is non-null.</summary>
    /// <param name="keySerializer">the key serializer.</param>
    /// <param name="namespaceSerializer">the namespace serializer.</param>
    /// <param name="stateSerializer">the state serializer.</param>
    /// <param name="output">the output.</param>
    /// <param name="stateSnapshotTransformer">state transformer, and can be null.</param>
    /// <exception cref="IOException">on write-related problems.</exception>
    public abstract void WriteState(
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        TypeSerializer<TState> stateSerializer,
        IDataOutputView output,
        IStateSnapshotTransformer<TState>? stateSnapshotTransformer);
}
