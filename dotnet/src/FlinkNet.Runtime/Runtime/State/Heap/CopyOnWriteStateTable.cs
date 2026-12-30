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

namespace FlinkNet.Runtime.State.Heap;

/// <summary>This implementation of <see cref="StateTable{TKey, TNamespace, TState}"/> uses
/// <see cref="CopyOnWriteStateMap{TKey, TNamespace, TState}"/>. This implementation supports asynchronous
/// snapshots.</summary>
/// <typeparam name="TKey">type of key.</typeparam>
/// <typeparam name="TNamespace">type of namespace.</typeparam>
/// <typeparam name="TState">type of state.</typeparam>
public sealed class CopyOnWriteStateTable<TKey, TNamespace, TState> : StateTable<TKey, TNamespace, TState>
{
    /// <summary>Constructs a new <see cref="CopyOnWriteStateTable{TKey, TNamespace, TState}"/>.</summary>
    /// <param name="keyContext">the key context.</param>
    /// <param name="metaInfo">the meta information, including the type serializer for state
    /// copy-on-write.</param>
    /// <param name="keySerializer">the serializer of the key.</param>
    internal CopyOnWriteStateTable(
        IInternalKeyContext<TKey> keyContext,
        RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> metaInfo,
        TypeSerializer<TKey> keySerializer)
        : base(keyContext, metaInfo, keySerializer)
    {
    }

    protected override CopyOnWriteStateMap<TKey, TNamespace, TState> CreateStateMap() => new(StateSerializer);

    /// <inheritdoc/>
    public override RegisteredKeyValueStateBackendMetaInfo<TNamespace, TState> MetaInfo
    {
        set
        {
            base.MetaInfo = value;
            foreach (StateMap<TKey, TNamespace, TState> keyGroupedStateMap in State)
            {
                ((CopyOnWriteStateMap<TKey, TNamespace, TState>)keyGroupedStateMap).StateSerializer =
                    value.StateSerializer;
            }
        }
    }

    // Snapshotting -------------------------------------------------------------------------------

    /// <summary>Creates a snapshot of this table, to be written in checkpointing.</summary>
    /// <returns>a snapshot from this table, for checkpointing.</returns>
    public override CopyOnWriteStateTableSnapshot<TKey, TNamespace, TState> StateSnapshot() => new(this);
}
