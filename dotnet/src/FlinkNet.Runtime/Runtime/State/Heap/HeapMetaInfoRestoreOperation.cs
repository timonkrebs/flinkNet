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

using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>A helper class shared between the <see cref="HeapRestoreOperation{TKey}"/> and
/// <see cref="HeapSavepointRestoreOperation{TKey}"/> for restoring
/// <see cref="StateMetaInfoSnapshot"/>s.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
internal sealed class HeapMetaInfoRestoreOperation<TKey>(
    StateSerializerProvider<TKey> keySerializerProvider,
    IDictionary<string, StateTable<TKey>> registeredKVStates,
    HeapPriorityQueuesManager priorityQueuesManager,
    IInternalKeyContext<TKey> keyContext)
{
    /// <summary>Returns the table of a state, which is created if it does not exist yet.</summary>
    internal StateTable<TKey> GetOrCreateStateTable(StateMetaInfoSnapshot metaInfoSnapshot)
    {
        if (!registeredKVStates.TryGetValue(metaInfoSnapshot.Name, out StateTable<TKey>? stateTable))
        {
            var metaInfo = (RegisteredKeyValueStateBackendMetaInfo)
                RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(metaInfoSnapshot);
            stateTable = metaInfo.NewStateTable(keyContext, keySerializerProvider.CurrentSchemaSerializer());
            registeredKVStates.Add(metaInfoSnapshot.Name, stateTable);
        }
        return stateTable;
    }

    /// <summary>Returns a priority queue, which is created if it does not exist yet.</summary>
    internal HeapPriorityQueueSnapshotRestoreWrapper GetOrCreatePriorityQueue(
        StateMetaInfoSnapshot metaInfoSnapshot) =>
        priorityQueuesManager.RegisteredPQStates.TryGetValue(
            metaInfoSnapshot.Name, out HeapPriorityQueueSnapshotRestoreWrapper? priorityQueue)
                ? priorityQueue
                : priorityQueuesManager.Create(
                    (RegisteredPriorityQueueStateBackendMetaInfo)
                        RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(metaInfoSnapshot));

    internal static InvalidOperationException NewUnexpectedStateTypeException(
        StateMetaInfoSnapshot metaInfoSnapshot) =>
        new($"Unexpected state type: {metaInfoSnapshot.BackendStateType}.");
}
