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
using FlinkNet.Runtime.State.Restore;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Implementation of heap savepoint restore operation. Savepoint shares a common unified binary
/// format across all state backends.</summary>
/// <typeparam name="TKey">The data type that the serializer serializes.</typeparam>
internal sealed class HeapSavepointRestoreOperation<TKey>(
    FullSnapshotRestoreOperation<TKey> savepointRestoreOperation,
    StateSerializerProvider<TKey> keySerializerProvider,
    HeapMetaInfoRestoreOperation<TKey> heapMetaInfoRestoreOperation,
    int numberOfKeyGroups)
{
    private readonly int _keyGroupPrefixBytes =
        CompositeKeySerializationUtils.ComputeRequiredBytesInKeyGroupPrefix(numberOfKeyGroups);

    internal void Restore()
    {
        foreach (SavepointRestoreResult restoreResult in savepointRestoreOperation.Restore())
        {
            ISavepointEntryReader[] entryReaders =
                [.. restoreResult.StateMetaInfoSnapshots.Select(CreateEntryReader)];
            foreach (KeyGroup keyGroup in restoreResult.RestoredKeyGroups)
            {
                foreach (KeyGroupEntry groupEntry in keyGroup.KeyGroupEntries)
                {
                    entryReaders[groupEntry.KvStateId].ReadEntry(groupEntry.Key, groupEntry.Value);
                }
            }
        }
    }

    private ISavepointEntryReader CreateEntryReader(StateMetaInfoSnapshot metaInfoSnapshot) =>
        metaInfoSnapshot.BackendStateType switch
        {
            BackendStateType.KeyValue => heapMetaInfoRestoreOperation
                .GetOrCreateStateTable(metaInfoSnapshot)
                .SavepointEntryReader(
                    metaInfoSnapshot, keySerializerProvider.PreviousSchemaSerializer(), _keyGroupPrefixBytes),
            BackendStateType.PriorityQueue => heapMetaInfoRestoreOperation
                .GetOrCreatePriorityQueue(metaInfoSnapshot)
                .SavepointEntryReader(_keyGroupPrefixBytes),
            _ => throw HeapMetaInfoRestoreOperation<TKey>.NewUnexpectedStateTypeException(metaInfoSnapshot),
        };
}
