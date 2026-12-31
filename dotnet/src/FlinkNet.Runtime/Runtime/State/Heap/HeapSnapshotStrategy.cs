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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// A strategy how to perform a snapshot of a <see cref="HeapKeyedStateBackend{TKey}"/>.
///
/// <para>PORT NOTE: local recovery is missing, for which Java writes the state twice.</para>
/// </summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
internal sealed class HeapSnapshotStrategy<TKey>(
    IDictionary<string, StateTable<TKey>> registeredKVStates,
    IDictionary<string, HeapPriorityQueueSnapshotRestoreWrapper> registeredPQStates,
    KeyGroupRange keyGroupRange,
    StateSerializerProvider<TKey> keySerializerProvider,
    int totalKeyGroups)
    : ISnapshotStrategy<IKeyedStateHandle, HeapSnapshotResources<TKey>>
{
    /// <inheritdoc/>
    /// <remarks>PORT NOTE: duplicates the serializer of the key. In Java, the thread that writes a savepoint
    /// uses the same one as the operator, which not every serializer supports.</remarks>
    public HeapSnapshotResources<TKey> SyncPrepareResources(long checkpointId) => new(
        registeredKVStates.Values,
        registeredPQStates.Values,
        keyGroupRange,
        keySerializerProvider.CurrentSchemaSerializer().Duplicate(),
        totalKeyGroups);

    /// <inheritdoc/>
    public SnapshotResultSupplier<IKeyedStateHandle> AsyncSnapshot(
        HeapSnapshotResources<TKey> syncPartResource,
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions)
    {
        if (syncPartResource.MetaInfoSnapshots.Count == 0)
        {
            return _ => SnapshotResult.Empty<IKeyedStateHandle>();
        }

        var serializationProxy = new KeyedBackendSerializationProxy(
            syncPartResource.KeySerializer.SnapshotConfiguration(),
            syncPartResource.MetaInfoSnapshots,
            compression: false);

        return snapshotCloseableRegistry =>
        {
            CheckpointStateOutputStream localStream =
                streamFactory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
            snapshotCloseableRegistry.RegisterCloseable(localStream);

            var outView = new DataOutputViewStreamWrapper(localStream, leaveOpen: true);
            serializationProxy.Write(outView);

            var keyGroupRangeOffsets = new KeyGroupRangeOffsets(keyGroupRange);
            foreach (int keyGroupId in keyGroupRange)
            {
                keyGroupRangeOffsets.SetKeyGroupOffset(keyGroupId, localStream.GetPos());
                outView.WriteInt(keyGroupId);
                for (int stateId = 0; stateId < syncPartResource.StateSnapshots.Count; stateId++)
                {
                    outView.WriteShort(stateId);
                    syncPartResource.StateSnapshots[stateId]
                        .GetKeyGroupWriter()
                        .WriteStateInKeyGroup(outView, keyGroupId);
                }
            }

            if (!snapshotCloseableRegistry.UnregisterCloseable(localStream))
            {
                throw new IOException("Stream already unregistered.");
            }
            return SnapshotResult.Of<IKeyedStateHandle>(
                localStream.CloseAndGetHandle() is { } streamStateHandle
                    ? new KeyGroupsStateHandle(keyGroupRangeOffsets, streamStateHandle)
                    : null);
        };
    }
}
