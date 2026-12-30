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

using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Implementation of heap restore operation.</summary>
/// <typeparam name="TKey">The data type that the serializer serializes.</typeparam>
internal sealed class HeapRestoreOperation<TKey>(
    IEnumerable<IKeyedStateHandle> restoreStateHandles,
    StateSerializerProvider<TKey> keySerializerProvider,
    HeapMetaInfoRestoreOperation<TKey> heapMetaInfoRestoreOperation,
    CloseableRegistry cancelStreamRegistry,
    KeyGroupRange keyGroupRange)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(HeapRestoreOperation<>));

    internal void Restore()
    {
        bool keySerializerRestored = false;
        foreach (IKeyedStateHandle keyedStateHandle in restoreStateHandles)
        {
            if (keyedStateHandle is not KeyGroupsStateHandle keyGroupsStateHandle)
            {
                throw StateUtil.NewUnexpectedStateHandleException(
                    typeof(KeyGroupsStateHandle), keyedStateHandle.GetType());
            }

            Log.LogInformation("Starting to restore from state handle: {StateHandle}.", keyedStateHandle);
            FSDataInputStream inputStream = keyGroupsStateHandle.OpenInputStream();
            cancelStreamRegistry.RegisterCloseable(inputStream);
            try
            {
                var inView = new DataInputViewStreamWrapper(inputStream, leaveOpen: true);
                KeyedBackendSerializationProxy serializationProxy =
                    KeyedBackendSerializationProxy.ReadAndCheckKeySerializer(
                        inView, keySerializerProvider, ref keySerializerRestored);
                ReadStateHandleStateData(
                    inputStream,
                    inView,
                    keyGroupsStateHandle.GroupRangeOffsets,
                    [.. serializationProxy.StateMetaInfoSnapshots.Select(CreateKeyGroupReader)]);
                Log.LogInformation("Finished restoring from state handle: {StateHandle}.", keyedStateHandle);
            }
            finally
            {
                if (cancelStreamRegistry.UnregisterCloseable(inputStream))
                {
                    IOUtils.CloseQuietly(inputStream);
                }
            }
        }
    }

    private IStateSnapshotKeyGroupReader CreateKeyGroupReader(StateMetaInfoSnapshot metaInfoSnapshot) =>
        metaInfoSnapshot.BackendStateType switch
        {
            BackendStateType.KeyValue => heapMetaInfoRestoreOperation
                .GetOrCreateStateTable(metaInfoSnapshot)
                .KeyGroupReader(metaInfoSnapshot),
            BackendStateType.PriorityQueue => heapMetaInfoRestoreOperation
                .GetOrCreatePriorityQueue(metaInfoSnapshot)
                .KeyGroupReader(KeyedBackendSerializationProxy.CurrentVersion),
            _ => throw HeapMetaInfoRestoreOperation<TKey>.NewUnexpectedStateTypeException(metaInfoSnapshot),
        };

    private void ReadStateHandleStateData(
        FSDataInputStream inputStream,
        DataInputViewStreamWrapper inView,
        KeyGroupRangeOffsets keyGroupOffsets,
        IStateSnapshotKeyGroupReader[] keyGroupReaders)
    {
        foreach ((int keyGroupIndex, long offset) in keyGroupOffsets)
        {
            if (!keyGroupRange.Contains(keyGroupIndex))
            {
                Log.LogDebug(
                    "Key group {KeyGroup} doesn't belong to this backend with key group range: "
                        + "{KeyGroupRange}",
                    keyGroupIndex,
                    keyGroupRange);
                continue;
            }

            inputStream.Seek(offset);

            if (inView.ReadInt() != keyGroupIndex)
            {
                throw new InvalidOperationException("Unexpected key-group in restore.");
            }

            for (int i = 0; i < keyGroupReaders.Length; i++)
            {
                keyGroupReaders[inView.ReadShort()].ReadMappingsInKeyGroup(inView, keyGroupIndex);
            }
        }
    }
}
