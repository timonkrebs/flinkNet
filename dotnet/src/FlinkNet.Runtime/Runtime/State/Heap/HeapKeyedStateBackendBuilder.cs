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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State.Restore;
using FlinkNet.Runtime.State.Ttl;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Builder class for <see cref="HeapKeyedStateBackend{TKey}"/> which handles all necessary
/// initializations and clean ups.</summary>
/// <typeparam name="TKey">The data type that the key serializer serializes.</typeparam>
/// <param name="keySerializer">The serializer of the key.</param>
/// <param name="numberOfKeyGroups">The number of key-groups aka max parallelism.</param>
/// <param name="keyGroupRange">Range of key-groups for which the backend is responsible.</param>
/// <param name="executionConfig">Creates the serializers of the state.</param>
/// <param name="ttlTimeProvider">The time for state that expires.</param>
/// <param name="stateHandles">The state to restore.</param>
/// <param name="priorityQueueSetFactory">Creates the priority queues.</param>
/// <param name="asynchronousSnapshots">Whether another thread writes the snapshots.</param>
/// <param name="cancelStreamRegistry">Stops the restoring when it is closed.</param>
public class HeapKeyedStateBackendBuilder<TKey>(
    TypeSerializer<TKey> keySerializer,
    int numberOfKeyGroups,
    KeyGroupRange keyGroupRange,
    ExecutionConfig executionConfig,
    ITtlTimeProvider ttlTimeProvider,
    IEnumerable<IKeyedStateHandle?> stateHandles,
    HeapPriorityQueueSetFactory priorityQueueSetFactory,
    bool asynchronousSnapshots,
    CloseableRegistry cancelStreamRegistry)
{
    private static readonly ILogger Log =
        FlinkLogging.CreateLogger(typeof(HeapKeyedStateBackendBuilder<>));

    /// <summary>Creates the backend, and restores its state.</summary>
    /// <exception cref="BackendBuildingException">If the state cannot be restored.</exception>
    public HeapKeyedStateBackend<TKey> Build()
    {
        StateSerializerProvider<TKey> keySerializerProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(keySerializer);
        // Map of registered Key/Value states
        var registeredKVStates = new Dictionary<string, StateTable<TKey>>();
        // Map of registered priority queue set states
        var priorityQueuesManager = new HeapPriorityQueuesManager(
            new Dictionary<string, HeapPriorityQueueSnapshotRestoreWrapper>(),
            priorityQueueSetFactory,
            keyGroupRange,
            numberOfKeyGroups);
        var keyContext = new InternalKeyContextImpl<TKey>(keyGroupRange, numberOfKeyGroups);
        RestoreState(keySerializerProvider, registeredKVStates, priorityQueuesManager, keyContext);
        return new HeapKeyedStateBackend<TKey>(
            keySerializerProvider.CurrentSchemaSerializer(),
            executionConfig,
            ttlTimeProvider,
            new CloseableRegistry(),
            registeredKVStates,
            priorityQueuesManager,
            new HeapSnapshotStrategy<TKey>(
                registeredKVStates,
                priorityQueuesManager.RegisteredPQStates,
                keyGroupRange,
                keySerializerProvider,
                numberOfKeyGroups),
            asynchronousSnapshots ? SnapshotExecutionType.Asynchronous : SnapshotExecutionType.Synchronous,
            keyContext);
    }

    private void RestoreState(
        StateSerializerProvider<TKey> keySerializerProvider,
        Dictionary<string, StateTable<TKey>> registeredKVStates,
        HeapPriorityQueuesManager priorityQueuesManager,
        InternalKeyContextImpl<TKey> keyContext)
    {
        List<IKeyedStateHandle> restoreStateHandles = [.. stateHandles.OfType<IKeyedStateHandle>()];
        var metaInfoRestoreOperation = new HeapMetaInfoRestoreOperation<TKey>(
            keySerializerProvider, registeredKVStates, priorityQueuesManager, keyContext);
        try
        {
            if (restoreStateHandles.FirstOrDefault() is ISavepointKeyedStateHandle)
            {
                new HeapSavepointRestoreOperation<TKey>(
                    new FullSnapshotRestoreOperation<TKey>(
                        keyGroupRange, restoreStateHandles, keySerializerProvider, cancelStreamRegistry),
                    keySerializerProvider,
                    metaInfoRestoreOperation,
                    numberOfKeyGroups).Restore();
            }
            else
            {
                new HeapRestoreOperation<TKey>(
                    restoreStateHandles,
                    keySerializerProvider,
                    metaInfoRestoreOperation,
                    cancelStreamRegistry,
                    keyGroupRange).Restore();
            }
            Log.LogInformation("Finished to build heap keyed state-backend.");
        }
        catch (Exception e)
        {
            throw new BackendBuildingException("Failed when trying to restore heap backend", e);
        }
    }
}
