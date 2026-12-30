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

/// <summary>Any <see cref="HeapPriorityQueueSnapshotRestoreWrapper{T}"/>.</summary>
public abstract class HeapPriorityQueueSnapshotRestoreWrapper : IStateSnapshotRestore
{
    private protected HeapPriorityQueueSnapshotRestoreWrapper()
    {
    }

    /// <summary>The meta data of the queue, as
    /// <see cref="HeapPriorityQueueSnapshotRestoreWrapper{T}.MetaInfo"/>.</summary>
    internal abstract RegisteredPriorityQueueStateBackendMetaInfo UntypedMetaInfo { get; }

    /// <inheritdoc/>
    public abstract IStateSnapshot StateSnapshot();

    /// <inheritdoc/>
    public abstract IStateSnapshotKeyGroupReader KeyGroupReader(int readVersionHint);

    /// <summary>Creates a reader for the elements of a savepoint.</summary>
    /// <param name="keyGroupPrefixBytes">The number of bytes of a key group.</param>
    internal abstract ISavepointEntryReader SavepointEntryReader(int keyGroupPrefixBytes);
}

/// <summary>This wrapper combines a <see cref="HeapPriorityQueue{T}"/> with backend meta data.</summary>
/// <param name="priorityQueue">the queue.</param>
/// <param name="metaInfo">its meta data.</param>
/// <param name="localKeyGroupRange">the key-group range of the elements.</param>
/// <param name="totalKeyGroups">the total number of key-groups of the job.</param>
/// <typeparam name="T">type of the queue elements.</typeparam>
public sealed class HeapPriorityQueueSnapshotRestoreWrapper<T>(
    HeapPriorityQueueSet<T> priorityQueue,
    RegisteredPriorityQueueStateBackendMetaInfo<T> metaInfo,
    KeyGroupRange localKeyGroupRange,
    int totalKeyGroups) : HeapPriorityQueueSnapshotRestoreWrapper
    where T : class, IHeapPriorityQueueElement, IKeyed
{
    /// <summary>The queue.</summary>
    public HeapPriorityQueueSet<T> PriorityQueue => priorityQueue;

    /// <summary>The meta data of the queue.</summary>
    public RegisteredPriorityQueueStateBackendMetaInfo<T> MetaInfo => metaInfo;

    internal override RegisteredPriorityQueueStateBackendMetaInfo UntypedMetaInfo => metaInfo;

    /// <inheritdoc/>
    public override HeapPriorityQueueStateSnapshot<T> StateSnapshot() =>
        new(priorityQueue.ToArray(), metaInfo.DeepCopy(), localKeyGroupRange, totalKeyGroups);

    /// <inheritdoc/>
    public override IStateSnapshotKeyGroupReader KeyGroupReader(int readVersionHint)
    {
        TypeSerializer<T> elementSerializer = metaInfo.ElementSerializer;
        return new KeyGroupPartitionReader(
            (input, keyGroup) => priorityQueue.Add(elementSerializer.Deserialize(input)));
    }

    internal override ISavepointEntryReader SavepointEntryReader(int keyGroupPrefixBytes) =>
        new ElementSavepointEntryReader(priorityQueue, metaInfo.ElementSerializer, keyGroupPrefixBytes);

    /// <summary>Returns a deep copy of the snapshot, where the serializer is changed to the given
    /// serializer.</summary>
    public HeapPriorityQueueSnapshotRestoreWrapper<T> ForUpdatedSerializer(
        TypeSerializer<T> updatedSerializer) =>
        new(
            priorityQueue,
            new RegisteredPriorityQueueStateBackendMetaInfo<T>(metaInfo.Name, updatedSerializer),
            localKeyGroupRange,
            totalKeyGroups);

    /// <summary>Reads the elements of a savepoint.</summary>
    private sealed class ElementSavepointEntryReader(
        HeapPriorityQueueSet<T> priorityQueue, TypeSerializer<T> elementSerializer, int keyGroupPrefixBytes)
        : ISavepointEntryReader
    {
        private readonly DataInputDeserializer _keyInput = new();

        public void ReadEntry(byte[] entryKey, byte[] entryValue)
        {
            _keyInput.SetBuffer(entryKey);
            _keyInput.SkipBytesToRead(keyGroupPrefixBytes);
            priorityQueue.Add(elementSerializer.Deserialize(_keyInput));
        }
    }
}
