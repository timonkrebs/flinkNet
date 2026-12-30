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
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>This class represents the snapshot of an <see cref="HeapPriorityQueueSet{T}"/>.</summary>
/// <typeparam name="T">type of the state elements.</typeparam>
public sealed class HeapPriorityQueueStateSnapshot<T> : IStateSnapshot, ISavepointSnapshot
    where T : IKeyed
{
    /// <summary>Copy of the heap array containing all the (immutable or deeply copied) elements.</summary>
    private readonly T[] _heapArrayCopy;

    /// <summary>The key-group range covered by this snapshot.</summary>
    private readonly KeyGroupRange _keyGroupRange;

    /// <summary>The total number of key-groups in the job.</summary>
    private readonly int _totalKeyGroups;

    /// <summary>Result of partitioning the snapshot by key-group.</summary>
    private KeyGroupPartitioningResult<T>? _partitioningResult;

    internal HeapPriorityQueueStateSnapshot(
        T[] heapArrayCopy,
        RegisteredPriorityQueueStateBackendMetaInfo<T> metaInfo,
        KeyGroupRange keyGroupRange,
        int totalKeyGroups)
    {
        _heapArrayCopy = heapArrayCopy;
        MetaInfo = metaInfo;
        _keyGroupRange = keyGroupRange;
        _totalKeyGroups = totalKeyGroups;
    }

    /// <summary>The meta info of the state.</summary>
    public RegisteredPriorityQueueStateBackendMetaInfo<T> MetaInfo { get; }

    /// <inheritdoc/>
    public StateMetaInfoSnapshot MetaInfoSnapshot => MetaInfo.Snapshot();

    /// <inheritdoc/>
    public IStateKeyGroupWriter GetKeyGroupWriter() => GetPartitioningResult();

    /// <summary>Returns the elements of a key group.</summary>
    public IReadOnlyList<T> GetElementsForKeyGroup(int keyGroupId) =>
        GetPartitioningResult().GetElements(keyGroupId);

    private KeyGroupPartitioningResult<T> GetPartitioningResult() =>
        _partitioningResult ??= new KeyGroupPartitioner<T>(
            _heapArrayCopy,
            _heapArrayCopy.Length,
            new T[_heapArrayCopy.Length],
            _keyGroupRange,
            _totalKeyGroups,
            MetaInfo.ElementSerializer.Serialize).PartitionByKeyGroup();

    /// <inheritdoc/>
    public IEnumerable<(byte[] Key, byte[] Value)> GetSavepointEntries(
        int keyGroupId, int keyGroupPrefixBytes)
    {
        var keyOut = new DataOutputSerializer(128);
        CompositeKeySerializationUtils.WriteKeyGroup(keyGroupId, keyGroupPrefixBytes, keyOut);
        int afterKeyMark = keyOut.Length;
        foreach (T element in GetElementsForKeyGroup(keyGroupId))
        {
            keyOut.SetPosition(afterKeyMark);
            MetaInfo.ElementSerializer.Serialize(element, keyOut);
            yield return (keyOut.GetCopyOfBuffer(), []);
        }
    }

    /// <inheritdoc/>
    public void Release()
    {
    }
}
